from django.db import connections

from djanquiltdb import State
from djanquiltdb.postgresql_backend.base import PUBLIC_SCHEMA_NAME
from djanquiltdb.utils import (
    StateException,
    entered_use_shards_hold_lock_of_mapping_value,
    get_mapping_class,
    get_shard_class,
    mapping_lock_key,
    node_where_mapping_table_is_read,
    public_schema_alias_for_reading,
    shard_lock_key,
    use_shard,
    use_shard_for,
)


class ShardOptions:
    """
    A resolved routing target: the node and schema a query is to reach, plus how it was arrived at.

    This is what the router hands back in place of a plain connection alias, and what ``connections`` accepts as one.
    Build it from whatever you have with :meth:`from_alias`, which also takes a shard instance, a ``'node|schema'``
    string or a ``(node, schema)`` tuple.
    """

    def __init__(self, **options):
        # Whether the alias that these options were built from named the node without a schema. The router answers such
        # an alias for the node as a whole while the system checks run. It is left out of the options that `__eq__`
        # compares, because the alias targets the public schema all the same.
        self.names_only_the_node = options.pop('names_only_the_node', False)

        # Save the options, so we can compare it with other ShardOptions instances in `__eq__`
        self.options = frozenset(options.items())

        self.node_name = options.pop('node_name')
        self.schema_name = options.pop('schema_name')

        self.shard_id = options.pop('shard_id', None)
        self.mapping_value = options.pop('mapping_value', None)

        # Keeps track whether we activated the connection in a use_shard context
        self.use_shard = options.pop('use_shard', False)

        # Saving the optional kwargs passed to ShardOptions by use_shard
        self.kwargs = options

        # Get whether we should lock the shard or not. It's not allowed to lock the public schema, so we make sure we
        # don't accidentally do that.
        if self.kwargs.get('lock') and self.schema_name == PUBLIC_SCHEMA_NAME:
            raise ValueError('You cannot lock the public schema')

        self.lock = self.kwargs.get('lock', not self.schema_name == PUBLIC_SCHEMA_NAME)

    def __hash__(self):
        return hash(self.options)

    def __eq__(self, other):
        if not isinstance(other, ShardOptions):
            return False

        return hash(self) == hash(other)

    def __ne__(self, other):
        return not self.__eq__(other)

    def __str__(self):
        return 'ShardOptions for {}|{}'.format(self.node_name, self.schema_name)

    @classmethod
    def from_shard(cls, shard, **kwargs):
        """
        Options targeting ``shard``.

        Raises ``StateException`` when the shard is not ACTIVE, unless ``active_only_schemas`` is False; pass
        ``check_active_mapping_values`` to refuse a shard any of whose mapping rows are in maintenance too.
        """
        active_only_schemas = kwargs.get('active_only_schemas', True)
        check_active_mapping_values = kwargs.get('check_active_mapping_values', False)

        if active_only_schemas and shard.state != State.ACTIVE:
            raise StateException('Shard {} state is {}'.format(shard, shard.state), shard.state)

        if check_active_mapping_values:
            mapping_model = get_mapping_class()
            if not mapping_model:
                raise ValueError(
                    "You set 'check_active_mapping_values' to True while you didn't define the mapping model."
                )

            mapping_objects = mapping_model.objects.using(public_schema_alias_for_reading(mapping_model))
            if mapping_objects.for_shard(shard).in_maintenance().exists():
                raise StateException(
                    'Shard {} contains mapping objects that are in maintenance'.format(shard), State.MAINTENANCE
                )

        return cls(schema_name=shard.schema_name, node_name=shard.node_name, shard_id=shard.id, **kwargs)

    @classmethod
    def from_alias(cls, alias):
        """
        Options for any of the forms that ``connections`` accepts as an alias: an existing ``ShardOptions``, a shard
        instance, a ``'node'`` or ``'node|schema'`` string, or a ``(node, schema)`` tuple. A string that has only the
        node name targets the public schema of that node.
        """
        if isinstance(alias, cls):
            return alias
        elif isinstance(alias, str):
            if '|' in alias:
                node_name, schema_name = alias.split('|')
                return cls(node_name=node_name, schema_name=schema_name)

            return cls(node_name=alias, schema_name=PUBLIC_SCHEMA_NAME, names_only_the_node=True)
        elif isinstance(alias, tuple) and len(alias) == 2:
            node_name, schema_name = alias
            return cls(node_name=node_name, schema_name=schema_name)
        elif isinstance(alias, get_shard_class()):
            return cls.from_shard(alias)

        raise ValueError('{} is an invalid connection alias.'.format(alias))

    @property
    def lock_keys(self):
        """
        The names of the advisory locks that a shard connection with ``lock_on_execute`` takes around each statement for
        these options, on the node of the shard: one for the shard id and one for the mapping value, when the options
        have them. The move commands take the exclusive lock of a mapping value on every node, so they wait for such a
        statement.
        """
        lock_keys = []

        if self.shard_id is not None:
            lock_keys.append(shard_lock_key(self.shard_id))

        if self.mapping_value is not None:
            lock_keys.append(mapping_lock_key(self.mapping_value))

        return lock_keys

    def lock_keys_by_node(self):
        """
        The names of the advisory locks that use_shard takes for these options, by the node that it takes them on: the
        lock of the shard id on the node of the shard, and the lock of the mapping value on the node where the mapping
        table is read, when the options have them. ``use_shard_for()`` takes the lock of the mapping value before it
        reads the mapping value, and so before it knows the node of the shard. On a node that has both locks, the lock
        of the shard comes first.
        """
        lock_keys_by_node = {}

        if self.shard_id is not None:
            lock_keys_by_node.setdefault(self.node_name, []).append(shard_lock_key(self.shard_id))

        if self.mapping_value is not None:
            lock_keys_by_node.setdefault(node_where_mapping_table_is_read(), []).append(
                mapping_lock_key(self.mapping_value)
            )

        return lock_keys_by_node

    def locks_are_held_by_entered_use_shards(self, *, only_if_the_state_was_checked):
        """
        Returns whether the node connections hold every lock of these options for use_shard contexts that read the shard
        while they held those locks: the lock of the shard on the node of the shard, as
        ``DatabaseWrapper.entered_use_shards_hold_locks()`` reports it, and the lock of the mapping value on any node,
        as ``entered_use_shards_hold_lock_of_mapping_value()`` reports it. Returns False when these options have no
        locks.
        """
        if self.shard_id is None and self.mapping_value is None:
            return False

        shard_lock_is_held = self.shard_id is None or connections[self.node_name].entered_use_shards_hold_locks(
            [shard_lock_key(self.shard_id)], only_if_the_state_was_checked=only_if_the_state_was_checked
        )
        mapping_lock_is_held = self.mapping_value is None or entered_use_shards_hold_lock_of_mapping_value(
            self.mapping_value, only_if_the_state_was_checked=only_if_the_state_was_checked
        )

        return shard_lock_is_held and mapping_lock_is_held

    def is_public_schema(self):
        """Returns whether this target is a node's public schema rather than a shard's."""
        return self.schema_name == PUBLIC_SCHEMA_NAME

    def use(self):
        """
        Returns the context manager that makes this target the active connection: ``use_shard_for()`` when the options
        have a mapping value, ``use_shard()`` of the shard when they have a shard id, and ``use_shard()`` of the node
        and schema in all other cases.

        When the node connections hold all the advisory locks of these options for use_shard contexts that checked the
        shard, for the session while they are entered or for the transaction until it ends, use() returns a
        ``use_shard()`` of these options. That use_shard does not look up the shard, check its state or take locks, so
        that, for example, a sharded model method that runs while another shard is active runs no statements. Unless
        ``active_only_schemas`` is False in these options, only the locks of contexts that checked that the shard is
        active count. The locks keep the move commands from changing the shard while they are held. Options without a
        node name look up the shard in every case.
        """
        if (
            self.lock
            and self.node_name is not None
            and self.locks_are_held_by_entered_use_shards(
                only_if_the_state_was_checked=self.kwargs.get('active_only_schemas', True)
            )
        ):
            return use_shard(**dict(self.options))

        if self.mapping_value is not None:
            return use_shard_for(self.mapping_value, **self.kwargs)
        elif self.shard_id is not None:
            shard_class = get_shard_class()
            shard = shard_class.objects.using(public_schema_alias_for_reading(shard_class)).get(id=self.shard_id)
            return use_shard(shard, **self.kwargs)

        return use_shard(node_name=self.node_name, schema_name=self.schema_name, **self.kwargs)
