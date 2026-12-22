import contextlib
import copy
import inspect
import logging
import re
import warnings
from collections import defaultdict, namedtuple
from functools import cache, wraps

from django.apps import apps
from django.conf import settings
from django.core.exceptions import ImproperlyConfigured, ObjectDoesNotExist, ValidationError
from django.core.management import call_command
from django.core.signals import setting_changed
from django.db import DatabaseError, ProgrammingError, connections, router
from django.db.models.signals import (
    post_delete,
    post_init,
    post_migrate,
    post_save,
    pre_delete,
    pre_init,
    pre_migrate,
    pre_save,
)
from django.db.transaction import Atomic
from django.dispatch import receiver
from django.utils.asyncio import async_unsafe
from django.utils.module_loading import import_string

from djanquiltdb import PRIMARY_NODE, ShardingMode, SingleNodeUnsharded, State, public_modes
from djanquiltdb.db import DefaultConnectionProxy
from djanquiltdb.plugins import install_plugin_importer, served_plugin_module
from djanquiltdb.postgresql_backend.base import PUBLIC_SCHEMA_NAME, DatabaseWrapper

# A plugin's utils module is served as the submodule djanquiltdb.utils.<plugin>, and the import system only asks
# PluginImporter for a submodule when the parent module has a __path__. The list is empty, because no submodule is found
# by searching it.
__path__ = []

install_plugin_importer()

logger = logging.getLogger(__name__)

# The end of the message with which DjanQuiltDB refuses async code.
NOT_ASYNC_SAFE = (
    'DjanQuiltDB is not async-safe, because it keeps the active shard per thread. Enter the shard in sync code that '
    'runs through sync_to_async or database_sync_to_async; the "Async code" guide of the documentation describes what '
    'is safe.'
)


class StateException(Exception):
    def __init__(self, message, state, *args, **kwargs):
        super().__init__(message, state, *args, **kwargs)
        self.state = state


@cache
def get_shard_class():
    """Returns the Shard class that QUILT_DB['SHARD_CLASS'] points to. The class is cached until QUILT_DB changes."""
    return import_string(settings.QUILT_DB['SHARD_CLASS'])


def get_template_name():
    return settings.QUILT_DB.get('TEMPLATE_NAME', 'template')


def get_primary_db_alias():
    from django.db import DEFAULT_DB_ALIAS

    return settings.QUILT_DB.get('PRIMARY_DB_ALIAS', DEFAULT_DB_ALIAS)


def shard_lock_key(shard_id):
    """
    Returns the name of the advisory lock of the shard with ``shard_id``. ``use_shard()`` takes the shared lock of this
    name, and the move commands take the exclusive lock.
    """
    return 'shard_{}'.format(shard_id)


def stored_mapping_value(mapping_value):
    """
    Returns the value that the mapping field stores for ``mapping_value``. When the mapping field is a foreign key, the
    mapping value can be a model instance. The stored value is then the primary key of the instance, or the field that
    ``to_field`` names. Any other mapping value is converted with ``to_python()`` of the mapping field, so that another
    spelling of the same value, such as ``'007'`` for 7 or a UUID in upper case, gives the same stored value. A mapping
    value that the mapping field cannot convert, and any mapping value in a project without a mapping model, is
    returned as it is.
    """
    from django.db.models import Model

    mapping_model = get_mapping_class()
    mapping_field = mapping_model and mapping_model._meta.get_field(mapping_model.mapping_field)

    if not isinstance(mapping_value, Model):
        if not mapping_field:
            return mapping_value

        try:
            return mapping_field.to_python(mapping_value)
        except ValidationError:
            return mapping_value

    stored_field = mapping_field.target_field if mapping_field and mapping_field.is_relation else None

    return getattr(mapping_value, stored_field.attname) if stored_field else mapping_value.pk


def mapping_lock_key(mapping_value):
    """
    Returns the name of the advisory lock of ``mapping_value``. ``use_shard_for()`` takes the shared lock of this name
    on the node where the mapping table is read, and the move commands take the exclusive lock on every node. The name
    has the value that the mapping field stores, as ``stored_mapping_value()`` returns it. ``use_shard_for()`` then
    locks the same key for a model instance and for the value that the mapping field stores for that instance. The move
    commands read that stored value from the mapping table, so they lock the same key too.
    """
    return 'mapping_{}'.format(stored_mapping_value(mapping_value))


def node_where_mapping_table_is_read():
    """
    Returns the name of the node where the mapping table is read: the primary node, unless the mapping model sets
    ``route_to_primary_db`` to False, and then the active node. ``use_shard_for()`` takes the shared lock of its mapping
    value on this node, before it reads the mapping value, so that it does not run statements on another node only to
    take the lock.
    """
    mapping_model = get_mapping_class()
    if not mapping_model:
        raise ImproperlyConfigured('Missing or incorrect type of a setting QUILT_DB["{}"].'.format('MAPPING_MODEL'))

    return public_schema_alias_for_reading(mapping_model)


def entered_use_shards_hold_lock_of_mapping_value(mapping_value, *, only_if_the_state_was_checked):
    """
    Returns whether the connection of any node holds the shared lock of ``mapping_value`` for an entered use_shard that
    read the mapping value while it held that lock, as ``DatabaseWrapper.entered_use_shards_hold_locks()`` reports it
    for one node. The move commands take the exclusive lock of a mapping value on every node, so a lock on any node
    keeps them from moving the mapping value. A use_shard_for() inside another one can read the mapping table on another
    node than the outer one, when the mapping model sets ``route_to_primary_db`` to False, and then relies on the lock
    of the outer one. This function runs no statements.
    """
    lock_keys = [mapping_lock_key(mapping_value)]

    return any(
        connections[node_name].entered_use_shards_hold_locks(
            lock_keys, only_if_the_state_was_checked=only_if_the_state_was_checked
        )
        for node_name in get_all_databases()
    )


def acquire_exclusive_lock_of_mapping_value_on_every_node(mapping_value):
    """
    Takes the exclusive advisory lock of ``mapping_value`` on every node, in the order of ``get_all_databases()``, and
    waits for each of them. The move commands take it this way, because ``use_shard_for()`` takes the shared lock on
    the node where the mapping table is read, which is the active node when the mapping model sets
    ``route_to_primary_db`` to False. When a node raises, this function releases the locks that it took on the nodes
    before that node, and raises the error of that node.
    """
    lock_key = mapping_lock_key(mapping_value)
    locked_node_names = []

    try:
        for node_name in get_all_databases():
            connections[node_name].acquire_advisory_lock(key=lock_key, shared=False)
            locked_node_names.append(node_name)
    except BaseException:
        # The error of the node that failed is the one to raise, so an error that a release raises is suppressed.
        with contextlib.suppress(Exception):
            release_exclusive_lock_on_nodes(lock_key, reversed(locked_node_names))
        raise


def release_exclusive_lock_of_mapping_value_on_every_node(mapping_value):
    """
    Releases the exclusive advisory lock of ``mapping_value`` on every node, in the reverse order of
    ``get_all_databases()``. See ``release_exclusive_lock_on_nodes()`` for a node that raises.
    """
    release_exclusive_lock_on_nodes(mapping_lock_key(mapping_value), reversed(get_all_databases()))


def release_exclusive_lock_on_nodes(lock_key, node_names):
    """
    Releases the exclusive advisory lock of ``lock_key`` on each node of ``node_names``, in that order. When a node
    raises, this function goes on with the other nodes, so that they do not keep the lock, and raises the first error
    afterwards.
    """
    first_error = None

    for node_name in node_names:
        try:
            connections[node_name].release_advisory_lock(key=lock_key, shared=False)
        except Exception as error:
            if first_error is None:
                first_error = error

    if first_error is not None:
        raise first_error


@cache
def get_mapping_class():
    """
    Returns the mapping model that QUILT_DB['MAPPING_MODEL'] points to, or None when QUILT_DB does not have that key.
    The result is cached until QUILT_DB changes.
    """
    if 'MAPPING_MODEL' not in settings.QUILT_DB:
        return None
    return import_string(settings.QUILT_DB['MAPPING_MODEL'])


@receiver(setting_changed)
def reset_cached_shard_and_mapping_classes(setting, **kwargs):
    """
    Clears the cached shard class and mapping model when override_settings() changes QUILT_DB.
    """
    if setting == 'QUILT_DB':
        get_shard_class.cache_clear()
        get_mapping_class.cache_clear()


#: The regex that a shard selector matches when ``QUILT_DB`` does not set ``SHARD_SELECTOR_REGEX``.
DEFAULT_SHARD_SELECTOR_REGEX = '[0-9]+'


def shard_selector_regex():
    """
    Returns the regex, without anchors, that every shard selector matches. A shard selector is the mapping value inside
    an identifier, such as a session key, and it names the shard that the identifier belongs to.

    The regex is ``QUILT_DB['SHARD_SELECTOR_REGEX']``. When ``QUILT_DB`` has no such regex, it is the deprecated
    ``QUILT_SESSIONS['SHARD_SELECTOR_REGEX']``. This function issues a DeprecationWarning whenever ``QUILT_SESSIONS``
    has a regex.
    """
    session_regex = getattr(settings, 'QUILT_SESSIONS', {}).get('SHARD_SELECTOR_REGEX')

    if session_regex is not None:
        warnings.warn(
            "QUILT_SESSIONS['SHARD_SELECTOR_REGEX'] is deprecated and will be removed in djanquiltdb 5.0. Set "
            "QUILT_DB['SHARD_SELECTOR_REGEX'] instead.",
            DeprecationWarning,
            stacklevel=2,
        )

    return settings.QUILT_DB.get('SHARD_SELECTOR_REGEX', session_regex or DEFAULT_SHARD_SELECTOR_REGEX)


def shard_selector_pattern():
    """
    Returns :func:`shard_selector_regex` compiled and anchored, so that it only matches a whole shard selector.
    """
    return re.compile('^(?:' + shard_selector_regex() + ')$')


def _node_exists(node_name):
    if node_name not in connections:
        raise ValueError("Connection '{}' does not exist. Is it listed in settings.DATABASES?".format(node_name))


#: Advisory locks that a use_shard took on the connection of one node with one statement: the connection, the names of
#: the locks, and whether the locks are scoped to the transaction of the connection.
LocksTakenOnANode = namedtuple('LocksTakenOnANode', ['node_connection', 'lock_keys', 'locks_are_xact'])


class use_shard(object):
    """
    use_shard can be used as a decorator and as context manager to send all queries in the scope to the correct shard.

    If the shard's state is not State.ACTIVE, use_shard will raise a StateException error.

    Once it holds the lock of the shard, a use_shard that is not inside an entered use_shard of the same shard reads the
    shard again, in one query, and raises StateException when ``move_shard_to_node`` or ``move_data_to_shard`` changed
    the shard after the shard that use_shard is given was read. A use_shard that is given a mapping value reads the
    mapping value and its shard again instead, and takes the lock of the mapping value on the node where the mapping
    table is read. ``use_shard_for()`` reads the mapping value once, under the lock of the mapping value. A use_shard of
    a shard whose locks the node connections already hold for a use_shard that checked the shard runs no statements:
    outside a transaction while that use_shard is entered, because it holds the locks for the session until it is left,
    and inside a transaction until the transaction ends, or until a rollback to a savepoint that was set before the
    locks were taken, because PostgreSQL holds transaction-scoped locks until then. A use_shard with
    ``active_only_schemas`` False does not check the state, so a later use_shard of the shard that does check it takes
    the locks and reads the shard itself. So does a use_shard after this connection took the exclusive lock of the
    shard, as a move command on this connection does.

    use_shard does not check that the schema of the shard exists when it is entered. The first query in a shard whose
    schema does not exist raises IntegrityError.

    :param object shard: Provide a Shard model object so the context manager knows all about where to send the queries.
    :param str node_name: Alternatively, you can provide the name of the database the schema can be found and the name
        of the schema.
    :param str schema_name: Alternatively, you can provide the name of the database the schema can be found and the
        name of the schema.
    :param bool active_only_schemas: True by default. Raises a StateException when the shard has a non active state.
    :param bool include_public: True by default. Includes the public schema in the cursor when set to True.
    :param bool override_class_method_use_shard: False by default. Skips using use_shard in model methods by default.

    :returns: The context manager as an object with the following members:

        * **connection:** Reference to the current database connection.
        * **options:** Reference to the current shard options.

    :Example:
        .. code-block:: python

            from djanquiltdb.utils import use_shard

            from example.models import Shard, User


            shard = Shard.objects.get(alias='North')
            with use_shard(shard):
                # create user on the North shard
                User.objects.create(name='John Snow')

    """

    def __init__(self, shard=None, node_name=None, schema_name=None, **kwargs):
        from djanquiltdb.options import ShardOptions  # Prevent cyclic imports

        # Mark that a use_shard context manager activates these options.
        kwargs['use_shard'] = True
        self._kwargs = kwargs

        if shard:
            shard_class = get_shard_class()

            if not isinstance(shard, shard_class):
                raise ValueError(
                    'Shard value {} ({}) must of type {}'.format(shard, type(shard).__name__, shard_class.__name__)
                )

            self.options = ShardOptions.from_shard(shard, **kwargs)
        elif node_name:
            self.options = ShardOptions(node_name=node_name, schema_name=schema_name or PUBLIC_SCHEMA_NAME, **kwargs)
        else:
            raise ValueError('You need to provide at least a shard or a node name.')

        self._clear_entry_state()

    def _clear_entry_state(self):
        """
        Sets the state that this context keeps while it is entered to the state of a context that is not entered.
        """
        self._enabled = False
        # The advisory locks that this context took itself, one entry for each time that it took locks on a node, in
        # the order in which it took them. A context whose locks are held by other entered use_shard contexts takes no
        # locks of its own, and neither does a context that has no lock keys.
        self._locks_taken_on_nodes = []
        # Whether this context added the locks that it took to the lock counts or the transaction records of their node
        # connections, and whether it also added them to the counts of the contexts that checked the state. A context
        # removes its session-scoped locks from those counts when it is left.
        self._its_locks_are_counted = False
        self._its_locks_are_counted_with_state_check = False
        # Whether this context took locks itself, so that it releases them when it is left.
        self._holds_its_own_locks = False
        self._connection = None

    @property
    def connection(self):
        """
        The connection to the target, which this property builds the first time that code reads it. A use_shard that
        enters a shard whose locks are held by other entered use_shard contexts does not need this connection, so
        enable() does not build it.
        """
        if self._connection is None:
            self._connection = connections[self.options]
        return self._connection

    @connection.setter
    def connection(self, value):
        self._connection = value

    def __enter__(self):
        return self.enable()

    def __exit__(self, exc_type, exc_value, exc_traceback):
        self.disable()

    def __call__(self, querying_func):
        if inspect.iscoroutinefunction(querying_func):
            # The sync wrapper below would leave the shard once it has created the coroutine, before its body runs.
            raise NotImplementedError(
                'use_shard cannot decorate the async function {}: {}'.format(querying_func.__qualname__, NOT_ASYNC_SAFE)
            )

        @wraps(querying_func)
        def inner(*args, **kwargs):
            # Each call enters a copy of this context, so that a call inside another call of the function, and a call
            # from another thread, have state of their own.
            with self.copy_for_one_call():
                return querying_func(*args, **kwargs)

        return inner

    def copy_for_one_call(self):
        """
        Returns a copy of this context that has the same options and is not entered.
        """
        context = copy.copy(self)
        context._clear_entry_state()
        return context

    def acquire_lock(self):
        """
        Takes the shared advisory locks of ``self.options`` on each node that ``ShardOptions.lock_keys_by_node()``
        names, and waits for each of them.
        """
        for node_name, lock_keys in self.options.lock_keys_by_node().items():
            self.take_locks_on_node(node_name, lock_keys)

    def take_locks_on_node(self, node_name, lock_keys):
        """
        Takes the shared advisory locks of ``lock_keys`` on the connection of ``node_name`` in one statement, and waits
        for them. Inside a transaction of that connection, the locks are transaction-scoped, so that the commit or
        rollback of the transaction releases them.
        """
        node_connection = connections[node_name]
        locks_are_xact = node_connection.in_atomic_block
        node_connection.acquire_advisory_lock_for_each_key(lock_keys, shared=True, xact=locks_are_xact)
        self._locks_taken_on_nodes.append(LocksTakenOnANode(node_connection, lock_keys, locks_are_xact))

    def try_to_take_lock_on_node(self, node_name, lock_key):
        """
        Takes the shared advisory lock of ``lock_key`` on the connection of ``node_name`` unless another session holds
        or waits for its exclusive lock, and returns whether it took the lock. Like take_locks_on_node(), it takes a
        transaction-scoped lock inside a transaction of that connection.
        """
        node_connection = connections[node_name]
        locks_are_xact = node_connection.in_atomic_block

        if not node_connection.try_to_acquire_shared_advisory_lock(lock_key, xact=locks_are_xact):
            return False

        self._locks_taken_on_nodes.append(LocksTakenOnANode(node_connection, [lock_key], locks_are_xact))
        return True

    def release_lock(self):
        """
        Releases the session-scoped locks that this context took, with one statement on each node, starting with the
        node that it took locks on last. The transaction-scoped locks stay until the transaction ends. When a node
        raises, this method goes on with the other nodes, so that they do not keep the locks, and raises the first error
        afterwards.
        """
        session_lock_keys_by_connection = []

        for locks in reversed(self._locks_taken_on_nodes):
            if locks.locks_are_xact:
                continue

            for node_connection, lock_keys in session_lock_keys_by_connection:
                if node_connection is locks.node_connection:
                    lock_keys.extend(locks.lock_keys)
                    break
            else:
                session_lock_keys_by_connection.append((locks.node_connection, list(locks.lock_keys)))

        self._locks_taken_on_nodes = []
        first_error = None

        for node_connection, lock_keys in session_lock_keys_by_connection:
            try:
                node_connection.release_advisory_lock_for_each_key(lock_keys, shared=True)
            except Exception as error:
                if first_error is None:
                    first_error = error

        if first_error is not None:
            raise first_error

    def add_its_locks_to_counts(self, *, state_was_checked):
        """
        Adds the session-scoped locks that this context took to the lock counts of their node connections, and records
        its transaction-scoped locks on their node connections, so that a use_shard that is entered while those locks
        are held takes no locks of its own. When ``state_was_checked`` is True, it also adds them to the counts and
        records of the contexts that checked that their shard is active.
        """
        for locks in self._locks_taken_on_nodes:
            if locks.locks_are_xact:
                locks.node_connection.record_transaction_locks(
                    locks.lock_keys, with_a_check_of_the_state=state_was_checked
                )
                continue

            locks.node_connection.session_locks_of_entered_use_shards.update(locks.lock_keys)

            if state_was_checked:
                locks.node_connection.session_locks_of_entered_use_shards_that_checked_the_state.update(locks.lock_keys)

        self._its_locks_are_counted = True
        self._its_locks_are_counted_with_state_check = state_was_checked

    def remove_its_session_locks_from_counts(self):
        """
        Removes the session-scoped locks that this context took from the lock counts of their node connections.
        """
        for locks in self._locks_taken_on_nodes:
            if locks.locks_are_xact:
                continue

            node_connection = locks.node_connection
            # Closing the connection resets the counts, so the count of a key can be zero before the context that added
            # the key is left. The unary plus removes the counts that drop below one.
            held_lock_keys = node_connection.session_locks_of_entered_use_shards
            held_lock_keys.subtract(locks.lock_keys)
            node_connection.session_locks_of_entered_use_shards = +held_lock_keys
            # Once no entered context that holds a key is left, no check of the key is stale.
            node_connection.session_lock_keys_whose_check_is_stale.intersection_update(+held_lock_keys)

            if self._its_locks_are_counted_with_state_check:
                checked_lock_keys = node_connection.session_locks_of_entered_use_shards_that_checked_the_state
                checked_lock_keys.subtract(locks.lock_keys)
                node_connection.session_locks_of_entered_use_shards_that_checked_the_state = +checked_lock_keys

        self._its_locks_are_counted = False
        self._its_locks_are_counted_with_state_check = False

    def read_shard_after_locking(self):
        """
        Reads the shard of ``self.options`` again, and returns it. When the options have a mapping value, as they have
        for a use_shard that is given a mapping value, this method reads the shard of the mapping value from the mapping
        table, and returns None when the mapping table does not have the mapping value. Unless
        ``active_only_schemas`` is False, it then raises StateException when the mapping object or its shard is not
        active. Without a mapping value, this method reads the shard from the shard registry, and returns None when the
        registry does not have the shard.
        """
        if self.options.mapping_value is not None:
            try:
                return get_shard_for(
                    self.options.mapping_value, active_only=self._kwargs.get('active_only_schemas', True)
                )
            except ObjectDoesNotExist:
                return None

        shard_class = get_shard_class()
        return (
            shard_class.objects.using(public_schema_alias_for_reading(shard_class))
            .filter(pk=self.options.shard_id)
            .first()
        )

    def check_shard_after_locking(self):
        """
        Raises StateException when the registry has the shard on another node or in another schema than
        ``self.options``, or, when the options have a mapping value, when the mapping value points to another shard.
        Unless ``active_only_schemas`` is False, it also raises StateException when the shard is not active.
        ``move_shard_to_node`` and ``move_data_to_shard`` change the shard while they hold its exclusive lock, so the
        shard can change between the check in ``__init__`` and the moment that this context gets the shared lock.

        This method reads the shard registry in the public schema of the active node, where ``ShardOptions.use()`` looks
        up the shard too, so the shard is compared with the copy of the registry that it comes from. The mapping table
        is read where the router sends the mapping model, which is the primary node unless the mapping model sets
        ``route_to_primary_db`` to False. When the copy of a mirrored registry on the active node is not in sync with
        the primary node, this method compares the shard with the row that this copy has. A registry that is not
        mirrored exists on the default node only, so code that enters a shard while another node is active needs a
        mirrored registry, as the documentation recommends. When the copy does not have the shard, for example after
        ``flush`` deletes the shard from it, this method has nothing to compare, and the context enters the shard as
        passed.
        """
        from djanquiltdb.options import ShardOptions  # Prevent cyclic imports

        shard = self.read_shard_after_locking()

        if shard is None:
            return

        # A use_shard of a node and a schema can have the shard id in its keyword arguments, and the use_shard that
        # ShardOptions.use() returns has it there. from_shard() takes the shard id from the shard.
        kwargs = {name: value for name, value in self._kwargs.items() if name != 'shard_id'}

        if ShardOptions.from_shard(shard, **kwargs) != self.options:
            raise StateException(
                'Once use_shard holds its lock, the registry has shard {} on {}|{}, which differs from the shard that '
                'use_shard looked up before it waited for the lock'.format(shard, shard.node_name, shard.schema_name),
                shard.state,
            )

    def start_entry(self):
        """
        Raises RuntimeError when this context is entered already, and otherwise saves the active connection, which this
        context makes active again when it is left. A context keeps the state of one entry, so it cannot be entered
        again before it is left. A function that is decorated with this context enters a copy of it for each call
        instead.
        """
        from djanquiltdb.router import get_active_connection  # Prevent cyclic imports

        if self._enabled:
            raise RuntimeError(
                'This use_shard for {}|{} is entered already, and cannot be entered again.'.format(
                    self.options.node_name, self.options.schema_name
                )
            )

        self._connection = None
        self._old_connection = get_active_connection()

    def finish_entry(self, *, state_was_checked):
        """
        Counts the locks that this context took, with whether it checked that its shard is active, and makes the
        options of this context the active connection.
        """
        from djanquiltdb.router import set_active_connection  # Prevent cyclic imports

        if self._locks_taken_on_nodes:
            self._holds_its_own_locks = True
            self.add_its_locks_to_counts(state_was_checked=state_was_checked)

        set_active_connection(self.options)
        self._enabled = True

        return self

    @async_unsafe('use_shard cannot be entered on the event loop: ' + NOT_ASYNC_SAFE)
    def enable(self):
        self.start_entry()

        # Look up the connection of the node, so that an unknown node raises an error here. The connection property
        # builds the connection to the target the first time that code reads it.
        connections[self.options.node_name]

        # Take the advisory locks of the shard and of the mapping value (if there is one), and check the shard again
        # once this context holds the locks. When the node connections already hold all of these locks for a use_shard
        # that checked the shard, this context takes no locks and does not check the shard: the locks are held until
        # after this context is left, or until the transaction ends, so the move commands cannot have changed the shard
        # since it was checked. A context that checks that the shard is active relies only on the locks of a use_shard
        # that checked that too, so inside a use_shard with active_only_schemas False, it takes the locks and reads the
        # shard itself. A context for a node and a schema without a shard id or a mapping value has no locks to take,
        # so it takes none and builds no connection.
        checks_that_the_shard_is_active = self._kwargs.get('active_only_schemas', True)

        if (
            self.options.lock
            and self.options.lock_keys_by_node()
            and not self.options.locks_are_held_by_entered_use_shards(
                only_if_the_state_was_checked=checks_that_the_shard_is_active
            )
        ):
            try:
                self.acquire_lock()

                if self.options.shard_id is not None:
                    self.check_shard_after_locking()
            except BaseException:
                self.release_lock()
                raise

        return self.finish_entry(state_was_checked=checks_that_the_shard_is_active)

    def disable(self):
        if not self._enabled:
            return

        from djanquiltdb.router import set_active_connection  # Prevent cyclic imports

        # The active connection is kept per thread, and nothing resets it between requests, so the old connection is
        # made active again also when releasing the locks raises.
        try:
            if self._holds_its_own_locks:
                if self._its_locks_are_counted:
                    self.remove_its_session_locks_from_counts()

                self.release_lock()
        finally:
            self._holds_its_own_locks = False

            # Set the active connection to the old connection
            set_active_connection(self._old_connection)

            self._enabled = False  # Make sure we cannot call disable multiple times


def public_schema_alias_for_reading(model):
    """
    Returns the alias of the public schema of the node that the router picks to read ``model``. A lookup in the shard
    registry or in the mapping table passes this alias to ``using()``, so that the lookup reads the copy that this node
    has, also when the active connection is a shard whose search_path does not have the public schema. A mapping model
    with ``route_to_primary_db`` is read on the primary node, as the router picks it.
    """
    from djanquiltdb.options import ShardOptions  # Prevent cyclic imports

    return ShardOptions.from_alias(router.db_for_read(model)).node_name


class MappingValueNotGiven:
    """
    The default of the mapping value of ``use_shard_for()`` and ``get_shard_for()``, which tells a call that is given
    only a lookup value from a call that is given the mapping value None. None is a mapping value that no mapping object
    has, so entering ``use_shard_for(None)`` raises the DoesNotExist of the mapping model.
    """

    def __repr__(self):
        return 'MAPPING_VALUE_NOT_GIVEN'


MAPPING_VALUE_NOT_GIVEN = MappingValueNotGiven()


def check_that_mapping_values_are_given_once(target_value, lookup):
    """
    Raises ValueError unless exactly one of ``target_value``, a mapping value, and ``lookup``, a lookup value, is given.
    """
    if (target_value is MAPPING_VALUE_NOT_GIVEN) == (lookup is None):
        raise ValueError('Give either a mapping value or a lookup value.')


def shard_of_mapping_object(mapping_object, active_only):
    """
    Returns the shard of ``mapping_object``. When ``active_only`` is True, raises StateException when the mapping object
    or its shard is not active.
    """
    if active_only:
        if mapping_object.state != State.ACTIVE:
            raise StateException(
                'Mapping object {} state is {}'.format(mapping_object, mapping_object.get_state_display()),
                mapping_object.state,
            )
        if mapping_object.shard.state != State.ACTIVE:
            raise StateException(
                'Shard {} state is {}'.format(mapping_object.shard, mapping_object.shard.get_state_display()),
                mapping_object.shard.state,
            )
    return mapping_object.shard


def mapping_objects_for_reading():
    """
    Returns the queryset of the mapping model in the public schema of the node that the router picks to read it, with
    the shard of each mapping object. Raises ImproperlyConfigured when QUILT_DB has no mapping model.
    """
    mapping_model = get_mapping_class()
    if not mapping_model:
        raise ImproperlyConfigured('Missing or incorrect type of a setting QUILT_DB["{}"].'.format('MAPPING_MODEL'))

    return mapping_model.objects.using(public_schema_alias_for_reading(mapping_model)).select_related('shard')


def get_shard_for(target_value=MAPPING_VALUE_NOT_GIVEN, active_only=True, field=None, *, lookup=None):
    """
    Helper function to easily retrieve a shard object from the mapping value listed in your shard_mapping_model.

    :note: This only works if you use a model decorated with @shard_mapping_model.
        See the Installation chapter for more info.

    :param target_value: Value for mapping_field in your mapping table.
    :param active_only: Set to True if you want an error raised if either the mapping object's state or
        the shard's state are not active.
    :param field: Name of another field than the mapping field to read ``target_value`` from.
    :param lookup: Value for the lookup field in your mapping table, instead of ``target_value``. The lookup field is
        the mapping field unless ``@shard_mapping_model(lookup_field=...)`` names others. For several lookup fields,
        give a tuple in their order, such as ``('acme', True)``, or a dict by field name; a field with a default in
        ``lookup_defaults`` may be left out.

    :returns: Object from the Shard model.

    :Example:
        .. code-block:: python

            # settings
            QUILT_DB = {
                'SHARD_CLASS': 'myapp.models.Shard',
                'MAPPING_MODEL': 'myapp.models.TenantShard',
            }

            # myapp.models
            from djanquiltdb.decorators import mirrored_model, shard_mapping_model
            from djanquiltdb.models import BaseShard
            from djanquiltdb.utils import State


            @mirrored_model()
            class Shard(BaseShard):
                class Meta:
                    app_label = 'myapp'


            @mirrored_model()
            @shard_mapping_model(mapping_field='tenant_slug')
            class TenantShard(models.Model):
                shard = models.ForeignKey('myapp.Shard', on_delete=models.CASCADE)
                tenant_slug = models.SlugField(unique=True)
                state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)
                tenant_uuid = models.UUIDField(unique=True)

                objects = MappingQuerySet.as_manager()

                class Meta:
                    app_label = 'myapp'


            # myapp.views
            from djanquiltdb.utils import get_shard_for

            print(get_shard_for('acme'))  # <class 'myapp.models.Shard'>
            print(get_shard_for('acme', active_only=True))  # StateException if state is not active
            print(get_shard_for(tenant.uuid, field='tenant_uuid'))  # <class 'myapp.models.Shard'>

    """
    check_that_mapping_values_are_given_once(target_value, lookup)

    if lookup is not None and field is not None:
        raise ValueError('Give field only with a mapping value. A lookup value is read by the lookup field.')

    mapping_objects = mapping_objects_for_reading()
    mapping_object = (
        mapping_objects.for_lookup(lookup) if lookup is not None else mapping_objects.for_target(target_value, field)
    )
    return shard_of_mapping_object(mapping_object, active_only)


class use_shard_for(use_shard):
    """
    Extends use_shard. You provide the value occurring in the mapping table to easily find the correct shard.

    :note: This only works if you use a model decorated with @shard_mapping_model.
        See the Installation chapter for more info.

    :note: If the mapping model has a state, it will raise a StateException if the state is not State.ACTIVE.

    :note: use_shard_for reads the mapping value when it is entered, not when it is constructed. Entering it raises the
        DoesNotExist of the mapping model for a mapping value that the mapping table does not have, and its ``options``
        are None until it is entered.

    :note: Inside a transaction, use_shard_for keeps the lock of the mapping value until the transaction ends, also
        after it is left, and also when entering it raises. A move command of that mapping value waits until then. Do
        not enter ``use_shard()`` of the same shard later in that transaction: ``move_shard_to_node`` holds the lock of
        the shard while it waits for the lock of the mapping value, so the two would wait for each other.

    :note: use_shard_for(lookup=...) reads the lookup value when it is entered, takes the lock of its mapping value, and
        reads the lookup value again under that lock, so that a lookup value that moves to another mapping object in
        between, such as a renamed slug, enters the shard of the mapping object that has it under the lock.

    :param target_value: Value for mapping_field in your mapping table
    :param lookup: Value for the lookup field in your mapping table, instead of ``target_value``. The lookup field is
        the mapping field unless ``@shard_mapping_model(lookup_field=...)`` names others. For several lookup fields,
        give a tuple in their order, such as ``('acme', True)``, or a dict by field name; a field with a default in
        ``lookup_defaults`` may be left out.
    :param bool active_only_schemas: True by default. Raises a StateException when the mapping table or the shard
        has a non active state.
    :param bool override_class_method_use_shard: False by default. Skips using use_shard in model methods by default.

    :returns: The context manager as an object with the following members:

        * **connection:** Reference to the current database connection.
        * **shard:** Reference to the current shard model object.

    :Example:
        .. code-block:: python

            # Settings
            QUILT_DB = {
                'SHARD_CLASS': 'myapp.models.Shard',
                'MAPPING_MODEL': 'myapp.models.TenantShard',
            }

            # myapp.models
            from djanquiltdb.decorators import mirrored_model, shard_mapping_model
            from djanquiltdb.models import BaseShard
            from djanquiltdb.utils import State


            @mirrored_model()
            class Shard(BaseShard):
                class Meta:
                    app_label = 'myapp'


            @mirrored_model()
            @shard_mapping_model(mapping_field='tenant_slug')
            class TenantShard(models.Model):
                shard = models.ForeignKey('myapp.Shard', on_delete=models.CASCADE)
                tenant_slug = models.SlugField(unique=True)
                state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

                objects = MappingQuerySet.as_manager()

                class Meta:
                    app_label = 'myapp'


            # myapp.views
            from djanquiltdb.utils import use_shard_for

            with use_shard_for('acme'):
                ...  # Do things on the shard of the tenant acme

        With an internal id as the mapping field and a slug as the lookup field, as in
        ``@shard_mapping_model(mapping_field='tenant_id', lookup_field='tenant_slug')``:

        .. code-block:: python

            with use_shard_for(lookup='acme'):
                ...  # Do things on the shard of the tenant whose slug is acme

    """

    def __init__(self, target_value=MAPPING_VALUE_NOT_GIVEN, *, lookup=None, **kwargs):
        if not get_mapping_class():
            raise ImproperlyConfigured('Missing or incorrect type of a setting QUILT_DB["{}"].'.format('MAPPING_MODEL'))

        check_that_mapping_values_are_given_once(target_value, lookup)

        # Mark that a use_shard context manager activates these options.
        kwargs['use_shard'] = True
        self._kwargs = kwargs
        self.target_value = target_value
        self.lookup = lookup
        # The options of the shard of the mapping value, which this context sets when it is entered.
        self.options = None

        self._clear_entry_state()

    @async_unsafe('use_shard_for cannot be entered on the event loop: ' + NOT_ASYNC_SAFE)
    def enable(self):
        """
        Takes the shared lock of the mapping value on the node where the mapping table is read, waiting for it, and then
        reads the mapping value and its shard, once. Then takes the shared lock of the shard on the node of the shard,
        without waiting for it.

        What this context reads under the lock of the mapping value stays current while it holds the lock:
        ``move_data_to_shard`` takes the exclusive lock of the mapping value on every node before it moves the mapping
        value, and ``move_shard_to_node`` takes the exclusive lock of the shard, puts the shard in maintenance, and then
        takes the exclusive locks of the mapping values of the shard on every node. Either the command waits for this
        lock, or this context reads the shard in maintenance, also for a mapping value that is created after the command
        lists the mapping values of the shard.

        The command holds the exclusive lock of the shard while it waits for the locks of the mapping values, so this
        context does not wait for the lock of the shard while it holds the lock of the mapping value. When another
        session holds or waits for the exclusive lock of the shard, this context raises StateException with the state
        MAINTENANCE instead, also when ``active_only_schemas`` is False. A context that is entered a moment later reads
        the shard in maintenance. When ``lock`` is False, it takes no locks.
        """
        from djanquiltdb.options import ShardOptions  # Prevent cyclic imports

        self.start_entry()
        checks_that_the_shard_is_active = self._kwargs.get('active_only_schemas', True)
        takes_locks = self._kwargs.get('lock', True)

        try:
            if self.lookup is None:
                mapping_value = self.target_value

                if takes_locks:
                    self.take_lock_of_mapping_value(mapping_value, checks_that_the_shard_is_active)

                shard = get_shard_for(mapping_value, active_only=checks_that_the_shard_is_active)
            else:
                mapping_value, shard = self.read_lookup_value(checks_that_the_shard_is_active, takes_locks)

            self.options = ShardOptions.from_shard(shard, **{**self._kwargs, 'mapping_value': mapping_value})

            if takes_locks:
                self.take_lock_of_shard_without_waiting(shard, checks_that_the_shard_is_active)
        except BaseException:
            self.release_lock()
            raise

        return self.finish_entry(state_was_checked=checks_that_the_shard_is_active)

    def read_lookup_value(self, checks_that_the_shard_is_active, takes_locks):
        """
        Returns the mapping value and the shard of the mapping object that has the lookup value ``self.lookup``.

        The lock is keyed by the mapping value, which this context does not know until it reads the lookup value. It
        reads the lookup value once to get the mapping value, takes the lock of that mapping value, and reads the lookup
        value again under the lock. When the lookup value has moved to another mapping object in between, such as a
        slug that was renamed, it releases the lock and starts again with the mapping value that it read under the lock.
        Inside a transaction, the lock is transaction-scoped and ``release_lock()`` leaves it, so this context keeps the
        shared lock of the first mapping value until the transaction ends. When ``takes_locks`` is False, it reads the
        lookup value once.
        """
        from djanquiltdb.maintenance import mapping_value_of  # Prevent cyclic imports

        mapping_object = mapping_objects_for_reading().for_lookup(self.lookup)

        if takes_locks:
            while True:
                mapping_value = mapping_value_of(mapping_object)
                self.take_lock_of_mapping_value(mapping_value, checks_that_the_shard_is_active)
                mapping_object = mapping_objects_for_reading().for_lookup(self.lookup)

                if mapping_value_of(mapping_object) == mapping_value:
                    break

                self.release_lock()

        return mapping_value_of(mapping_object), shard_of_mapping_object(
            mapping_object, checks_that_the_shard_is_active
        )

    def take_lock_of_mapping_value(self, mapping_value, checks_that_the_shard_is_active):
        """
        Takes the shared lock of ``mapping_value`` on the node where the mapping table is read and waits for it, unless
        the connection of a node holds it for an entered use_shard that read the shard while it held that lock.
        """
        if not entered_use_shards_hold_lock_of_mapping_value(
            mapping_value, only_if_the_state_was_checked=checks_that_the_shard_is_active
        ):
            self.take_locks_on_node(node_where_mapping_table_is_read(), [mapping_lock_key(mapping_value)])

    def take_lock_of_shard_without_waiting(self, shard, checks_that_the_shard_is_active):
        """
        Takes the shared lock of ``shard`` on the node of the shard, unless the connection of that node holds it for an
        entered use_shard that read the shard while it held that lock. Raises StateException with the state MAINTENANCE
        when another session holds or waits for the exclusive lock of the shard, as a move command does.
        """
        lock_key = shard_lock_key(shard.id)

        if connections[shard.node_name].entered_use_shards_hold_locks(
            [lock_key], only_if_the_state_was_checked=checks_that_the_shard_is_active
        ):
            return

        if not self.try_to_take_lock_on_node(shard.node_name, lock_key):
            raise StateException(
                'Shard {} is locked by a move command, which puts the shard in maintenance'.format(shard),
                State.MAINTENANCE,
            )


def get_new_shard_node():
    return settings.QUILT_DB.get('NEW_SHARD_NODE', None)


def session_shard_selector_attribute_name():
    """
    Returns the name of the attribute of a session that has the shard selector of the session, which
    ``QUILT_DB['SESSION_SHARD_SELECTOR_KEY']`` sets. The default is ``shard_selector``, the attribute of
    ``djanquiltdb.sessions.SessionStore``. A middleware that reads the shard selector of a session reads this attribute.
    """
    return settings.QUILT_DB.get('SESSION_SHARD_SELECTOR_KEY', 'shard_selector')


def create_schema_on_node(schema_name, node_name=None, migrate=True):
    """
    Create a schema on a given node. If no node is given, it will take the node set in QUILT_DB.NEW_SHARD_NODE settings.
    By default it will also call a migration to the newly made schema.

    :note: This will be called automatically when you make a Shard model object and save it.

    :param str schema_name: Provide the name of the schema to be made.
    :param str node_name: Provide the name of the database connection to be used. If empty it will use the current.
    :param bool migrate: Use ``False`` to disable automatic migration of all sharded models.

    :returns: None

    :Example:
        .. code-block:: python

            from djanquiltdb.utils import create_schema_on_node, use_shard

            from example.models import User


            create_schema_on_node(schema_name='North', node_name='default', migrate=True)

            with use_shard(node_name='default', schema_name='North'):
                # create user on the North shard
                User.objects.create(name='John Snow')

    """
    node_name = node_name or get_new_shard_node()
    if not node_name:
        raise ValueError('Neither a node_name given, nor a NEW_SHARD_NODE set in the QUILT_DB settings.')
    _node_exists(node_name)
    connections[node_name].create_schema(schema_name)

    if migrate:
        connections[node_name].clone_schema(get_template_name(), schema_name)


def table_exists(connection, db_table):
    """
    Returns whether the schema of ``connection`` has a table named ``db_table``.
    """
    with connection.cursor() as cursor:
        return db_table in connection.introspection.table_names(cursor)


def delete_schema(schema_name, node_name, is_template=False):
    _node_exists(node_name)
    connections[node_name].delete_schema(schema_name, is_template=is_template)


def create_template_schema(node_name='default', interactive=False, verbosity=0, migrate=True):
    """
    Each node needs to have a template schema. This is cloned for each new shard on the node.
    This function creates a new schema on a given node that is named 'template', or what you have set under
    settings.QUILT_DB.TEMPLATE_NAME.
    It then migrates only the sharded tables to this schema, by calling ``djanquiltdb.utils.migrate_schema``.

    Since this only needs to happen once on each node, you can just run it in the shell.

    If the template schema already exists, this does nothing.

    :param str node_name: Provide the name of the database connection to be used. If empty it will use the current.
    :param bool interactive: Tells Django to NOT prompt the user for input of any kind.
    :param int verbosity: Verbosity level; 0=minimal output, 1=normal output, 2=verbose output, 3=very verbose output
    :param bool migrate: Performs the migration after the template schema has been created

    :returns: None

    :Example:
        .. code-block:: python

            from djanquiltdb.utils import create_template_schema

            create_template_schema(node_name='default')

    """
    schema_name = get_template_name()
    _node_exists(node_name)

    if connections[node_name].get_ps_schema(schema_name):
        return

    connections[node_name].create_schema(schema_name, is_template=True)  # If it already exists, it's no problem

    if migrate:
        migrate_schema(node_name, schema_name, interactive=interactive, verbosity=verbosity)


def migrate_schema(node_name, schema_name, interactive=False, verbosity=0, check_shard=False):
    """
    It then migrates only the sharded tables to the given schema.
    This actually performs a migration, it does not clone the template schema. (For we use it to create the template.)

    :note: Normally, you would not need to ever call this. It is used by create_template_schema. It will therefore by
           default not check if the shard entry exists in the shard table.

    :param str node_name: Provide the name of the database connection to be used. If empty it will use the current.
    :param str schema_name: Provide the name of the schema to be made.
    :param bool interactive: Tells Django to NOT prompt the user for input of any kind.
    :param int verbosity: Verbosity level; 0=minimal output, 1=normal output, 2=verbose output, 3=very verbose output
    :param bool check_shard: If set, checks whether the shard exists in the shard table.

    :returns: None

    :Example:
        .. code-block:: python

            from django.db import connection

            from djanquiltdb.utils import migrate_schema

            connection.create_schema('North')
            migrate_schema(node_name='default', schema_name='North')

    """
    _node_exists(node_name)
    if not connections[node_name].get_ps_schema(schema_name):
        raise ValueError("Schema '{}' does not exist on node '{}'.".format(schema_name, node_name))

    call_command(
        'migrate',
        database=node_name,
        schema_name=schema_name,
        interactive=interactive,
        verbosity=verbosity,
        check_shard=check_shard,
    )


def for_each_shard(func, args=(), kwargs=None, as_id=False):
    """
    Function to call another function for each shard and pass the shard
    as a parameter.

    :param func: Function to call for each shard
    :param kwargs: Keyword arguments to pass to the function to call

    :returns: None

    :Example:
        .. code-block:: python

            from djanquiltdb.utils import for_each_shard, use_shard


            def sharded_function(shard=None, shard_id=None, prefix=None):
                shard_id = shard.id if shard else shard_id
                print('update user on {prefix}{shard_id}'.format(prefix=prefix, shard_id=shard_id))
                with use_shard(shard):
                    User.objects.update(last_updated=timezone.now())
                return '{} users updated'.format(User.objects.count())


            for_each_shard(sharded_function)

            # other ways of calling for_each_shard:
            for_each_shard(sharded_function, kwargs={'prefix': 'shard-'})
            for_each_shard(sharded_function, kwargs={'prefix': 'shard-'}, as_id=True)

    """
    if inspect.iscoroutinefunction(func):
        raise NotImplementedError(
            'for_each_shard cannot call the async function {}: {}'.format(func.__qualname__, NOT_ASYNC_SAFE)
        )

    shard_class = get_shard_class()

    for shard in shard_class.objects.using(public_schema_alias_for_reading(shard_class)):
        if as_id:
            func(*args, shard_id=shard.id, **(kwargs or {}))
        else:
            func(*args, shard=shard, **(kwargs or {}))


@contextlib.contextmanager
def pgtrigger_triggers_ignored(shard):
    """
    Ignores every django-pgtrigger trigger on the node of ``shard`` while the block runs, through
    ``pgtrigger.ignore()``. When django-pgtrigger cannot be imported, the block runs as it is. Run this inside a
    transaction on that node.

    ``move_data_to_shard`` and ``purge_shard_data`` copy and delete rows inside it. The rows only change shards, or
    leave a shard that they were copied from, so a trigger must not act on them a second time, as ``move_shard_to_node``
    also ensures by disabling the user triggers of the new schema. That command can alter the tables of its new schema,
    but the target shard of a data move is in use, and altering its tables would lock out the writes to them until the
    move ends.

    pgtrigger.ignore() sends its setting with each statement that passes Django's execute wrappers, and COPY does not.
    The setting belongs to the connection of the node, and is local to the transaction, so one statement on the node of
    the shard sets it for every COPY that follows.
    """
    # The import decides, and not apps.is_installed(): the triggers are registered when their models are defined, and a
    # test case that limits available_apps would otherwise leave them firing.
    try:
        import pgtrigger
    except ImportError:
        yield
        return

    with contextlib.ExitStack() as ignored_triggers:
        ignored_triggers.enter_context(pgtrigger.ignore())

        with use_shard(shard, active_only_schemas=False, lock=False) as env:
            env.connection.cursor().execute('SELECT 1')

        try:
            yield
        except BaseException:
            # pgtrigger.ignore() resets its setting with a statement when it exits inside a transaction. After a failed
            # statement, the transaction only accepts a rollback, so the reset would fail and hide the error of the
            # block. The rollback discards the setting anyway.
            with contextlib.suppress(DatabaseError):
                ignored_triggers.close()

            raise


def get_model_definition(model):
    # Some models (ManyToOne for example) do not have a _meta them selves, but refer to another model for that.
    if not hasattr(model, '_meta'):
        return model.model
    return model


def get_model_placement(model):
    """
    Returns the sharding mode of a model and the alias of its node as ``get_placement()`` returns them.
    """
    model_class = get_model_definition(model)
    return get_placement(model_class._meta.app_label, model_class._meta.model_name)


def get_model_sharding_mode(model):
    return get_model_placement(model)[0]


class OverrideShardingModeWithLowercaseKeys(dict):
    """
    The ``OVERRIDE_SHARDING_MODE`` setting once ``AppConfig.ready()`` has lowercased its keys. The type tells
    :func:`get_declared_sharding_mode` that the keys need no lowercasing, so it uses the setting as it is.
    """


def placement_of_sharding_mode_value(value):
    """
    Returns the sharding mode and the node of a value that names a sharding mode: an ``OVERRIDE_SHARDING_MODE`` entry
    or a ``sharding_mode`` hint of a migration operation. The node is None for every mode but
    ``SINGLE_NODE_UNSHARDED``, whose value can be a ``SingleNodeUnsharded``.
    """
    if isinstance(value, SingleNodeUnsharded):
        return ShardingMode.SINGLE_NODE_UNSHARDED, value.node

    return value, None


def get_declared_placement(model):
    """
    Returns the sharding mode that is declared for a model class and, for ``SINGLE_NODE_UNSHARDED``, the node that is
    declared for it, as a ``(mode, node)`` pair. The mode is None when nothing declares one, and the node is None for
    every other mode. The node is the alias or ``PRIMARY_NODE`` as declared; ``resolve_node_alias()`` resolves it.

    The placement is resolved in the same way as the router resolves it, but only from the class, so this also works
    while models are still being defined. An ``OVERRIDE_SHARDING_MODE`` entry takes precedence over the mode decorator,
    and its keys are compared in lowercase, because before ``AppConfig.ready()`` they have the casing of the settings
    file. A proxy model gets the placement of its concrete model, and an auto-created model gets the placement of the
    model that caused its creation.
    """
    override_sharding_mode = settings.QUILT_DB.get('OVERRIDE_SHARDING_MODE', {})

    if not isinstance(override_sharding_mode, OverrideShardingModeWithLowercaseKeys):
        override_sharding_mode = {
            tuple(part.lower() for part in key): mode for key, mode in override_sharding_mode.items()
        }

    opts = model._meta

    for key in ((opts.app_label, opts.model_name), (opts.app_label,)):
        if key in override_sharding_mode:
            return placement_of_sharding_mode_value(override_sharding_mode[key])

    mode = getattr(model, '__sharding_mode', None)

    if mode is None and opts.proxy:
        # A proxy of a third-party model has no marker of its own, and its table is the table of the concrete model.
        return get_declared_placement(opts.concrete_model)

    if mode is None and opts.auto_created:
        return get_declared_placement(opts.auto_created)

    # A subclass of a model on a single node inherits the node, also when it is decorated with another mode.
    return mode, getattr(model, '__single_node', None) if mode is ShardingMode.SINGLE_NODE_UNSHARDED else None


def get_declared_sharding_mode(model):
    """
    Returns the sharding mode that is declared for a model class, or None when nothing declares one. See
    ``get_declared_placement()`` for how it is resolved.
    """
    return get_declared_placement(model)[0]


def resolve_node_alias(node):
    """
    Returns the alias of ``node``: ``PRIMARY_DB_ALIAS`` for ``PRIMARY_NODE``, and ``node`` itself for an alias.
    """
    return get_primary_db_alias() if node is PRIMARY_NODE else node


def get_model_single_node_alias(model):
    """
    Returns the alias of the node of a model whose sharding mode is ``SINGLE_NODE_UNSHARDED``, or None for a model in
    any other mode or without one.
    """
    node = get_declared_placement(get_model_definition(model))[1]
    return None if node is None else resolve_node_alias(node)


def get_placement(app_label, model_name):
    """
    Returns the sharding mode of the model ``app_label.model_name`` and, for ``SINGLE_NODE_UNSHARDED``, the alias of its
    node, as a ``(mode, node)`` pair. The node is None for every other mode. The mode is None for an operation without a
    model name that no ``OVERRIDE_SHARDING_MODE`` entry places, and False for a model that declares no mode.
    """
    override_sharding_mode = settings.QUILT_DB.get('OVERRIDE_SHARDING_MODE', {})

    # The override is read before the model is looked up, because the router also asks about migration operations that
    # name no model, and about models that the app registry does not have, such as a model that a later migration
    # deletes. get_declared_placement() reads it again for the models that the registry has.
    for key in ((app_label, model_name), (app_label,)):
        if key in override_sharding_mode:
            mode, node = placement_of_sharding_mode_value(override_sharding_mode[key])
            return mode, None if node is None else resolve_node_alias(node)

    # The migration model is skipped, because it is both sharded and mirrored, so it has no one sharding mode.
    if not model_name or (app_label, model_name) == ('migrations', 'migration'):
        return None, None

    mode, node = get_declared_placement(apps.get_model(app_label, model_name))

    # Callers of this function expect False, and not None, when no mode is declared.
    return False if mode is None else mode, None if node is None else resolve_node_alias(node)


def relation_with_a_model_on_a_single_node_is_allowed(*, referred_mode, referred_node, referring_mode, referring_node):
    """
    Returns whether a relation is allowed from the model with ``referring_mode`` and ``referring_node`` to the model
    with ``referred_mode`` and ``referred_node``, when either model is on a single node. Only a model on the same node
    may refer to a model on a single node, and a model on a single node may refer only to a public or mirrored model,
    which every node has. Returns None when neither model is on a single node. The router and the system check
    djanquiltdb.E005 both answer with this function.
    """
    single_node = ShardingMode.SINGLE_NODE_UNSHARDED

    if referred_mode is single_node:
        return referring_mode is single_node and referring_node == referred_node

    if referring_mode is single_node:
        return referred_mode in public_modes

    return None


def get_sharding_mode(app_label, model_name):
    """
    Returns the sharding mode of the model ``app_label.model_name``. See ``get_placement()``, which also returns its
    node.
    """
    return get_placement(app_label, model_name)[0]


def get_all_sharded_models(include_auto_created=False, include_proxy=False):
    """
    Return all models that are decorated with @sharded_model.
    """
    models = apps.get_models(include_auto_created=include_auto_created)
    return [
        model
        for model in models
        if (not model._meta.proxy or include_proxy) and get_model_sharding_mode(model) == ShardingMode.SHARDED
    ]


def get_all_mirrored_models(include_auto_created=False, include_proxy=False):
    """
    Return all models that are decorated with @mirrored_model.
    """
    models = apps.get_models(include_auto_created=include_auto_created)
    return [
        model
        for model in models
        if (not model._meta.proxy or include_proxy) and get_model_sharding_mode(model) == ShardingMode.MIRRORED
    ]


def get_all_public_models(include_auto_created=False, include_proxy=False):
    """
    Return all models that are decorated with @public_model.
    """
    models = apps.get_models(include_auto_created=include_auto_created)
    return [
        model
        for model in models
        if (not model._meta.proxy or include_proxy) and get_model_sharding_mode(model) == ShardingMode.PUBLIC
    ]


def get_all_public_schema_models(include_auto_created=False, include_proxy=False):
    """
    Return all models that live on the public schema. So models that are decorated with @sharded_model or @public_model.
    """
    models = apps.get_models(include_auto_created=include_auto_created)
    return [
        model
        for model in models
        if (not model._meta.proxy or include_proxy) and get_model_sharding_mode(model) in public_modes
    ]


def get_all_databases():
    return [name for name, db in settings.DATABASES.items()]


def get_connection_alias(conn):
    """
    Helper function to retrieve the node name from a given connection.
    This is because a connection can be a simple string, a ConnectionProxy or a DatabaseWrapper.
    """
    from djanquiltdb.options import ShardOptions  # Prevent cyclic imports

    if isinstance(conn, str):
        return conn

    if isinstance(conn, DefaultConnectionProxy):
        if isinstance(conn.db_alias, str):
            return conn.db_alias
        if isinstance(conn.db_alias, ShardOptions):
            return conn.db_alias.node_name

    if isinstance(conn, DatabaseWrapper):
        return conn.alias

    raise ValueError('Could not determine node name for the given connection {}'.format(conn))


def for_each_node(func, args=(), kwargs=None):
    """
    Function to call another function for each node and pass the node_name
    as a parameter.

    :param func: Function to call for each node
    :param kwargs: Keyword arguments to pass to the function to call

    :returns: Dict with the functions return values per node.

    :Example:
        .. code-block:: python

            from djanquiltdb.utils import for_each_node

            function sharded_function(node_name=None, prefix=None):
                return '{prefix}{node_name}'.format(prefix=prefix, node_name=node_name)

            for_each_node(sharded_function)  # {'default': 'default'}
            for_each_node(sharded_function, kwargs={'prefix': 'node-'})  # {'default': 'node-default'}

    """
    if inspect.iscoroutinefunction(func):
        raise NotImplementedError(
            'for_each_node cannot call the async function {}: {}'.format(func.__qualname__, NOT_ASYNC_SAFE)
        )

    return_values = {}
    for node_name in get_all_databases():
        return_values[node_name] = func(*args, node_name=node_name, **(kwargs or {}))
    return return_values


class transaction_for_nodes(Atomic):
    """
    Context manager to start a transaction for each given node and close them afterwards.
    """

    def __init__(self, nodes, savepoint=True, lock_models=(), durable=True):
        # __enter__ and __exit__ set self.using to each of the nodes in turn, so Atomic gets no 'using' of its own.
        super().__init__(using=None, savepoint=savepoint, durable=durable)
        self.databases = nodes
        self.lock_models = lock_models

    def __enter__(self):
        entered_databases = []

        try:
            for database in self.databases:
                self.using = database
                super().__enter__()  # will grab the connection corresponding to the database set in self.using
                entered_databases.append(database)

                for model, mode in self.lock_models:
                    connection = connections[self.using]
                    cursor = connection.cursor()
                    cursor.execute('LOCK TABLE "{}" IN {} MODE'.format(model._meta.db_table, mode))
        except BaseException as error:
            # Leave each node that was entered, and pass the error on, so that the node rolls back and does not stay
            # inside an atomic block. The error is raised, also when leaving a node raises another one.
            for database in reversed(entered_databases):
                self.using = database
                with contextlib.suppress(Exception):
                    super().__exit__(type(error), error, error.__traceback__)
            raise

    def __exit__(self, exc_type, exc_value, traceback):
        # Exit every node even when one of them fails: otherwise a commit that raises on the first node
        # leaves the remaining connections inside an open atomic block for the rest of the process. The
        # failure also flows into the later exits, so their transactions roll back instead of committing
        # around a half-applied change.
        error = None
        for database in reversed(self.databases):
            self.using = database
            try:
                # will grab the connection corresponding to the database set in self.using
                super().__exit__(exc_type, exc_value, traceback)
            except BaseException as caught:
                if error is None:
                    error = caught
                exc_type, exc_value, traceback = type(caught), caught, caught.__traceback__

        if error is not None:
            raise error


class transaction_for_every_node(transaction_for_nodes):
    """
    Context manager to start a transaction for all existing nodes and close them afterwards.
    Used by atomic_write_to_every_node.
    """

    def __init__(self, **kwargs):
        super().__init__(nodes=get_all_databases(), **kwargs)


def move_model_to_schema(model, node_name, to_schema_name, from_schema_name=PUBLIC_SCHEMA_NAME):
    """
    This alters a table in such a way it is lifted from it's original schema and placed into the target one.
    It assumes that the table moves from a sharded schema to the public or the other way around.
    """
    with use_shard(node_name=node_name, schema_name=from_schema_name) as env:
        cursor = env.connection.cursor()
        cursor.execute(
            'SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = %s AND tablename = %s);',
            [to_schema_name, model._meta.db_table],
        )
        if cursor.fetchone()[0]:
            raise ProgrammingError(
                "Table '{}' already exists on schema '{}'.".format(model._meta.db_table, to_schema_name)
            )
        cursor.execute('ALTER TABLE "{}" SET SCHEMA "{}";'.format(model._meta.db_table, to_schema_name))


def schema_exists(node_name, schema_name):
    _node_exists(node_name)
    return bool(connections[node_name].get_ps_schema(schema_name))


class disable_signals(object):
    """
    Context Manager that temporarily disconnects given or all common django signals.

    Example usage:
        from django.db.models.signals import pre_save, post_save

        with disable_signals([pre_save, post_save]):
            user.save()  # Will not call save related signals
    """

    def __init__(self, disabled_signals=None):
        self.stashed_signals = defaultdict(list)
        self.disabled_signals = disabled_signals or [
            pre_init,
            post_init,
            pre_save,
            post_save,
            pre_delete,
            post_delete,
            pre_migrate,
            post_migrate,
        ]

    def __enter__(self):
        for signal in self.disabled_signals:
            self.disconnect(signal)

    def __exit__(self, exc_type, exc_val, exc_tb):
        for signal in list(self.stashed_signals):
            self.reconnect(signal)

    def disconnect(self, signal):
        with signal.lock:
            signal._clear_dead_receivers()
            self.stashed_signals[signal] = signal.receivers
            signal.receivers = []
            signal.sender_receivers_cache.clear()

    def reconnect(self, signal):
        with signal.lock:
            signal._clear_dead_receivers()
            signal.receivers = self.stashed_signals.get(signal, [])
            signal.sender_receivers_cache.clear()
        del self.stashed_signals[signal]


def __getattr__(name):
    """
    Serves the utils module of a plugin under the plugin's registered name, for plain attribute access.
    :class:`~djanquiltdb.plugins.PluginImporter` handles import statements. A name that this module defines itself is
    found before this function runs, so a plugin cannot replace it.
    """
    module = served_plugin_module(__name__, name)

    if module is None:
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')

    return module
