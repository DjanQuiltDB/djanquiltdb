import copy
import functools
import inspect
import warnings

from django.conf import settings
from django.core.exceptions import FieldDoesNotExist, ImproperlyConfigured
from django.db import models
from django.test import override_settings

from djanquiltdb import STATES, ShardingMode, raise_for_invalid_node
from djanquiltdb.options import ShardOptions
from djanquiltdb.plugins import install_plugin_importer
from djanquiltdb.postgresql_backend.base import PUBLIC_SCHEMA_NAME
from djanquiltdb.router import get_active_connection
from djanquiltdb.utils import get_all_databases, transaction_for_every_node, use_shard

# A plugin's decorators are served as the submodule djanquiltdb.decorators.<plugin>, and the import system only asks
# PluginImporter for a submodule when the parent module has a __path__. The list is empty, because no submodule is found
# by searching it.
__path__ = []

install_plugin_importer()

shard_mapping_models = False


def _add_decorator_reference(wrapped, decorator, args=(), kwargs=None):
    """
    Function that allows us to identify the decorator that was used and
    the args and kwargs used to call the decorator.
    """
    wrapped.__decorator__ = decorator, inspect.signature(decorator).bind(*args, **(kwargs or {}))
    return wrapped


def _reset_shard_mapping_models():
    # for internal testing use only.
    global shard_mapping_models
    shard_mapping_models = False


def class_method_use_shard(func):
    """
    Decorator for the methods of a model class. A decorated method runs in the shard that the instance is stored in. The
    decorator enters no use_shard when that shard is active already, or when the active shard is entered with
    override_class_method_use_shard set to True. A method of an instance that has no database runs on the active
    connection.
    """

    @functools.wraps(func)
    def inner(self, *args, **kwargs):
        if not hasattr(self, '_state') or not getattr(self._state, 'db', None):
            return func(self, *args, **kwargs)

        shard_options = ShardOptions.from_alias(self._state.db)
        active_connection = get_active_connection()

        if shard_options == active_connection:
            return func(self, *args, **kwargs)

        # Read override_class_method_use_shard from the options of the active connection, because reading it from the
        # connection object builds a new shard connection. The setting applies to a shard only, so it has no effect
        # while a public schema is active.
        if (
            isinstance(active_connection, ShardOptions)
            and not active_connection.is_public_schema()
            and active_connection.kwargs.get('override_class_method_use_shard', False)
        ):
            return func(self, *args, **kwargs)

        with shard_options.use():
            return func(self, *args, **kwargs)

    return _add_decorator_reference(inner, decorator=class_method_use_shard, args=(func,))


def class_method_use_shard_from_db_arg(func):
    """
    Deprecated, will be removed in djanquiltdb 5.0. Use shard_aware_from_db instead, which returns a classmethod:
    Model.add_to_class('from_db', shard_aware_from_db(Model.from_db.__func__)). Sharded models already get this from the
    library.

    Decorator for a function that receives a target db (shard state) as its first argument, to run it in that db/shard.
    This ensures model instancing happens within the correct shard context. Without it, signals like pre_init and
    post_init would be sent outside of it.
    """
    warnings.warn(
        'class_method_use_shard_from_db_arg is deprecated and will be removed in djanquiltdb 5.0. Use '
        "shard_aware_from_db instead, which returns a classmethod: Model.add_to_class('from_db', "
        'shard_aware_from_db(Model.from_db.__func__)).',
        DeprecationWarning,
        stacklevel=2,
    )

    @functools.wraps(func)
    def inner(db, *args, **kwargs):
        shard_options = ShardOptions.from_alias(db)

        if shard_options == get_active_connection():
            return func(db, *args, **kwargs)

        with shard_options.use():
            return func(db, *args, **kwargs)

    return _add_decorator_reference(inner, decorator=class_method_use_shard_from_db_arg, args=(func,))


def shard_aware_from_db(func):
    """
    Return a from_db classmethod that runs func (the function behind a model's from_db) in the shard the row comes from.
    This makes signals like pre_init and post_init get sent within the shard the instance belongs to.

    Like Django's own from_db, it creates instances of the class it is called on, also when a subclass inherits it.
    """

    @functools.wraps(func)
    def inner(cls, db, *args, **kwargs):
        shard_options = ShardOptions.from_alias(db)

        if shard_options == get_active_connection():
            return func(cls, db, *args, **kwargs)

        with shard_options.use():
            return func(cls, db, *args, **kwargs)

    return classmethod(_add_decorator_reference(inner, decorator=shard_aware_from_db, args=(func,)))


def mirrored_model():
    """
    A decorator for marking a model for being mirror across the various nodes.

    This will tell the migration system that this model is to be available on the public schema on all nodes.
    Keeping the data in sync is not done automatically. Helper functions are provided.

    :Example:
        .. code-block:: python

            from django.db import models
            from djanquiltdb.decorators import mirrored_model


            @mirrored_model()
            class Type(models.Model):
                name = models.CharField('name', max_length=100)

                class Meta:
                    app_label = 'example'


            @atomic_write_to_every_node
            def update_type(new_type_name):
                # This runs within a use_node
                Type.objects.create(name=new_type_name)


            update_type('new_type')  # add a new Type object to all nodes.
    """

    def configure(cls):
        cls.__sharding_mode = ShardingMode.MIRRORED
        return cls

    return configure


def public_model(allow_copy=True):
    """
    A decorator for marking a model for living in the public schema, but is not mirrored across the various nodes.

    This will tell the migration system that this model is to be available on the public schema.
    Unlike a mirrored_model, it does not have to be available on all nodes, and data between nodes can differ.

    When moving sharded data around from one node to the other, it can have relations to public data is differs between
    the nodes. When this happens it will be retargeted using natural keys. When the data does not exist on the target
    node, the data will be created, but only if you allow it by setting ``allow_copy`` to ``True`` on this decorator.

    :Example:
        .. code-block:: python

            from django.db import models
            from djanquiltdb.decorators import public_model


            @public_model(allow_copy=True)
            class Author(models.Model):
                name = models.CharField('name', max_length=100)

                class Meta:
                    app_label = 'example'


            # Create authors for their own node.
            with use_shard(node_name='the_cate_node', schema_name='public'):
                Author.objects.create(name='Cate')

            with use_shard(node_name='the_bob_node', schema_name='public'):
                Author.objects.create(name='Bob')
    """

    def configure(cls):
        cls.__sharding_mode = ShardingMode.PUBLIC
        cls.__allow_copy = allow_copy
        return cls

    return configure


def single_node_unsharded_model(node):
    """
    A decorator that puts a model on one node only: its table is in the public schema of ``node``, and every query of
    the model goes there, whichever node or shard is active. ``node`` is the alias of a node, or ``PRIMARY_NODE`` for
    the node that ``PRIMARY_DB_ALIAS`` names.

    This is strongly discouraged. It is a convenience for a project that moves an app without sharding to DjanQuiltDB
    one model at a time, and it opts the model out of the system check ``djanquiltdb.E004`` at the project's own risk.
    Each model that uses it gets the warning ``djanquiltdb.W004``, which you can silence through
    ``SILENCED_SYSTEM_CHECKS``. For a third-party model, use ``single_node_unsharded()`` in ``OVERRIDE_SHARDING_MODE``.

    :Example:
        .. code-block:: python

            from django.db import models
            from djanquiltdb import PRIMARY_NODE
            from djanquiltdb.decorators import single_node_unsharded_model


            @single_node_unsharded_model(node=PRIMARY_NODE)
            class LegacyReport(models.Model):
                title = models.CharField('title', max_length=100)

                class Meta:
                    app_label = 'example'
    """
    raise_for_invalid_node(node)

    def configure(cls):
        cls.__sharding_mode = ShardingMode.SINGLE_NODE_UNSHARDED
        cls.__single_node = node
        return cls

    return configure


def shard_mapping_model(mapping_field, route_to_primary_db=True, lookup_field=None, lookup_defaults=None):  # noqa: C901
    """
    A decorator for marking a model that maps shards and their content.
    This model will hold the foreignkey to the appropriate Shard model.

    Optionally, you can add ``MappingQuerySet`` as the object manager.
    This adds a few convenient shortcuts as well as the ability to use ``utils.use_shard_for()``,
    to forgo consulting this table manually each time you want to use a shard.

    :param mapping_field: Name of the primary field used to query the table to find a shard.
        This is used by the MappingQuerySet object manager.
    :param route_to_primary_db: The mapping model is mirrored, so it is always written on the primary node. This
        argument decides where it is read: on the primary node when ``True``, the default, and on the active node when
        ``False``.
    :param lookup_field: Name of the field that people find a tenant by, such as its slug, when the mapping field has
        another value, such as an internal id, or a tuple of names of fields that find a tenant together, such as
        ``('slug', 'is_test_tenant')``. The order of the names is the order in which a lookup value gives the values of
        the fields, as a tuple or on the command line. ``use_shard_for(lookup=...)``, ``get_shard_for(lookup=...)``,
        ``MappingQuerySet.for_lookup()``, the ``-l`` option of the ``shell`` and ``shard_maintenance`` commands, and
        ``switch_shard()`` read these fields, which must be unique together. It is the mapping field when it is not
        given. The model has it as a tuple of names, also when it is given one name.
    :param lookup_defaults: The values of lookup fields that a lookup value may leave out, by field name, such as
        ``{'is_test_tenant': False}``. A field with a default comes after every field without one in
        ``lookup_field``.

    :note: Some fields are required to use this model:

        * shard: ForeignKey to the Sharding model.
        * state: Single length char field with utils.States as options.
        * a field that is listed as the 'mapping_field' as argument to the decorator, which must be unique

    :note: This decorator does not determine the sharding mode for this model. Decorate the model with
        ``@mirrored_model()`` too, so that every node has the mapping table.

    :Example:
        .. code-block:: python

            from django.db import models
            from djanquiltdb.decorators import mirrored_model, shard_mapping_model
            from djanquiltdb.models import BaseShard
            from djanquiltdb.utils import State


            @mirrored_model()
            class Shard(BaseShard):
                class Meta:
                    app_label = 'example'


            @mirrored_model()
            @shard_mapping_model(mapping_field='tenant_slug')
            class TenantShard(models.Model):
                # List every tenant in this model, so you can easily request in which shard they live.
                shard = models.ForeignKey('Shard', verbose_name='shard', on_delete=models.CASCADE)
                tenant_name = models.CharField('tenant name', max_length=100)
                tenant_slug = models.SlugField(_('tenant slug'), unique=True)
                state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

                objects = MappingQuerySet.as_manager()

                class Meta:
                    app_label = 'example'


            @sharded_model()
            class Tenant(models.Model):
                name = models.CharField('name', max_length=100)
                created_at = models.DateTimeField(_('created at'), null=True, blank=True, default=timezone.now)

                class Meta:
                    app_label = 'example'

    """

    def configure(cls):
        try:
            shard_field = cls._meta.get_field('shard')
        except FieldDoesNotExist:
            raise ImproperlyConfigured(
                "{} model is missing a foreignkey field named 'shard'. "
                'The @shard_mapping_model decorator requires this.'.format(cls.__name__)
            )
        else:
            if not isinstance(shard_field, models.ForeignKey):
                raise ImproperlyConfigured(
                    "The shard field of model '{}' is not a Foreignkey to the shard model. "
                    'The @shard_mapping_model decorator requires this.'.format(cls.__name__)
                )

            related_to = shard_field.remote_field.model
            related_to = (
                related_to
                if isinstance(related_to, str)
                else f'{related_to.__module__.replace(".models", "")}.{related_to.__name__}'
            )

            if related_to != settings.QUILT_DB['SHARD_CLASS'].replace('.models', ''):
                raise ImproperlyConfigured(
                    "The shard field of model {} is points to '{}' instead of '{}'. "
                    'The @shard_mapping_model decorator requires this.'.format(
                        cls.__name__, related_to, settings.QUILT_DB['SHARD_CLASS'].replace('.models', '')
                    )
                )

        lookup_field_names = configured_lookup_field_names(cls, mapping_field, lookup_field, lookup_defaults)

        for field_name, role in [
            (mapping_field, 'mapping field'),
            *((name, 'lookup field') for name in lookup_field_names),
        ]:
            try:
                cls._meta.get_field(field_name)
            except FieldDoesNotExist:
                raise ImproperlyConfigured(
                    "{} model is missing a field named '{}'. Yet it is given as the {}.".format(
                        cls.__name__, field_name, role
                    )
                )

        try:
            state_field = cls._meta.get_field('state')
        except FieldDoesNotExist:
            raise ImproperlyConfigured(
                "{} model is missing a CharField field named 'state'. "
                'The @shard_mapping_model decorator requires this.'.format(cls.__name__)
            )
        else:
            if not isinstance(state_field, models.CharField):
                raise ImproperlyConfigured(
                    "The state field of model '{}' is not a CharField with sharding.utils.STATES as choices".format(
                        cls.__name__
                    )
                )
            # Django normalizes the choices that a field is given, so compare them as lists of values
            field_choices = list(state_field.choices) if state_field.choices else []
            expected_choices = list(STATES)
            if field_choices != expected_choices:
                raise ImproperlyConfigured(
                    "The state field of model '{}' is not a CharField with sharding.utils.STATES as choices".format(
                        cls.__name__
                    )
                )

        # set global counter to detect multiple usages of this decorator, which is not allowed.
        global shard_mapping_models
        if shard_mapping_models:
            raise ImproperlyConfigured(
                'More than one model uses the @shard_mapping_model decorator. This is not allowed.'
            )
        else:
            shard_mapping_models = True

        cls.mapping_field = mapping_field
        cls.lookup_field = lookup_field_names
        cls.lookup_defaults = dict(lookup_defaults or {})
        cls.route_to_primary_db = route_to_primary_db
        return cls

    return configure


def configured_lookup_field_names(cls, mapping_field, lookup_field, lookup_defaults):
    """
    Returns the names of the lookup fields of the mapping model ``cls`` as a tuple: those of ``lookup_field``, or the
    mapping field when it is None. Raises ImproperlyConfigured when ``lookup_field`` names no field or a field twice,
    when ``lookup_defaults`` has a field that is not a lookup field or is given without ``lookup_field``, and when a
    field with a default comes before a field without one.
    """
    if lookup_field is None:
        if lookup_defaults:
            raise ImproperlyConfigured(
                'The lookup_defaults of the {} model needs a lookup_field, the fields that it gives defaults '
                'for.'.format(cls.__name__)
            )

        return (mapping_field,)

    field_names = (lookup_field,) if isinstance(lookup_field, str) else tuple(lookup_field)

    if not field_names:
        raise ImproperlyConfigured('The lookup field of the {} model names no field.'.format(cls.__name__))

    for field_name in field_names:
        if field_names.count(field_name) > 1:
            raise ImproperlyConfigured(
                "The lookup field of the {} model names the field '{}' more than once.".format(cls.__name__, field_name)
            )

    defaults = lookup_defaults or {}

    for field_name in defaults:
        if field_name not in field_names:
            raise ImproperlyConfigured(
                "The lookup_defaults of the {} model has '{}', which is not a lookup field.".format(
                    cls.__name__, field_name
                )
            )

    for field_name, next_field_name in zip(field_names, field_names[1:]):
        if field_name in defaults and next_field_name not in defaults:
            raise ImproperlyConfigured(
                "The lookup field '{}' of the {} model has a default, and '{}' after it has none. Put the fields with "
                'a default last.'.format(field_name, cls.__name__, next_field_name)
            )

    return field_names


def sharded_model():
    """
    A decorator for marking a model as being sharded.
    This means this model will be migrated to new shards, and not appear in the public schema.

    :Example:
        .. code-block:: python

            from django.db import models
            from djanquiltdb.decorators import mirrored_model, sharded_model
            from djanquiltdb.models import BaseShard


            @mirrored_model()
            class Shard(BaseShard):
                class Meta:
                    app_label = 'example'


            @sharded_model()
            class Tenant(models.Model):
                name = models.CharField('name', max_length=100)
                created_at = models.DateTimeField(_('created at'), null=True, blank=True, default=timezone.now)

                class Meta:
                    app_label = 'example'

    """

    def configure(cls):
        cls.__sharding_mode = ShardingMode.SHARDED
        return cls

    return configure


def atomic_write_to_every_node(schema_name=PUBLIC_SCHEMA_NAME, lock_models=(), pass_node_name=True):
    """
    Decorator to execute wrapped function for every node.
    Runs inside a transaction_for_every_node to keep all nodes in sync.

    ``transaction_for_every_node`` builds a cascading transaction tree: a transaction for each node, each running inside
    the previous.

    If an error occurs, all the transactions are rolled back, and no node is changed.

    Optionally, you can give a set of models and locking modes to prevent other threads from accessing the table you
    are manipulating. This is useful to ensure uniqueness, which might be threatened in edge-cases.

    :param str schema_name: The name of the schema used. 'public' by default.
    :param tuple lock_models: Sets containing a model and a PostgreSQL lock mode. e.g.: "((User, 'ACCESS EXCLUSIVE'),)"

    :returns: The return value of the wrapped function on each node, keyed by the name of the node.

    :Example:
        .. code-block:: python

            from djanquiltdb.decorators import atomic_write_to_every_node


            @atomic_write_to_every_node('public')
            def my_function(node_name):
                # Create an object on each node's public schema
                Type.objects.create(name='test_type')


            @atomic_write_to_every_node('public', ((Type, 'ACCESS EXCLUSIVE'),))
            def my_function(node_name):
                # Create an object on each node's public schema
                # We are in blocking mode, so nothing else can alter this table while this transaction is active.
                # This ensures, if the name field has enforced distinction, no duplicate can exist.
                Type.objects.create(name='unique type')

    """

    def decorate(func):
        @functools.wraps(func)
        def decorator(*args, **kwargs):
            return_values = {}

            with transaction_for_every_node(lock_models=lock_models):
                for node_name in get_all_databases():
                    with use_shard(node_name=node_name, schema_name=schema_name):
                        if pass_node_name:
                            kwargs['node_name'] = node_name
                        return_values[node_name] = func(*args, **kwargs)

            return return_values

        return _add_decorator_reference(
            decorator,
            decorator=atomic_write_to_every_node,
            kwargs={'schema_name': schema_name, 'lock_models': lock_models},
        )

    return decorate


class override_sharding_setting(override_settings):
    SENTINEL = object()  # Indicator for the absence of a value

    def __init__(self, name, value=SENTINEL):
        sharding = copy.deepcopy(settings.QUILT_DB)  # Important: use a deepcopy, don't modify the reference

        if value is self.SENTINEL:
            # If we didn't provide a value, then we delete the value from the settings
            sharding.pop(name, None)
        else:
            sharding[name] = value

        super().__init__(QUILT_DB=sharding)


def __getattr__(name):
    """
    Serves the decorators module of a plugin under the plugin's registered name, and serves the decorators of every
    plugin directly, unless the plugin sets ``SERVE_UNQUALIFIED = False``. A decorators module that defines ``__all__``
    serves only those names directly, so the names it imports for its own use, which every module has as attributes, do
    not resolve here across plugins.
    """
    from djanquiltdb.plugins import load_plugins, served_plugin_module

    if name.startswith('_'):
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')

    decorators = served_plugin_module(__name__, name)

    if decorators is not None:
        return decorators

    for plugin in load_plugins():
        decorators = getattr(plugin, 'decorators', None)
        if decorators is None or not getattr(decorators, 'SERVE_UNQUALIFIED', True):
            continue
        if name not in getattr(decorators, '__all__', (name,)):
            continue
        if hasattr(decorators, name):
            return getattr(decorators, name)

    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
