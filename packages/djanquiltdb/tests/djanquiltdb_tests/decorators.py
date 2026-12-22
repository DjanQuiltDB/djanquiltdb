import types
from unittest import mock

from django.core.exceptions import ImproperlyConfigured
from django.db import models
from django.test import SimpleTestCase

from djanquiltdb import PRIMARY_NODE, STATES, ShardingMode, State
from djanquiltdb import decorators as djanquiltdb_decorators
from djanquiltdb.decorators import (
    _reset_shard_mapping_models,
    class_method_use_shard_from_db_arg,
    mirrored_model,
    shard_mapping_model,
    sharded_model,
    single_node_unsharded_model,
)
from djanquiltdb.options import ShardOptions
from djanquiltdb.utils import create_template_schema
from djanquiltdb_tests import ShardingTestCase
from example.models import Shard


class ModelTestCase(ShardingTestCase):
    def setUp(self):
        super().setUp()

        # Make sure we don't register these models, so they don't interfere with others tests. If we do not do this, the
        # Shard model will have related fields to the models created in these tests. Note that we cannot do this with a
        # decorator, because mock decorators on the class won't be copied to classes that inherit this class.
        self.addCleanup(mock.patch.stopall)
        mock.patch('django.apps.registry.Apps.register_model', mock.Mock()).start()


class ShardedModelDecoratorTestCase(ModelTestCase):
    def test_sharding_mode(self):
        """
        Case: Check if decorated model has sharding_mode set.
        Expected: 'S' to be returned.
        """

        @sharded_model()
        class TestShardedModel(models.Model):
            test_model = True

            class Meta:
                app_label = 'djanquiltdb'
                abstract = True

        self.assertEqual(getattr(TestShardedModel, '__sharding_mode'), ShardingMode.SHARDED)


class MirroredModelDecoratorTestCase(ModelTestCase):
    def test_mirrored_mode(self):
        """
        Case: Check if decorated model has sharding_mode set.
        Expected: 'M' to be returned.
        """

        @mirrored_model()
        class TestMirroredModel(models.Model):
            test_model = True

            class Meta:
                app_label = 'djanquiltdb'
                abstract = True

        self.assertEqual(getattr(TestMirroredModel, '__sharding_mode'), ShardingMode.MIRRORED)


class SingleNodeUnshardedModelDecoratorTestCase(ModelTestCase):
    def test_the_mode_and_the_node_are_set(self):
        """
        Case: Decorate a model with @single_node_unsharded_model(node='other'), and another with PRIMARY_NODE.
        Expected: Both have the mode SINGLE_NODE_UNSHARDED, and the node that the decorator names.
        """

        @single_node_unsharded_model(node='other')
        class TestModelOnOther(models.Model):
            test_model = True

            class Meta:
                app_label = 'djanquiltdb'
                abstract = True

        @single_node_unsharded_model(node=PRIMARY_NODE)
        class TestModelOnThePrimaryNode(models.Model):
            test_model = True

            class Meta:
                app_label = 'djanquiltdb'
                abstract = True

        self.assertEqual(getattr(TestModelOnOther, '__sharding_mode'), ShardingMode.SINGLE_NODE_UNSHARDED)
        self.assertEqual(getattr(TestModelOnOther, '__single_node'), 'other')
        self.assertIs(getattr(TestModelOnThePrimaryNode, '__single_node'), PRIMARY_NODE)

    def test_a_node_that_is_not_an_alias(self):
        """
        Case: Call @single_node_unsharded_model with a node that is neither a string nor PRIMARY_NODE.
        Expected: TypeError.
        """
        with self.assertRaisesMessage(TypeError, 'node must be the alias of a node or PRIMARY_NODE, not None.'):
            single_node_unsharded_model(node=None)


class MappingModelDecoratorTestCase(ModelTestCase):
    def setUp(self):
        super().setUp()
        _reset_shard_mapping_models()

    def test_shard_mapping_model(self):
        """
        Case: Check if decorated model has shard_mapping_model set.
        Expected: It to not have one set.
        """

        @shard_mapping_model('map_field')
        class MappingDummyModel1(models.Model):
            test_model = True

            shard = models.ForeignKey('example.Shard', verbose_name='shard', on_delete=models.CASCADE)
            map_field = models.PositiveSmallIntegerField()
            state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

            class Meta:
                app_label = 'djanquiltdb'

        self.assertFalse(hasattr(MappingDummyModel1, '__sharding_mode'))

    def test_shard_mapping_model_no_shard_field(self):
        """
        Case: Use shard_mapping_model on a model that has no shard field.
        Expected: ImproperlyConfigured to be raised.
        """
        with self.assertRaises(ImproperlyConfigured):

            @shard_mapping_model('map_field')
            class MappingDummyModel2(models.Model):
                test_model = True

                map_field = models.PositiveSmallIntegerField()
                state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

                class Meta:
                    app_label = 'djanquiltdb'

    def test_shard_mapping_model_invalid_shard_field_type(self):
        """
        Case: Use shard_mapping_model on a model that has a shard field that is not a FKey
        Expected: ImproperlyConfigured to be raised.
        """
        with self.assertRaises(ImproperlyConfigured):

            @shard_mapping_model('map_field')
            class MappingDummyModel3(models.Model):
                test_model = True

                shard = models.CharField('name', max_length=100)
                map_field = models.PositiveSmallIntegerField()
                state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

                class Meta:
                    app_label = 'djanquiltdb'

    def test_shard_mapping_model_invalid_shard_relation(self):
        """
        Case: Use shard_mapping_model on a model that has a shard field that does not relate to the sharding model.
        Expected: ImproperlyConfigured to be raised.
        """
        with self.assertRaises(ImproperlyConfigured):

            @shard_mapping_model('map_field')
            class MappingDummyModel4(models.Model):
                test_model = True

                # NOOA (unresolved reference on purpose)
                shard = models.ForeignKey('Stars', verbose_name='shard', on_delete=models.CASCADE)
                map_field = models.PositiveSmallIntegerField()
                state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

                class Meta:
                    app_label = 'djanquiltdb'

    def test_shard_mapping_model_double_usage(self):
        """
        Case: Use shard_mapping_model on two models
        Expected: ImproperlyConfigured to be raised.
        """

        @shard_mapping_model('map_field')  # first time goes without error.
        class MappingDummyModel5(models.Model):
            test_model = True

            shard = models.ForeignKey('example.Shard', verbose_name='shard', on_delete=models.CASCADE)
            map_field = models.PositiveSmallIntegerField()
            state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

            class Meta:
                app_label = 'djanquiltdb'

        with self.assertRaises(ImproperlyConfigured):

            @shard_mapping_model('map_field')
            class MappingDummyModel6(models.Model):
                test_model = True

                shard = models.ForeignKey('example.Shard', verbose_name='shard', on_delete=models.CASCADE)
                map_field = models.PositiveSmallIntegerField()
                state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

                class Meta:
                    app_label = 'djanquiltdb'

    def test_shard_mapping_model_without_argument(self):
        """
        Case: Use shard_mapping_model without an argument
        Expected: TypeError to be raised.
        """
        with self.assertRaises(TypeError):

            @shard_mapping_model()
            class MappingDummyModel7(models.Model):
                test_model = True

                shard = models.ForeignKey('example.Shard', verbose_name='shard', on_delete=models.CASCADE)
                map_field = models.PositiveSmallIntegerField()
                state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

                class Meta:
                    app_label = 'djanquiltdb'
                    abstract = True

    def test_shard_mapping_model_with_invalid_argument(self):
        """
        Case: Use shard_mapping_model with an argument not pointing to an existing field
        Expected: ImproperlyConfigured to be raised.
        """
        with self.assertRaises(ImproperlyConfigured):

            @shard_mapping_model('no_field')
            class MappingDummyModel7(models.Model):
                test_model = True

                shard = models.ForeignKey('example.Shard', verbose_name='shard', on_delete=models.CASCADE)
                map_field = models.PositiveSmallIntegerField()
                state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

                class Meta:
                    app_label = 'djanquiltdb'

    def test_lookup_field_is_the_mapping_field_by_default(self):
        """
        Case: Use shard_mapping_model without a lookup field.
        Expected: The lookup field of the model is its mapping field.
        """

        @shard_mapping_model('map_field')
        class MappingModelWithoutLookupField(models.Model):
            test_model = True

            shard = models.ForeignKey('example.Shard', verbose_name='shard', on_delete=models.CASCADE)
            map_field = models.PositiveSmallIntegerField()
            state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

            class Meta:
                app_label = 'djanquiltdb'

        self.assertEqual(MappingModelWithoutLookupField.lookup_field, ('map_field',))
        self.assertEqual(MappingModelWithoutLookupField.lookup_defaults, {})

    def test_lookup_field_is_set_on_the_model(self):
        """
        Case: Use shard_mapping_model with lookup_field='tenant_slug'.
        Expected: The lookup field of the model is tenant_slug, and its mapping field is still map_field.
        """

        @shard_mapping_model('map_field', lookup_field='tenant_slug')
        class MappingModelWithLookupField(models.Model):
            test_model = True

            shard = models.ForeignKey('example.Shard', verbose_name='shard', on_delete=models.CASCADE)
            map_field = models.PositiveSmallIntegerField()
            tenant_slug = models.SlugField(unique=True)
            state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

            class Meta:
                app_label = 'djanquiltdb'

        self.assertEqual(MappingModelWithLookupField.lookup_field, ('tenant_slug',))
        self.assertEqual(MappingModelWithLookupField.mapping_field, 'map_field')

    def decorate_tenant_shard(self, **decorator_kwargs):
        """
        Returns a mapping model with the fields map_field, tenant_slug and is_test_tenant, decorated with
        ``@shard_mapping_model('map_field', **decorator_kwargs)``.
        """

        @shard_mapping_model('map_field', **decorator_kwargs)
        class TenantShard(models.Model):
            test_model = True

            shard = models.ForeignKey('example.Shard', verbose_name='shard', on_delete=models.CASCADE)
            map_field = models.PositiveSmallIntegerField(unique=True)
            tenant_slug = models.SlugField()
            is_test_tenant = models.BooleanField(default=False)
            state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

            class Meta:
                app_label = 'djanquiltdb'

        return TenantShard

    def test_lookup_field_of_several_fields(self):
        """
        Case: Use shard_mapping_model with lookup_field=('tenant_slug', 'is_test_tenant') and
              lookup_defaults={'is_test_tenant': False}.
        Expected: The lookup field of the model is that tuple, and its lookup defaults are that dict.
        """
        tenant_shard = self.decorate_tenant_shard(
            lookup_field=('tenant_slug', 'is_test_tenant'), lookup_defaults={'is_test_tenant': False}
        )

        self.assertEqual(tenant_shard.lookup_field, ('tenant_slug', 'is_test_tenant'))
        self.assertEqual(tenant_shard.lookup_defaults, {'is_test_tenant': False})

    def test_lookup_field_of_several_fields_that_the_model_does_not_have(self):
        """
        Case: Use shard_mapping_model with lookup_field=('tenant_slug', 'environment'), and the model has no field
              named environment.
        Expected: ImproperlyConfigured that names environment.
        """
        with self.assertRaisesMessage(ImproperlyConfigured, "missing a field named 'environment'"):
            self.decorate_tenant_shard(lookup_field=('tenant_slug', 'environment'))

    def test_lookup_field_without_fields(self):
        """
        Case: Use shard_mapping_model with lookup_field=().
        Expected: ImproperlyConfigured.
        """
        with self.assertRaisesMessage(
            ImproperlyConfigured, 'The lookup field of the TenantShard model names no field.'
        ):
            self.decorate_tenant_shard(lookup_field=())

    def test_lookup_field_that_names_a_field_twice(self):
        """
        Case: Use shard_mapping_model with lookup_field=('tenant_slug', 'tenant_slug').
        Expected: ImproperlyConfigured that names tenant_slug.
        """
        with self.assertRaisesMessage(ImproperlyConfigured, "names the field 'tenant_slug' more than once"):
            self.decorate_tenant_shard(lookup_field=('tenant_slug', 'tenant_slug'))

    def test_lookup_defaults_for_a_field_that_is_not_a_lookup_field(self):
        """
        Case: Use shard_mapping_model with lookup_field=('tenant_slug', 'is_test_tenant') and
              lookup_defaults={'state': 'A'}.
        Expected: ImproperlyConfigured that names state.
        """
        with self.assertRaisesMessage(ImproperlyConfigured, "'state', which is not a lookup field"):
            self.decorate_tenant_shard(lookup_field=('tenant_slug', 'is_test_tenant'), lookup_defaults={'state': 'A'})

    def test_lookup_defaults_before_a_field_without_one(self):
        """
        Case: Use shard_mapping_model with lookup_field=('is_test_tenant', 'tenant_slug') and
              lookup_defaults={'is_test_tenant': False}, so the field with a default comes first.
        Expected: ImproperlyConfigured that names both fields.
        """
        with self.assertRaisesMessage(
            ImproperlyConfigured,
            "The lookup field 'is_test_tenant' of the TenantShard model has a default, "
            "and 'tenant_slug' after it has none.",
        ):
            self.decorate_tenant_shard(
                lookup_field=('is_test_tenant', 'tenant_slug'), lookup_defaults={'is_test_tenant': False}
            )

    def test_lookup_defaults_without_a_lookup_field(self):
        """
        Case: Use shard_mapping_model with lookup_defaults={'is_test_tenant': False} and without lookup_field.
        Expected: ImproperlyConfigured.
        """
        with self.assertRaisesMessage(ImproperlyConfigured, 'model needs a lookup_field'):
            self.decorate_tenant_shard(lookup_defaults={'is_test_tenant': False})

    def test_lookup_field_that_the_model_does_not_have(self):
        """
        Case: Use shard_mapping_model with a lookup field that the model does not have.
        Expected: ImproperlyConfigured that names the field.
        """
        with self.assertRaisesMessage(ImproperlyConfigured, "missing a field named 'tenant_slug'"):

            @shard_mapping_model('map_field', lookup_field='tenant_slug')
            class MappingModelWithMissingLookupField(models.Model):
                test_model = True

                shard = models.ForeignKey('example.Shard', verbose_name='shard', on_delete=models.CASCADE)
                map_field = models.PositiveSmallIntegerField()
                state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

                class Meta:
                    app_label = 'djanquiltdb'

    def test_shard_mapping_model_no_state_field(self):
        """
        Case: Use shard_mapping_model on a model that has no state field.
        Expected: ImproperlyConfigured to be raised.
        """
        with self.assertRaises(ImproperlyConfigured):

            @shard_mapping_model('map_field')
            class MappingDummyModel9(models.Model):
                test_model = True

                shard = models.ForeignKey('example.Shard', verbose_name='shard', on_delete=models.CASCADE)
                map_field = models.PositiveSmallIntegerField()

                class Meta:
                    app_label = 'djanquiltdb'

    def test_shard_mapping_model_with_invalid_state_type(self):
        """
        Case: Use shard_mapping_model with a invalid state field TYPE
        Expected: ImproperlyConfigured to be raised.
        """
        with self.assertRaises(ImproperlyConfigured):

            @shard_mapping_model('map_field')
            class MappingDummyModel10(models.Model):
                test_model = True

                shard = models.ForeignKey('example.Shard', verbose_name='shard', on_delete=models.CASCADE)
                map_field = models.PositiveSmallIntegerField()
                state = models.PositiveSmallIntegerField()

                class Meta:
                    app_label = 'djanquiltdb'

    def test_shard_mapping_model_with_invalid_state_options(self):
        """
        Case: Use shard_mapping_model with a invalid state field OPTIONS
        Expected: ImproperlyConfigured to be raised.
        """
        with self.assertRaises(ImproperlyConfigured):

            @shard_mapping_model('map_field')
            class MappingDummyModel11(models.Model):
                test_model = True

                shard = models.ForeignKey('example.Shard', verbose_name='shard', on_delete=models.CASCADE)
                map_field = models.PositiveSmallIntegerField()
                state = models.CharField(choices=(('P', 'Pie'),), max_length=1, default='P')

                class Meta:
                    app_label = 'djanquiltdb'


class UseShardFromDbArgDecoratorTestCase(ShardingTestCase):
    def setUp(self):
        super().setUp()
        create_template_schema()

        self.shard = Shard.objects.create(alias='M84', schema_name='outro', node_name='default', state=State.ACTIVE)

    def decorate_with_deprecated_decorator(self, func):
        """
        Apply class_method_use_shard_from_db_arg to func and assert that it warns about the deprecation.
        """
        with self.assertWarns(DeprecationWarning):
            return class_method_use_shard_from_db_arg(func)

    def test_deprecated(self):
        """
        Case: Decorate a function with class_method_use_shard_from_db_arg.
        Expected: A DeprecationWarning that names the decorator, the version that removes it and its replacement. It
                  shows how to use shard_aware_from_db: pass it the function behind from_db (not the bound classmethod)
                  and add the classmethod it returns to the class. The warning points at the line that applies the
                  decorator.
        """
        with self.assertWarns(DeprecationWarning) as context:

            @class_method_use_shard_from_db_arg
            def test_function(db, arg):
                pass

        message = str(context.warning)
        self.assertIn('class_method_use_shard_from_db_arg', message)
        self.assertIn('5.0', message)
        self.assertIn("Model.add_to_class('from_db', shard_aware_from_db(Model.from_db.__func__))", message)
        self.assertEqual(context.filename, __file__)

    def test_decorated_with(self):
        """
        Case: Check if the function is decorator with a specific decorator
        Expected: The function is decorated and called with the expected argument
        """

        def test_function(db, arg):
            pass

        decorator, bound_arguments = self.decorate_with_deprecated_decorator(test_function).__decorator__

        self.assertEqual(decorator, class_method_use_shard_from_db_arg)

    @mock.patch('djanquiltdb.decorators.get_active_connection')
    @mock.patch('djanquiltdb.options.ShardOptions.from_alias')
    def test_already_on_default_connection(self, mock_from_alias, mock_get_active_connection):
        """
        Case: Use class_method_use_shard_from_db_arg decorator on a function, call for the same connection we are
              already active on: default
        Expected: Functions the decorator uses are called, the retrieved shard_options not used, since we're already on
                  the correct connection
        """
        default_shard_options = ShardOptions(node_name='default', schema_name='public')
        mock_from_alias.return_value = default_shard_options
        mock_get_active_connection.return_value = default_shard_options

        with mock.patch.object(mock_from_alias.return_value, 'use') as mock_shardoptions_use:

            def test_function(db, arg):
                self.assertEqual(arg, 'cake')

            self.decorate_with_deprecated_decorator(test_function)(db='db_argument', arg='cake')

        mock_from_alias.assert_called_once_with('db_argument')
        self.assertEqual(mock_get_active_connection.call_count, 1)
        self.assertFalse(mock_shardoptions_use.called)

    @mock.patch('djanquiltdb.decorators.get_active_connection')
    @mock.patch('djanquiltdb.options.ShardOptions.from_alias')
    def test_not_yet_on_default_connection(self, mock_from_alias, mock_get_active_connection):
        """
        Case: Use class_method_use_shard_from_db_arg decorator on a function, call for the a different connection than
              we're currently active on: default
        Expected: Functions the decorator uses are called, the retrieved shard_options IS used, since we have to switch
                  connections
        """
        mock_from_alias.return_value = ShardOptions(node_name='default', schema_name='public')
        mock_get_active_connection.return_value = ShardOptions.from_shard(self.shard)

        with mock.patch.object(mock_from_alias.return_value, 'use') as mock_shardoptions_use:

            def test_function(db, arg):
                self.assertEqual(arg, 'cake')

            decorated = self.decorate_with_deprecated_decorator(test_function)
            mock_from_alias.reset_mock()  # shard.use calls from_alias.
            decorated(db='db_argument', arg='cake')

        mock_from_alias.assert_called_once_with('db_argument')
        self.assertEqual(mock_get_active_connection.call_count, 1)
        self.assertTrue(mock_shardoptions_use.called)

    @mock.patch('djanquiltdb.decorators.get_active_connection')
    @mock.patch('djanquiltdb.options.ShardOptions.from_alias')
    def test_already_on_shard_connection(self, mock_from_alias, mock_get_active_connection):
        """
        Case: Use class_method_use_shard_from_db_arg decorator on a function, call for the same connection we are
              already active on: a shard connection
        Expected: Functions the decorator uses are called, the retrieved shard_options not used, since we're already on
                  the correct connection
        """
        default_shard_options = ShardOptions.from_shard(self.shard)
        mock_from_alias.return_value = default_shard_options
        mock_get_active_connection.return_value = default_shard_options

        with mock.patch.object(mock_from_alias.return_value, 'use') as mock_shardoptions_use:

            def test_function(db, arg):
                self.assertEqual(arg, 'cake')

            self.decorate_with_deprecated_decorator(test_function)(db='db_argument', arg='cake')

        mock_from_alias.assert_called_once_with('db_argument')
        self.assertEqual(mock_get_active_connection.call_count, 1)
        self.assertFalse(mock_shardoptions_use.called)

    @mock.patch('djanquiltdb.decorators.get_active_connection')
    @mock.patch('djanquiltdb.options.ShardOptions.from_alias')
    def test_not_yet_on_shard_connection(self, mock_from_alias, mock_get_active_connection):
        """
        Case: Use class_method_use_shard_from_db_arg decorator on a function, call for the a different connection than
              we're currently active on: a shard connection
        Expected: Functions the decorator uses are called, the retrieved shard_options IS used, since we have to switch
                  connections
        """
        mock_from_alias.return_value = ShardOptions.from_shard(self.shard)
        mock_get_active_connection.return_value = ShardOptions(node_name='default', schema_name='public')

        with mock.patch.object(mock_from_alias.return_value, 'use') as mock_shardoptions_use:

            def test_function(db, arg):
                self.assertEqual(arg, 'cake')

            decorated = self.decorate_with_deprecated_decorator(test_function)
            with self.shard.use():
                mock_from_alias.reset_mock()  # shard.use calls from_alias.
                decorated(db='db_argument', arg='cake')

        mock_from_alias.assert_called_once_with('db_argument')
        self.assertEqual(mock_get_active_connection.call_count, 1)
        self.assertTrue(mock_shardoptions_use.called)


class PluginDecoratorReExportTestCase(SimpleTestCase):
    def test_public_plugin_decorators_resolve_and_private_names_do_not(self):
        """
        Case: A plugin's decorators module exposes a public decorator and an underscore-private helper.
        Expected: The public name resolves through djanquiltdb.decorators; the private helper stays private instead of
                  leaking as public API of this module.
        """
        fake_decorators = types.SimpleNamespace(shiny_decorator=object(), _private_helper=object())
        fake_plugin = types.SimpleNamespace(decorators=fake_decorators, install=lambda: None)

        with mock.patch('djanquiltdb.plugins.load_plugins', return_value=(fake_plugin,)):
            self.assertIs(djanquiltdb_decorators.shiny_decorator, fake_decorators.shiny_decorator)
            with self.assertRaises(AttributeError):
                djanquiltdb_decorators._private_helper

    def test_unknown_names_still_raise(self):
        """
        Case: No loaded plugin's decorators module has the requested name.
        Expected: AttributeError, as for any missing module attribute.
        """
        fake_plugin = types.SimpleNamespace(decorators=types.SimpleNamespace(), install=lambda: None)

        with mock.patch('djanquiltdb.plugins.load_plugins', return_value=(fake_plugin,)):
            with self.assertRaises(AttributeError):
                djanquiltdb_decorators.does_not_exist_anywhere
