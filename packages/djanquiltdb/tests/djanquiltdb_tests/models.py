import inspect
from unittest import mock

from django.db.models import Model
from django.db.models.signals import post_init
from django.test import SimpleTestCase, override_settings
from django.test.utils import isolate_apps
from django.utils import timezone

from djanquiltdb import State
from djanquiltdb.apps import make_shard_aware_from_db
from djanquiltdb.decorators import shard_aware_from_db
from djanquiltdb.models import lookup_value_by_field, lookup_value_from_command_line
from djanquiltdb.options import ShardOptions
from djanquiltdb.postgresql_backend.base import ShardDatabaseWrapper
from djanquiltdb.utils import create_schema_on_node, create_template_schema, get_shard_class, use_shard
from djanquiltdb_tests import ShardingTestCase
from djanquiltdb_tests.app_config import DummyShard
from example.models import Organization, OrganizationShard, ProxyCake, Shard, Type, User


class MakeShardAwareFromDbTestCase(SimpleTestCase):
    def test_from_db_without_a_function_behind_it(self):
        """
        Case: Make a shard-aware from_db for a model whose from_db takes the db as its first argument. Try a plain
              function (like one from the deprecated class_method_use_shard_from_db_arg) and a staticmethod.
        Expected: A classmethod (Django inspects from_db as one). It calls the function with the db and the row, without
                  the class.
        """
        calls = []

        def from_db(db, field_names, values):
            calls.append((db, field_names, values))
            return 'instance'

        for attribute in (from_db, staticmethod(from_db)):
            with self.subTest(attribute=type(attribute).__name__):
                model = type('Sharded', (), {'from_db': attribute})

                wrapped = make_shard_aware_from_db(model.from_db)
                model.from_db = wrapped

                self.assertIsInstance(wrapped, classmethod)
                self.assertEqual(model.from_db('default', ['id'], [1]), 'instance')

        self.assertEqual(calls, [('default', ['id'], [1])] * 2)

    def test_from_db_classmethod(self):
        """
        Case: Make a shard-aware from_db for a model whose from_db is a classmethod (like Django's own).
        Expected: It wraps the function behind the classmethod.
        """
        wrapped = make_shard_aware_from_db(Model.from_db)

        self.assertIs(wrapped.__func__.__decorator__[1].arguments['func'], Model.from_db.__func__)


class GetShardTestCase(SimpleTestCase):
    @override_settings(QUILT_DB={'SHARD_CLASS': 'djanquiltdb_tests.app_config.DummyShard'})
    def test_get_shard(self):
        """
        Case: Get shard class.
        Expected: Class reference of classname given in the settings.
        """
        self.assertEqual(get_shard_class(), DummyShard)


class BaseShardTestCase(ShardingTestCase):
    @mock.patch('djanquiltdb.utils.create_schema_on_node')
    @mock.patch('djanquiltdb.models.models.Model.save')
    def test_save(self, mock_save, mock_create_schema):
        """
        Case: Call the save method from a just created BaseShard model
        Expected: Create_schema and super().mock are called
        """
        shard = Shard(alias='test_shard', schema_name='test_schema', node_name='default')
        shard.save()
        self.assertTrue(mock_save.called)
        self.assertTrue(mock_create_schema.called)
        mock_create_schema.assert_called_with(schema_name='test_schema', node_name='default', migrate=True)

    @mock.patch('djanquiltdb.utils.create_schema_on_node')
    def test_save_with_pk(self, mock_create_schema):
        """
        Case: Create a shard object with a given pk
        Expected: Create_schema and super().mock are called
        """
        shard = Shard.objects.create(alias='test_shard', schema_name='test_schema', node_name='default', pk=123)
        self.assertTrue(mock_create_schema.called)  # mock_create_schema is called when created.
        self.assertEqual(shard.pk, 123)
        mock_create_schema.reset_mock()
        shard.save()
        self.assertFalse(mock_create_schema.called)

    @mock.patch('djanquiltdb.utils.create_schema_on_node')
    def test_save_while_already_created(self, mock_create_schema):
        """
        Case: Call the save method from the BaseShard model which already exists
        Expected: Create_schema and super().mock are NOT called
        """
        shard = Shard.objects.create(alias='test_shard', schema_name='test_schema', node_name='default')
        self.assertTrue(mock_create_schema.called)  # mock_create_schema is called when created.
        mock_create_schema.reset_mock()
        shard.save()
        self.assertFalse(mock_create_schema.called)

    def test_create_schema_exists(self):
        """
        Case: Save a new shard while the schema already exists
        Expected: create_schema_on_node not called
        """
        create_template_schema(node_name='default')
        create_schema_on_node(node_name='default', schema_name='test_schema')

        with mock.patch('djanquiltdb.utils.create_schema_on_node') as mock_create_schema:
            shard = Shard(alias='test_shard', schema_name='test_schema', node_name='default')
            shard.save()
            self.assertFalse(mock_create_schema.called)

    @mock.patch('djanquiltdb.utils.create_schema_on_node')
    def test_save_on_correct_node(self, mock_create_schema):
        """
        Case: Call the save method from the BaseShard model on the node the schema will reside.
        Expected: Create_schema is called
        """
        with use_shard(node_name='default', schema_name='public'):  # Shard objects are always on public
            shard = Shard(alias='test_shard', schema_name='test_schema', node_name='default')
            shard.save()
            self.assertTrue(mock_create_schema.called)
            mock_create_schema.assert_called_with(schema_name='test_schema', node_name='default', migrate=True)

    @mock.patch('djanquiltdb.utils.create_schema_on_node')
    @mock.patch('djanquiltdb.models.models.Model.save')
    def test_save_on_different_node_for_non_mirrored(self, mock_save, mock_create_schema):
        """
        Case: Call the save method from the BaseShard model on any other node than where the schema belongs to.
        Expected: Create_schema is called, and the object is saved.
        """
        with use_shard(node_name='other', schema_name='public'):  # Shard objects are always on public
            shard = Shard(alias='test_shard', schema_name='test_schema', node_name='default')
            shard.save()
            self.assertTrue(mock_create_schema.called)
            self.assertTrue(mock_save.called)

    def test_save_an_existing_shard_inside_a_shard_without_the_public_schema(self):
        """
        Case: Change the state of an existing shard, and save it inside another shard that is entered without the public
              schema.
        Expected: The save updates the shard, and does not create its schema again.
        """
        create_template_schema('default')
        entered_shard = Shard.objects.create(
            alias='entered_shard', schema_name='test_entered_schema', node_name='default', state=State.ACTIVE
        )
        saved_shard = Shard.objects.create(
            alias='saved_shard', schema_name='test_saved_schema', node_name='default', state=State.ACTIVE
        )
        saved_shard.state = State.MAINTENANCE

        with (
            mock.patch('djanquiltdb.utils.create_schema_on_node') as mock_create_schema,
            use_shard(entered_shard, include_public=False),
        ):
            saved_shard.save()

        self.assertFalse(mock_create_schema.called)
        self.assertEqual(Shard.objects.get(pk=saved_shard.pk).state, State.MAINTENANCE)

    @mock.patch('djanquiltdb.utils.create_schema_on_node')
    def test_save_with_using_looks_up_the_shard_where_it_saves(self, mock_create_schema):
        """
        Case: Save, with using='other', a shard that the shard registry of the other node has and the registry of the
              default node, which is active, does not have.
        Expected: The save updates the shard on the other node, and does not create its schema, because it looks up the
                  shard in the registry that it saves to.
        """
        with use_shard(node_name='other', schema_name='public') as env:
            env.connection.cursor().execute(
                'INSERT INTO "{}" (id, alias, schema_name, node_name, state) VALUES (%s, %s, %s, %s, %s)'.format(
                    Shard._meta.db_table
                ),
                [9001, 'on_the_other_node', 'on_the_other_node_schema', 'other', State.ACTIVE],
            )

        shard = Shard.objects.using('other').get(pk=9001)
        shard.state = State.MAINTENANCE
        shard.save(using='other')

        self.assertFalse(mock_create_schema.called)
        self.assertEqual(Shard.objects.using('other').get(pk=9001).state, State.MAINTENANCE)

    def test_clean(self):
        """
        Case: Call the clean method from the Shard model with an existing node_name
        Expected: No problems
        """
        shard = Shard(alias='test_shard', schema_name='test_schema', node_name='default')
        shard.clean()

    def test_clean_failure(self):
        """
        Case: Call the clean method from the Shard model with a non-existing node_name
        Expected: A valueError to be raised
        """
        shard = Shard(alias='test_shard', schema_name='test_schema', node_name='nonexisting')
        with self.assertRaises(ValueError):
            shard.clean()

    @mock.patch('djanquiltdb.utils.create_schema_on_node')
    @mock.patch('djanquiltdb.models.models.Model.save')
    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard', 'NEW_SHARD_NODE': 'other'})
    def test_use_settings_node(self, mock_save, mock_create_schema):
        """
        Case: Call the save method without setting a node_name.
        Expected: Create_schema called with the node_name given in the settings. Also applied to the Shard object.
        """
        with use_shard(node_name='other', schema_name='public'):
            shard = Shard.objects.create(alias='test_shard', schema_name='test_schema')

        mock_create_schema.assert_called_with(schema_name='test_schema', node_name='other', migrate=True)
        self.assertEqual(shard.node_name, 'other')
        self.assertTrue(mock_save.called)

    @mock.patch('djanquiltdb.utils.create_schema_on_node')
    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard'})
    def test_no_node_and_no_settings_node(self, mock_create_schema):
        """
        Case: Call the save method without setting a node_name and without one defined in settings.
        Expected: ValueError to be raised
        """
        with self.assertRaises(ValueError):
            Shard.objects.create(alias='test_shard', schema_name='test_schema')
        self.assertFalse(mock_create_schema.called)

    def test_use(self):
        """
        Case: Call Shard.use()
        Expected: Get use_shard context manager with the correct shard
        """
        shard = Shard(alias='test_shard', schema_name='test_schema', node_name='default', state=State.ACTIVE)
        use_shard_context_manager = shard.use()
        self.assertIsInstance(use_shard_context_manager, use_shard)
        self.assertEqual(use_shard_context_manager.options.shard_id, shard.id)

    @mock.patch('djanquiltdb.models.delete_schema')
    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard'})
    def test_delete_from_db(self, mock_delete_schema):
        """
        Case: Delete a Shard with delete_from_db=True
        Expected: delete_schema called
        """
        create_template_schema()

        shard = Shard.objects.create(alias='test_shard', schema_name='test_schema', node_name='default')
        shard.delete(delete_from_db=True)

        mock_delete_schema.assert_called_with(schema_name='test_schema', node_name='default')

    @mock.patch('djanquiltdb.models.delete_schema')
    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard'})
    def test_delete(self, mock_delete_schema):
        """
        Case: Delete a Shard with delete_from_db=False
        Expected: delete_schema not called
        """
        create_template_schema()

        shard = Shard.objects.create(alias='test_shard', schema_name='test_schema', node_name='default')
        shard.delete()

        self.assertFalse(mock_delete_schema.called)


class MappingQuerySetTestCase(ShardingTestCase):
    def setUp(self):
        super().setUp()

        with mock.patch('djanquiltdb.utils.create_schema_on_node'):
            self.shard = Shard.objects.create(alias='test_shard', schema_name='test_schema', node_name='default')

        self.acme = OrganizationShard.objects.create(organization_id=1, shard=self.shard, slug='acme')
        self.globex = OrganizationShard.objects.create(organization_id=2, shard=self.shard, slug='globex')
        self.test_organization_globex = OrganizationShard.objects.create(
            organization_id=3, shard=self.shard, slug='globex', is_test_tenant=True
        )

    def test_for_lookup_reads_the_lookup_field(self):
        """
        Case: Call for_lookup('acme') on the mapping model, whose lookup field is slug and is_test_tenant, with the
              default False for is_test_tenant.
        Expected: The mapping object whose slug is acme.
        """
        self.assertEqual(OrganizationShard.objects.for_lookup('acme'), self.acme)

    def test_for_lookup_of_a_slug_that_a_production_and_a_test_organization_share(self):
        """
        Case: Call for_lookup() for the slug globex, which a production and a test organization have, in each form that
              a lookup value takes.
        Expected: The production organization when is_test_tenant is not given or False, and the test organization when
                  it is True.
        """
        for lookup_value, expected in (
            ('globex', self.globex),
            (('globex',), self.globex),
            (('globex', True), self.test_organization_globex),
            (['globex', False], self.globex),
            ({'slug': 'globex'}, self.globex),
            ({'slug': 'globex', 'is_test_tenant': True}, self.test_organization_globex),
        ):
            with self.subTest(lookup_value=lookup_value):
                self.assertEqual(OrganizationShard.objects.for_lookup(lookup_value), expected)

    def test_for_lookup_of_a_value_that_no_mapping_object_has(self):
        """
        Case: Call for_lookup('initech'), a slug that no mapping object has, and for_lookup(('acme', True)), whose
              slug only a production organization has.
        Expected: DoesNotExist of the mapping model for both.
        """
        with self.assertRaises(OrganizationShard.DoesNotExist):
            OrganizationShard.objects.for_lookup('initech')

        with self.assertRaises(OrganizationShard.DoesNotExist):
            OrganizationShard.objects.for_lookup(('acme', True))

    def test_for_lookup_reads_the_mapping_field_when_the_model_has_no_lookup_field(self):
        """
        Case: Call for_lookup(2) on the mapping model while its lookup field is its mapping field, as it is when the
              decorator is not given a lookup field.
        Expected: The mapping object whose mapping value is 2.
        """
        with (
            mock.patch.object(OrganizationShard, 'lookup_field', ('organization_id',)),
            mock.patch.object(OrganizationShard, 'lookup_defaults', {}),
        ):
            self.assertEqual(OrganizationShard.objects.for_lookup(2), self.globex)


class LookupValueByFieldTestCase(SimpleTestCase):
    """
    The lookup field of the mapping model of the test project is slug and is_test_tenant, with the default False for
    is_test_tenant.
    """

    def test_each_form_of_a_lookup_value(self):
        """
        Case: Call lookup_value_by_field() with a bare value, a tuple, a list and a dict.
        Expected: The dict of field name to value, with is_test_tenant False when it is not given.
        """
        for lookup_value, expected in (
            ('acme', {'slug': 'acme', 'is_test_tenant': False}),
            (('acme',), {'slug': 'acme', 'is_test_tenant': False}),
            (('acme', True), {'slug': 'acme', 'is_test_tenant': True}),
            (['acme', True], {'slug': 'acme', 'is_test_tenant': True}),
            ({'slug': 'acme'}, {'slug': 'acme', 'is_test_tenant': False}),
            ({'is_test_tenant': True, 'slug': 'acme'}, {'slug': 'acme', 'is_test_tenant': True}),
        ):
            with self.subTest(lookup_value=lookup_value):
                self.assertEqual(lookup_value_by_field(OrganizationShard, lookup_value), expected)

    def test_a_lookup_value_without_a_value_for_a_field_without_a_default(self):
        """
        Case: Call lookup_value_by_field() with {'is_test_tenant': True} and with (), which give no slug.
        Expected: ValueError that names slug.
        """
        for lookup_value in ({'is_test_tenant': True}, ()):
            with self.subTest(lookup_value=lookup_value):
                with self.assertRaisesMessage(ValueError, "has no value for the lookup field 'slug'"):
                    lookup_value_by_field(OrganizationShard, lookup_value)

    def test_a_lookup_value_with_more_parts_than_the_lookup_field_has_fields(self):
        """
        Case: Call lookup_value_by_field() with ('acme', True, 'eu').
        Expected: ValueError that names the fields of the lookup field.
        """
        with self.assertRaisesMessage(
            ValueError,
            "The lookup value ('acme', True, 'eu') has 3 parts, and the lookup field has 2 fields "
            '(slug, is_test_tenant).',
        ):
            lookup_value_by_field(OrganizationShard, ('acme', True, 'eu'))

    def test_a_lookup_value_that_names_a_field_that_is_not_a_lookup_field(self):
        """
        Case: Call lookup_value_by_field() with {'slug': 'acme', 'state': 'A'}.
        Expected: ValueError that names state.
        """
        with self.assertRaisesMessage(ValueError, "names 'state', which is not a lookup field"):
            lookup_value_by_field(OrganizationShard, {'slug': 'acme', 'state': 'A'})


class LookupValueFromCommandLineTestCase(SimpleTestCase):
    """
    The lookup field of the mapping model of the test project is slug and is_test_tenant, with the default False for
    is_test_tenant.
    """

    def test_parts_by_position_and_by_name(self):
        """
        Case: Call lookup_value_from_command_line() with parts by position, by name, and both.
        Expected: The dict of field name to value, each part converted by its field, and is_test_tenant False when it is
                  not given.
        """
        for text, expected in (
            ('acme', {'slug': 'acme', 'is_test_tenant': False}),
            ('acme,True', {'slug': 'acme', 'is_test_tenant': True}),
            ('acme,0', {'slug': 'acme', 'is_test_tenant': False}),
            ('acme,is_test_tenant=1', {'slug': 'acme', 'is_test_tenant': True}),
            ('slug=acme', {'slug': 'acme', 'is_test_tenant': False}),
            ('is_test_tenant=True,slug=acme', {'slug': 'acme', 'is_test_tenant': True}),
        ):
            with self.subTest(text=text):
                self.assertEqual(lookup_value_from_command_line(OrganizationShard, text), expected)

    def test_parts_that_cannot_be_read(self):
        """
        Case: Call lookup_value_from_command_line() with a part by position after a part by name, a field given twice,
              more parts than the lookup field has fields, no slug, and a value that is not a boolean for
              is_test_tenant.
        Expected: ValueError with the reason for each.
        """
        for text, reason in (
            ('slug=acme,True', "The part 'True' comes after a part by name"),
            ('acme,slug=globex', "The lookup field 'slug' is given more than once"),
            (
                'acme,True,eu',
                "The lookup value 'acme,True,eu' has 3 parts, and the lookup field has 2 fields "
                '(slug, is_test_tenant).',
            ),
            ('is_test_tenant=1', "has no value for the lookup field 'slug'"),
            ('acme,yes', "'yes' is not a value of the lookup field 'is_test_tenant'"),
        ):
            with self.subTest(text=text):
                with self.assertRaisesMessage(ValueError, reason):
                    lookup_value_from_command_line(OrganizationShard, text)

    def test_a_single_lookup_field_takes_the_whole_text(self):
        """
        Case: Call lookup_value_from_command_line() with 'acme,is_test_tenant=1' while the lookup field is slug only.
        Expected: The slug is the whole text, because a single lookup field has no parts to split.
        """
        with (
            mock.patch.object(OrganizationShard, 'lookup_field', ('slug',)),
            mock.patch.object(OrganizationShard, 'lookup_defaults', {}),
        ):
            self.assertEqual(
                lookup_value_from_command_line(OrganizationShard, 'acme,is_test_tenant=1'),
                {'slug': 'acme,is_test_tenant=1'},
            )


class MirroredModelTestCase(ShardingTestCase):
    def setUp(self):
        super().setUp()
        create_template_schema()

    def post_init(self):
        """
        Case: Create a mirrored model
        Expected: _shard attribute is not set on the mirrored model
        """
        shard = Shard.objects.create(
            alias='death_star', schema_name='empire_schema', node_name='default', state=State.ACTIVE
        )

        with use_shard(shard):
            type_ = Type.objects.create(name='test')

        self.assertFalse(hasattr(type_, '_shard'))


class ShardedModelMethodUseShardTestCase(ShardingTestCase):
    def setUp(self):
        super().setUp()
        create_template_schema()

    def test_model_method(self):
        """
        Case: Use a model method to query a related object that is living on the same shard as the object, while being
              in a different shard
        Expected: The model method is performed in the shard the model instance is living on
        """
        shard = Shard.objects.create(
            alias='death_star', schema_name='empire_schema', node_name='default', state=State.ACTIVE
        )
        other_shard = Shard.objects.create(
            alias='dantooine', schema_name='alliance_schema', node_name='default', state=State.ACTIVE
        )

        with use_shard(shard):
            org = Organization.objects.create(name='The Empire')
            user = User.objects.create(name='Sheev Palpatine', email='s.palpatine@sith.sw', organization=org)

        # Now switch to another shard where the user and organization are not living
        with use_shard(other_shard):
            # And this one uses the user and organization are living on (it would give a DoesNotExist if it would be
            # performed on other_shard)
            self.assertEqual(user.get_organization_name(), 'The Empire')

    def test_override_class_method_use_shard(self):
        """
        Case: Use a model method while being a shard with override_class_method_use_shard=True
        Expected: The model method is not performed in a use_shard context of the shard the model instance is living on
        """
        shard = Shard.objects.create(
            alias='death_star', schema_name='empire_schema', node_name='default', state=State.ACTIVE
        )
        other_shard = Shard.objects.create(
            alias='dantooine', schema_name='alliance_schema', node_name='default', state=State.ACTIVE
        )

        with use_shard(shard):
            org = Organization.objects.create(name='The Empire')
            user = User.objects.create(name='Sheev Palpatine', email='s.palpatine@sith.sw', organization=org)

        with use_shard(other_shard):
            other_org = Organization.objects.create(name='The Rebel Alliance')

        self.assertEqual(org.id, other_org.id)

        # Now switch to another shard where the user and organization are not living
        with use_shard(other_shard, override_class_method_use_shard=True):
            # Since we provided override_class_method_use_shard=True, this one now queries the organization that is
            # living on other_shard with the same ID as the organization that is living on shard.
            self.assertEqual(user.get_organization_name(), 'The Rebel Alliance')

    def test_method_call_in_own_shard_builds_no_connection(self):
        """
        Case: Call a sharded model instance method that runs no query, in the use_shard context that the instance was
              created in.
        Expected: No shard connection is built, because the method runs in the shard that is active already.
        """
        shard = Shard.objects.create(
            alias='death_star', schema_name='empire_schema', node_name='default', state=State.ACTIVE
        )

        with use_shard(shard):
            org = Organization.objects.create(name='The Empire')

            with mock.patch('djanquiltdb.apps.ShardDatabaseWrapper', wraps=ShardDatabaseWrapper) as mock_wrapper:
                str(org)

        self.assertEqual(mock_wrapper.call_count, 0)

    def test_already_in_shard(self):
        """
        Case: Call a sharded model instance method in the same use_shard context as the user was retrieved with
        Expected: use_shard for the model method not called, since we are already in that shard
        """
        shard = Shard.objects.create(
            alias='death_star', schema_name='empire_schema', node_name='default', state=State.ACTIVE
        )

        with use_shard(shard):
            org = Organization.objects.create(name='The Empire')
            user = User.objects.create(name='Sheev Palpatine', email='s.palpatine@sith.sw', organization=org)

            with mock.patch('djanquiltdb.options.use_shard') as mock_use_shard:
                user.get_organization_name()
                self.assertFalse(mock_use_shard.called)

    def test_related_model(self):
        """
        Case: Get a related model instance outside a use_shard context
        Expected: Related model retrieved from the same shard the current model is living on
        """
        shard = Shard.objects.create(
            alias='death_star', schema_name='empire_schema', node_name='default', state=State.ACTIVE
        )

        with shard.use():
            organization = Organization.objects.create(name='The Empire')
            User.objects.create(name='Sheev Palpatine', email='s.palpatine@sith.sw', organization=organization)

        # Retrieve the object, so we're sure that `organization` wasn't cached on the model instance already
        user = User.objects.using(shard).get()

        self.assertEqual(user.organization, organization)


class ShardedModelFromDbUseShardTestCase(ShardingTestCase):
    def setUp(self):
        super().setUp()
        create_template_schema()

        self.addCleanup(self.disconnect_signals)

        self.shard = Shard.objects.create(
            alias='death_star', schema_name='empire_schema', node_name='default', state=State.ACTIVE
        )

        def post_init_signal(instance, *args, **kwargs):
            from django.db import connection

            self.assertIsInstance(connection.db_alias, ShardOptions)
            self.assertEqual(connection.db_alias.node_name, self.shard.node_name)
            self.assertEqual(connection.db_alias.schema_name, self.shard.schema_name)
            self.assertEqual(connection.db_alias.shard_id, self.shard.id)

        self.post_init_signal = post_init_signal

        with self.shard.use():
            Organization.objects.create(name='zero')
            ProxyCake.objects.create(name='zero')

    def disconnect_signals(self):
        post_init.disconnect(self.post_init_signal, sender='example.Organization')

    def test_from_db_is_a_classmethod(self):
        """
        Case: Look up the shard-aware from_db on a concrete and a proxy sharded model.
        Expected: A classmethod bound to the model, like Django's own. (Django 6.1.1 reads __func__ from it on every
                  query, and a plain function has no __func__.)
        """
        for model in (Organization, ProxyCake):
            with self.subTest(model=model.__name__):
                self.assertIsInstance(inspect.getattr_static(model, 'from_db'), classmethod)
                self.assertIs(model.from_db.__self__, model)

    @isolate_apps('example')
    def test_inherited_from_db_creates_the_subclass(self):
        """
        Case: Load a row through a subclass of a sharded model. The subclass is defined after the sharded models are set
              up, so it has no from_db of its own and inherits the one of its parent.
        Expected: An instance of the subclass (Django's own from_db also creates an instance of the class it is called
                  on). The instance is built in the shard the row comes from.
        """

        class LateOrganization(Organization):
            class Meta:
                proxy = True
                app_label = 'example'

        organization = LateOrganization.from_db(self.shard, ['id', 'name', 'created_at'], [1, 'Hope', timezone.now()])

        self.assertIs(type(organization), LateOrganization)
        self.assertEqual(organization.name, 'Hope')

    def test_from_db_keeps_its_decorator_reference(self):
        """
        Case: Look up the function behind the from_db of a sharded model.
        Expected: It names its decorator and the function it wraps, like the other methods added to sharded models. This
                  makes the wrapping recognisable.
        """
        decorator, bound_arguments = inspect.getattr_static(Organization, 'from_db').__func__.__decorator__

        self.assertIs(decorator, shard_aware_from_db)
        self.assertIs(bound_arguments.arguments['func'], Model.from_db.__func__)

    def test_only(self):
        """
        Case: Instantiate a model with .only, with and without a post_init signal
        Expected: Only the requested fields have a value
        """
        now = timezone.now()
        with self.subTest('No signals'):
            with self.shard.use():
                id = Organization.objects.create(name='Hope', created_at=now).id
                organization = Organization.objects.only('id', 'created_at').get(id=id)

            self.assertEqual(organization.__dict__.get('created_at'), now)
            self.assertIsNone(organization.__dict__.get('name'))

        with self.subTest('With post_init signal'):
            post_init.connect(self.post_init_signal, sender='example.Organization', weak=False)

            with self.shard.use():
                id = Organization.objects.create(name='Hope', created_at=now).id
                organization = Organization.objects.only('id', 'created_at').get(id=id)

            self.assertEqual(organization.__dict__.get('created_at'), now)
            self.assertIsNone(organization.__dict__.get('name'))

    def test_with_db(self):
        """
        Case: Instantiate a model in various ways, with a post_init signal present
        Expected: The active connection for the signals should always point to the correct shard,
                  if retrieved from the db
        """
        post_init.connect(self.post_init_signal, sender='example.Organization', weak=False)

        with self.subTest('Create directly within context'):
            with self.shard.use():
                Organization.objects.create(name='one')

        with self.subTest('Create indirectly within context'):
            with self.shard.use():
                o = Organization(name='two')
                o.save()

        with self.subTest('Request within context'):
            with self.shard.use():
                Organization.objects.get(name='zero')

        with self.subTest('Refresh within context'):
            with self.shard.use():
                object = Organization.objects.get(name='zero')
                object.refresh_from_db()

        with self.subTest('Create directly on no shard at all'):
            # Creating an instance of a sharded model without selecting a shard is not a thing.
            with self.assertRaises(AssertionError):
                Organization.objects.create(name='three')

        with self.subTest('Create directly outside context'):
            # In this scenario, the post_init signal is not run in a sharded context, and the router receives no hints,
            # since the object._state is not set on time. No from_db is called either in this flow.
            with self.assertRaises(AssertionError):
                Organization.objects.using(self.shard).create(name='three')

        with self.subTest('Create indirectly outside context'):
            # In this scenario, the post_init signal is not run in a sharded context, and the router receives no hints,
            # since the object._state is not set on time. No from_db is called either in this flow.
            with self.assertRaises(AssertionError):
                o = Organization(name='four')
                o.save(using=self.shard)

        with self.subTest('Request outside context'):
            Organization.objects.using(self.shard).get(name='zero')

        with self.subTest('Refresh outside context'):
            with self.shard.use():
                object = Organization.objects.get(name='zero')

            object.refresh_from_db()

    def test_with_db_proxy_model(self):
        """
        Case: Instantiate a Proxy Model in various ways, with a post_init signal present
        Expected: The active connection for the signals should always point to the correct shard,
                  if retrieved from the db
        """
        post_init.connect(self.post_init_signal, sender='example.Organization', weak=False)

        with self.subTest('Create directly within context'):
            with self.shard.use():
                object = ProxyCake.objects.create(name='one')
                self.assertIsInstance(object, ProxyCake)

        with self.subTest('Create indirectly within context'):
            with self.shard.use():
                object = ProxyCake(name='two')
                object.save()

        with self.subTest('Request within context'):
            with self.shard.use():
                object = ProxyCake.objects.get(name='zero')
                self.assertIsInstance(object, ProxyCake)

        with self.subTest('Refresh within context'):
            with self.shard.use():
                object = ProxyCake.objects.get(name='zero')
                object.refresh_from_db()
                self.assertIsInstance(object, ProxyCake)

        with self.subTest('Request outside context'):
            object = ProxyCake.objects.using(self.shard).get(name='zero')
            self.assertIsInstance(object, ProxyCake)

        with self.subTest('Refresh outside context'):
            with self.shard.use():
                object = ProxyCake.objects.get(name='zero')

            object.refresh_from_db()
            self.assertIsInstance(object, ProxyCake)
