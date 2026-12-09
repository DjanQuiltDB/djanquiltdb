import copy
import datetime
import time
from threading import Thread
from unittest import mock
from unittest.mock import PropertyMock

from django.apps import apps
from django.conf import settings
from django.core.management import CommandError, call_command
from django.db import DatabaseError, connections, models
from django.test import SimpleTestCase, override_settings
from django.test.utils import CaptureQueriesContext, isolate_apps

from djanquiltdb import STATES
from djanquiltdb.decorators import override_sharding_setting
from djanquiltdb.management.commands.move_shard_to_node import Command as MoveCommand
from djanquiltdb.options import ShardOptions
from djanquiltdb.postgresql_backend.base import PUBLIC_SCHEMA_NAME, DatabaseWrapper
from djanquiltdb.postgresql_backend.utils import LockCursorWrapperMixin
from djanquiltdb.utils import (
    State,
    create_schema_on_node,
    create_template_schema,
    get_shard_for,
    get_template_name,
    mapping_lock_key,
    use_shard,
    use_shard_for,
)
from djanquiltdb_tests import (
    OverrideMirroredRoutingMixin,
    ShardingTestCase,
    ShardingTransactionTestCase,
    skip_without_virtual_generated_column_support,
)
from djanquiltdb_tests.plugin_hooks import plugin_installed, recording_plugin
from example.models import (
    Cake,
    CakeType,
    CoatingType,
    DetailedReport,
    Doughnut,
    Flavour,
    Glaze,
    MirroredUser,
    Organization,
    OrganizationShard,
    Pudding,
    Shard,
    Sprinkle,
    Statement,
    Suborganization,
    SuperType,
    Type,
    User,
)


class MoveShardToNodeTransactionTestCase(OverrideMirroredRoutingMixin, ShardingTransactionTestCase):
    maxDiff = None

    def setUp(self):
        super().setUp()

        create_template_schema('default')
        create_template_schema('other')

        self.target_shard_options = ShardOptions(schema_name='test_source', node_name='other')

        with use_shard(node_name='default', schema_name='public', override_class_method_use_shard=True):
            self.source_shard = Shard.objects.create(
                alias='Curious Village', node_name='default', schema_name='test_source', state=State.ACTIVE
            )

        with use_shard(node_name='other', schema_name='public', override_class_method_use_shard=True):
            Shard.objects.create(
                alias='Curious Village',
                node_name='default',
                schema_name='test_source',
                state=State.ACTIVE,
                id=self.source_shard.id,
            )

        with use_shard(self.source_shard):
            self.super = SuperType.objects.create(name='Character')

            self.type_1 = Type.objects.create(name='Professor', super=self.super)
            self.type_2 = Type.objects.create(name='Child', super=self.super)
            self.type_3 = Type.objects.create(name='Attorney', super=self.super)

            self.cake_type_1 = CakeType.objects.create(name='Truth')
            self.cake_type_2 = CakeType.objects.create(name='Lies')

            with use_shard(node_name='other', schema_name='public'):
                self.super_other = SuperType.objects.create(name='Character', id=self.super.id + 1)

                Type.objects.create(id=self.type_1.id, name=self.type_1.name, super=self.super_other)
                Type.objects.create(id=self.type_2.id, name=self.type_2.name, super=self.super_other)
                Type.objects.create(id=self.type_3.id, name=self.type_3.name, super=self.super_other)

                self.cake_type_other = CakeType.objects.create(name='Lies', id=self.cake_type_1.id + 10)

            self.organization_1 = Organization.objects.create(name='Layton inc.')
            self.organization_2 = Organization.objects.create(name='Curious Village')
            self.suborganization = Suborganization.objects.create(parent=self.organization_1, child=self.organization_2)

            self.user_1 = User.objects.create(
                name='Layton', email='professor@layton.l5', organization=self.organization_1, type=self.type_1
            )
            self.user_2 = User.objects.create(
                name='Luke', email='luke@layton.l5', organization=self.organization_1, type=self.type_2
            )
            self.user_3 = User.objects.create(
                name='Flora', email='f@reinhold.cap', organization=self.organization_2, type=self.type_2
            )

            self.statement_1 = Statement.objects.create(content="'Luke'!", user=self.user_1, offset=1)
            self.statement_2 = Statement.objects.create(
                content='Try to; solve this "puzzle."', user=self.user_1, offset=2
            )
            self.statement_3 = Statement.objects.create(content='Do you see the sun?', user=self.user_3, offset=3)

            self.organization_shard1 = OrganizationShard.objects.create(
                shard=self.source_shard, organization_id=self.organization_1.id, state=State.ACTIVE
            )
            self.organization_shard2 = OrganizationShard.objects.create(
                shard=self.source_shard, organization_id=self.organization_2.id, state=State.ACTIVE
            )

            self.organization_3 = Organization.objects.create(
                name='Ace',
            )
            self.user_4 = User.objects.create(
                name='Phoenix Wright', email='p@wright.cap', organization=self.organization_3, type=self.type_3
            )
            self.statement_4 = Statement.objects.create(content='Objection!', user=self.user_4, offset=4)
            self.statement_5 = Statement.objects.create(content='discrepancy', user=self.user_4, offset=5)

            self.organization_shard3 = OrganizationShard.objects.create(
                shard=self.source_shard, organization_id=self.organization_3.id, state=State.ACTIVE
            )

            # Some many-to-many models
            self.coating_1 = CoatingType.objects.create(hash='a' * 32, type=self.cake_type_1)
            self.coating_2 = CoatingType.objects.create(hash='b' * 32, type=self.cake_type_1)
            self.coating_3 = CoatingType.objects.create(hash='c' * 32, type=self.cake_type_2)

            self.cake_1 = Cake.objects.create(name='Butter cake', type=self.cake_type_1, coating_type=self.coating_1)
            self.cake_2 = Cake.objects.create(name='Chocolate cake', type=self.cake_type_1, coating_type=self.coating_2)
            self.cake_3 = Cake.objects.create(name='Sponge cake', type=self.cake_type_2, coating_type=self.coating_3)
            self.cake_4 = Cake.objects.create(name='Coffee cake', type=self.cake_type_2, coating_type=self.coating_3)

            self.user_1.cake.add(self.cake_1)
            self.user_1.cake.add(self.cake_2)

            self.user_2.cake.add(self.cake_3)

            self.user_3.cake.add(self.cake_4)

            self.user_cake_model = User.cake.through  # Auto-created model
            self.user_cake_1 = self.user_cake_model.objects.get(cake=self.cake_1, user=self.user_1)
            self.user_cake_2 = self.user_cake_model.objects.get(cake=self.cake_2, user=self.user_1)
            self.user_cake_3 = self.user_cake_model.objects.get(cake=self.cake_3, user=self.user_2)

            self.user_cake_4 = self.user_cake_model.objects.get(cake=self.cake_4, user=self.user_3)

        self.data = {
            Organization: {
                self.organization_1,
                self.organization_2,
                self.organization_3,
            },
            Suborganization: {self.suborganization},
            User: {self.user_1, self.user_2, self.user_3, self.user_4},
            Statement: {self.statement_1, self.statement_2, self.statement_3, self.statement_4, self.statement_5},
            self.user_cake_model: {self.user_cake_1, self.user_cake_2, self.user_cake_3, self.user_cake_4},
        }

        self.command = MoveCommand()
        self.command.quiet = True
        self.command.source_shard = (self.source_shard.alias,)

        self.options = {
            'source_shard_alias': self.source_shard.alias,
            'target_node_alias': 'other',
            'batch_size': 1,
            'no_input': True,
            'quiet': True,
        }

    def format_options_to_args(self, options=None):
        """
        Helper method that change the options to command line args, needed if we want to call the command with
        call_command
        """
        if not options:
            options = self.options

        arg_options = []

        for option, value in options.items():
            arg_options.append('--{}'.format(option.replace('_', '-')))

            if isinstance(value, bool):
                # Skip boolean values, because only the existence of the argument is enough to set it to True
                continue

            arg_options.append(str(value))

        return arg_options

    def test(self):
        """
        Case: Move an entire shard to another node using the move_shard_to_node command.
        Expected: That shard to now live on a different node.
        Note: System test
        """
        call_command('move_shard_to_node', *self.format_options_to_args())

        with use_shard(
            node_name='other',
            schema_name=self.source_shard.schema_name,
            active_only_schemas=False,
            include_public_schema=True,
        ):
            # Check if all the data that we moved is on the new shard
            for model, instances in self.data.items():
                self.assertCountEqual(model.objects.all(), instances)

            # Check if the content is still intact, due to escaping and what not.
            self.assertEqual(Statement.objects.get(id=self.statement_1.id).content, "'Luke'!")
            self.assertEqual(Statement.objects.get(id=self.statement_2.id).content, 'Try to; solve this "puzzle."')

        shard = get_shard_for(self.organization_1.id)
        self.assertEqual(shard.schema_name, self.source_shard.schema_name)
        self.assertEqual(shard.node_name, 'other')

        # Refresh the organization to make sure that it really exists on this shard (refresh would error if the
        # object does not exist anymore in the shard)
        with use_shard_for(self.organization_1.id):
            # Check if all the data that we moved is on the new shard
            for model, instances in self.data.items():
                self.assertCountEqual(model.objects.all(), instances)

            # Check if the content is still intact, due to escaping and what not.
            self.assertEqual(Statement.objects.get(id=self.statement_1.id).content, "'Luke'!")
            self.assertEqual(Statement.objects.get(id=self.statement_2.id).content, 'Try to; solve this "puzzle."')

    def test_the_hooks_of_a_plugin_run_around_the_copy(self):
        """
        Case: The shard moves while a plugin has every hook of move_shard_to_node.
        Expected: Inside the transaction of the move, once the target schema exists, move_context is entered first,
                  pre_copy runs before the rows are copied, post_copy after the rows are copied and retargeted, and
                  move_context is exited last.
        """
        calls = []

        def record(hook, command):
            with ShardOptions(node_name='other', schema_name='test_source').use():
                calls.append((hook, connections['other'].in_atomic_block, Organization.objects.count()))

        plugin = recording_plugin('move_shard_to_node', 'move_context', ['pre_copy', 'post_copy'], record)

        with plugin_installed(plugin):
            call_command('move_shard_to_node', *self.format_options_to_args())

        self.assertEqual(
            calls,
            [
                ('enter move_context', True, 0),
                ('pre_copy', True, 0),
                ('post_copy', True, 3),
                ('exit move_context', True, 3),
            ],
        )

    def test_moving_a_shard_refreshes_materialized_views(self):
        """
        Case: Move a shard carrying our set of views (alphabetically sorted out of dependency order).
        Expected: The target's materialized views serve the moved rows. The unpopulated view stays unpopulated.
        """
        table = Organization._meta.db_table
        statements = [
            'CREATE MATERIALIZED VIEW z_org_names AS SELECT id, name FROM "{}"'.format(table),
            'CREATE MATERIALIZED VIEW a_names_upper AS SELECT id, upper(name) AS name FROM z_org_names',
            'CREATE MATERIALIZED VIEW n_unpopulated AS SELECT id, name FROM "{}" WITH NO DATA'.format(table),
        ]
        with use_shard(
            node_name='default', schema_name=self.source_shard.schema_name, active_only_schemas=False, lock=False
        ) as env:
            cursor = env.connection.cursor()
            for statement in statements:
                cursor.execute(statement)
        with use_shard(
            node_name='other', schema_name=get_template_name(), active_only_schemas=False, lock=False
        ) as env:
            cursor = env.connection.cursor()
            for statement in statements:
                cursor.execute(statement)

        call_command('move_shard_to_node', *self.format_options_to_args())

        with use_shard(
            node_name='other',
            schema_name=self.source_shard.schema_name,
            active_only_schemas=False,
            include_public_schema=True,
        ) as env:
            cursor = env.connection.cursor()
            cursor.execute('SELECT name FROM z_org_names ORDER BY name')
            self.assertEqual([row[0] for row in cursor.fetchall()], ['Ace', 'Curious Village', 'Layton inc.'])
            cursor.execute('SELECT name FROM a_names_upper ORDER BY name')
            self.assertEqual([row[0] for row in cursor.fetchall()], ['ACE', 'CURIOUS VILLAGE', 'LAYTON INC.'])
            cursor.execute(
                'SELECT relispopulated FROM pg_catalog.pg_class '
                "WHERE relname = 'n_unpopulated' AND relnamespace = %s::regnamespace",
                [self.source_shard.schema_name],
            )
            self.assertEqual(cursor.fetchone(), (False,))

    def _add_generated_column(self, column_name, persistence):
        statement = 'ALTER TABLE "{t}" ADD COLUMN {c} TEXT GENERATED ALWAYS AS (upper(name)) {p}'.format(
            t=Organization._meta.db_table, c=column_name, p=persistence
        )

        with use_shard(
            node_name='default', schema_name=self.source_shard.schema_name, active_only_schemas=False, lock=False
        ) as env:
            env.connection.cursor().execute(statement)

        with use_shard(
            node_name='other', schema_name=get_template_name(), active_only_schemas=False, lock=False
        ) as env:
            env.connection.cursor().execute(statement)

    def _assert_generated_column_survived_the_move(self, column_name):
        with use_shard(
            node_name='other',
            schema_name=self.source_shard.schema_name,
            active_only_schemas=False,
            include_public_schema=True,
        ) as env:
            cursor = env.connection.cursor()
            cursor.execute(
                'SELECT {c} FROM "{t}" WHERE id = %s'.format(c=column_name, t=Organization._meta.db_table),
                [self.organization_1.pk],
            )
            self.assertEqual(cursor.fetchone(), ('LAYTON INC.',))

    def test_moving_a_shard_with_a_stored_generated_column(self):
        """
        Case: Move a table with a stored generated column.
        Expected: The move succeeds. The column behaves correctly.
        """
        self._add_generated_column('name_uppercased', 'STORED')

        call_command('move_shard_to_node', *self.format_options_to_args())

        self._assert_generated_column_survived_the_move('name_uppercased')

    @skip_without_virtual_generated_column_support
    def test_moving_a_shard_with_a_virtual_generated_column(self):
        """
        Case: Move a table with a virtual generated column.
        Expected: The move succeeds. The column behaves correctly.
        """
        self._add_generated_column('name_uppercased', 'VIRTUAL')

        call_command('move_shard_to_node', *self.format_options_to_args())

        self._assert_generated_column_survived_the_move('name_uppercased')

    def test_sequences_after_moving(self):
        """
        Case: Move a shard to another node and create some more objects on it afterward.
        Expected: New ids are sequences properly.
        """
        call_command('move_shard_to_node', *self.format_options_to_args())

        shard = get_shard_for(self.organization_1.id)

        with use_shard(shard):
            self.assertEqual(User.objects.count(), 4)
            max_id = User.objects.order_by('-id').first().id
            user = User.objects.create(name='test_user', organization=self.organization_1)
            self.assertEqual(user.id, max_id + 1)

    def test_a_successful_move_names_the_leftover_source_schema(self):
        """
        Case: Move a shard to another node successfully, without --quiet.
        Expected: The closing output names the source schema left behind on the old node and points at purge_schema for
                  removing it once the move is verified.
        """
        options = {key: value for key, value in self.options.items() if key != 'quiet'}

        with mock.patch('builtins.print') as mock_print:
            call_command('move_shard_to_node', *self.format_options_to_args(options))

        printed = '\n'.join(str(call.args[0]) for call in mock_print.call_args_list if call.args)
        self.assertIn('default|test_source', printed)
        self.assertIn('purge_schema', printed)

    def test_a_failure_while_entering_maintenance_restores_the_flipped_mapping_objects(self):
        """
        Case: Flipping the mapping objects into maintenance fails midway; the second save raises.
        Expected: The error surfaces and the already-flipped mapping objects are restored to their old state.
        """
        real_save = OrganizationShard.save
        calls = {'count': 0}

        def flaky_save(instance, *args, **kwargs):
            calls['count'] += 1
            if calls['count'] == 2:
                raise DatabaseError('node hiccup')
            return real_save(instance, *args, **kwargs)

        with mock.patch.object(OrganizationShard, 'save', flaky_save):
            with self.assertRaises(DatabaseError):
                call_command('move_shard_to_node', *self.format_options_to_args())

        for organization_shard in (self.organization_shard1, self.organization_shard2, self.organization_shard3):
            organization_shard.refresh_from_db()
            self.assertEqual(organization_shard.state, State.ACTIVE)

        self.source_shard.refresh_from_db()
        self.assertEqual(self.source_shard.state, State.ACTIVE)

    def test_a_use_shard_that_holds_the_lock_of_the_shard_can_take_the_lock_of_its_mapping_during_a_move(self):
        """
        Case: A second database session holds the shared lock of the source shard, as a request that enters use_shard
              with the shard and a mapping value does while it waits for the lock of the mapping value. Run
              pre_execution and post_execution in a thread, and let the second session take the shared lock of the
              mapping value while pre_execution waits for its lock.
        Expected: The second session gets the lock of the mapping value, because pre_execution takes the lock of the
                  shard before the locks of the mappings. The request can finish and release the lock of the shard, so
                  the request and the command do not wait for each other.
        """
        shard_key = LockCursorWrapperMixin.get_int_from_key('shard_{}'.format(self.source_shard.id))
        mapping_key = LockCursorWrapperMixin.get_int_from_key('mapping_{}'.format(self.organization_1.id))

        request_session = DatabaseWrapper(connections['default'].settings_dict, 'default')
        self.addCleanup(request_session.close)

        def run_the_command():
            try:
                self.command.source_shard = self.source_shard
                self.command.old_source_states = {}
                self.command.pre_execution()
                self.command.post_execution(succeeded=False)
            finally:
                connections.close_all()

        with request_session.cursor() as cursor:
            cursor.execute('SELECT pg_advisory_lock_shared(%s)', [shard_key])

            command_thread = Thread(target=run_the_command)
            command_thread.start()

            # Wait until the command waits for a lock that the request session holds.
            for _ in range(100):
                cursor.execute(
                    'SELECT count(*) FROM pg_locks WHERE locktype = %s AND NOT granted AND database = '
                    '(SELECT oid FROM pg_database WHERE datname = current_database())',
                    ['advisory'],
                )
                if cursor.fetchone()[0]:
                    break
                time.sleep(0.05)

            cursor.execute('SELECT pg_try_advisory_lock_shared(%s)', [mapping_key])
            took_the_lock_of_the_mapping = cursor.fetchone()[0]

            if took_the_lock_of_the_mapping:
                cursor.execute('SELECT pg_advisory_unlock_shared(%s)', [mapping_key])
            cursor.execute('SELECT pg_advisory_unlock_shared(%s)', [shard_key])

        command_thread.join(10)

        self.assertTrue(took_the_lock_of_the_mapping)
        self.assertFalse(command_thread.is_alive())

    def test_a_use_shard_for_that_waits_for_a_move_enters_the_shard_on_its_target_node(self):
        """
        Case: Run pre_execution, let a thread enter use_shard_for with the mapping value of a mapping object of the
              source shard, which waits for the lock of the mapping value, and run post_execution for a successful move
              to the node 'other'.
        Expected: The thread enters the shard on the node 'other', because post_execution saves the moved shard before
                  it releases the lock of the mapping value.
        """
        entered_shards = self.enter_use_shard_for_while_move_ends(succeeded=True)

        self.assertEqual(entered_shards, [('other', 'test_source')])

    def test_a_use_shard_for_that_waits_for_a_failed_move_enters_the_shard_on_its_source_node(self):
        """
        Case: Run pre_execution, let a thread enter use_shard_for with the mapping value of a mapping object of the
              source shard, which waits for the lock of the mapping value, and run post_execution for a move to the
              node 'other' that failed.
        Expected: The thread enters the shard on the node 'default', because post_execution releases the lock of the
                  shard before the lock of the mapping value when the move failed, so use_shard_for gets the lock of the
                  shard without waiting.
        """
        entered_shards = self.enter_use_shard_for_while_move_ends(succeeded=False)

        self.assertEqual(entered_shards, [('default', 'test_source')])

    def enter_use_shard_for_while_move_ends(self, *, succeeded):
        """
        Runs pre_execution for a move of the source shard to the node 'other', lets a thread enter use_shard_for with
        the mapping value of a mapping object of the source shard, which waits for the lock of the mapping value, and
        runs post_execution with ``succeeded``. Returns a list with the node and the schema of the shard that the
        thread entered, or with the exception that entering raised.
        """
        entered_shards = []

        def enter_shard_of_mapping_value():
            try:
                with use_shard_for(self.organization_1.id) as context:
                    entered_shards.append((context.options.node_name, context.options.schema_name))
            except Exception as exception:
                entered_shards.append(exception)
            finally:
                connections.close_all()

        self.command.source_shard = self.source_shard
        self.command.target_node = 'other'
        self.command.old_source_states = {}
        self.command.pre_execution()

        request_thread = Thread(target=enter_shard_of_mapping_value)
        request_thread.start()

        # Wait until the request waits for a lock that the command holds.
        with connections['default'].cursor() as cursor:
            for _ in range(100):
                cursor.execute(
                    'SELECT count(*) FROM pg_locks WHERE locktype = %s AND NOT granted AND database = '
                    '(SELECT oid FROM pg_database WHERE datname = current_database())',
                    ['advisory'],
                )
                if cursor.fetchone()[0]:
                    break
                time.sleep(0.05)

        self.command.post_execution(succeeded=succeeded)
        request_thread.join(10)

        self.assertFalse(request_thread.is_alive())
        return entered_shards

    def test_sequences_of_auto_created_through_models_after_moving(self):
        """
        Case: Move a shard holding many-to-many rows to another node and add another relation afterward.
        Expected: The auto-created through table's sequence continues past the copied rows instead of
                  reissuing a taken id.
        """
        call_command('move_shard_to_node', *self.format_options_to_args())

        shard = get_shard_for(self.organization_1.id)
        with use_shard(shard):
            max_id = self.user_cake_model.objects.order_by('-id').first().id
            # Refetch on the moved shard: the setUp instances still carry the source connection in _state.db.
            user_2 = User.objects.get(pk=self.user_2.pk)
            cake_4 = Cake.objects.get(pk=self.cake_4.pk)
            user_2.cake.add(cake_4)
            new_row = self.user_cake_model.objects.get(cake=cake_4, user=user_2)
            self.assertEqual(new_row.id, max_id + 1)

    def test_a_sequence_no_model_uses_keeps_its_position_after_moving(self):
        """
        Case: Both templates have a sequence that no model's primary key uses, and the shard advanced its copy.
        Expected: After the move, the shard's copy continues from its position on the old node.
        """
        for node_name in ('default', 'other'):
            with use_shard(node_name=node_name, schema_name='public') as env:
                env.connection.cursor().execute('CREATE SEQUENCE template.ticket_number')
        with use_shard(node_name='default', schema_name='public') as env:
            cursor = env.connection.cursor()
            cursor.execute('CREATE SEQUENCE test_source.ticket_number')
            cursor.execute("SELECT setval('test_source.ticket_number', 5000)")

        call_command('move_shard_to_node', *self.format_options_to_args())

        with use_shard(node_name='other', schema_name='public') as env:
            cursor = env.connection.cursor()
            cursor.execute("SELECT nextval('test_source.ticket_number')")
            self.assertEqual(cursor.fetchone()[0], 5001)

    def test_a_sequence_that_is_ahead_on_the_target_keeps_its_position_after_moving(self):
        """
        Case: The target node's template advanced a sequence that no model uses past the shard's copy of it.
        Expected: After the move, the shard's copy continues from the target template's position, not from the
                  shard's lower position.
        """
        for node_name in ('default', 'other'):
            with use_shard(node_name=node_name, schema_name='public') as env:
                env.connection.cursor().execute('CREATE SEQUENCE template.ticket_number')
        with use_shard(node_name='other', schema_name='public') as env:
            env.connection.cursor().execute("SELECT setval('template.ticket_number', 9000)")
        with use_shard(node_name='default', schema_name='public') as env:
            cursor = env.connection.cursor()
            cursor.execute('CREATE SEQUENCE test_source.ticket_number')
            cursor.execute("SELECT setval('test_source.ticket_number', 5000)")

        call_command('move_shard_to_node', *self.format_options_to_args())

        with use_shard(node_name='other', schema_name='public') as env:
            cursor = env.connection.cursor()
            cursor.execute("SELECT nextval('test_source.ticket_number')")
            self.assertEqual(cursor.fetchone()[0], 9001)

    def test_a_descending_sequence_keeps_the_position_furthest_ahead_after_moving(self):
        """
        Case: Both templates and the shard have a descending sequence that no model uses, and the shard counted it
              further down than the target node's template.
        Expected: After the move, the shard's copy continues downward from the shard's position.
        """
        for node_name in ('default', 'other'):
            with use_shard(node_name=node_name, schema_name='public') as env:
                env.connection.cursor().execute('CREATE SEQUENCE template.countdown INCREMENT BY -1')
        with use_shard(node_name='other', schema_name='public') as env:
            env.connection.cursor().execute("SELECT setval('template.countdown', -100)")
        with use_shard(node_name='default', schema_name='public') as env:
            cursor = env.connection.cursor()
            cursor.execute('CREATE SEQUENCE test_source.countdown INCREMENT BY -1')
            cursor.execute("SELECT setval('test_source.countdown', -5000)")

        call_command('move_shard_to_node', *self.format_options_to_args())

        with use_shard(node_name='other', schema_name='public') as env:
            cursor = env.connection.cursor()
            cursor.execute("SELECT nextval('test_source.countdown')")
            self.assertEqual(cursor.fetchone()[0], -5001)

    def test_the_migration_table_takes_new_rows_after_moving(self):
        """
        Case: The target node's template recorded more migrations than the shard did, so its migration table's sequence
              is ahead of the shard's.
        Expected: After the move, the shard's migration table, which has the target template's rows, takes a new row.
        """
        with use_shard(node_name='other', schema_name='public') as env:
            cursor = env.connection.cursor()
            cursor.execute('SELECT max(id) FROM template.django_migrations')
            next_id = cursor.fetchone()[0] + 100
            cursor.execute(
                "INSERT INTO template.django_migrations (id, app, name, applied) VALUES (%s, 'example', 'later', now())",
                [next_id],
            )
            cursor.execute("SELECT setval(pg_get_serial_sequence('template.django_migrations', 'id'), %s)", [next_id])

        call_command('move_shard_to_node', *self.format_options_to_args())

        with use_shard(node_name='other', schema_name='public') as env:
            cursor = env.connection.cursor()
            cursor.execute(
                "INSERT INTO test_source.django_migrations (app, name, applied) VALUES ('example', 'latest', now())"
                ' RETURNING id'
            )
            self.assertEqual(cursor.fetchone()[0], next_id + 1)

    def test_an_unowned_sequence_does_not_move_an_identity_sequence_with_its_name(self):
        """
        Case: The shard has a sequence that no column owns, with the name that the target node's template gives to the
              identity sequence of a table. The shard's copy of that table has an identity sequence with another name.
        Expected: After the move, the identity sequence continues from the position of the shard's identity sequence,
                  not from the position of the sequence with the same name.
        """
        for node_name in ('default', 'other'):
            with use_shard(node_name=node_name, schema_name='public') as env:
                env.connection.cursor().execute(
                    'CREATE TABLE template.badge (id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY)'
                )
        with use_shard(node_name='default', schema_name='public') as env:
            cursor = env.connection.cursor()
            cursor.execute(
                'CREATE TABLE test_source.badge'
                ' (id integer GENERATED BY DEFAULT AS IDENTITY (SEQUENCE NAME test_source.badge_a_identity) PRIMARY KEY)'
            )
            cursor.execute("SELECT setval('test_source.badge_a_identity', 20)")
            cursor.execute('CREATE SEQUENCE test_source.badge_id_seq')
            cursor.execute("SELECT setval('test_source.badge_id_seq', 5000)")

        call_command('move_shard_to_node', *self.format_options_to_args())

        with use_shard(node_name='other', schema_name='public') as env:
            cursor = env.connection.cursor()
            cursor.execute("SELECT nextval(pg_get_serial_sequence('test_source.badge', 'id'))")
            self.assertEqual(cursor.fetchone()[0], 21)

    def test_moving_a_shard_with_an_empty_sharded_table(self):
        """
        Case: Move a shard on which the sharded model with retargetable relations (Cake) holds no rows.
        Expected: The move succeeds.
        """
        with use_shard(self.source_shard) as env:
            cursor = env.connection.cursor()
            cursor.execute('DELETE FROM "{}"'.format(self.user_cake_model._meta.db_table))
            cursor.execute('DELETE FROM "{}"'.format(Cake._meta.db_table))

        call_command('move_shard_to_node', *self.format_options_to_args())

        shard = get_shard_for(self.organization_1.id)
        self.assertEqual(shard.node_name, 'other')

    def assert_nothing_changed(self):
        # Shard object unaltered
        with use_shard(node_name='default', schema_name='public', override_class_method_use_shard=True):
            self.assertCountEqual(
                Shard.objects.all().values_list('alias', 'node_name', 'schema_name', 'state'),
                [('Curious Village', 'default', 'test_source', State.ACTIVE)],
            )
        with use_shard(node_name='other', schema_name='public', override_class_method_use_shard=True):
            self.assertCountEqual(
                Shard.objects.all().values_list('alias', 'node_name', 'schema_name', 'state'),
                [('Curious Village', 'default', 'test_source', State.ACTIVE)],
            )

        # Mapping unaltered
        shard = get_shard_for(self.organization_1.id)
        self.assertEqual(shard.node_name, 'default')
        self.assertEqual(shard.schema_name, 'test_source')

        # All data still just on the source shard
        with use_shard(self.source_shard):
            self.assertCountEqual(
                Organization.objects.all(), [self.organization_1, self.organization_2, self.organization_3]
            )
            self.assertCountEqual(Suborganization.objects.all(), [self.suborganization])
            self.assertCountEqual(User.objects.all(), [self.user_1, self.user_2, self.user_3, self.user_4])
            self.assertCountEqual(
                Statement.objects.all(),
                [self.statement_1, self.statement_2, self.statement_3, self.statement_4, self.statement_5],
            )

        # Target schema not created
        with use_shard(node_name='other', schema_name='public') as env:
            self.assertIsNone(env.connection.get_ps_schema('test_source'))

    @mock.patch(
        'djanquiltdb.management.commands.move_shard_to_node.Command.copy_data_stream', side_effect=DatabaseError
    )
    def test_failure_on_move(self, mock_copy_data_stream):
        """
        Case: Call move_shard_to_node command, and let it fail during move_data.
        Expected: Transaction to be rolled back, no shard is altered, no data moved or lost.
        Note: System test
        """

        with self.assertRaises(DatabaseError):
            self.command.handle(**self.options)

        self.assert_nothing_changed()

        self.assertTrue(mock_copy_data_stream.called)

    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.retarget_relations', side_effect=ValueError)
    def test_failure_on_retargeting(self, mock_copy_data_stream):
        """
        Case: Call move_shard_to_node command, and let it fail during relation retargeting.
        Expected: Transaction to be rolled back, no shard is altered, no data moved or lost.
        Note: System test
        """

        with self.assertRaises(ValueError):
            self.command.handle(**self.options)

        self.assert_nothing_changed()

        self.assertTrue(mock_copy_data_stream.called)

    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.reset_sequences', side_effect=DatabaseError)
    def test_failure_on_sequence_resetting(self, mock_copy_data_stream):
        """
        Case: Call move_shard_to_node command, and let it fail during sequence resetting.
        Expected: Transaction to be rolled back, no shard is altered, no data moved or lost.
        Note: System test
        """

        with self.assertRaises(DatabaseError):
            self.command.handle(**self.options)

        self.assert_nothing_changed()

        self.assertTrue(mock_copy_data_stream.called)


class MoveShardToNodeTestCase(OverrideMirroredRoutingMixin, ShardingTestCase):
    def cleanup_retargeting(self):
        """
        Some tests in this testcase make new models. We do not want them registered after that test, so not to appear
        in tests that do not expect them.
        """
        for model_name in apps.all_models['djanquiltdb'].keys() - self.old_model_state.keys():
            apps.all_models['djanquiltdb'].pop(model_name)

    def reset_debug(self):
        settings.DEBUG = False

    def setUp(self):
        self.old_model_state = copy.copy(apps.all_models['djanquiltdb'])
        self.addCleanup(self.cleanup_retargeting)

        super().setUp()

        create_template_schema('default')
        create_template_schema('other')

        self.target_shard_options = ShardOptions(schema_name='test_target', node_name='other')

        with use_shard(node_name='default', schema_name='public', override_class_method_use_shard=True):
            self.source_shard = Shard.objects.create(
                alias='Curious Village', node_name='default', schema_name='test_source', state=State.ACTIVE
            )

        self.command = MoveCommand()
        self.command.quiet = True
        self.command.batch_size = 1

        self.options = {
            'source_shard_alias': self.source_shard.alias,
            'target_node_alias': 'other',
            'batch_size': 1,
            'no_input': True,
            'quiet': True,
        }

    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.get_source_shard', mock.Mock())
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.get_target_node', mock.Mock())
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.pre_execution', mock.Mock())
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.move_shard', mock.Mock())
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.post_execution', mock.Mock())
    def test_batch_size(self):
        with self.subTest('Batch size 1'):
            self.options['batch_size'] = 1
            self.command.handle(**self.options)

        with self.subTest('Batch size 123456789'):
            self.options['batch_size'] = 123456789
            self.command.handle(**self.options)

        with self.subTest('Batch size 0'):
            self.options['batch_size'] = 0
            with self.assertRaisesMessage(CommandError, "Batch size must be an int of 1 or higher, not '0'"):
                self.command.handle(**self.options)

        with self.subTest('Batch size -1'):
            self.options['batch_size'] = -1
            with self.assertRaisesMessage(CommandError, "Batch size must be an int of 1 or higher, not '-1'"):
                self.command.handle(**self.options)

        with self.subTest('Batch size cake'):
            self.options['batch_size'] = 'cake'
            with self.assertRaisesMessage(CommandError, "Batch size must be an int of 1 or higher, not 'cake'"):
                self.command.handle(**self.options)

    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.get_source_shard')
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.get_target_node')
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.pre_execution')
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.move_shard')
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.post_execution')
    def test_handle(
        self, mock_post_execution, mock_move_shard, mock_pre_execution, mock_get_target_node, mock_get_source_shard
    ):
        """
        Case: Call the handle.
        Expected: All sub-functions to be called with the correct arguments.
        """
        mock_get_source_shard.return_value = self.source_shard
        mock_get_target_node.return_value = 'other'

        self.command.handle(**self.options)

        mock_get_source_shard.assert_called_once_with(alias='Curious Village')
        mock_get_target_node.assert_called_once_with(options=self.options)
        mock_pre_execution.assert_called_once_with()
        mock_move_shard.assert_called_once_with()
        mock_post_execution.assert_called_once_with(succeeded=True)

    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.transaction_for_nodes')
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.create_schema_on_node')
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.copy_data')
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.retarget_relations')
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.copy_sequence_positions')
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.reset_sequences')
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.refresh_materialized_views')
    @mock.patch('djanquiltdb.options.ShardOptions.use')
    def test_move_shard(
        self,
        mock_use,
        mock_refresh_materialized_views,
        mock_reset_sequences,
        mock_copy_sequence_positions,
        mock_retarget_relations,
        mock_copy_data,
        mock_create_schema_on_node,
        mock_transaction_for_nodes,
    ):
        """
        Case: Call move_shard.
        Expected: transaction_for_nodes to be used with the correct node names as argument.
                  Other functions (that do the actual work) also called, and the user triggers of the target schema
                  disabled around the copy and the retargeting.
        """
        self.assertFalse(hasattr(self.command, 'target_shard_options'))

        self.command.source_shard = self.source_shard
        self.command.target_node = 'other'
        self.command.move_shard()

        # Annoying assertion, since the values of the argument list can be in a random order
        self.assertEqual(mock_transaction_for_nodes.call_count, 1)
        self.assertCountEqual(mock_transaction_for_nodes.call_args[1]['nodes'], ['default', 'other'])

        mock_create_schema_on_node.assert_called_once_with(schema_name='test_source', node_name='other', migrate=True)
        mock_copy_data.assert_called_once_with()
        mock_retarget_relations.assert_called_once_with()
        mock_copy_sequence_positions.assert_called_once_with()
        mock_reset_sequences.assert_called_once_with()
        mock_refresh_materialized_views.assert_called_once_with()

        target_connection = mock_use.return_value.__enter__.return_value.connection
        target_connection.user_triggers_disabled.assert_called_once_with(
            target_connection.get_all_table_headers.return_value
        )

        self.assertEqual(self.command.target_shard_options.node_name, 'other')
        self.assertEqual(self.command.target_shard_options.schema_name, 'test_source')

    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.copy_data_stream')
    def test_copy_data(self, mock_copy_data_stream):
        """
        Case: Call copy_data.
        Expected: copy_data_stream to be called twice the number of copied models.
        """
        self.command.source_shard = self.source_shard
        self.command.target_node = 'other'
        self.command.target_shard_options = ShardOptions(node_name='other', schema_name='test_source')
        create_schema_on_node(schema_name='test_source', node_name='other', migrate=True)

        self.command.copy_data()

        self.assertEqual(mock_copy_data_stream.call_count, 26)  # 13 sharded models * 2 = 26

    def test_get_mapped_value(self):
        """
        Case: Have some public models that have relations in their natural keys, call get_mapped_value for them.
        Expected: Have their natural keys looked up recursively.
        """

        class TopManager(models.Manager):
            def get_by_natural_key(self, name):
                return self.get(name=name)

        class Top(models.Model):
            name = models.CharField('name', max_length=100)

            objects = TopManager()

            class Meta:
                app_label = 'djanquiltdb'
                unique_together = ('name',)

            def natural_key(self):
                return self.name

        class MiddleManager(models.Manager):
            def get_by_natural_key(self, name, top):
                return self.get(name=name, top=top)

        class Middle(models.Model):
            name = models.CharField('name', max_length=100)
            top = models.ForeignKey('Top', on_delete=models.DO_NOTHING, verbose_name='middle', null=True)

            objects = MiddleManager()

            class Meta:
                app_label = 'djanquiltdb'
                unique_together = ('name', 'top')

            def natural_key(self):
                return self.name, self.top

        class BottomManager(models.Manager):
            def get_by_natural_key(self, name, middle):
                return self.get(name=name, middle=middle)

        class Bottom(models.Model):
            name = models.CharField('name', max_length=100)
            middle = models.ForeignKey('Middle', on_delete=models.DO_NOTHING, verbose_name='middle', null=True)

            objects = BottomManager()

            class Meta:
                app_label = 'djanquiltdb'
                unique_together = ('name', 'middle')

            def natural_key(self):
                return self.name, self.middle

        top = Top(name='sugar')
        mid = Middle(name='berries', top=top)
        Bottom(name='dough', middle=mid)

        self.command.source_data = {Bottom: {1: ('dough', 2)}, Middle: {2: ('berries', 3)}, Top: {3: ('sugar',)}}
        self.command.target_data = {Bottom: {('dough', 12): 11}, Middle: {('berries', 13): 12}, Top: {('sugar',): 13}}

        self.assertEqual(self.command.get_mapped_value(Bottom, ('dough', 2)), 11)
        self.assertEqual(self.command.get_mapped_value(Middle, ('berries', 3)), 12)
        self.assertEqual(self.command.get_mapped_value(Top, ('sugar',)), 13)

    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command._check_relations')
    def test_get_mapped_value_missing_allow_copy(self, mock_check_relations):
        """
        Case: Call get_mapped_value for the target data that is missing, and a model that allows copying.
        Expected: The missing data to be copied from the source node to the target node.
                  _check_relations called on the newly copied object.
                  target_data to be appended with the copied datapoint.
        """
        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        with use_shard(node_name='default', schema_name='public'):
            CakeType.objects.create(name='lime', id=11)

        self.command.source_data = {CakeType: {11: ('lime',)}}
        self.command.target_data = {CakeType: {}}

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options

        with self.target_shard_options.use():
            self.assertEqual(CakeType.objects.count(), 0)

        copied_id = self.command.get_mapped_value(CakeType, ('lime',))

        with self.target_shard_options.use():
            self.assertEqual(CakeType.objects.count(), 1)
            self.assertEqual(CakeType.objects.get(name='lime').id, copied_id)

        # We have to be a bit indirect at asserting call arguments if model instances are involved.
        mock_check_relations.assert_called_once()
        call_args = mock_check_relations.call_args[0]
        self.assertEqual(call_args[0], CakeType)
        self.assertEqual(call_args[1]._meta.model, CakeType)
        self.assertEqual(call_args[1].id, copied_id)

        # Our given target_data is a pointer. The dict is to be altered by get_mapped_value.
        self.assertEqual(self.command.target_data, {CakeType: {('lime',): copied_id}})

    def test_get_mapped_value_missing_disallow_copy_with_relational_key(self):
        """
        Case: get_mapped_value misses the target data for a model that forbids copying, while the natural key holds a
              relation whose id was already translated to the target node's numbering.
        Expected: The source object is fetched by the original source-node key.
        """
        related = mock.MagicMock(name='related_model')
        related._meta.unique_together = [('name',)]
        related._meta._forward_fields_map = {'name': mock.MagicMock(is_relation=False)}

        relation_field = mock.MagicMock(is_relation=True, related_model=related)
        model = mock.MagicMock(name='model')
        model.__name__ = 'FakeModel'
        model._meta.unique_together = [('name', 'super')]
        model._meta._forward_fields_map = {'name': mock.MagicMock(is_relation=False), 'super': relation_field}
        setattr(model, '__allow_copy', False)

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        self.command.source_data = {related: {11: ('lime',)}}
        self.command.target_data = {model: {}, related: {('lime',): 99}}

        with self.assertRaises(ValueError):
            self.command.get_mapped_value(model, ('citrus', 11))

        model.objects.get_by_natural_key.assert_called_once_with('citrus', 11)

    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command._check_relations')
    def test_get_mapped_value_missing_disallow_copy(self, mock_check_relations):
        """
        Case: Call get_mapped_value for the target data that is missing, and a model that forbids copying.
        Expected: ValueError raised. target_data remains unaltered, _check_relations not called.
        """
        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        with use_shard(node_name='default', schema_name='public'):
            SuperType.objects.create(name='lime', id=11)

        self.command.source_data = {SuperType: {11: ('lime',)}}
        self.command.target_data = {SuperType: {}}

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options

        with self.target_shard_options.use():
            self.assertEqual(SuperType.objects.count(), 0)

        # The new SuperType will have an id of 1, since it's the first object on that node.
        with self.assertRaisesMessage(
            ValueError,
            'Data "example.SuperType: (\'lime\',) - lime" not found for on '
            'target shard "other", and the model does not allow the data to be '
            'copied.',
        ):
            self.assertIsNone(self.command.get_mapped_value(SuperType, ('lime',)))

        with self.target_shard_options.use():
            self.assertEqual(SuperType.objects.count(), 0)

        self.assertFalse(mock_check_relations.called)

        # Our given target_data is a pointer. The dict is to be altered by get_mapped_value.
        self.assertCountEqual(self.command.target_data, {SuperType: {}})

    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.get_mapped_value')
    def test_check_relations(self, mock_get_mapped_value):
        """
        Case: Call _check_relations for a given object.
        Expected: All relation fields of the object to be remapped to the return value of get_mapped_value.
        """
        with use_shard(node_name='default', schema_name='public'):
            cake_type = CakeType.objects.create(name='Pantheon', id=1)
            cake_type2 = CakeType.objects.create(name='Monotheism', id=2)
        with use_shard(node_name='other', schema_name='public'):
            cake_type = CakeType.objects.create(name='Pantheon', id=1)
            cake_type2 = CakeType.objects.create(name='Monotheism', id=2)
        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )
        with self.source_shard.use():
            cake = Cake.objects.create(name='A very normal deity', type=cake_type, id=1)

        mock_get_mapped_value.return_value = cake_type2

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        self.command.field_definitions = {Cake: {}}
        self.command.field_definitions[Cake]['type_id'] = {'natural_keys': ('name',), 'related_model': CakeType}
        self.command.field_definitions[Cake]['coating_type_id'] = {
            'natural_keys': ('type', 'hash'),
            'related_model': CoatingType,
        }
        self.command.source_data = {CakeType: {1: ('A very normal deity')}, CoatingType: {}}
        self.command._check_relations(Cake, cake)

        cake.refresh_from_db()
        self.assertEqual(cake.name, 'A very normal deity')
        self.assertEqual(cake.type_id, 2)
        self.assertEqual(cake.type, cake_type2)

    def test_check_relations_save(self):
        """
        Case: Call check_relations for objects that need and do not need remapping.
        Expected: Only objects that have remapped fields are saved, otherwise it is a no-op.
        """
        self.addCleanup(self.reset_debug)

        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        with use_shard(node_name='default', schema_name='public'):
            cake_type_1 = CakeType.objects.create(name='Vanilla', id=1)
            cake_type_2 = CakeType.objects.create(name='Chocolate', id=2)

        with use_shard(node_name='other', schema_name='public'):
            CakeType.objects.create(name='Vanilla', id=10)  # Different id
            CakeType.objects.create(name='Chocolate', id=2)  # Same id

        with self.target_shard_options.use():
            cake_1 = Cake.objects.create(name='Different Moist', type=cake_type_1)
            cake_2 = Cake.objects.create(name='Same Moist', type=cake_type_2)

        settings.DEBUG = True

        self.command.batch_size = 3
        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        self.command.field_definitions = {Cake: {}}
        self.command.field_definitions[Cake]['type_id'] = {'natural_keys': ('name',), 'related_model': CakeType}
        self.command.field_definitions[Cake]['coating_type_id'] = {
            'natural_keys': ('type', 'hash'),
            'related_model': CoatingType,
        }
        self.command.source_data = {CakeType: {1: ('Vanilla',), 2: ('Chocolate',)}, CoatingType: {}}
        self.command.target_data = {CakeType: {('Vanilla',): 10, ('Chocolate',): 2}, CoatingType: {}}
        self.command._check_relations(Cake, cake_1)
        self.command._check_relations(Cake, cake_2)

        # Only the cake where the relation to type_id needs to be retargeted from 1 to 10 is saved.
        queries = [i['sql'] for i in connections['other'].queries]
        self.assertEqual(len(queries), 1)
        self.assertIn(
            'UPDATE "example_cake" SET "type_id" = 10, "coating_type_id" = NULL WHERE "example_cake"."id" = 1', queries
        )
        self.assertNotIn(
            'UPDATE "example_cake" SET "type_id" = 2, "coating_type_id" = NULL WHERE "example_cake"."id" = 2', queries
        )

    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command._check_relations')
    def test_retarget_relations(self, mock_check_relations):
        """
        Case: Call retarget_relations for a set of data.
        Expected: source_data, target_data and field_definitions to be populated,
                  _check_relations called for all objects in public models.
        """
        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        with use_shard(node_name='default', schema_name='public'):
            super = SuperType.objects.create(name='Concepts', id=1)
            type = Type.objects.create(name='Humanity', super=super)
            cake_type = CakeType.objects.create(name='PCGMR', id=1)
        with use_shard(node_name='other', schema_name='public'):
            super = SuperType.objects.create(name='Concepts', id=1)
            type = Type.objects.create(name='Humanity', super=super)
            cake_type = CakeType.objects.create(name='PCGMR', id=1)

        with self.target_shard_options.use():
            organization = Organization.objects.create(name='Valve.')
            user = User.objects.create(name='G. Newell', email='gaben@valve.com', organization=organization, type=type)
            cake_1 = Cake.objects.create(name='Smooth Valve-t cake', type=cake_type)
            Cake.objects.create(name='Never a third slice', type=cake_type)
            user.cake.add(cake_1)
            user_cake_model = User.cake.through  # Auto-created model
            user_cake_model.objects.get(cake=cake_1, user=user)

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        self.command.retarget_relations()

        # We have to be a bit indirect at asserting call arguments if model instances are involved.
        # We'll just check if it's called twice for only Cake model objects.
        self.assertEqual(mock_check_relations.call_count, 2)
        self.assertEqual(mock_check_relations.call_args_list[0][0][0], Cake)
        self.assertEqual(mock_check_relations.call_args_list[1][0][0], Cake)

    def test_retarget_relations_system(self):
        """
        Case: Call retarget_relations for a set of data.
        Expected: Only relations targeting public models to be retargeted.
        """
        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        with use_shard(node_name='default', schema_name='public'):
            super = SuperType.objects.create(name='Character', id=1)

            type_1 = Type.objects.create(name='Professor', super=super)
            type_2 = Type.objects.create(name='Child', super=super)

            cake_type_1 = CakeType.objects.create(name='Lies', id=1)
            cake_type_2 = CakeType.objects.create(name='Moist', id=2)

        with use_shard(node_name='other', schema_name='public'):
            # Super and CakeType are public. Their ids do not have to match across nodes.
            super_2 = SuperType.objects.create(name='Character', id=10)

            # Type is mirrored, so we need to keep the ids in sync
            Type.objects.create(name='Professor', super=super_2, id=type_1.id)
            Type.objects.create(name='Child', super=super_2, id=type_2.id)

            CakeType.objects.create(name='Lies', id=10)
            CakeType.objects.create(name='Moist', id=20)

        with self.target_shard_options.use():
            organization_1 = Organization.objects.create(name='Layton inc.')
            user_1 = User.objects.create(
                name='Layton', email='professor@layton.l5', organization=organization_1, type=type_1
            )
            user_2 = User.objects.create(name='Luke', email='luke@layton.l5', organization=organization_1, type=type_2)

            # Some many-to-many models
            cake_1 = Cake.objects.create(name='Butter cake', type=cake_type_1)
            cake_2 = Cake.objects.create(name='Chocolate cake', type=cake_type_1)
            cake_3 = Cake.objects.create(name='Sponge cake', type=cake_type_2)
            cake_4 = Cake.objects.create(name='Coffee cake', type=cake_type_2)

            user_1.cake.add(cake_1)
            user_1.cake.add(cake_2)
            user_2.cake.add(cake_3)
            user_2.cake.add(cake_4)

            user_cake_model = User.cake.through  # Auto-created model
            user_cake_model.objects.get(cake=cake_1, user=user_1)
            user_cake_model.objects.get(cake=cake_2, user=user_1)
            user_cake_model.objects.get(cake=cake_3, user=user_2)
            user_cake_model.objects.get(cake=cake_4, user=user_2)

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        self.command.retarget_relations()

        with self.target_shard_options.use():
            # Cake, Type, and SuperType left unaltered
            user_1.refresh_from_db()
            user_2.refresh_from_db()

            self.assertEqual(user_1.type_id, type_1.id)
            self.assertEqual(user_2.type_id, type_2.id)

            self.assertEqual(Type.objects.get(id=user_1.type_id).super_id, 10)
            self.assertEqual(Type.objects.get(id=user_2.type_id).super_id, 10)

            self.assertCountEqual(user_1.cake.all().values_list('id', flat=True), [cake_1.id, cake_2.id])
            self.assertCountEqual(user_2.cake.all().values_list('id', flat=True), [cake_3.id, cake_4.id])

            # CakeType is retargeted
            cake_1.refresh_from_db()
            cake_2.refresh_from_db()
            cake_3.refresh_from_db()
            cake_4.refresh_from_db()

            self.assertEqual(cake_1.type_id, 10)
            self.assertEqual(cake_2.type_id, 10)
            self.assertEqual(cake_3.type_id, 20)
            self.assertEqual(cake_4.type_id, 20)

    def test_retarget_relations_batches(self):
        """
        Case: Call retarget_relations for a set of data with a batch size of 3.
        Expected: Objects to be retargeted are selected by groups of 3 (and not individual), also only their `id` and
                  relation fields are fetches.
        """
        self.addCleanup(self.reset_debug)

        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        with use_shard(node_name='default', schema_name='public'):
            cake_type_1 = CakeType.objects.create(name='Lies', id=1)

        with use_shard(node_name='other', schema_name='public'):
            CakeType.objects.create(name='Lies', id=10)

        with self.target_shard_options.use():
            for i in range(0, 12):
                Cake.objects.create(name=f'cake {i}', type=cake_type_1)

        settings.DEBUG = True
        self.command.batch_size = 3
        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        self.command.retarget_relations()

        # The objects that are getting retargets are selected by batches. In this case batches of three so:
        #   1<4
        #   3<7
        #   5<10
        #   10<13
        queries = [i['sql'] for i in connections['other'].queries]
        self.assertIn(
            'SELECT "example_cake"."id", "example_cake"."type_id", "example_cake"."coating_type_id" FROM '
            '"example_cake" WHERE ("example_cake"."name" IS NOT NULL AND "example_cake"."id" >= 1 AND "example_cake"."id" < 4)',
            queries,
        )
        self.assertIn(
            'SELECT "example_cake"."id", "example_cake"."type_id", "example_cake"."coating_type_id" FROM '
            '"example_cake" WHERE ("example_cake"."name" IS NOT NULL AND "example_cake"."id" >= 4 AND "example_cake"."id" < 7)',
            queries,
        )
        self.assertIn(
            'SELECT "example_cake"."id", "example_cake"."type_id", "example_cake"."coating_type_id" FROM '
            '"example_cake" WHERE ("example_cake"."name" IS NOT NULL AND "example_cake"."id" >= 7 AND "example_cake"."id" < 10)',
            queries,
        )
        self.assertIn(
            'SELECT "example_cake"."id", "example_cake"."type_id", "example_cake"."coating_type_id" FROM '
            '"example_cake" WHERE ("example_cake"."name" IS NOT NULL AND "example_cake"."id" >= 10 AND "example_cake"."id" < 13)',
            queries,
        )

    def test_retarget_relations_reads_only_the_public_rows_that_the_shard_refers_to(self):
        """
        Case: Both nodes have twenty CakeTypes, with other ids on the target node. The shard has a Cake that refers to
              one of them. retarget_relations runs.
        Expected: The Cake is retargeted to the CakeType with the same name on the target node. Every query that reads
                  the table of a public model that a foreign key of the shard refers to is filtered, on both nodes.
        """
        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        with use_shard(node_name='default', schema_name='public'):
            for number in range(1, 21):
                CakeType.objects.create(name=f'flavour {number}', id=number)

        with use_shard(node_name='other', schema_name='public'):
            for number in range(1, 21):
                CakeType.objects.create(name=f'flavour {number}', id=number + 100)

        with self.target_shard_options.use():
            cake = Cake.objects.create(name='Lemon drizzle', type_id=7)

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options

        with (
            CaptureQueriesContext(connections['default']) as source_queries,
            CaptureQueriesContext(connections['other']) as target_queries,
        ):
            self.command.retarget_relations()

        with self.target_shard_options.use():
            self.assertEqual(Cake.objects.get(id=cake.id).type_id, 107)

        public_tables = {
            field_definition['related_model']._meta.db_table
            for field_definitions in self.command.field_definitions.values()
            for field_definition in field_definitions.values()
        }
        unfiltered_reads = [
            query['sql']
            for query in [*source_queries.captured_queries, *target_queries.captured_queries]
            if query['sql'].startswith('SELECT')
            and any(f'FROM "{table}"' in query['sql'] for table in public_tables)
            and ' WHERE ' not in query['sql']
        ]
        self.assertIn(CakeType._meta.db_table, public_tables)
        self.assertEqual(unfiltered_reads, [])

    def test_retarget_relations_system_with_missing_data_allow_copy(self):
        """
        Case: Call retarget_relations for a set of data, which has relations to data that is missing on the target node,
              but is allowed to be copied.
        Expected: Only relations targeting public models to be retargeted, missing data to be copied.
        """
        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        with use_shard(node_name='default', schema_name='public'):
            super = SuperType.objects.create(name='Character', id=1)
            Type.objects.create(name='Professor', super=super)

            cake_type_1 = CakeType.objects.create(name='Lies', id=1)
            cake_type_2 = CakeType.objects.create(name='Moist', id=2)

        with use_shard(node_name='other', schema_name='public'):
            super = SuperType.objects.create(name='Character', id=1)
            type_1 = Type.objects.create(name='Professor', super=super)

            CakeType.objects.create(name='Lies', id=10)
            # Missing Moist caketype

        with self.target_shard_options.use():
            organization_1 = Organization.objects.create(name='Layton inc.')
            user_1 = User.objects.create(
                name='Layton', email='professor@layton.l5', organization=organization_1, type=type_1
            )

            # Some many-to-many models
            cake_1 = Cake.objects.create(name='Butter cake', type=cake_type_1)
            cake_2 = Cake.objects.create(name='Chocolate cake', type=cake_type_2)

            user_1.cake.add(cake_1)
            user_1.cake.add(cake_2)

            user_cake_model = User.cake.through  # Auto-created model
            user_cake_model.objects.get(cake=cake_1, user=user_1)
            user_cake_model.objects.get(cake=cake_2, user=user_1)

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        self.command.retarget_relations()

        with self.target_shard_options.use():
            # Cake, Type, and SuperType left unaltered
            user_1.refresh_from_db()

            self.assertEqual(user_1.type_id, type_1.id)

            self.assertEqual(Type.objects.get(id=user_1.type_id).super_id, 1)

            self.assertCountEqual(user_1.cake.all().values_list('id', flat=True), [cake_1.id, cake_2.id])

            # CakeType is retargeted
            cake_1.refresh_from_db()
            cake_2.refresh_from_db()

            self.assertEqual(cake_1.type_id, 10)
            self.assertEqual(cake_2.type_id, CakeType.objects.get(name=cake_type_2.name).id)

            # Missing object is created, other still exists
            self.assertTrue(CakeType.objects.filter(name='Lies').exists())
            self.assertTrue(CakeType.objects.filter(name='Moist').exists())

    def test_retarget_relations_system_with_missing_data_allow_copy2(self):
        """
        Case: Call retarget_relations for a set of data, which has relations to data that is missing on the target node,
              but is allowed to be copied. That datapoint has a relation that does exist, but has a different id.
        Expected: Only relations targeting public models to be retargeted, missing data to be copied.

        Source node:
            model A:    model B:
            1: aaa      1: bbb
               -> bbb

        Target node:
            model A:    model B:
            -empty-     2: bbb
        """
        with use_shard(self.source_shard):
            cake_type_s = CakeType.objects.create(name='delicious', id=1)
            coating_type = CoatingType.objects.create(hash='a' * 32, type=cake_type_s, id=1)
            cake = Cake.objects.create(name='syrup cake', coating_type=coating_type, id=1)

        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )
        with use_shard(node_name=self.target_shard_options.node_name, schema_name='public'):
            cake_type_t = CakeType.objects.create(name='delicious', id=2)
            # Missing CoatingType aaaaaaaaaaaaa

        self.command.quiet = True
        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        self.command.target_node = self.target_shard_options.node_name
        self.command.copy_data()
        self.command.retarget_relations()

        with self.target_shard_options.use():
            # CakeType left unaltered
            cake_type_t.refresh_from_db()
            self.assertEqual(cake_type_t.id, 2)

            # CoatingType created and linked to CakeType id=2
            coating_type_t = CoatingType.objects.get(hash='a' * 32)
            self.assertEqual(coating_type_t.type_id, 2)

            # Cake object migrated and targeting the SugerType made
            cake = Cake.objects.get(id=cake.id)
            self.assertEqual(cake.id, 1)
            self.assertEqual(cake.coating_type_id, coating_type_t.id)
            self.assertEqual(cake.coating_type.type_id, 2)

    def move_puddings_to_the_target(self):
        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        self.command.target_node = self.target_shard_options.node_name
        self.command.copy_data()
        self.command.retarget_relations()

    def test_a_copied_public_row_keeps_a_primary_key_that_the_model_generates(self):
        """
        Case: A Pudding has a foreign key to a Flavour, a public model whose primary key is a UUID that the model
              generates, and which is also its natural key. The Flavour is missing on the target node, so retargeting
              copies it.
        Expected: The copy on the target node has the same UUID, so its natural key is the same on both nodes, and the
                  Pudding points at it.
        """
        with use_shard(self.source_shard):
            flavour = Flavour.objects.create()
            pudding = Pudding.objects.create(name='rice', flavour=flavour)

        self.move_puddings_to_the_target()

        with self.target_shard_options.use():
            self.assertEqual(list(Flavour.objects.values_list('id', flat=True)), [flavour.id])
            self.assertEqual(Pudding.objects.get(id=pudding.id).flavour_id, flavour.id)

    def test_a_copied_public_row_keeps_its_auto_now_timestamps(self):
        """
        Case: A Pudding has a foreign key to a Flavour, whose created_at and updated_at fields are set when a row is
              saved. The Flavour has timestamps from the past, and is missing on the target node, so retargeting copies
              it.
        Expected: The copy on the target node has the timestamps of the source row, and not the time of the move.
        """
        timestamp = datetime.datetime(2020, 1, 1, tzinfo=datetime.UTC)

        with use_shard(self.source_shard):
            flavour = Flavour.objects.create()
            Flavour.objects.filter(id=flavour.id).update(created_at=timestamp, updated_at=timestamp)
            Pudding.objects.create(name='rice', flavour=flavour)

        self.move_puddings_to_the_target()

        with self.target_shard_options.use():
            self.assertEqual(list(Flavour.objects.values_list('created_at', 'updated_at')), [(timestamp, timestamp)])

    def test_a_public_row_whose_primary_key_is_not_named_id_is_retargeted(self):
        """
        Case: A Pudding has a foreign key to a Sprinkle, a public model whose primary key is named code. The Sprinkle is
              missing on the target node, so retargeting copies it.
        Expected: The copy on the target node has the same code, and the Pudding points at it.
        """
        with use_shard(self.source_shard):
            sprinkle = Sprinkle.objects.create(code='rainbow')
            pudding = Pudding.objects.create(name='bread', sprinkle=sprinkle)

        self.move_puddings_to_the_target()

        with self.target_shard_options.use():
            self.assertEqual(list(Sprinkle.objects.values_list('code', flat=True)), ['rainbow'])
            self.assertEqual(Pudding.objects.get(id=pudding.id).sprinkle_id, 'rainbow')

    def test_a_public_row_whose_natural_key_is_null_is_found_on_the_target_node(self):
        """
        Case: A Doughnut has a foreign key to a Glaze, a public model whose natural key is one field, code. Both nodes
              have a Glaze whose code is NULL, with another id on each node. Retargeting runs.
        Expected: The Doughnut points at the Glaze of the target node, and the target node still has one Glaze.
        """
        with use_shard(self.source_shard):
            glaze = Glaze.objects.create(code=None, id=1)
            doughnut = Doughnut.objects.create(name='plain', glaze=glaze)

        with use_shard(node_name=self.target_shard_options.node_name, schema_name='public'):
            Glaze.objects.create(code=None, id=5)

        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        self.command.target_node = self.target_shard_options.node_name
        self.command.copy_data()
        self.command.retarget_relations()

        with self.target_shard_options.use():
            self.assertEqual(list(Glaze.objects.values_list('id', flat=True)), [5])
            self.assertEqual(Doughnut.objects.get(id=doughnut.id).glaze_id, 5)

    def test_a_public_row_whose_natural_key_has_a_foreign_key_is_found_on_the_target_node(self):
        """
        Case: The natural key of CoatingType is its hash and its foreign key to CakeType. Both nodes have the same
              CakeType and the same CoatingType, with other ids on the target node. A Cake refers to the CoatingType.
              Retargeting runs.
        Expected: The Cake points at the CoatingType of the target node, and the target node still has one CoatingType
                  and one CakeType.
        """
        self.addCleanup(setattr, CoatingType._meta, 'unique_together', CoatingType._meta.unique_together)
        CoatingType._meta.unique_together = (('hash', 'type'),)

        with use_shard(self.source_shard):
            cake_type = CakeType.objects.create(name='sponge', id=1)
            coating_type = CoatingType.objects.create(hash='marzipan', type=cake_type, id=1)
            cake = Cake.objects.create(name='Battenberg', coating_type=coating_type)

        with use_shard(node_name=self.target_shard_options.node_name, schema_name='public'):
            CakeType.objects.create(name='sponge', id=11)
            CoatingType.objects.create(hash='marzipan', type_id=11, id=12)

        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        self.command.target_node = self.target_shard_options.node_name
        self.command.copy_data()
        self.command.retarget_relations()

        with self.target_shard_options.use():
            self.assertEqual(list(CakeType.objects.values_list('id', flat=True)), [11])
            self.assertEqual(list(CoatingType.objects.values_list('id', flat=True)), [12])
            self.assertEqual(Cake.objects.get(id=cake.id).coating_type_id, 12)

    def test_retarget_relations_system_with_missing_data_allow_copy3(self):
        """
        Case: Call retarget_relations for a set of data, which has relations to data that is missing on the target node,
              but is allowed to be copied. That datapoint has also a relation that does not exist, and thus will also be
              copied.
        Expected: Only relations targeting public models to be retargeted, missing data to be copied.

        Source node:
            model A:    model B:
            1: aaa      1: delicious
               -> bbb

        Target node:
            model A:    model B:
            -empty-     1: mildly moist
                        -missing delicious-
        """
        with use_shard(self.source_shard):
            cake_type_s = CakeType.objects.create(name='delicious', id=1)
            coating_type = CoatingType.objects.create(hash='a' * 32, type=cake_type_s, id=1)
            cake = Cake.objects.create(name='syrup cake', coating_type=coating_type, id=1)

        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )
        with use_shard(node_name=self.target_shard_options.node_name, schema_name='public') as env:
            # We create nothing relevant on the target node, for it is missing all the public data needed.
            # But we do make a random CakeType so that the copied over objects will get a different id.
            cake_type_t = CakeType.objects.create(name='mildly moist', id=1)
            # We can create an object with id 1 (for the table should be empty) but the sequence can be at anything due
            # to running other tests before this. Pin both sequences to a known position explicitly: reset_sequence
            # deliberately never rewinds, so it cannot serve here.
            cursor = env.connection.cursor()
            cursor.execute("SELECT setval(pg_get_serial_sequence(%s, 'id'), 1, true)", [CakeType._meta.db_table])
            cursor.execute("SELECT setval(pg_get_serial_sequence(%s, 'id'), 1, false)", [CoatingType._meta.db_table])
            # Missing CoatingType aaaaaaaaaaaaa

        self.command.quiet = True
        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        self.command.target_node = self.target_shard_options.node_name
        self.command.copy_data()
        self.command.retarget_relations()

        with self.target_shard_options.use():
            # CakeType created
            cake_type_t = CakeType.objects.get(name='delicious')
            self.assertEqual(cake_type_t.id, 2)

            # CoatingType created and linked to CakeType id=1
            coating_type_t = CoatingType.objects.get(hash='a' * 32)
            self.assertEqual(coating_type_t.id, 1)
            self.assertEqual(coating_type_t.type_id, 2)

            # Cake object migrated and targeting the SugerType made
            cake = Cake.objects.get(id=cake.id)
            self.assertEqual(cake.id, 1)
            self.assertEqual(cake.coating_type, coating_type)
            self.assertEqual(cake.coating_type_id, 1)
            self.assertEqual(cake.coating_type.type_id, 2)

    def test_retarget_relations_missing_natural_keys(self):
        """
        Case: Call retarget_relations for a data set while a model lacks natural keys.
        Expected: Value error raised.
        """

        def restore_cake_type(cake_type_unique_together, cake_type_natural_key):
            CakeType._meta.unique_together = cake_type_unique_together
            CakeType.natural_key = cake_type_natural_key

        self.addCleanup(restore_cake_type, CakeType._meta.unique_together, CakeType.natural_key)

        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        with use_shard(node_name='default', schema_name='public'):
            CakeType.objects.create(name='Gone', id=1)

        with use_shard(node_name='other', schema_name='public'):
            CakeType.objects.create(name='Gone', id=10)

        with self.target_shard_options.use():
            Cake.objects.create(name='Butter cake', type_id=1)

        CakeType._meta.unique_together = None
        delattr(CakeType, 'natural_key')

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        with self.assertRaisesMessage(
            ValueError, "Model <class 'example.models.CakeType'> does not appear to have natural keys!"
        ):
            self.command.retarget_relations()

        # Remove cake so cleanup goes without issues
        with self.target_shard_options.use():
            Cake.objects.all().delete(force=True)

    def test_check_relations_keeps_an_unconstrained_foreign_key_to_a_row_that_the_source_node_does_not_have(self):
        """
        Case: A row of the shard has a foreign key without a database constraint, as the snapshot of a foreign key in an
              event of django-pghistory has, to a public row that was deleted from the source node.
        Expected: The foreign key keeps its value, and the row is not saved, because neither node has a row to retarget
                  it to.
        """

        class UnconstrainedCake(models.Model):
            type = models.ForeignKey(CakeType, on_delete=models.DO_NOTHING, db_constraint=False, related_name='+')

            class Meta:
                app_label = 'djanquiltdb'

        cake = UnconstrainedCake(id=1, type_id=5)

        self.command.source_shard = self.source_shard
        self.command.field_definitions = {
            UnconstrainedCake: {'type_id': {'natural_keys': ('name',), 'related_model': CakeType}}
        }
        self.command.source_data = {CakeType: {}}
        self.command.target_data = {CakeType: {}}

        # The model has no table, so a save would fail.
        self.command._check_relations(UnconstrainedCake, cake)

        self.assertEqual(cake.type_id, 5)

    def test_retarget_relations_missing_source(self):
        """
        Case: Call retarget_relations for a data set where the source node does not have the public row that a foreign
              key with a database constraint refers to.
        Expected: Value error raised.
        """
        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        with use_shard(node_name='default', schema_name='public'):
            CakeType.objects.create(name='Gone', id=1)

        with use_shard(node_name='other', schema_name='public'):
            CakeType.objects.create(name='Gone', id=10)

        with self.target_shard_options.use():
            cake = Cake.objects.create(name='Butter cake', type_id=1)

        # Rework cake_type so it's effectively gone, without postgres noticing
        with use_shard(node_name='default', schema_name='public'):
            CakeType.objects.filter(name='Gone').update(name='Really Gone', id=2)

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        with self.assertRaisesMessage(
            ValueError, f'No related data found for <Cake>{cake.id}.type_id: 1 on source shard'
        ):
            self.command.retarget_relations()

        # Remove cake so cleanup goes without issues
        with self.target_shard_options.use():
            Cake.objects.all().delete(force=True)

    def test_retarget_relations_missing_target(self):
        """
        Case: Call retarget_relations for a data set where some target data is missing, and not allowed to be copied.
        Expected: Value error raised.
        """
        create_schema_on_node(
            schema_name=self.target_shard_options.schema_name,
            node_name=self.target_shard_options.node_name,
            migrate=True,
        )

        with use_shard(node_name='default', schema_name='public'):
            CakeType.objects.create(name='Gone', id=1)

        with use_shard(node_name='other', schema_name='public'):
            CakeType.objects.create(name='Gone', id=10)

        with self.target_shard_options.use():
            Cake.objects.create(name='Butter cake', type_id=1)

        # Rework cake_type on the target so it's effectively gone, without postgres noticing
        with use_shard(node_name='other', schema_name='public'):
            CakeType.objects.filter(name='Gone').update(name='Really Gone', id=3)

        self.command.source_shard = self.source_shard
        self.command.target_shard_options = self.target_shard_options
        with self.assertRaises(ValueError):
            with mock.patch('example.models.CakeType.__allow_copy', new_callable=PropertyMock, return_value=False):
                self.command.retarget_relations()

        # Remove cake so cleanup goes without issues
        with self.target_shard_options.use():
            Cake.objects.all().delete(force=True)

    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.reset_sequence')
    @mock.patch(
        'djanquiltdb.management.commands.move_shard_to_node.get_all_sharded_models',
        return_value=['app', 'noot', 'mies'],
    )
    def test_reset_sequences(self, mock_get_all_models, mock_reset_sequence):
        """
        Case: Call reset_sequences.
        Expected: reset_sequence called for all sharded models, auto-created through models included.
        """
        self.command.target_shard_options = self.target_shard_options
        self.command.reset_sequences()

        mock_get_all_models.assert_called_once_with(include_auto_created=True)
        mock_reset_sequence.assert_called_once_with(model_list=['app', 'noot', 'mies'])

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.acquire_advisory_lock')
    def test_pre_execution_locks_each_mapping_by_its_mapping_value(self, mock_acquire_lock):
        """
        Case: Call pre_execution with a mapping_model, for a shard with a mapping object for the mapping value 4242,
              whose primary key is another number.
        Expected: The command locks the shard first, and then `mapping_4242` on each of the two nodes, which is the lock
                  name that use_shard_for() and move_data_to_shard use for the mapping value. The name has the mapping
                  value, not the primary key of the mapping object.
        """
        organization_shard = OrganizationShard.objects.create(
            shard=self.source_shard, organization_id=4242, state=State.ACTIVE
        )
        self.assertNotEqual(organization_shard.id, 4242)

        self.command.source_shard = self.source_shard
        self.command.old_source_states = {}
        self.command.pre_execution()

        self.assertEqual(
            mock_acquire_lock.call_args_list,
            [
                mock.call(key='shard_{}'.format(self.source_shard.id), shared=False),
                mock.call(key='mapping_4242', shared=False),
                mock.call(key='mapping_4242', shared=False),
            ],
        )

    @isolate_apps('djanquiltdb')
    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.release_advisory_lock')
    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.acquire_advisory_lock')
    def test_pre_and_post_execution_lock_the_value_that_a_foreign_key_mapping_field_stores(
        self, mock_acquire_lock, mock_release_lock
    ):
        """
        Case: Call pre_execution and post_execution with a mapping model whose mapping field is a foreign key to the
              email address of MirroredUser, for a shard with one mapping object.
        Expected: Both lock `mapping_<EMAIL_ADDRESS>`, which is the key that use_shard_for() locks for the email address
                  and for the user, and neither reads the user.
        """
        MirroredUser.objects.create(name='Luke', email='luke@layton.l5')

        class MirroredUserShard(models.Model):
            shard = models.ForeignKey(Shard, on_delete=models.CASCADE, related_name='+')
            user = models.ForeignKey(MirroredUser, to_field='email', on_delete=models.CASCADE, related_name='+')
            state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

            mapping_field = 'user'

            class Meta:
                app_label = 'djanquiltdb'

        mapping_object = MirroredUserShard(
            id=7, shard_id=self.source_shard.id, user_id='luke@layton.l5', state=State.ACTIVE
        )
        mapping_objects = mock.Mock(iterator=mock.Mock(return_value=[mapping_object]))
        mapping_manager = mock.Mock(
            for_shard=mock.Mock(return_value=mapping_objects), get=mock.Mock(return_value=mapping_object)
        )

        self.command.source_shard = self.source_shard
        self.command.target_node = 'other'
        self.command.old_source_states = {}

        with (
            mock.patch(
                'djanquiltdb.management.commands.move_shard_to_node.get_mapping_class', return_value=MirroredUserShard
            ),
            mock.patch('djanquiltdb.utils.get_mapping_class', return_value=MirroredUserShard),
            mock.patch.object(MirroredUserShard, 'objects', mapping_manager, create=True),
            mock.patch.object(MirroredUserShard, 'save'),
        ):
            with CaptureQueriesContext(connections['default']) as captured:
                self.command.pre_execution()
                self.command.post_execution(succeeded=False)

            lock_key_of_the_email_address = mapping_lock_key('luke@layton.l5')
            lock_key_of_the_user = mapping_lock_key(MirroredUser.objects.get(email='luke@layton.l5'))

        self.assertEqual(lock_key_of_the_email_address, 'mapping_luke@layton.l5')
        self.assertEqual(lock_key_of_the_user, 'mapping_luke@layton.l5')
        self.assertIn(mock.call(key='mapping_luke@layton.l5', shared=False), mock_acquire_lock.call_args_list)
        self.assertIn(mock.call(key='mapping_luke@layton.l5', shared=False), mock_release_lock.call_args_list)
        self.assertFalse(any('example_mirroreduser' in query['sql'] for query in captured.captured_queries))

    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard'})
    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.release_advisory_lock')
    def test_post_execution_non_mapping(self, mock_release_lock):
        """
        Case: Call post_execution without a mapping_model.
        Expected: The source shard's state to be restored, node is switched.
        """
        self.command.old_shard_state = State.ACTIVE
        self.source_shard.state = State.MAINTENANCE
        self.source_shard.save()
        self.assertEqual(self.source_shard.node_name, 'default')

        self.command.source_shard = self.source_shard
        self.command.target_node = 'other'
        self.command.post_execution(succeeded=True)

        self.source_shard.refresh_from_db()
        self.assertEqual(self.source_shard.state, State.ACTIVE)
        self.assertEqual(self.source_shard.node_name, 'other')
        mock_release_lock.assert_called_once_with(key='shard_{}'.format(self.source_shard.id), shared=False)

    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard'})
    def test_post_execution_saves_the_moved_shard_before_it_releases_the_lock_of_the_shard(self):
        """
        Case: Call post_execution after a successful move of a shard in maintenance, and read the row of the shard in
              the shard registry at the moment that the lock of the shard is released.
        Expected: The row has the target node and the old state of the shard already, so that a use_shard that waits
                  for the lock reads the shard where it is after the move.
        """
        self.command.old_shard_state = State.ACTIVE
        self.source_shard.state = State.MAINTENANCE
        self.source_shard.save()

        rows_at_release = []

        def read_the_row_of_the_shard(key, shared):
            if key == 'shard_{}'.format(self.source_shard.id):
                rows_at_release.append(Shard.objects.values('node_name', 'state').get(pk=self.source_shard.pk))

        self.command.source_shard = self.source_shard
        self.command.target_node = 'other'

        with mock.patch(
            'djanquiltdb.postgresql_backend.base.DatabaseWrapper.release_advisory_lock',
            side_effect=read_the_row_of_the_shard,
        ):
            self.command.post_execution(succeeded=True)

        self.assertEqual(rows_at_release, [{'node_name': 'other', 'state': State.ACTIVE}])

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    def test_post_execution_saves_the_moved_shard_before_it_releases_the_lock_of_a_mapping_value(self):
        """
        Case: Call post_execution after a successful move of a shard in maintenance with a mapping object for the
              mapping value 4242, and read the row of the shard in the shard registry at the moments that the lock of
              the mapping value is released on each of the two nodes.
        Expected: The row has the target node and the old state of the shard already both times, so that a
                  use_shard_for that waits for the lock of the mapping value reads the shard where it is after the move.
        """
        organization_shard = OrganizationShard.objects.create(
            shard=self.source_shard, organization_id=4242, state=State.MAINTENANCE
        )

        self.command.old_shard_state = State.ACTIVE
        self.command.old_source_states = {organization_shard.id: State.ACTIVE}
        self.source_shard.state = State.MAINTENANCE
        self.source_shard.save()

        rows_at_release = []

        def read_the_row_of_the_shard(key, shared):
            if key == 'mapping_4242':
                rows_at_release.append(Shard.objects.values('node_name', 'state').get(pk=self.source_shard.pk))

        self.command.source_shard = self.source_shard
        self.command.target_node = 'other'

        with mock.patch(
            'djanquiltdb.postgresql_backend.base.DatabaseWrapper.release_advisory_lock',
            side_effect=read_the_row_of_the_shard,
        ):
            self.command.post_execution(succeeded=True)

        self.assertEqual(rows_at_release, [{'node_name': 'other', 'state': State.ACTIVE}] * 2)

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.release_advisory_lock')
    def test_post_execution_with_mapping(self, mock_release_lock):
        """
        Case: Call post_execution with a mapping_model, for a mapping object for the mapping value 4242, whose primary
              key is another number.
        Expected: The state of the mapping object is restored, the lock of the mapping value is released, and the node
                  of the shard is set to the target node.
        """
        self.organization_shard1 = OrganizationShard.objects.create(
            shard=self.source_shard, organization_id=4242, state=State.ACTIVE
        )
        self.assertNotEqual(self.organization_shard1.id, 4242)

        self.command.old_shard_state = State.ACTIVE
        self.command.old_source_states = {self.organization_shard1.id: State.ACTIVE}
        self.organization_shard1.state = State.MAINTENANCE
        self.organization_shard1.save(update_fields=['state'])

        self.assertEqual(self.source_shard.node_name, 'default')

        mock_release_lock.reset_mock()

        self.command.source_shard = self.source_shard
        self.command.target_node = 'other'
        self.command.post_execution(succeeded=True)

        self.organization_shard1.refresh_from_db()
        self.assertEqual(self.organization_shard1.state, State.ACTIVE)
        self.assertEqual(self.source_shard.node_name, 'other')

        mock_release_lock.assert_has_calls(
            [
                mock.call(key='mapping_4242', shared=False),
                mock.call(key='mapping_4242', shared=False),
                mock.call(key='shard_{}'.format(self.source_shard.id), shared=False),
            ]
        )

    def put_three_mapping_objects_in_maintenance(self):
        """
        Creates mapping objects in maintenance for the mapping values 4242, 4243 and 4244 of the source shard, records
        ACTIVE as the old state of each of them and of the shard on the command, and returns the mapping objects.
        """
        organization_shards = [
            OrganizationShard.objects.create(
                shard=self.source_shard, organization_id=organization_id, state=State.MAINTENANCE
            )
            for organization_id in (4242, 4243, 4244)
        ]

        self.command.old_shard_state = State.ACTIVE
        self.command.old_source_states = {
            organization_shard.id: State.ACTIVE for organization_shard in organization_shards
        }
        self.source_shard.state = State.MAINTENANCE
        self.source_shard.save()

        self.command.source_shard = self.source_shard
        self.command.target_node = 'other'

        return organization_shards

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    def test_post_execution_restores_every_mapping_object_when_the_first_release_raises(self):
        """
        Case: Call post_execution after a successful move of a shard with three mapping objects in maintenance, while
              the first release of an advisory lock raises DatabaseError.
        Expected: Each mapping object has its old state, the lock of each of the three mapping values is released on
                  each of the two nodes and the lock of the shard after them, and the DatabaseError is raised.
        """
        organization_shards = self.put_three_mapping_objects_in_maintenance()
        released_keys = []

        def raise_on_the_first_release(key, shared):
            released_keys.append(key)
            if len(released_keys) == 1:
                raise DatabaseError('The node is unreachable.')

        with mock.patch(
            'djanquiltdb.postgresql_backend.base.DatabaseWrapper.release_advisory_lock',
            side_effect=raise_on_the_first_release,
        ):
            with self.assertRaisesMessage(DatabaseError, 'The node is unreachable.'):
                self.command.post_execution(succeeded=True)

        for organization_shard in organization_shards:
            organization_shard.refresh_from_db()
            self.assertEqual(organization_shard.state, State.ACTIVE)

        self.assertEqual(
            released_keys,
            ['mapping_4242'] * 2
            + ['mapping_4243'] * 2
            + ['mapping_4244'] * 2
            + ['shard_{}'.format(self.source_shard.id)],
        )

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    def test_post_execution_restores_every_mapping_object_when_the_release_of_the_shard_raises(self):
        """
        Case: Call post_execution after a failed move of a shard with three mapping objects in maintenance, while the
              release of the lock of the shard raises DatabaseError.
        Expected: Each mapping object has its old state, the lock of the shard is released first and the lock of each
                  of the three mapping values on each of the two nodes after it, and the DatabaseError is raised.
        """
        organization_shards = self.put_three_mapping_objects_in_maintenance()
        shard_key = 'shard_{}'.format(self.source_shard.id)
        released_keys = []

        def raise_on_the_release_of_the_shard(key, shared):
            released_keys.append(key)
            if key == shard_key:
                raise DatabaseError('The node is unreachable.')

        with mock.patch(
            'djanquiltdb.postgresql_backend.base.DatabaseWrapper.release_advisory_lock',
            side_effect=raise_on_the_release_of_the_shard,
        ):
            with self.assertRaisesMessage(DatabaseError, 'The node is unreachable.'):
                self.command.post_execution(succeeded=False)

        for organization_shard in organization_shards:
            organization_shard.refresh_from_db()
            self.assertEqual(organization_shard.state, State.ACTIVE)

        self.assertEqual(
            released_keys,
            [shard_key] + ['mapping_4242'] * 2 + ['mapping_4243'] * 2 + ['mapping_4244'] * 2,
        )

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    def test_post_execution_raises_the_error_of_the_first_release_when_every_release_raises(self):
        """
        Case: Call post_execution after a successful move of a shard with three mapping objects in maintenance, while
              every release of an advisory lock raises a DatabaseError with its own number.
        Expected: Each of the seven releases is tried, and the DatabaseError of the first release is raised.
        """
        self.put_three_mapping_objects_in_maintenance()
        released_keys = []

        def raise_on_every_release(key, shared):
            released_keys.append(key)
            raise DatabaseError('Release {} failed.'.format(len(released_keys)))

        with mock.patch(
            'djanquiltdb.postgresql_backend.base.DatabaseWrapper.release_advisory_lock',
            side_effect=raise_on_every_release,
        ):
            with self.assertRaisesMessage(DatabaseError, 'Release 1 failed.'):
                self.command.post_execution(succeeded=True)

        self.assertEqual(len(released_keys), 7)

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    def test_post_execution_restores_every_mapping_object_before_it_releases_the_lock_of_a_mapping_value(self):
        """
        Case: Call post_execution after a successful move of a shard with three mapping objects in maintenance, and
              read the states of the three mapping objects at the moment that the first lock of a mapping value is
              released.
        Expected: Each of the three mapping objects has its old state already.
        """
        self.put_three_mapping_objects_in_maintenance()
        states_at_first_release = []

        def read_the_states_of_the_mapping_objects(key, shared):
            if key.startswith('mapping_') and not states_at_first_release:
                states_at_first_release.extend(
                    OrganizationShard.objects.order_by('organization_id').values_list('state', flat=True)
                )

        with mock.patch(
            'djanquiltdb.postgresql_backend.base.DatabaseWrapper.release_advisory_lock',
            side_effect=read_the_states_of_the_mapping_objects,
        ):
            self.command.post_execution(succeeded=True)

        self.assertEqual(states_at_first_release, [State.ACTIVE] * 3)

    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.copy_data', side_effect=DatabaseError)
    @mock.patch('djanquiltdb.management.commands.move_shard_to_node.Command.post_execution')
    def test_post_execution_on_failure(self, mock_post_execution, mock_copy_data):
        """
        Case: Call the handle while move_data will raise an exception.
        Expected: post_execution called with succeeded=False.
        """
        self.command.source_shard = self.source_shard
        self.command.target_node = 'other'

        with self.assertRaises(DatabaseError):
            self.command.handle(**self.options)

        self.assertEqual(mock_copy_data.call_count, 1)
        mock_post_execution.assert_called_once_with(succeeded=False)

    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.acquire_advisory_lock', side_effect=DatabaseError)
    def test_handle_when_taking_the_lock_of_the_shard_fails(self, mock_acquire_lock):
        """
        Case: Call the handle while taking the exclusive lock of the source shard raises DatabaseError.
        Expected: DatabaseError is raised, and the shard keeps its state and its node, because pre_execution failed
                  before it put the shard in maintenance.
        """
        with self.assertRaises(DatabaseError):
            self.command.handle(**self.options)

        mock_acquire_lock.assert_called_once_with(key='shard_{}'.format(self.source_shard.id), shared=False)
        self.source_shard.refresh_from_db()
        self.assertEqual(self.source_shard.state, State.ACTIVE)
        self.assertEqual(self.source_shard.node_name, 'default')


class ClearGeneratedPrimaryKeyTestCase(SimpleTestCase):
    def test_a_child_of_multi_table_inheritance_loses_its_own_key_and_its_parent_link(self):
        """
        Case: The primary key of a DetailedReport, a child of Report with an auto-increment id, is cleared before the
              row is copied to another node.
        Expected: Both the id and the report_ptr_id parent link are cleared, because Django copies a parent link that is
                  still set back into the id when it saves the parent row.
        """
        report = DetailedReport(id=5, report_ptr_id=5)

        MoveCommand.clear_generated_primary_key(report)

        self.assertIsNone(report.id)
        self.assertIsNone(report.report_ptr_id)

    def test_a_primary_key_that_the_model_generates_is_kept(self):
        """
        Case: The primary key of a Flavour, whose UUID primary key the model generates, is cleared before the row is
              copied to another node.
        Expected: The UUID is kept, because it is the row's own key and not one that the database generates.
        """
        flavour = Flavour()
        flavour_id = flavour.id

        MoveCommand.clear_generated_primary_key(flavour)

        self.assertEqual(flavour.id, flavour_id)


class GetSourceShardTestCase(ShardingTestCase):
    def test_the_shard_is_read_on_the_primary_node(self):
        """
        Case: PRIMARY_DB_ALIAS is the other node, whose shard registry has a shard that the shard registry of the
              default node, which is active, does not have. Look up the source shard by its alias.
        Expected: The command returns the shard, because it reads the shard registry of the primary node, where it
                  saves the shard.
        """
        with use_shard(node_name='other', schema_name=PUBLIC_SCHEMA_NAME) as env:
            env.connection.cursor().execute(
                'INSERT INTO "{}" (id, alias, schema_name, node_name, state) VALUES (%s, %s, %s, %s, %s)'.format(
                    Shard._meta.db_table
                ),
                [9001, 'on_the_primary', 'on_the_primary_schema', 'other', State.ACTIVE],
            )

        with (
            override_sharding_setting('PRIMARY_DB_ALIAS', 'other'),
            use_shard(node_name='default', schema_name=PUBLIC_SCHEMA_NAME),
        ):
            shard = MoveCommand().get_source_shard('on_the_primary')

        self.assertEqual(shard.id, 9001)
