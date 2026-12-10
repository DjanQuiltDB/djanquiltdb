import copy
import os
import subprocess  # nosec
from tempfile import NamedTemporaryFile, TemporaryDirectory
from types import SimpleNamespace
from unittest import mock

from django.conf import settings
from django.core.exceptions import ValidationError
from django.core.management import CommandError, call_command
from django.db import DatabaseError, IntegrityError
from django.db.models.signals import post_delete, pre_delete
from django.test import override_settings

from djanquiltdb import ShardingMode
from djanquiltdb.collector import SimpleCollector
from djanquiltdb.db import connection
from djanquiltdb.decorators import override_sharding_setting
from djanquiltdb.management.commands.move_data_to_shard import Command as MoveCommand
from djanquiltdb.postgresql_backend.base import PUBLIC_SCHEMA_NAME
from djanquiltdb.utils import State, create_template_schema, use_shard
from djanquiltdb_tests import (
    ShardingTestCase,
    ShardingTransactionTestCase,
    skip_without_virtual_generated_column_support,
)
from djanquiltdb_tests.plugin_hooks import plugin_installed, recording_plugin
from djanquiltdb_tests.sql import CREATE_ALLUPPERCASE, DROP_ALLUPPERCASE
from example.models import (
    Cake,
    DetailedReport,
    Layer,
    MirroredUser,
    Note,
    Organization,
    OrganizationShard,
    Report,
    Shard,
    Statement,
    Suborganization,
    SuperType,
    Type,
    User,
)


class MoveCommandDeletingWithOnlyCollector(MoveCommand):
    """
    A subclass of move_data_to_shard whose delete_data calls the delete_data of the command with only the collector.
    """

    def delete_data(self, collector, pk_set):
        super().delete_data(collector)


class MoveDataToShardTransactionTestCase(ShardingTransactionTestCase):
    def setUp(self):
        super().setUp()

        create_template_schema()
        self.source_shard = Shard.objects.create(
            alias='court', node_name='default', schema_name='test_source', state=State.ACTIVE
        )
        self.target_shard = Shard.objects.create(
            alias='Curious Village', node_name='default', schema_name='test_target', state=State.ACTIVE
        )

        with use_shard(self.source_shard):
            self.organization = Organization.objects.create(name='Ace')
            self.organization_shard = OrganizationShard.objects.create(
                shard=self.source_shard, organization_id=self.organization.id, state=State.ACTIVE
            )
            self.type = Type.objects.create(name='student')
            self.user = User.objects.create(
                name='Luke', email='luke@layton.l15', type=self.type, organization=self.organization
            )

        self.options = [
            '--source-shard-alias',
            self.source_shard.alias,
            '--target-shard-alias',
            self.target_shard.alias,
            '--root-object-id',
            self.organization.pk,
            '--model-name',
            'example.organization',
            '--no-input',
            '--quiet',
        ]

    def _drop_generation_function(self):
        # CASCADE: cleanup may run while generated columns still depend on the function.
        connection.cursor().execute(DROP_ALLUPPERCASE)

    def _add_generated_column(self):
        connection.cursor().execute(CREATE_ALLUPPERCASE)
        self.addCleanup(self._drop_generation_function)

        for shard in (self.source_shard, self.target_shard):
            with use_shard(shard, active_only_schemas=False, lock=False) as env:
                env.connection.cursor().execute(
                    'ALTER TABLE "{t}" ADD COLUMN name_alluppercased TEXT '
                    'GENERATED ALWAYS AS (public.alluppercase(name)) STORED'.format(t=Organization._meta.db_table)
                )

    def test_moving_a_table_with_a_stored_generated_column(self):
        """
        Case: Move an organization with a table with a generated column.
        Expected: The move succeeds, the generated column functions correctly.
        """
        self._add_generated_column()

        call_command('move_data_to_shard', *map(str, self.options))

        with use_shard(self.target_shard, active_only_schemas=False, lock=False) as env:
            cursor = env.connection.cursor()
            cursor.execute(
                'SELECT name_alluppercased FROM "{t}" WHERE id = %s'.format(t=Organization._meta.db_table),
                [self.organization.pk],
            )
            self.assertEqual(cursor.fetchone(), ('ACE',))

    def _add_virtual_generated_column(self):
        for shard in (self.source_shard, self.target_shard):
            with use_shard(shard, active_only_schemas=False, lock=False) as env:
                env.connection.cursor().execute(
                    'ALTER TABLE "{t}" ADD COLUMN name_uppercased TEXT '
                    'GENERATED ALWAYS AS (upper(name)) VIRTUAL'.format(t=Organization._meta.db_table)
                )

    @skip_without_virtual_generated_column_support
    def test_moving_a_table_with_a_virtual_generated_column(self):
        """
        Case: Move a table with a virtual generated column.
        Expected: The move succeeds. The generated column functions correctly.
        """
        self._add_virtual_generated_column()

        call_command('move_data_to_shard', *map(str, self.options))

        with use_shard(self.target_shard, active_only_schemas=False, lock=False) as env:
            cursor = env.connection.cursor()
            cursor.execute(
                'SELECT name_uppercased FROM "{t}" WHERE id = %s'.format(t=Organization._meta.db_table),
                [self.organization.pk],
            )
            self.assertEqual(cursor.fetchone(), ('ACE',))

    def test_sequencer_on_same_node(self):
        """
        Case: Move an organization to another shard and make another organization afterwards.
        Expected: No id collision to occur.
        """
        call_command('move_data_to_shard', *map(str, self.options))

        with use_shard(self.source_shard):
            self.assertFalse(Organization.objects.all().exists())

        self.organization.refresh_from_db(using=self.target_shard)
        self.user.refresh_from_db(using=self.target_shard)

        with use_shard(self.target_shard):
            # make new organization and user, check if the id does not collide
            organization_new = Organization.objects.create(name='Scribblenauts')
            self.assertEqual(organization_new.id, self.organization.id + 1)

            user_new = User.objects.create(
                name='Jean Descole', email='jean@layton.l15', type=self.type, organization=organization_new
            )
            self.assertEqual(user_new.id, self.user.id + 1)

    def test_moving_a_multi_table_inheritance_child(self):
        """
        Case: Move an organization whose tree holds a multi-table inheritance child. That child's table has no `id`
              column; its primary key is the `report_ptr_id` parent link.
        Expected: Both the child's row and the parent row it inherits from land on the target shard, and both are gone
                  from the source.
        """
        with use_shard(self.source_shard):
            detailed_report = DetailedReport.objects.create(
                organization=self.organization, title='Puzzles', detail='One hundred and thirty five of them.'
            )

        call_command('move_data_to_shard', *map(str, self.options))

        with use_shard(self.source_shard):
            self.assertFalse(Report.objects.exists())
            self.assertFalse(DetailedReport.objects.exists())

        with use_shard(self.target_shard):
            self.assertEqual([report.pk for report in Report.objects.all()], [detailed_report.pk])
            self.assertEqual(
                [(report.pk, report.detail) for report in DetailedReport.objects.all()],
                [(detailed_report.pk, 'One hundred and thirty five of them.')],
            )

    def test_moving_through_a_proxy_of_a_sharded_model_moves_its_rows(self):
        """
        Case: A Cake is moved through ProxyCake, a proxy of the sharded model Cake.
        Expected: The Cake is in the target shard, and no longer in the source shard.
        """
        with use_shard(self.source_shard):
            cake = Cake.objects.create(name='Layer cake')

        self.move_through_a_proxy('example.proxycake', cake.pk)

        with use_shard(self.source_shard):
            self.assertFalse(Cake.objects.filter(pk=cake.pk).exists())

        with use_shard(self.target_shard):
            self.assertEqual(list(Cake.objects.filter(pk=cake.pk).values_list('name', flat=True)), ['Layer cake'])

    def move_through_a_proxy(self, model_name, root_object_id):
        call_command(
            'move_data_to_shard',
            '--source-shard-alias',
            self.source_shard.alias,
            '--target-shard-alias',
            self.target_shard.alias,
            '--root-object-id',
            str(root_object_id),
            '--model-name',
            model_name,
            '--no-input',
            '--quiet',
        )

    def test_moving_through_a_proxy_of_a_sharded_model_resets_the_sequence_of_its_table(self):
        """
        Case: A Cake is moved through ProxyCake, a proxy of the sharded model Cake, to a shard without Cakes. Then a
              Cake is created in the target shard.
        Expected: The new Cake gets the id after the id of the moved Cake.
        """
        with use_shard(self.source_shard):
            cake = Cake.objects.create(name='Layer cake')

        self.move_through_a_proxy('example.proxycake', cake.pk)

        with use_shard(self.target_shard):
            self.assertEqual(Cake.objects.create(name='Sponge cake').pk, cake.pk + 1)

    def test_moving_through_a_proxy_moves_a_row_that_the_collector_reaches_twice(self):
        """
        Case: Two Layers refer to each other through their foreign key to Layer. One of them is moved through
              ProxyLayer, a proxy of the sharded model Layer, so the collector reaches it as the root object and again
              through the foreign key of the other Layer.
        Expected: Both Layers are in the target shard, and no longer in the source shard.
        """
        with use_shard(self.source_shard):
            top = Layer.objects.create(name='top')
            bottom = Layer.objects.create(name='bottom', below=top)
            Layer.objects.filter(pk=top.pk).update(below=bottom)

        self.move_through_a_proxy('example.proxylayer', top.pk)

        with use_shard(self.source_shard):
            self.assertFalse(Layer.objects.exists())

        with use_shard(self.target_shard):
            self.assertCountEqual(Layer.objects.values_list('name', flat=True), ['top', 'bottom'])

    def test_moving_through_a_sharded_proxy_of_a_mirrored_model_moves_nothing(self):
        """
        Case: An OVERRIDE_SHARDING_MODE entry declares ProxyMirroredUser sharded, while the model that it is a proxy of,
              MirroredUser, is mirrored. A MirroredUser is moved through ProxyMirroredUser.
        Expected: The MirroredUser is left out of the move, so it stays as it was.
        """
        # The command looks up the mapping object by the id of the root object, so the MirroredUser gets the id of the
        # organization, which is the only id that has a mapping object.
        mirrored_user = MirroredUser.objects.create(id=self.organization.id, name='Luke', email='luke@layton.l5')
        override_sharding_mode = {
            **settings.QUILT_DB['OVERRIDE_SHARDING_MODE'],
            ('example', 'proxymirroreduser'): ShardingMode.SHARDED,
        }

        with override_sharding_setting('OVERRIDE_SHARDING_MODE', override_sharding_mode):
            self.move_through_a_proxy('example.proxymirroreduser', mirrored_user.pk)

        self.assertEqual(list(MirroredUser.objects.values_list('pk', flat=True)), [mirrored_user.pk])

    def _add_materialized_views(self):
        """
        Give both shards a materialized view over the organizations, a second one stacked on the first through a plain
        view, and a third one that is deliberately left unpopulated.
        """
        table = Organization._meta.db_table
        for shard in (self.source_shard, self.target_shard):
            with use_shard(shard, active_only_schemas=False, lock=False) as env:
                cursor = env.connection.cursor()
                cursor.execute('CREATE MATERIALIZED VIEW z_org_names AS SELECT id, name FROM "{t}"'.format(t=table))
                cursor.execute('CREATE VIEW m_org_bridge AS SELECT id, name FROM z_org_names')
                cursor.execute(
                    'CREATE MATERIALIZED VIEW a_names_upper AS SELECT id, upper(name) AS name FROM m_org_bridge'
                )
                cursor.execute(
                    'CREATE MATERIALIZED VIEW n_unpopulated AS SELECT id FROM "{t}" WITH NO DATA'.format(t=table)
                )

    def _stored_names(self, shard, view):
        with use_shard(shard, active_only_schemas=False, lock=False) as env:
            cursor = env.connection.cursor()
            cursor.execute('SELECT name FROM {}'.format(view))
            return [name for (name,) in cursor.fetchall()]

    def test_moving_data_refreshes_the_materialized_views_of_both_shards(self):
        """
        Case: Move an organization between two shards that each carry the set of views.
        Expected: The row leaves the source's stored views and arrives in the target's, including the stacked view. Both
                  deliberately unpopulated views stay unpopulated.
        """
        self._add_materialized_views()

        self.assertEqual(self._stored_names(self.source_shard, 'z_org_names'), ['Ace'])
        self.assertEqual(self._stored_names(self.target_shard, 'z_org_names'), [])

        call_command('move_data_to_shard', *map(str, self.options))

        self.assertEqual(self._stored_names(self.source_shard, 'z_org_names'), [])
        self.assertEqual(self._stored_names(self.source_shard, 'a_names_upper'), [])
        self.assertEqual(self._stored_names(self.target_shard, 'z_org_names'), ['Ace'])
        self.assertEqual(self._stored_names(self.target_shard, 'a_names_upper'), ['ACE'])

        for shard in (self.source_shard, self.target_shard):
            with use_shard(shard, active_only_schemas=False, lock=False) as env:
                self.assertNotIn('n_unpopulated', env.connection.get_populated_materialized_views())

    def organization_is_in(self, shard):
        with use_shard(shard, active_only_schemas=False, lock=False):
            return Organization.objects.filter(pk=self.organization.pk).exists()

    def move_with_a_plugin_that_records_its_hooks(self, options, command='move_data_to_shard'):
        """
        Moves the organization with the command while a plugin is installed whose hooks record when they run. Each
        record has the name of the hook, whether a transaction is open, whether the organization is in the target shard
        and in the source shard, and the primary keys of the moved organizations that the hook received. post_collect
        receives the collected rows, and the other hooks receive their primary keys, so both are recorded as primary
        keys.
        """
        calls = []

        def record(hook, command, rows_by_model=None):
            calls.append(
                (
                    hook,
                    connection.in_atomic_block,
                    self.organization_is_in(self.target_shard),
                    self.organization_is_in(self.source_shard),
                    rows_by_model and [getattr(row, 'pk', row) for row in rows_by_model[Organization]],
                )
            )

        plugin = recording_plugin(
            'move_data_to_shard',
            'move_context',
            ['post_collect', 'pre_copy', 'post_copy', 'pre_delete', 'post_delete'],
            record,
        )

        with plugin_installed(plugin):
            call_command(command, *map(str, options))

        return calls

    def test_the_hooks_of_a_plugin_run_around_the_copy_and_the_delete(self):
        """
        Case: The organization is moved while a plugin has every hook of move_data_to_shard.
        Expected: post_collect runs first, before the transaction of the move, and receives the collected rows. Inside
                  the transaction, move_context is entered, pre_copy runs before the copy, post_copy after it,
                  pre_delete before the delete from the source shard and post_delete after it, and move_context is
                  exited last. The other plain hooks receive the primary keys of the moved rows.
        """
        moved = [self.organization.pk]

        self.assertEqual(
            self.move_with_a_plugin_that_records_its_hooks(self.options),
            [
                ('post_collect', False, False, True, moved),
                ('enter move_context', True, False, True, None),
                ('pre_copy', True, False, True, moved),
                ('post_copy', True, True, True, moved),
                ('pre_delete', True, True, True, moved),
                ('post_delete', True, True, False, moved),
                ('exit move_context', True, True, False, None),
            ],
        )

    def test_the_delete_hooks_of_a_plugin_do_not_run_when_the_move_keeps_the_source_data(self):
        """
        Case: The organization is moved with --no-delete while a plugin has every hook of move_data_to_shard.
        Expected: post_collect, move_context, pre_copy and post_copy run as for any move, and pre_delete and
                  post_delete do not.
        """
        moved = [self.organization.pk]

        self.assertEqual(
            self.move_with_a_plugin_that_records_its_hooks([*self.options, '--no-delete']),
            [
                ('post_collect', False, False, True, moved),
                ('enter move_context', True, False, True, None),
                ('pre_copy', True, False, True, moved),
                ('post_copy', True, True, True, moved),
                ('exit move_context', True, True, True, None),
            ],
        )

    def test_the_delete_hooks_of_a_plugin_run_when_a_subclass_deletes_with_only_the_collector(self):
        """
        Case: The organization is moved with a subclass of the command whose delete_data calls the delete_data of the
              command with only the collector, while a plugin has every hook of move_data_to_shard.
        Expected: The organization is deleted from the source shard, and pre_delete and post_delete run around the
                  delete with the primary keys of the copied rows.
        """
        moved = [self.organization.pk]

        self.assertEqual(
            self.move_with_a_plugin_that_records_its_hooks(
                self.options, command=MoveCommandDeletingWithOnlyCollector()
            ),
            [
                ('post_collect', False, False, True, moved),
                ('enter move_context', True, False, True, None),
                ('pre_copy', True, False, True, moved),
                ('post_copy', True, True, True, moved),
                ('pre_delete', True, True, True, moved),
                ('post_delete', True, True, False, moved),
                ('exit move_context', True, True, False, None),
            ],
        )

    def test_the_delete_hooks_receive_the_copied_rows_that_django_does_not_collect_when_a_subclass_omits_pk_set(self):
        """
        Case: The organization has a Note, which the simple collector finds through its foreign key and Django's
              collector does not. The organization is moved with a subclass of the command whose delete_data calls the
              delete_data of the command with only Django's collector, while a plugin records the primary keys of the
              Notes that pre_delete and post_delete receive.
        Expected: pre_delete and post_delete receive the primary key of the copied Note.
        """
        with use_shard(self.source_shard):
            note = Note.objects.create(organization=self.organization, text='copied')

        received = []
        plugin = SimpleNamespace(
            move_data_to_shard=SimpleNamespace(
                pre_delete=lambda command, pk_set: received.append(('pre_delete', list(pk_set.get(Note, [])))),
                post_delete=lambda command, pk_set: received.append(('post_delete', list(pk_set.get(Note, [])))),
            )
        )

        with plugin_installed(plugin):
            call_command(MoveCommandDeletingWithOnlyCollector(), *map(str, self.options))

        self.assertEqual(received, [('pre_delete', [note.pk]), ('post_delete', [note.pk])])

    def test_delete_data_without_pk_set_raises_when_the_command_copied_nothing(self):
        """
        Case: delete_data is called with only a collector on a command that has not moved anything.
        Expected: A TypeError is raised, and the organization stays in the source shard.
        """
        command = MoveCommand()
        command.source_shard = self.source_shard
        command.quiet = True

        with use_shard(self.source_shard):
            collector = SimpleCollector(connection=connection)
            collector.collect([Organization.objects.get(pk=self.organization.pk)])

        with self.assertRaises(TypeError):
            command.delete_data(collector)

        self.assertTrue(self.organization_is_in(self.source_shard))

    def test_a_row_that_a_hook_leaves_out_is_not_deleted_when_a_subclass_omits_pk_set(self):
        """
        Case: The organization has a Report, which Django's collector finds through its foreign key with
              on_delete=CASCADE. The organization is moved with a subclass of the command whose delete_data calls the
              delete_data of the command with only Django's collector, while a plugin's post_collect hook removes the
              Report from the collected rows.
        Expected: The move fails with an IntegrityError and changes nothing: the Report is not deleted although
                  Django's collector found it, because it was not copied.
        """
        with use_shard(self.source_shard):
            Report.objects.create(organization=self.organization, title='Puzzles')

        with self.assertRaises(IntegrityError):
            self.move_with_a_plugin_that_leaves_out(
                Report, self.options, command=MoveCommandDeletingWithOnlyCollector()
            )

        self.assertFalse(self.organization_is_in(self.target_shard))
        self.assertTrue(self.organization_is_in(self.source_shard))

        with use_shard(self.source_shard):
            self.assertEqual(list(Report.objects.values_list('title', flat=True)), ['Puzzles'])

    def move_with_a_plugin_that_leaves_out(self, model, options, command='move_data_to_shard'):
        """
        Moves the organization with the command while a plugin is installed whose post_collect hook removes every
        collected row of the model.
        """
        plugin = SimpleNamespace(
            move_data_to_shard=SimpleNamespace(post_collect=lambda command, data: data[model].clear())
        )

        with plugin_installed(plugin):
            call_command(command, *map(str, options))

    def notes_in(self, shard):
        with use_shard(shard, active_only_schemas=False, lock=False):
            return list(Note.objects.values_list('text', flat=True))

    def assert_a_note_that_a_hook_leaves_out_stays_in_the_source_shard(self, options):
        with use_shard(self.source_shard):
            Note.objects.create(organization=self.organization, text='left out')

        self.move_with_a_plugin_that_leaves_out(Note, options)

        self.assertTrue(self.organization_is_in(self.target_shard))
        self.assertFalse(self.organization_is_in(self.source_shard))
        self.assertEqual(self.notes_in(self.target_shard), [])
        self.assertEqual(self.notes_in(self.source_shard), ['left out'])

    def test_a_row_that_a_hook_leaves_out_is_neither_copied_nor_deleted(self):
        """
        Case: The organization has a Note, which the simple collector finds through its foreign key. The organization is
              moved while a plugin's post_collect hook removes the Note from the collected rows. Django's collector,
              which finds the rows to delete, does not follow the foreign key of a Note.
        Expected: The organization moves, and the Note is not copied to the target shard and stays in the source shard.
        """
        self.assert_a_note_that_a_hook_leaves_out_stays_in_the_source_shard(self.options)

    def test_a_row_that_a_hook_leaves_out_is_not_deleted_by_the_reused_collector(self):
        """
        Case: As above, but with --reuse-simple-collector-for-delete, so the collector that found the rows to copy also
              deletes them.
        Expected: The organization moves, and the Note is not copied to the target shard and stays in the source shard.
        """
        self.assert_a_note_that_a_hook_leaves_out_stays_in_the_source_shard(
            [*self.options, '--reuse-simple-collector-for-delete']
        )

    def test_a_move_fails_when_a_row_that_a_hook_leaves_out_refers_to_a_moved_row(self):
        """
        Case: The organization has a Report, whose foreign key to it has a database constraint. The organization is
              moved while a plugin's post_collect hook removes the Report from the collected rows.
        Expected: The move fails with an IntegrityError and changes nothing: the Report is not deleted although it was
                  not copied, so the organization that it refers to cannot be deleted either.
        """
        with use_shard(self.source_shard):
            Report.objects.create(organization=self.organization, title='Puzzles')

        with self.assertRaises(IntegrityError):
            self.move_with_a_plugin_that_leaves_out(Report, self.options)

        self.assertFalse(self.organization_is_in(self.target_shard))
        self.assertTrue(self.organization_is_in(self.source_shard))

        with use_shard(self.source_shard):
            self.assertEqual(list(Report.objects.values_list('title', flat=True)), ['Puzzles'])

    def test_the_delete_hooks_of_a_plugin_run_with_the_delete_signals_disconnected(self):
        """
        Case: A pre_delete and a post_delete receiver are connected for Note. The organization, which has a Note, is
              moved while a plugin's post_delete hook deletes the Notes from the source shard through the ORM, as the
              pghistory plugin deletes the moved events.
        Expected: The Note is deleted from the source shard, and neither receiver is called.
        """
        with use_shard(self.source_shard):
            Note.objects.create(organization=self.organization, text='moved')

        def delete_the_notes(command, pk_set):
            with use_shard(command.source_shard, active_only_schemas=False, lock=False):
                Note.objects.filter(pk__in=pk_set[Note]).delete()

        receiver = mock.Mock()
        pre_delete.connect(receiver, sender=Note)
        post_delete.connect(receiver, sender=Note)
        self.addCleanup(pre_delete.disconnect, receiver, sender=Note)
        self.addCleanup(post_delete.disconnect, receiver, sender=Note)

        plugin = SimpleNamespace(move_data_to_shard=SimpleNamespace(post_delete=delete_the_notes))

        with plugin_installed(plugin):
            call_command('move_data_to_shard', *map(str, self.options))

        self.assertEqual(self.notes_in(self.source_shard), [])
        self.assertEqual(self.notes_in(self.target_shard), ['moved'])
        receiver.assert_not_called()


class MoveDataToShardTestCase(ShardingTestCase):
    maxDiff = None

    def setUp(self):
        super().setUp()

        create_template_schema()
        self.source_shard = Shard.objects.create(
            alias='Curious Village', node_name='default', schema_name='test_source', state=State.ACTIVE
        )
        self.target_shard = Shard.objects.create(
            alias='Court', node_name='default', schema_name='test_target', state=State.ACTIVE
        )

        with use_shard(self.source_shard):
            self.super = SuperType.objects.create(name='Character')

            self.type_1 = Type.objects.create(name='Professor', super=self.super)
            self.type_2 = Type.objects.create(name='Child', super=self.super)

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

            self.type_3 = Type.objects.create(name='Attorney', super=self.super)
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
            self.cake_1 = Cake.objects.create(name='Butter cake')
            self.cake_2 = Cake.objects.create(name='Chocolate cake')
            self.cake_3 = Cake.objects.create(name='Sponge cake')
            self.cake_4 = Cake.objects.create(name='Coffee cake')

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
            Organization: {self.organization_1},
            Suborganization: {self.suborganization},
            User: {self.user_1, self.user_2},
            Statement: {self.statement_1, self.statement_2},
            self.user_cake_model: {self.user_cake_1, self.user_cake_2, self.user_cake_3},
        }

        self.leftover_data = {
            Organization: {
                self.organization_2,
                self.organization_3,
            },
            Suborganization: {},
            User: {
                self.user_3,
                self.user_4,
            },
            Statement: {
                self.statement_3,
                self.statement_4,
                self.statement_5,
            },
            self.user_cake_model: {
                self.user_cake_4,
            },
        }

        self.pk_set = self.get_pk_set_from_data(self.data)

        self.command = MoveCommand()
        self.command.quiet = True
        self.command.source_shard = self.source_shard
        self.command.target_shard = self.target_shard
        self.command.model_name = 'example.organization'
        self.command.root_object_id = self.organization_1.pk
        self.command.old_source_state = {}

        self.options = {
            'source_shard_alias': self.source_shard.alias,
            'target_shard_alias': self.target_shard.alias,
            'root_object_id': self.command.root_object_id,
            'model_name': self.command.model_name,
            'reuse_simple_collector_for_delete': False,
            'no_input': True,
            'quiet': True,
        }

    def _should_check_constraints(self, connection):
        # Some of the test artifacts will be constraint non compliant. Do not check for constraints during teardown.
        return False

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

    def get_pk_set_from_data(self, data):
        return {model: [instance.pk for instance in instances] for model, instances in data.items()}

    def test(self):
        """
        Case: Move an organization to another shard using the move_data_to_shard command.
        Expected: Only that organization and all associated data (so no suborganizations) to be moved over.
        Note: System test
        """
        call_command('move_data_to_shard', *self.format_options_to_args())

        with use_shard(self.source_shard):
            # Check if all the leftover data is still on this shard
            for model, instances in self.leftover_data.items():
                self.assertCountEqual(model.objects.all(), instances)

            # And if all the data that we moved is not on this shard anymore
            for model, instances in self.data.items():
                self.assertFalse(model.objects.filter(id__in=[x.id for x in instances]).exists())

            # Refresh the organization to make sure that it really exists on this shard (refresh would error if the
            # object does not exist anymore in the shard)
            self.organization_2.refresh_from_db()
            self.organization_3.refresh_from_db()

        with use_shard(self.target_shard):
            # Check if all the data that we moved is on the new shard
            for model, instances in self.data.items():
                self.assertCountEqual(model.objects.all(), instances)

            # And that it didn't copy the data that we didn't want to move
            for model, instances in self.leftover_data.items():
                self.assertFalse(model.objects.filter(id__in=[x.id for x in instances]).exists())

            # Check if the content is still intact, due to escaping and what not.
            self.assertEqual(Statement.objects.get(id=self.statement_1.id).content, "'Luke'!")
            self.assertEqual(Statement.objects.get(id=self.statement_2.id).content, 'Try to; solve this "puzzle."')

        # Refresh the organization to make sure that it really exists on this shard (refresh would error if the
        # object does not exist anymore in the shard)
        self.organization_1.refresh_from_db(using=self.target_shard)

    def test_no_delete(self):
        """
        Case: Move an organization to another shard using the move_data_to_shard command while providing --no-delete.
        Expected: Only that organization and all associated data (so no suborganizations) to be moved over and the
                  moved data still exists on the old shard.
        Note: System test
        """
        self.options['no_delete'] = True
        call_command('move_data_to_shard', *self.format_options_to_args())

        with use_shard(self.source_shard):
            # Check if all the initial data is still on the source shard
            for model, instances in self.data.items():
                self.assertCountEqual(model.objects.all(), list(instances) + list(self.leftover_data[model]))

        with use_shard(self.target_shard):
            # Check if all the data that we moved is on the new shard
            for model, instances in self.data.items():
                self.assertCountEqual(model.objects.all(), instances)

            # And that it didn't copy the data that we didn't want to move
            for model, instances in self.leftover_data.items():
                self.assertFalse(model.objects.filter(id__in=[x.id for x in instances]).exists())

    def test_multiple_objects(self):
        """
        Case: Move an organization to another shard using an altered move_data_to_shard command,
              which takes suborganizations into account.
        Expected: The organization, it's suborganization and all associated data to be moved over.
        Note: System test
        """
        self.options['reuse_simple_collector_for_delete'] = True

        class AlteredCommand(MoveCommand):
            def get_objects(self, shard):
                objects = super().get_objects(shard)
                for obj in copy.copy(objects):
                    objects.extend(obj.get_all_descendants())
                return objects

        AlteredCommand().handle(**self.options)

        with use_shard(self.source_shard):
            self.assertCountEqual(Organization.objects.all(), [self.organization_3])
            self.assertFalse(Suborganization.objects.all().exists())
            self.assertCountEqual(User.objects.all(), [self.user_4])
            self.assertCountEqual(Statement.objects.all(), [self.statement_4, self.statement_5])
            self.organization_3.refresh_from_db()

        with use_shard(self.target_shard):
            self.assertCountEqual(Organization.objects.all(), [self.organization_1, self.organization_2])
            self.assertCountEqual(Suborganization.objects.all(), [self.suborganization])
            self.assertCountEqual(User.objects.all(), [self.user_1, self.user_2, self.user_3])
            self.assertCountEqual(Statement.objects.all(), [self.statement_1, self.statement_2, self.statement_3])

        self.organization_1.refresh_from_db(using=self.target_shard)
        self.organization_2.refresh_from_db(using=self.target_shard)

    @mock.patch(
        'djanquiltdb.management.commands.move_data_to_shard.Command.copy_data_stream', side_effect=DatabaseError
    )
    def test_failure_on_move(self, mock_copy_data_stream):
        """
        Case: Call move_data_to_shard command, and let it fail during move_data.
        Expected: Transaction to be rolled back, no data moved or lost.
        Note: System test
        """
        with self.assertRaises(DatabaseError):
            self.command.handle(**self.options)

        with use_shard(self.source_shard):
            # Fails at the moment: The data is not removed from the source yet.
            self.assertCountEqual(
                Organization.objects.all(), [self.organization_1, self.organization_2, self.organization_3]
            )
            self.assertCountEqual(Suborganization.objects.all(), [self.suborganization])
            self.assertCountEqual(User.objects.all(), [self.user_1, self.user_2, self.user_3, self.user_4])
            self.assertCountEqual(
                Statement.objects.all(),
                [self.statement_1, self.statement_2, self.statement_3, self.statement_4, self.statement_5],
            )

        with use_shard(self.target_shard):
            self.assertFalse(Organization.objects.all().exists())
            self.assertFalse(Suborganization.objects.all().exists())
            self.assertFalse(User.objects.all().exists())
            self.assertFalse(Statement.objects.all().exists())

        self.assertTrue(mock_copy_data_stream.called)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.confirm_data_integrity', return_value=False)
    def test_failure_on_integrity(self, mock_confirm_data_integrity):
        """
        Case: Call move_data_to_shard command, and let it fail during confirm_data_integrity.
        Expected: Transaction to be rolled back, no data moved or lost.
        Note: System test
        """
        with self.assertRaises(IntegrityError):
            self.command.handle(**self.options)

        with use_shard(self.source_shard):
            # Fails at the moment: The data is not removed from the source yet.
            self.assertCountEqual(
                Organization.objects.all(), [self.organization_1, self.organization_2, self.organization_3]
            )
            self.assertCountEqual(Suborganization.objects.all(), [self.suborganization])
            self.assertCountEqual(User.objects.all(), [self.user_1, self.user_2, self.user_3, self.user_4])
            self.assertCountEqual(
                Statement.objects.all(),
                [self.statement_1, self.statement_2, self.statement_3, self.statement_4, self.statement_5],
            )

        with use_shard(self.target_shard):
            self.assertFalse(Organization.objects.all().exists())
            self.assertFalse(Suborganization.objects.all().exists())
            self.assertFalse(User.objects.all().exists())
            self.assertFalse(Statement.objects.all().exists())

        # confirm_data_integrity was mocked to return False, so copy_data_stream wouldn't have been called
        # The test verifies that data integrity check failed and transaction was rolled back
        self.assertTrue(mock_confirm_data_integrity.called)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.delete_data', side_effect=DatabaseError)
    def test_failure_on_delete(self, mock_delete_data):
        """
        Case: Call move_data_to_shard command, and let it fail during delete_data.
        Expected: Transaction to be rolled back, no data moved or lost.
        Note: System test
        """
        with self.assertRaises(DatabaseError):
            self.command.handle(**self.options)

        with use_shard(self.source_shard):
            # Fails at the moment: The data is not removed from the source yet.
            self.assertCountEqual(
                Organization.objects.all(), [self.organization_1, self.organization_2, self.organization_3]
            )
            self.assertCountEqual(Suborganization.objects.all(), [self.suborganization])
            self.assertCountEqual(User.objects.all(), [self.user_1, self.user_2, self.user_3, self.user_4])
            self.assertCountEqual(
                Statement.objects.all(),
                [self.statement_1, self.statement_2, self.statement_3, self.statement_4, self.statement_5],
            )

        with use_shard(self.target_shard):
            self.assertFalse(Organization.objects.all().exists())
            self.assertFalse(Suborganization.objects.all().exists())
            self.assertFalse(User.objects.all().exists())
            self.assertFalse(Statement.objects.all().exists())

        self.assertTrue(mock_delete_data.called)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_target_shard')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.pre_execution')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_objects')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_data_collector')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.reset_sequencers')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.copy_data')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.confirm_data_integrity')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.delete_data')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.refresh_materialized_views')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.post_execution')
    def test_handle(
        self,
        mock_post_execution,
        mock_refresh_materialized_views,
        mock_delete_data,
        mock_confirm,
        mock_copy_data,
        mock_reset_sequencers,
        mock_get_data_collector,
        mock_get_objects,
        mock_pre_execution,
        mock_get_target_shard,
    ):
        """
        Case: Call the handle.
        Expected: All sub-functions to be called with the correct arguments.
        """
        data = {Statement: [self.statement_1, self.statement_2]}  # Dummy data
        pk_set = self.get_pk_set_from_data(data)

        mock_get_target_shard.return_value = self.target_shard
        mock_get_objects.return_value = self.organization_1

        mock_get_data_collector_value = mock.Mock()
        mock_get_data_collector_value.data = data
        mock_get_data_collector.return_value = mock_get_data_collector_value

        self.command.handle(**self.options)

        mock_get_target_shard.assert_called_once_with(options=self.options)
        mock_get_objects.assert_called_once_with(self.source_shard)
        self.assertEqual(mock_pre_execution.call_count, 1)
        mock_get_data_collector.assert_any_call(objects=self.organization_1)
        mock_get_data_collector.assert_any_call(objects=self.organization_1, use_original_collector=True)
        mock_copy_data.assert_called_once_with(pk_set=pk_set)
        mock_reset_sequencers.assert_called_once_with(data=data)
        mock_confirm.assert_called_once_with(
            pk_set=pk_set, model_fields=mock_copy_data.return_value, options=self.options
        )
        mock_delete_data.assert_called_once_with(collector=mock_get_data_collector_value, pk_set=pk_set)
        mock_refresh_materialized_views.assert_called_once_with()
        mock_post_execution.assert_called_once_with(succeeded=True)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_target_shard')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.pre_execution')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_objects')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_data_collector')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.reset_sequencers')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.copy_data')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.confirm_data_integrity')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.delete_data')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.refresh_materialized_views')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.post_execution')
    def test_handle_reuse_data(
        self,
        mock_post_execution,
        mock_refresh_materialized_views,
        mock_delete_data,
        mock_confirm,
        mock_copy_data,
        mock_reset_sequencers,
        mock_get_data_collector,
        mock_get_objects,
        mock_pre_execution,
        mock_get_target_shard,
    ):
        """
        Case: Call the handle with reuse_simple_collector_for_delete set to True.
        Expected: All sub-functions to be called with the correct arguments.
                  Which are the same as the test_handle above, except the move_data function is only called once.
        """
        data = {Statement: [self.statement_1, self.statement_2]}  # Dummy data
        pk_set = self.get_pk_set_from_data(data)

        mock_get_target_shard.return_value = self.target_shard
        mock_get_objects.return_value = self.organization_1

        mock_get_data_collector_value = mock.Mock()
        mock_get_data_collector_value.data = data
        mock_get_data_collector.return_value = mock_get_data_collector_value

        options = self.options
        options['reuse_simple_collector_for_delete'] = True
        self.command.handle(**self.options)

        mock_get_target_shard.assert_called_once_with(options=self.options)
        mock_get_objects.assert_called_once_with(self.source_shard)
        self.assertEqual(mock_pre_execution.call_count, 1)
        mock_get_data_collector.assert_called_once_with(objects=self.organization_1)
        mock_copy_data.assert_called_once_with(pk_set=pk_set)
        mock_confirm.assert_called_once_with(
            pk_set=pk_set, model_fields=mock_copy_data.return_value, options=self.options
        )
        mock_delete_data.assert_called_once_with(collector=mock_get_data_collector_value, pk_set=pk_set)
        self.assertEqual(mock_post_execution.call_count, 1)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_target_shard')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.pre_execution')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_objects')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_data_collector')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.reset_sequencers')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.copy_data')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.confirm_data_integrity')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.delete_data')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.refresh_materialized_views')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.post_execution')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.print')
    def test_handle_no_delete(
        self,
        mock_print,
        mock_post_execution,
        mock_refresh_materialized_views,
        mock_delete_data,
        mock_confirm,
        mock_copy_data,
        mock_reset_sequencers,
        mock_get_data_collector,
        mock_get_objects,
        mock_pre_execution,
        mock_get_target_shard,
    ):
        """
        Case: Call the handle while providing --no-delete.
        Expected: All sub-functions to be called with the correct arguments, but `delete_data` not called
        """
        data = {Statement: [self.statement_1, self.statement_2]}  # Dummy data
        pk_set = self.get_pk_set_from_data(data)

        mock_get_target_shard.return_value = self.target_shard
        mock_get_objects.return_value = self.organization_1

        mock_get_data_collector_value = mock.Mock()
        mock_get_data_collector_value.data = data
        mock_get_data_collector.return_value = mock_get_data_collector_value

        self.options['no_delete'] = True
        self.command.handle(**self.options)

        mock_get_target_shard.assert_called_once_with(options=self.options)
        mock_get_objects.assert_called_once_with(self.source_shard)
        self.assertEqual(mock_pre_execution.call_count, 1)
        mock_get_data_collector.assert_any_call(objects=self.organization_1)
        mock_copy_data.assert_called_once_with(pk_set=pk_set)
        mock_reset_sequencers.assert_called_once_with(data=data)
        mock_confirm.assert_called_once_with(
            pk_set=pk_set, model_fields=mock_copy_data.return_value, options=self.options
        )
        self.assertFalse(mock_delete_data.called)
        mock_post_execution.assert_called_once_with(succeeded=True)

        mock_print.assert_any_call('Skipped deleting data from the source shard.')

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_target_shard')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.pre_execution')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_objects')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_data_collector')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.reset_sequencers')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.copy_data')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.confirm_data_integrity')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.delete_data')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.refresh_materialized_views')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.post_execution')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.print')
    def test_handle_keep_validating_files(
        self,
        mock_print,
        mock_post_execution,
        mock_refresh_materialized_views,
        mock_delete_data,
        mock_confirm,
        mock_copy_data,
        mock_reset_sequencers,
        mock_get_data_collector,
        mock_get_objects,
        mock_pre_execution,
        mock_get_target_shard,
    ):
        """
        Case: Call the handle while providing --keep-validation-files.
        Expected: All sub-functions to be called with the correct arguments.
                  mock_confirm called with keep_validation_files=True
        """
        data = {Statement: [self.statement_1, self.statement_2]}  # Dummy data
        pk_set = self.get_pk_set_from_data(data)

        mock_get_target_shard.return_value = self.target_shard
        mock_get_objects.return_value = self.organization_1

        mock_get_data_collector_value = mock.Mock()
        mock_get_data_collector_value.data = data
        mock_get_data_collector.return_value = mock_get_data_collector_value

        self.options['keep_validation_files'] = True
        self.command.handle(**self.options)

        mock_get_target_shard.assert_called_once_with(options=self.options)
        mock_get_objects.assert_called_once_with(self.source_shard)
        self.assertEqual(mock_pre_execution.call_count, 1)
        mock_get_data_collector.assert_any_call(objects=self.organization_1)
        mock_copy_data.assert_called_once_with(pk_set=pk_set)
        mock_reset_sequencers.assert_called_once_with(data=data)
        mock_confirm.assert_called_once_with(
            pk_set=pk_set, model_fields=mock_copy_data.return_value, options=self.options
        )
        mock_delete_data.assert_called_once_with(collector=mock_get_data_collector_value, pk_set=pk_set)
        self.assertEqual(mock_post_execution.call_count, 1)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_target_shard')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.pre_execution')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_objects')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.get_data_collector')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.reset_sequencers')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.copy_data')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.confirm_data_integrity')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.delete_data')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.refresh_materialized_views')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.post_execution')
    def test_handle_trans_node(
        self,
        mock_post_execution,
        mock_refresh_materialized_views,
        mock_delete_data,
        mock_confirm,
        mock_copy_data,
        mock_reset_sequencers,
        mock_get_data_collector,
        mock_get_objects,
        mock_pre_execution,
        mock_get_target_shard,
    ):
        """
        Case: Call the handle for data living on one node, and a target that lives on another.
        Expected: ValidationError raised, and no data selected or moved.
        """
        create_template_schema('other')
        target_shard = Shard.objects.create(
            alias='Grass', node_name='other', schema_name='test_target', state=State.ACTIVE
        )

        mock_get_target_shard.return_value = target_shard

        with self.assertRaisesMessage(
            ValidationError,
            'The source shard Curious Village(default|test_source) and target shard '
            'Grass(other|test_target) are on different database nodes. This command does not '
            'work across nodes.Move data to a shard on the same node as the source, then use '
            'the move_shard_to_node command to migrate the data to a different node.',
        ):
            self.command.handle(**self.options)

        mock_get_target_shard.assert_called_once_with(options=self.options)
        mock_pre_execution.assert_not_called()
        mock_get_objects.assert_not_called()
        mock_get_data_collector.assert_not_called()
        mock_reset_sequencers.assert_not_called()
        mock_copy_data.assert_not_called()
        mock_confirm.assert_not_called()
        mock_delete_data.assert_not_called()
        mock_post_execution.assert_not_called()

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.transaction_for_nodes')
    def test_handle_transaction(self, mock_transaction_for_nodes):
        """
        Case: Call the handle.
        Expected: transaction_for_nodes to be used with the correct node names as argument.
        """
        self.command.handle(**self.options)

        mock_transaction_for_nodes.assert_called_once_with(nodes=['default'])

    def test_get_objects(self):
        """
        Case: Call get_objects.
        Expected: The correct objects to be returned.
        """
        self.assertEqual(self.command.get_objects(shard=self.source_shard), [self.organization_1])

    def test_get_objects_that_are_not_sharded(self):
        """
        Case: Call get_objects for model that is not sharded.
        Expected: CommandError raised.
        """
        self.command.model_name = 'example.type'
        self.command.root_object_id = self.type_1.id
        with self.assertRaises(CommandError):
            self.command.get_objects(shard=self.source_shard)

    def test_get_shard(self):
        """
        Case: Call get_shard.
        Expected: The correct shard object to be returned.
        """
        self.assertEqual(self.command.get_shard(alias='Curious Village'), self.source_shard)

    def test_get_shard_for_nonexistent_model(self):
        """
        Case: Call get_shard with an nonexistent alias.
        Expected: CommandError to be raised.
        """
        with self.assertRaises(CommandError):
            self.command.get_shard(alias='void')

    def test_get_shard_for_mirrored_model(self):
        """
        Case: Call get_shard with an alias to a mirrored model.
        Expected: CommandError to be raised.
        """
        with self.assertRaises(CommandError):
            self.command.get_shard(alias='type')

    def test_get_target_shard(self):
        """
        Case: Call get_target_shard with options.
        Expected: The shard for the target_shard_alias option to be returned.
        """
        self.assertEqual(self.command.get_target_shard(options={'target_shard_alias': 'Court'}), self.target_shard)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.SimpleCollector.collect')
    def test_get_data_collector(self, mock_collect):
        """
        Case: Call get_data_collector using the simple collector.
        Expected: SimpleCollector.collect() called.
        """
        self.command.get_data_collector(objects=[self.organization_1])
        mock_collect.assert_called_once_with([self.organization_1])

    def test_get_data_collector_result(self):
        """
        Case: Call get_data_collector using the simple collector and check the data attribute
        Expected: A dict with the correct data to be returned, with only sharded models and no mirrored models
        """
        collector = self.command.get_data_collector(objects=[self.organization_1])
        self.assertEqual(collector.data, self.data)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.NestedObjects.collect')
    def test_get_data_collector_nested_collector(self, mock_collect):
        """
        Case: Call get_data, with use_original_collector set to True.
        Expected: NestedObjects.collect() called
        """
        self.command.get_data_collector(objects=[self.organization_1], use_original_collector=True)
        mock_collect.assert_called_once_with([self.organization_1])

    def test_get_data_collector_nested_collector_result(self):
        """
        Case: Call get_data_collector using Django's NestedCollector and check the data attribute
        Expected: A dict with the incorrect data to be returned, with only organization and suborganization,
                  NestedCollector is unreliable, hence we have a collector of our own.
        """
        collector = self.command.get_data_collector(objects=[self.organization_1], use_original_collector=True)
        self.assertEqual(collector.data, {Organization: {self.organization_1}, Suborganization: {self.suborganization}})

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.csv.reader')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.copy_data_stream')
    def test_move_data(self, mock_copy_data_stream, mock_csv_reader):
        """
        Case: Call move_data.
        Expected: copy_data_stream to be called twice for each model (one for export, one for import).
        """
        self.command.copy_data(pk_set=self.pk_set)

        # Since a cursor object is given, we cannot assert the calls specifically.
        self.assertEqual(mock_copy_data_stream.call_count, len(self.data) * 2)
        self.assertEqual(mock_csv_reader.call_count, len(self.data.keys()))  # Once for each model

    def test_move_data_return_value(self):
        """
        Case: Call move_data.
        Expected: A dict with <model>:'<field>,<field>,<etc>' to be returned.
        """
        self.assertEqual(
            self.command.copy_data(pk_set=self.pk_set),
            {
                Organization: '"id","name","created_at"',
                Suborganization: '"id","child_id","parent_id"',
                User: '"id","password","last_login","name","email","created_at","is_staff","is_active",'
                '"organization_id","type_id"',
                Statement: '"id","content","offset","user_id"',
                self.user_cake_model: '"id","user_id","cake_id"',
            },
        )

    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.reset_sequence')
    def test_reset_sequencers(self, mock_reset_sequence):
        """
        Case: Call reset_sequencers
        Expected: reset_sequence on the connection to be called with the correct model list.
        """
        self.command.reset_sequencers(data=self.data)
        self.assertCountEqual(
            mock_reset_sequence.call_args[1]['model_list'],
            [User, Statement, Organization, Suborganization, self.user_cake_model],
        )

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command._sort', return_value='sorted_file')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.filecmp.cmp', return_value=True)
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.copy_data_stream')
    def test_validate_data_integrity(self, mock_copy_data_stream, mock_filecmp, mock_sort):
        """
        Case: Call validate_data_integrity.
        Expected: copy_data_stream to be called for each model for both shards, and compare_files called with file
                  paths.
        """
        self.command.source_shard = self.source_shard
        self.command.target_shard = self.target_shard
        self.assertTrue(
            self.command.validate_data_integrity(pk_set=self.pk_set, model_fields=mock.Mock(), temp_dir=None)
        )
        # Since a cursor object is given, we cannot assert the calls specifically.
        self.assertEqual(mock_copy_data_stream.call_count, len(self.data) * 2)
        # We cannot specifically assert the filecmp call, since the given arguments are randomly named temp files
        self.assertEqual(mock_filecmp.call_count, 1)
        self.assertEqual(mock_sort.call_count, 2)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.validate_data_integrity')
    def test_confirm_data_integrity(self, mock_validate):
        """
        Case: Call confirm_data_integrity.
        Expected: validate_data_integrity to be called.
        """
        self.command.source_shard = self.source_shard
        self.command.target_shard = self.target_shard

        self.assertTrue(self.command.confirm_data_integrity(pk_set=self.pk_set, model_fields=mock.Mock(), options={}))

        self.assertEqual(mock_validate.call_count, 1)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command._sort', mock.Mock())
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.filecmp.cmp', mock.Mock())
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.copy_data_stream')
    def test_data_integrity_file_cleanup(self, mock_copy_data_stream):
        """
        Case: Call data_integrity, with keep_validation_files=False.
        Expected: The temporary directory to be removed, and so too all the files in it.
        """
        self.command.source_shard = self.source_shard
        self.command.target_shard = self.target_shard
        self.command.confirm_data_integrity(pk_set=self.pk_set, model_fields=mock.Mock(), options={})

        (_, _, temp_file), _ = mock_copy_data_stream.call_args

        self.assertFalse(os.path.isfile(temp_file.name))
        self.assertFalse(os.path.isdir(os.path.dirname(temp_file.name)))

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command._sort', mock.Mock())
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.filecmp.cmp', mock.Mock())
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.copy_data_stream')
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.print')
    def test_data_integrity_file_keep(self, mock_print, mock_copy_data_stream):
        """
        Case: Call data_integrity, with keep_validation_files=True.
        Expected: No temporary directory created, temporary files to remain after conclusion.
                  Correct print message called
        """
        self.command.source_shard = self.source_shard
        self.command.target_shard = self.target_shard
        self.command.confirm_data_integrity(
            pk_set=self.pk_set, model_fields=mock.Mock(), options={'keep_validation_files': True}
        )

        temp_files = set([temp_file for (_, _, temp_file), _ in mock_copy_data_stream.call_args_list])

        # Temp files should still exist
        for temp_file in temp_files:
            self.assertTrue(os.path.isfile(temp_file.name))
            os.remove(temp_file.name)  # Cleanup :)

        # There should be two files, one source, one target
        self.assertEqual(len(temp_files), 2)

        self.assertEqual(mock_print.call_count, 1)
        mock_print.assert_called_once_with(
            'Validation artifacts can be found in: {}'.format(os.path.dirname(temp_file.name))
        )

    def fake_copy_data_stream(self, cursor, sql, file_obj):
        """
        Always write the same content to the file, but in a random order.
        """
        from random import shuffle

        lines = list(range(0, 42))
        shuffle(lines)
        # Check if file_obj is in binary mode
        if hasattr(file_obj, 'mode') and 'b' in file_obj.mode:
            for line in lines:
                file_obj.write('{}\n'.format(line).encode('utf-8'))
        else:
            for line in lines:
                file_obj.write('{}\n'.format(line))

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.copy_data_stream')
    def test_data_integrity_unsorted(self, mock_copy_data_stream):
        """
        Case: Call data_integrity, with an assurance the copy_export produced their contents out of order
        Expected:
        """
        mock_copy_data_stream.side_effect = self.fake_copy_data_stream

        self.command.source_shard = self.source_shard
        self.command.target_shard = self.target_shard
        self.assertTrue(self.command.confirm_data_integrity(pk_set=self.pk_set, model_fields=mock.Mock(), options={}))

    def fake_subsystem_run(self, *args, **kwargs):
        """
        Call subsystem.run() with an unavailable shell command as first argument.
        """
        arguments = args[0]
        arguments[0] = 'unavailable_command'
        return self.original_run(arguments, **kwargs)

    def test_no_sort_command_available(self):
        """
        Case: Call _sort while the sort command is replace with an unavailable command
        Expected: UserWarning raised with the correct message.
        Note: We cannot uninstall or fake the native 'sort' shell command of course. So we replace the call.
              Do the same for subprocess.Popen for python 3.4
        """
        if hasattr(subprocess, 'run'):
            self.original_run = subprocess.run  # have a reference to the original before mocking it.
            with mock.patch(
                'djanquiltdb.management.commands.move_data_to_shard.subprocess.run', side_effect=self.fake_subsystem_run
            ):
                with self.assertRaises(CommandError):
                    self.command._sort('file')
        else:
            self.original_run = subprocess.Popen  # have a reference to the original before mocking it.
            with mock.patch(
                'djanquiltdb.management.commands.move_data_to_shard.subprocess.Popen',
                side_effect=self.fake_subsystem_run,
            ):
                with self.assertRaises(CommandError):
                    self.command._sort('file')

    def subsystem_sleep(self, *args, **kwargs):
        """
        Check if a timeout argument has been given, then reduce it (so the test doesn't take so long to run).
        Call subsystem.run() with a command that will trigger the timeout.
        """
        self.assertIsNotNone(kwargs.get('timeout'))
        kwargs['timeout'] = 1
        return self.original_run(['sleep', '2'], **kwargs)

    def test_sort_command_timeout(self):
        """
        Case: Call _sort while the sort command is replace with a command that will timeout.
        Expected: TimeoutExpired raised.
        Note: Since subprocess.run does not exist in python 3.4 it will can Popen instead.
        """
        if not hasattr(subprocess, 'run'):
            self.skipTest('Python 3.4 does not support subprocess.run')

        with self.assertRaises(subprocess.TimeoutExpired):
            self.original_run = subprocess.run  # have a reference to the original before mocking it.
            with mock.patch(
                'djanquiltdb.management.commands.move_data_to_shard.subprocess.run', side_effect=self.subsystem_sleep
            ):
                self.command._sort('file')

    def test_sort_call(self):
        """
        Case: Call command._sort, with subprocess.run and subprocess.Popen mocked
        Expected: subprocess.run or subprocess.Popen called with arguments for the sort command.
                  Sorted file name to be returned
        Note: Since subprocess.run does not exist in python 3.4 it will can Popen instead.
        """
        if hasattr(subprocess, 'run'):
            with mock.patch('djanquiltdb.management.commands.move_data_to_shard.subprocess.run') as mock_run:
                result = self.command._sort('file')
                mock_run.assert_called_once_with(
                    ['sort', 'file', '-o', 'file-sorted'], shell=False, check=True, timeout=60
                )
        else:
            with mock.patch('djanquiltdb.management.commands.move_data_to_shard.subprocess.Popen') as mock_popen:
                result = self.command._sort('file')
                mock_popen.assert_called_once_with(['sort', 'file', '-o', 'file-sorted'])

        self.assertEqual(result, 'file-sorted')

    def test_sort_failure_raises_command_error(self):
        """
        Case: The external sort exits nonzero, here because the file to sort does not exist.
        Expected: CommandError instead of a raw CalledProcessError traceback.
        """
        with self.assertRaises(CommandError):
            self.command._sort('/nonexistent/file')

    def test_sort(self):
        """
        Case: Call command._sort targeting a temporary file
        Expect: The temporary file to be sorted
        """
        with TemporaryDirectory() as temp_dir:
            with NamedTemporaryFile(dir=temp_dir, delete=False) as temp_file:
                temp_file.write(b'B\nA\n')

            resulting_file_name = self.command._sort(temp_file.name)

            self.assertEqual(resulting_file_name, '{}-sorted'.format(temp_file.name))

            with open(resulting_file_name) as f:
                self.assertEqual(f.read(), 'A\nB\n')

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.post_execution')
    @mock.patch(
        'djanquiltdb.management.commands.move_data_to_shard.Command.pre_execution',
        side_effect=DatabaseError('node hiccup'),
    )
    def test_a_failure_while_entering_maintenance_still_restores_state(self, mock_pre, mock_post):
        """
        Case: pre_execution fails while putting the mapping objects into maintenance.
        Expected: The error surfaces and post_execution(succeeded=False) still runs, restoring whatever states were
                  already flipped.
        """
        with self.assertRaises(DatabaseError):
            self.command.handle(**self.options)

        mock_post.assert_called_once_with(succeeded=False)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.disable_signals')
    def test_delete_data(self, mock_disable_signals):
        """
        Case: Call delete_data.
        Expected: The delete method of the collector will be called with pre_delete and post_delete
                  disconnected: the copy on the target shard still references whatever external
                  resources the handlers would clean up.
        """
        mock_collector = mock.Mock(data={})

        self.command.source_shard = self.source_shard
        self.command.delete_data(collector=mock_collector, pk_set={})
        mock_collector.delete.assert_called_once_with()

        mock_disable_signals.assert_called_once_with([pre_delete, post_delete])

    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard'})
    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.acquire_advisory_lock')
    def test_pre_execution_non_mapping(self, mock_acquire_lock):
        """
        Case: Call pre_execution without a mapping_model.
        Expected: The source shard to be put into maintenance, old state saved.
        """
        self.command.old_source_state = None
        self.source_shard.state = State.ACTIVE
        self.source_shard.save()

        self.command.pre_execution(root_objects=[self.organization_1])

        self.source_shard.refresh_from_db()
        self.assertEqual(self.source_shard.state, State.MAINTENANCE)
        self.assertEqual(self.command.old_shard_state, State.ACTIVE)

        mock_acquire_lock.assert_called_once_with(key='shard_{}'.format(self.source_shard.id), shared=False)

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.acquire_advisory_lock')
    def test_pre_execution_with_mapping(self, mock_acquire_lock):
        """
        Case: Call pre_execution with a mapping_model.
        Expected: The organization's mapping object to be put into maintenance, old state saved, and the lock of its
                  mapping value taken on each of the two nodes.
        """
        self.command.pre_execution(root_objects=[self.organization_1])

        self.organization_shard1.refresh_from_db()
        self.assertEqual(self.organization_shard1.state, State.MAINTENANCE)
        self.assertEqual(self.command.old_source_state, {self.organization_1.id: State.ACTIVE})
        self.assertEqual(
            mock_acquire_lock.call_args_list,
            [mock.call(key='mapping_{}'.format(self.organization_1.id), shared=False)] * 2,
        )

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.acquire_advisory_lock')
    def test_pre_execution_with_mapping_multiple_objects(self, mock_acquire_lock):
        """
        Case: Call pre_execution with a mapping_model and multiple objects.
        Expected: The organization's mapping objects to be put into maintenance, old state saved.
        """
        self.command.pre_execution(root_objects=[self.organization_1, self.organization_2])

        self.organization_shard1.refresh_from_db()
        self.organization_shard2.refresh_from_db()

        self.assertEqual(self.organization_shard1.state, State.MAINTENANCE)
        self.assertEqual(self.organization_shard2.state, State.MAINTENANCE)
        self.assertEqual(
            self.command.old_source_state, {self.organization_1.id: State.ACTIVE, self.organization_2.id: State.ACTIVE}
        )

        mock_acquire_lock.assert_any_call(key='mapping_{}'.format(self.organization_1.id), shared=False)
        mock_acquire_lock.assert_any_call(key='mapping_{}'.format(self.organization_2.id), shared=False)

    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard'})
    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.release_advisory_lock')
    def test_post_execution_non_mapping(self, mock_release_lock):
        """
        Case: Call post_execution without a mapping_model.
        Expected: The source shard's state to be restored.
        """
        self.command.old_shard_state = State.ACTIVE
        self.source_shard.state = State.MAINTENANCE
        self.source_shard.save()

        self.command.post_execution(succeeded=True)

        self.source_shard.refresh_from_db()
        self.assertEqual(self.source_shard.state, State.ACTIVE)
        mock_release_lock.assert_called_once_with(key='shard_{}'.format(self.source_shard.id), shared=False)

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.release_advisory_lock')
    def test_post_execution_with_mapping(self, mock_release_lock):
        """
        Case: Call post_execution with a mapping_model.
        Expected: The organization's mapping object's state to be restored and the lock to be released on each of the
                  two nodes, and the shard to be moved as well.
        """
        self.command.old_source_state[self.command.root_object_id] = State.ACTIVE
        self.organization_shard1.state = State.MAINTENANCE
        self.organization_shard1.save(update_fields=['state'])
        self.assertEqual(self.organization_shard1.shard, self.source_shard)

        self.command.post_execution(succeeded=True)

        self.organization_shard1.refresh_from_db()
        self.assertEqual(self.organization_shard1.state, State.ACTIVE)
        self.assertEqual(self.organization_shard1.shard, self.target_shard)

        self.assertEqual(
            mock_release_lock.call_args_list,
            [mock.call(key='mapping_{}'.format(self.organization_1.id), shared=False)] * 2,
        )

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    @mock.patch('djanquiltdb.postgresql_backend.base.DatabaseWrapper.release_advisory_lock')
    def test_post_execution_with_mapping_multiple_objects(self, mock_release_lock):
        """
        Case: Call post_execution with a mapping_model and multiple objects, where one of the original states was in
              maintenance.
        Expected: The organization's mapping object's state to be restored and the shards to be moved as well.
        """
        self.command.old_source_state = {
            self.organization_1.id: State.ACTIVE,
            self.organization_2.id: State.ACTIVE,
            self.organization_3.id: State.MAINTENANCE,
        }
        OrganizationShard.objects.update(state=State.MAINTENANCE)  # Put all mapping models in maintenance

        self.assertEqual(self.organization_shard1.shard, self.source_shard)
        self.assertEqual(self.organization_shard2.shard, self.source_shard)
        self.assertEqual(self.organization_shard3.shard, self.source_shard)

        self.command.post_execution(succeeded=True)

        self.organization_shard1.refresh_from_db()
        self.organization_shard2.refresh_from_db()
        self.organization_shard3.refresh_from_db()

        self.assertEqual(self.organization_shard1.state, State.ACTIVE)
        self.assertEqual(self.organization_shard2.state, State.ACTIVE)
        self.assertEqual(self.organization_shard3.state, State.MAINTENANCE)

        self.assertEqual(self.organization_shard1.shard, self.target_shard)
        self.assertEqual(self.organization_shard2.shard, self.target_shard)
        self.assertEqual(self.organization_shard3.shard, self.target_shard)

        mock_release_lock.assert_any_call(key='mapping_{}'.format(self.organization_1.id), shared=False)
        mock_release_lock.assert_any_call(key='mapping_{}'.format(self.organization_2.id), shared=False)
        mock_release_lock.assert_any_call(key='mapping_{}'.format(self.organization_3.id), shared=False)

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    def test_post_execution_restores_every_mapping_object_when_the_first_release_raises(self):
        """
        Case: Call post_execution with a mapping_model for two mapping objects in maintenance, while the first release
              of an advisory lock raises DatabaseError.
        Expected: Both mapping objects have their old state and the target shard, the lock of each of the two mapping
                  values is released on each of the two nodes, and the DatabaseError is raised.
        """
        self.command.old_source_state = {self.organization_1.id: State.ACTIVE, self.organization_2.id: State.ACTIVE}
        OrganizationShard.objects.update(state=State.MAINTENANCE)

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

        self.organization_shard1.refresh_from_db()
        self.organization_shard2.refresh_from_db()

        self.assertEqual(self.organization_shard1.state, State.ACTIVE)
        self.assertEqual(self.organization_shard2.state, State.ACTIVE)
        self.assertEqual(self.organization_shard1.shard, self.target_shard)
        self.assertEqual(self.organization_shard2.shard, self.target_shard)
        self.assertEqual(
            released_keys,
            ['mapping_{}'.format(self.organization_1.id)] * 2 + ['mapping_{}'.format(self.organization_2.id)] * 2,
        )

    @override_settings(
        QUILT_DB={'MAPPING_MODEL': 'example.models.OrganizationShard', 'SHARD_CLASS': 'example.models.Shard'}
    )
    def test_post_execution_raises_the_error_of_the_first_release_when_every_release_raises(self):
        """
        Case: Call post_execution with a mapping_model for two mapping objects in maintenance, while every release of
              an advisory lock raises a DatabaseError with its own number.
        Expected: Each of the four releases is tried, and the DatabaseError of the first release is raised.
        """
        self.command.old_source_state = {self.organization_1.id: State.ACTIVE, self.organization_2.id: State.ACTIVE}
        OrganizationShard.objects.update(state=State.MAINTENANCE)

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

        self.assertEqual(len(released_keys), 4)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.copy_data', side_effect=DatabaseError)
    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.post_execution')
    def test_post_execution_on_failure(self, mock_post_execution, mock_copy_data):
        """
        Case: Call the handle while move_data will raise an exception.
        Expected: post_execution called with succeeded=False.
        """
        with self.assertRaises(DatabaseError):
            self.command.handle(**self.options)

        self.assertEqual(mock_copy_data.call_count, 1)
        mock_post_execution.assert_called_once_with(succeeded=False)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.Command.copy_data', side_effect=DatabaseError)
    def test_no_change_on_failure(self, mock_copy_data):
        """
        Case: Call the handle while move_data will raise an exception.
        Expected: Mapping object not altered.
        """
        with self.assertRaises(DatabaseError):
            self.command.handle(**self.options)

        self.organization_shard1.refresh_from_db()
        self.assertEqual(self.organization_shard1.shard, self.source_shard)
        self.assertEqual(mock_copy_data.call_count, 1)

    @mock.patch('djanquiltdb.management.commands.move_data_to_shard.SimpleCollector')
    def test_get_data_collector_mirrored_models(self, mock_collector):
        """
        Case: Have the collector return mirrored models
        Expected: Only sharded models are in the collector's data, and mirrored models are removed from the data
        """

        class FakeCollector(SimpleCollector):
            def collect(self, objs, *args, **kwargs):
                obj = objs[0]
                self.data = {User: {obj}, Type: {obj.type}}

        mock_collector.side_effect = FakeCollector
        collector = self.command.get_data_collector(objects=[self.user_1])
        self.assertEqual(collector.data, {User: {self.user_1}})


class GetShardTestCase(ShardingTestCase):
    def test_the_shard_is_read_on_the_primary_node(self):
        """
        Case: PRIMARY_DB_ALIAS is the other node, whose shard registry has a shard that the shard registry of the
              default node, which is active, does not have. Look up the shard by its alias.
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
            shard = MoveCommand.get_shard('on_the_primary')

        self.assertEqual(shard.id, 9001)
