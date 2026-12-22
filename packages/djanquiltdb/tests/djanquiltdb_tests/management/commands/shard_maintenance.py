import json
import time
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from unittest import mock

from django.core.exceptions import ValidationError
from django.core.management import CommandError, call_command
from django.db import connections
from django.test import override_settings

from djanquiltdb.maintenance import acquire_exclusive_lock_of_shard, release_exclusive_lock_of_shard
from djanquiltdb.management.commands.shard_maintenance import Command
from djanquiltdb.models import MappingQuerySet
from djanquiltdb.postgresql_backend.base import DatabaseWrapper
from djanquiltdb.postgresql_backend.utils import LockCursorWrapperMixin
from djanquiltdb.utils import (
    State,
    StateException,
    acquire_exclusive_lock_of_mapping_value_on_every_node,
    create_template_schema,
    release_exclusive_lock_of_mapping_value_on_every_node,
    use_shard_for,
)
from djanquiltdb_tests import ShardingTestCase, ShardingTransactionTestCase
from example.models import OrganizationShard, Shard


class ShardMaintenanceCommandTestMixin:
    """
    Creates three shards, alpha and gamma on the node 'default' and beta on the node 'other', each with a mapping
    object, and a fourth mapping object on alpha. Gamma and the second mapping object of alpha are in maintenance
    already, as if someone put them there by hand. The mapping objects of the mapping values 1 to 4 have the slugs acme,
    globex, initech and umbrella, which is the lookup field. Each test gets a directory of its own for the record file.
    """

    def setUp(self):
        super().setUp()

        create_template_schema('default')
        create_template_schema('other')

        self.alpha = Shard.objects.create(
            alias='alpha', node_name='default', schema_name='alpha_schema', state=State.ACTIVE
        )
        self.beta = Shard.objects.create(alias='beta', node_name='other', schema_name='beta_schema', state=State.ACTIVE)
        self.gamma = Shard.objects.create(
            alias='gamma', node_name='default', schema_name='gamma_schema', state=State.MAINTENANCE
        )

        self.mapping_1 = OrganizationShard.objects.create(
            shard=self.alpha, organization_id=1, slug='acme', state=State.ACTIVE
        )
        self.mapping_2 = OrganizationShard.objects.create(
            shard=self.alpha, organization_id=2, slug='globex', state=State.MAINTENANCE
        )
        self.mapping_3 = OrganizationShard.objects.create(
            shard=self.beta, organization_id=3, slug='initech', state=State.ACTIVE
        )
        self.mapping_4 = OrganizationShard.objects.create(
            shard=self.gamma, organization_id=4, slug='umbrella', state=State.ACTIVE
        )

        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.record_path = Path(directory.name) / 'maintenance.json'

    def shard_maintenance(self, *args):
        """
        Runs the shard_maintenance command with ``args``, the record file and --noinput, and returns what it wrote.
        """
        stdout = StringIO()
        call_command('shard_maintenance', *args, '--record', str(self.record_path), '--noinput', stdout=stdout)
        return stdout.getvalue()

    def shard_maintenance_with_answers(self, *args, answers):
        """
        Runs the shard_maintenance command with ``args`` and the record file, without --noinput, and gives ``answers``
        to its questions in order. Returns the questions that it asked.
        """
        with mock.patch('builtins.input', side_effect=answers) as mock_input:
            call_command('shard_maintenance', *args, '--record', str(self.record_path), stdout=StringIO())

        return [call.args[0] for call in mock_input.call_args_list]

    def read_record(self):
        return json.loads(self.record_path.read_text())

    def count_exclusive_advisory_locks(self):
        """
        Returns the number of exclusive advisory locks that sessions hold in the test databases of both nodes.
        """
        count = 0

        for node_name in ('default', 'other'):
            with connections[node_name].cursor() as cursor:
                cursor.execute(
                    'SELECT count(*) FROM pg_locks WHERE locktype = %s AND mode = %s AND database = '
                    '(SELECT oid FROM pg_database WHERE datname = current_database())',
                    ['advisory', 'ExclusiveLock'],
                )
                count += cursor.fetchone()[0]

        return count

    def states(self):
        """
        Returns the state of each shard by alias and of each mapping object by mapping value.
        """
        return {
            **dict(Shard.objects.values_list('alias', 'state')),
            **dict(OrganizationShard.objects.values_list('organization_id', 'state')),
        }


class ShardMaintenanceCommandTestCase(ShardMaintenanceCommandTestMixin, ShardingTestCase):
    def test_on_all_puts_every_active_shard_and_mapping_object_into_maintenance(self):
        """
        Case: Run `shard_maintenance on --all`.
        Expected: Every shard and every mapping object is in maintenance. The record lists the shards and mapping
                  objects that were active, and leaves out gamma and the second mapping object of alpha, which were in
                  maintenance already.
        """
        self.shard_maintenance('on', '--all')

        self.assertEqual(
            self.states(),
            {
                'alpha': State.MAINTENANCE,
                'beta': State.MAINTENANCE,
                'gamma': State.MAINTENANCE,
                1: State.MAINTENANCE,
                2: State.MAINTENANCE,
                3: State.MAINTENANCE,
                4: State.MAINTENANCE,
            },
        )
        self.assertEqual(
            self.read_record(),
            {
                'shards': [self.alpha.id, self.beta.id],
                'mappings': [self.mapping_1.id, self.mapping_3.id, self.mapping_4.id],
            },
        )

    def test_off_restores_what_on_recorded_and_removes_the_record(self):
        """
        Case: Run `shard_maintenance on --all`, then `shard_maintenance off` with its record.
        Expected: Everything that was active is active again. Gamma and the second mapping object of alpha, which were
                  in maintenance before, stay in maintenance. The record file is gone.
        """
        self.shard_maintenance('on', '--all')
        self.shard_maintenance('off')

        self.assertEqual(
            self.states(),
            {
                'alpha': State.ACTIVE,
                'beta': State.ACTIVE,
                'gamma': State.MAINTENANCE,
                1: State.ACTIVE,
                2: State.MAINTENANCE,
                3: State.ACTIVE,
                4: State.ACTIVE,
            },
        )
        self.assertFalse(self.record_path.exists())

    def test_on_shard_puts_the_shard_and_its_mapping_objects_into_maintenance(self):
        """
        Case: Run `shard_maintenance on --shard alpha`.
        Expected: Alpha and its mapping objects are in maintenance, beta and its mapping object are still active, and
                  the record lists alpha and its first mapping object.
        """
        self.shard_maintenance('on', '--shard', 'alpha')

        self.assertEqual(
            self.states(),
            {
                'alpha': State.MAINTENANCE,
                'beta': State.ACTIVE,
                'gamma': State.MAINTENANCE,
                1: State.MAINTENANCE,
                2: State.MAINTENANCE,
                3: State.ACTIVE,
                4: State.ACTIVE,
            },
        )
        self.assertEqual(self.read_record(), {'shards': [self.alpha.id], 'mappings': [self.mapping_1.id]})

    def test_on_mapping_puts_only_the_mapping_object_into_maintenance(self):
        """
        Case: Run `shard_maintenance on --mapping 3`.
        Expected: The mapping object of the mapping value 3 is in maintenance and its shard beta is still active. The
                  record lists only that mapping object.
        """
        self.shard_maintenance('on', '--mapping', '3')

        self.assertEqual(self.states()['beta'], State.ACTIVE)
        self.assertEqual(self.states()[3], State.MAINTENANCE)
        self.assertEqual(self.read_record(), {'shards': [], 'mappings': [self.mapping_3.id]})

    def test_on_that_changes_nothing_leaves_no_record(self):
        """
        Case: Run `shard_maintenance on --shard gamma`, whose shard is in maintenance already, after putting its mapping
              object into maintenance too.
        Expected: Nothing changes, and no record file is left behind, since there is nothing to turn off.
        """
        OrganizationShard.objects.filter(pk=self.mapping_4.pk).update(state=State.MAINTENANCE)

        output = self.shard_maintenance('on', '--shard', 'gamma')

        self.assertFalse(self.record_path.exists())
        self.assertIn('Nothing was put into maintenance', output)

    def test_on_refuses_a_record_that_exists(self):
        """
        Case: Run `shard_maintenance on --all` while the record file exists.
        Expected: CommandError, nothing is put into maintenance and the record file is unchanged.
        """
        self.record_path.write_text('{"shards": [1], "mappings": []}')
        states = self.states()

        with self.assertRaisesMessage(CommandError, 'exists already'):
            self.shard_maintenance('on', '--all')

        self.assertEqual(self.states(), states)
        self.assertEqual(self.record_path.read_text(), '{"shards": [1], "mappings": []}')

    def test_on_refuses_an_unknown_shard_alias(self):
        """
        Case: Run `shard_maintenance on --shard alpha delta`, where no shard has the alias delta.
        Expected: CommandError that names delta, nothing is put into maintenance and no record file is written.
        """
        states = self.states()

        with self.assertRaisesMessage(CommandError, "'delta'"):
            self.shard_maintenance('on', '--shard', 'alpha', 'delta')

        self.assertEqual(self.states(), states)
        self.assertFalse(self.record_path.exists())

    def test_on_refuses_an_unknown_mapping_value(self):
        """
        Case: Run `shard_maintenance on --mapping 1 99`, where no mapping object has the mapping value 99.
        Expected: CommandError that names 99, nothing is put into maintenance and no record file is written.
        """
        states = self.states()

        with self.assertRaisesMessage(CommandError, "'99'"):
            self.shard_maintenance('on', '--mapping', '1', '99')

        self.assertEqual(self.states(), states)
        self.assertFalse(self.record_path.exists())

    def test_on_refuses_a_mapping_value_that_the_mapping_field_cannot_read(self):
        """
        Case: Run `shard_maintenance on --mapping 1 acme`, where the mapping field is an integer field, which cannot
              read acme.
        Expected: CommandError that names acme, nothing is put into maintenance and no record file is written.
        """
        states = self.states()

        with self.assertRaisesMessage(CommandError, "No mapping object has the mapping value 'acme'."):
            self.shard_maintenance('on', '--mapping', '1', 'acme')

        self.assertEqual(self.states(), states)
        self.assertFalse(self.record_path.exists())

    def test_on_refuses_a_mapping_value_that_the_mapping_field_rejects_as_invalid(self):
        """
        Case: Run `shard_maintenance on --mapping acme`, while the lookup of the mapping object raises ValidationError,
              as a UUIDField does for a value that is not a UUID.
        Expected: CommandError that names acme, and no record file is written.
        """
        with (
            mock.patch.object(
                MappingQuerySet, 'for_target', side_effect=ValidationError('“acme” is not a valid UUID.')
            ),
            self.assertRaisesMessage(CommandError, "No mapping object has the mapping value 'acme'."),
        ):
            self.shard_maintenance('on', '--mapping', 'acme')

        self.assertFalse(self.record_path.exists())

    def test_on_needs_a_selection(self):
        """
        Case: Run `shard_maintenance on` without --shard, --mapping or --all.
        Expected: CommandError, and no record file is written.
        """
        with self.assertRaisesMessage(CommandError, '--all'):
            self.shard_maintenance('on')

        self.assertFalse(self.record_path.exists())

    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard', 'PRIMARY_DB_ALIAS': 'default'})
    def test_mapping_needs_a_mapping_model(self):
        """
        Case: Run `shard_maintenance on --mapping 1` in a project without a mapping model.
        Expected: CommandError, and no record file is written.
        """
        with self.assertRaisesMessage(CommandError, 'MAPPING_MODEL'):
            self.shard_maintenance('on', '--mapping', '1')

        self.assertFalse(self.record_path.exists())

    def test_on_asks_for_confirmation(self):
        """
        Case: Run `shard_maintenance on --all` without --noinput, and answer anything but yes.
        Expected: Nothing is put into maintenance and no record file is written.
        """
        states = self.states()

        with mock.patch('builtins.input', return_value='no'):
            call_command('shard_maintenance', 'on', '--all', '--record', str(self.record_path), stdout=StringIO())

        self.assertEqual(self.states(), states)
        self.assertFalse(self.record_path.exists())

    def test_off_asks_for_confirmation(self):
        """
        Case: Run `shard_maintenance on --all`, then `shard_maintenance off` without --noinput, and answer anything but
              yes.
        Expected: Everything stays in maintenance and the record is unchanged.
        """
        self.shard_maintenance('on', '--all')
        states = self.states()
        record = self.read_record()

        with mock.patch('builtins.input', return_value='no'):
            call_command('shard_maintenance', 'off', '--record', str(self.record_path), stdout=StringIO())

        self.assertEqual(self.states(), states)
        self.assertEqual(self.read_record(), record)

    def test_on_names_each_lock_before_it_takes_it(self):
        """
        Case: Run `shard_maintenance on --shard alpha`.
        Expected: The output names the shard and each mapping value before the command takes its lock, so that an
                  operator sees what the command waits for.
        """
        output = self.shard_maintenance('on', '--shard', 'alpha')

        self.assertIn("Taking the lock of shard 'alpha'", output)
        self.assertIn("Taking the lock of mapping value '1'", output)
        self.assertIn("Taking the lock of mapping value '2'", output)

    def test_on_names_the_command_that_restores_the_record(self):
        """
        Case: Run `shard_maintenance on --shard alpha`.
        Expected: The output ends with the command line of shard_maintenance off that restores what the record lists.
        """
        output = self.shard_maintenance('on', '--shard', 'alpha')

        self.assertTrue(
            output.endswith(f'Run shard_maintenance off --record {self.record_path} to restore them.\n'), output
        )

    def test_quiet_writes_nothing(self):
        """
        Case: Run `shard_maintenance on --all --quiet`.
        Expected: The command writes nothing, and puts everything into maintenance.
        """
        output = self.shard_maintenance('on', '--all', '--quiet')

        self.assertEqual(output, '')
        self.assertEqual(set(self.states().values()), {State.MAINTENANCE})

    def test_off_shard_restores_that_shard_and_rewrites_the_record(self):
        """
        Case: Run `shard_maintenance on --all`, then `shard_maintenance off --shard alpha`.
        Expected: Alpha and its recorded mapping object are active again, beta and the other mapping objects stay in
                  maintenance, and the record still lists beta and the mapping objects of beta and gamma.
        """
        self.shard_maintenance('on', '--all')
        self.shard_maintenance('off', '--shard', 'alpha')

        self.assertEqual(
            self.states(),
            {
                'alpha': State.ACTIVE,
                'beta': State.MAINTENANCE,
                'gamma': State.MAINTENANCE,
                1: State.ACTIVE,
                2: State.MAINTENANCE,
                3: State.MAINTENANCE,
                4: State.MAINTENANCE,
            },
        )
        self.assertEqual(
            self.read_record(), {'shards': [self.beta.id], 'mappings': [self.mapping_3.id, self.mapping_4.id]}
        )

    def test_off_mapping_restores_only_that_mapping_object(self):
        """
        Case: Run `shard_maintenance on --all`, then `shard_maintenance off --mapping 3`.
        Expected: The mapping object of 3 is active again, its shard beta stays in maintenance, and the record lists
                  everything else that on recorded.
        """
        self.shard_maintenance('on', '--all')
        self.shard_maintenance('off', '--mapping', '3')

        self.assertEqual(self.states()[3], State.ACTIVE)
        self.assertEqual(self.states()['beta'], State.MAINTENANCE)
        self.assertEqual(
            self.read_record(),
            {'shards': [self.alpha.id, self.beta.id], 'mappings': [self.mapping_1.id, self.mapping_4.id]},
        )

    def test_shard_shorthand(self):
        """
        Case: Run `shard_maintenance on -s alpha`.
        Expected: The same as --shard alpha: alpha and its mapping objects are in maintenance.
        """
        self.shard_maintenance('on', '-s', 'alpha')

        self.assertEqual(self.read_record(), {'shards': [self.alpha.id], 'mappings': [self.mapping_1.id]})

    def test_mapping_shorthand(self):
        """
        Case: Run `shard_maintenance on -m 3`.
        Expected: The same as --mapping 3: only the mapping object of the mapping value 3 is in maintenance.
        """
        self.shard_maintenance('on', '-m', '3')

        self.assertEqual(self.read_record(), {'shards': [], 'mappings': [self.mapping_3.id]})

    def test_on_lookup_puts_only_the_mapping_object_into_maintenance(self):
        """
        Case: Run `shard_maintenance on --lookup initech`, the slug of the mapping value 3, and
              `shard_maintenance on -l` with another record.
        Expected: The mapping object of initech is in maintenance and its shard beta is still active. The record lists
                  only that mapping object.
        """
        self.shard_maintenance('on', '--lookup', 'initech')

        self.assertEqual(self.states()['beta'], State.ACTIVE)
        self.assertEqual(self.states()[3], State.MAINTENANCE)
        self.assertEqual(self.read_record(), {'shards': [], 'mappings': [self.mapping_3.id]})

        self.shard_maintenance('off')
        self.shard_maintenance('on', '-l', 'initech')

        self.assertEqual(self.read_record(), {'shards': [], 'mappings': [self.mapping_3.id]})

    def test_on_refuses_an_unknown_lookup_value(self):
        """
        Case: Run `shard_maintenance on --lookup acme hooli`, where no mapping object has the slug hooli.
        Expected: CommandError that names hooli, nothing is put into maintenance and no record file is written.
        """
        states = self.states()

        with self.assertRaisesMessage(CommandError, "No mapping object has the lookup value 'hooli'."):
            self.shard_maintenance('on', '--lookup', 'acme', 'hooli')

        self.assertEqual(self.states(), states)
        self.assertFalse(self.record_path.exists())

    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard', 'PRIMARY_DB_ALIAS': 'default'})
    def test_lookup_needs_a_mapping_model(self):
        """
        Case: Run `shard_maintenance on --lookup acme` in a project without a mapping model.
        Expected: CommandError, and no record file is written.
        """
        with self.assertRaisesMessage(CommandError, 'MAPPING_MODEL'):
            self.shard_maintenance('on', '--lookup', 'acme')

        self.assertFalse(self.record_path.exists())

    def test_messages_name_a_mapping_object_by_its_lookup_value_and_its_mapping_value(self):
        """
        Case: Run `shard_maintenance on --lookup initech`, and then `shard_maintenance off`.
        Expected: Both name the mapping object by its slug, followed by its mapping value 3, since the lookup field is
                  another field than the mapping field. The line of the lock names the mapping value, which the lock
                  has in its name.
        """
        output = self.shard_maintenance('on', '--lookup', 'initech')

        self.assertIn("Taking the lock of mapping value '3'", output)
        self.assertIn("Mapping object of 'initech' (3) is in maintenance.", output)

        output = self.shard_maintenance('off')

        self.assertIn("Mapping object of 'initech' (3) is active.", output)

    def test_messages_name_a_mapping_object_by_its_mapping_value_when_the_mapping_field_is_the_lookup_field(self):
        """
        Case: Make organization_id, the mapping field, the lookup field of OrganizationShard, and run
              `shard_maintenance on --mapping 3`, and then `shard_maintenance off`.
        Expected: Both name the mapping object by its mapping value 3 alone, since the lookup value is the mapping
                  value.
        """
        with mock.patch.object(OrganizationShard, 'lookup_field', ('organization_id',)):
            output_of_on = self.shard_maintenance('on', '--mapping', '3')
            output_of_off = self.shard_maintenance('off')

        self.assertIn("Mapping object of '3' is in maintenance.", output_of_on)
        self.assertIn("Mapping object of '3' is active.", output_of_off)

    def test_on_lookup_of_a_slug_that_a_production_and_a_test_organization_share(self):
        """
        Case: Add a test organization with the slug acme on beta, and run `shard_maintenance on -l acme,True`, then
              `shard_maintenance off`, and `shard_maintenance on -l slug=acme,is_test_tenant=1` on a new record.
        Expected: Each time, only the test organization goes into maintenance, and the production acme stays active.
                  The output names the test organization as 'acme,True', which -l reads back.
        """
        test_organization_acme = OrganizationShard.objects.create(
            shard=self.beta, organization_id=6, slug='acme', is_test_tenant=True, state=State.ACTIVE
        )

        output = self.shard_maintenance('on', '-l', 'acme,True')

        self.assertIn("Mapping object of 'acme,True' (6) is in maintenance.", output)
        self.assertEqual(self.states()[6], State.MAINTENANCE)
        self.assertEqual(self.states()[1], State.ACTIVE)

        self.shard_maintenance('off')
        self.record_path.unlink(missing_ok=True)
        self.shard_maintenance('on', '-l', 'slug=acme,is_test_tenant=1')

        self.assertEqual(self.read_record(), {'shards': [], 'mappings': [test_organization_acme.id]})
        self.assertEqual(self.states()[1], State.ACTIVE)

    def test_on_refuses_a_lookup_value_that_cannot_be_read(self):
        """
        Case: Run `shard_maintenance on -l acme,yes`, whose second part is not a boolean for is_test_tenant.
        Expected: CommandError that names the value and the reason, and nothing changes.
        """
        states = self.states()

        with self.assertRaisesMessage(
            CommandError, "The lookup value 'acme,yes' cannot be read: 'yes' is not a value of the lookup field"
        ):
            self.shard_maintenance('on', '-l', 'acme,yes')

        self.assertEqual(self.states(), states)
        self.assertFalse(self.record_path.exists())

    def test_on_whole_shard_puts_the_shard_of_each_named_mapping_object_into_maintenance(self):
        """
        Case: Run `shard_maintenance on --lookup acme --whole-shard`.
        Expected: Alpha, the shard of acme, is in maintenance with both of its mapping objects, as with --shard alpha.
                  Beta and its mapping object stay active. The record lists alpha and acme.
        """
        self.shard_maintenance('on', '--lookup', 'acme', '--whole-shard')

        self.assertEqual(
            self.states(),
            {
                'alpha': State.MAINTENANCE,
                'beta': State.ACTIVE,
                'gamma': State.MAINTENANCE,
                1: State.MAINTENANCE,
                2: State.MAINTENANCE,
                3: State.ACTIVE,
                4: State.ACTIVE,
            },
        )
        self.assertEqual(self.read_record(), {'shards': [self.alpha.id], 'mappings': [self.mapping_1.id]})

    def test_on_whole_shard_shorthand_puts_each_shard_into_maintenance_once(self):
        """
        Case: Run `shard_maintenance on -m 1 2 3 -w`, where 1 and 2 are both on alpha.
        Expected: Alpha and beta are in maintenance with their mapping objects, and the record lists each of them once.
        """
        self.shard_maintenance('on', '-m', '1', '2', '3', '-w')

        self.assertEqual(
            self.read_record(),
            {'shards': [self.alpha.id, self.beta.id], 'mappings': [self.mapping_1.id, self.mapping_3.id]},
        )

    def test_on_whole_shard_names_the_mapping_objects_that_were_not_named(self):
        """
        Case: Add the mapping object hooli to alpha, and run `shard_maintenance on --lookup acme --whole-shard` without
              --noinput, answering yes.
        Expected: The confirmation names globex and hooli, the mapping objects of alpha that were not named, which go
                  into maintenance with alpha.
        """
        OrganizationShard.objects.create(shard=self.alpha, organization_id=5, slug='hooli', state=State.ACTIVE)

        questions = self.shard_maintenance_with_answers('on', '--lookup', 'acme', '--whole-shard', answers=['yes'])

        self.assertEqual(len(questions), 1)
        self.assertIn("alpha: 'globex' (2), 'hooli' (5)", questions[0])
        self.assertEqual(self.states()[5], State.MAINTENANCE)

    def test_on_asks_whether_to_include_the_whole_shard(self):
        """
        Case: Run `shard_maintenance on --lookup acme` without --whole-shard and without --noinput, and answer yes to
              the question whether to include the whole shard, and yes to the confirmation.
        Expected: Two questions, and alpha is in maintenance with its mapping objects, as with --whole-shard.
        """
        questions = self.shard_maintenance_with_answers('on', '--lookup', 'acme', answers=['yes', 'yes'])

        self.assertEqual(len(questions), 2)
        self.assertIn('whole shard', questions[0])
        self.assertEqual(self.read_record(), {'shards': [self.alpha.id], 'mappings': [self.mapping_1.id]})

    def test_on_puts_only_the_mapping_object_into_maintenance_when_the_whole_shard_is_declined(self):
        """
        Case: Run `shard_maintenance on --lookup acme` without --whole-shard and without --noinput, and answer no to the
              question whether to include the whole shard, and yes to the confirmation.
        Expected: Only acme is in maintenance, and alpha stays active.
        """
        self.shard_maintenance_with_answers('on', '--lookup', 'acme', answers=['no', 'yes'])

        self.assertEqual(self.states()['alpha'], State.ACTIVE)
        self.assertEqual(self.read_record(), {'shards': [], 'mappings': [self.mapping_1.id]})

    def test_whole_shard_needs_mapping_or_lookup(self):
        """
        Case: Run `shard_maintenance on --shard alpha --whole-shard`.
        Expected: CommandError, and no record file is written.
        """
        with self.assertRaisesMessage(CommandError, '--whole-shard'):
            self.shard_maintenance('on', '--shard', 'alpha', '--whole-shard')

        self.assertFalse(self.record_path.exists())

    def test_off_whole_shard_restores_the_shard_of_the_named_mapping_object(self):
        """
        Case: Run `shard_maintenance on --all`, then `shard_maintenance off --lookup initech --whole-shard`.
        Expected: Beta, the shard of initech, and initech are active again. Alpha and the other mapping objects stay in
                  maintenance, and the record still lists them.
        """
        self.shard_maintenance('on', '--all')
        self.shard_maintenance('off', '--lookup', 'initech', '--whole-shard')

        self.assertEqual(self.states()['beta'], State.ACTIVE)
        self.assertEqual(self.states()[3], State.ACTIVE)
        self.assertEqual(self.states()['alpha'], State.MAINTENANCE)
        self.assertEqual(
            self.read_record(), {'shards': [self.alpha.id], 'mappings': [self.mapping_1.id, self.mapping_4.id]}
        )

    def test_off_asks_whether_to_include_the_whole_shard(self):
        """
        Case: Run `shard_maintenance on --all`, then `shard_maintenance off --lookup initech` without --noinput, and
              answer yes to the question whether to include the whole shard, and yes to the confirmation.
        Expected: Beta and initech are active again, as with --whole-shard.
        """
        self.shard_maintenance('on', '--all')
        questions = self.shard_maintenance_with_answers('off', '--lookup', 'initech', answers=['yes', 'yes'])

        self.assertIn('whole shard', questions[0])
        self.assertEqual(self.states()['beta'], State.ACTIVE)
        self.assertEqual(self.states()[3], State.ACTIVE)

    def test_off_lookup_with_noinput_restores_only_the_mapping_object(self):
        """
        Case: Run `shard_maintenance on --all`, then `shard_maintenance off --lookup initech --noinput`.
        Expected: Initech is active again, and its shard beta stays in maintenance, since --noinput does not include
                  the whole shard.
        """
        self.shard_maintenance('on', '--all')
        self.shard_maintenance('off', '--lookup', 'initech')

        self.assertEqual(self.states()[3], State.ACTIVE)
        self.assertEqual(self.states()['beta'], State.MAINTENANCE)

    def test_off_reports_a_recorded_row_that_is_no_longer_in_maintenance(self):
        """
        Case: Run `shard_maintenance on --shard alpha`, make alpha active by hand, then run `shard_maintenance off`.
        Expected: The output reports that alpha is no longer in maintenance, the mapping object of 1 is active again,
                  and the record file is gone.
        """
        self.shard_maintenance('on', '--shard', 'alpha')
        Shard.objects.filter(pk=self.alpha.pk).update(state=State.ACTIVE)

        output = self.shard_maintenance('off')

        self.assertIn("Shard 'alpha' is no longer in maintenance", output)
        self.assertEqual(self.states()[1], State.ACTIVE)
        self.assertFalse(self.record_path.exists())

    def test_off_reports_a_recorded_row_that_no_longer_exists(self):
        """
        Case: Run `shard_maintenance on --shard alpha`, delete the mapping object of 1, then run
              `shard_maintenance off`.
        Expected: The output reports the id of the deleted mapping object, alpha is active again, and the record file is
                  gone.
        """
        self.shard_maintenance('on', '--shard', 'alpha')
        OrganizationShard.objects.filter(pk=self.mapping_1.pk).delete()

        output = self.shard_maintenance('off')

        self.assertIn(f'mappings id {self.mapping_1.id}, which no longer exists', output)
        self.assertEqual(self.states()['alpha'], State.ACTIVE)
        self.assertFalse(self.record_path.exists())

    def test_on_puts_a_mapping_object_that_is_named_twice_into_maintenance_once(self):
        """
        Case: Run `shard_maintenance on -m 1 01` and `shard_maintenance on -l acme acme,False`, which each name the
              mapping object of 1 in two spellings.
        Expected: Each puts the mapping object of 1 into maintenance and records it once, and neither writes that it is
                  in maintenance already.
        """
        for args in (['-m', '1', '01'], ['-l', 'acme', 'acme,False']):
            with self.subTest(args=args):
                output = self.shard_maintenance('on', *args)

                self.assertNotIn('in maintenance already', output)
                self.assertEqual(self.read_record(), {'shards': [], 'mappings': [self.mapping_1.id]})
                self.assertEqual(self.states()[1], State.MAINTENANCE)

                self.shard_maintenance('off')

    def test_on_asks_to_confirm_a_mapping_object_that_is_named_twice_once(self):
        """
        Case: Run `shard_maintenance on -l acme acme,False` without --noinput, which names the mapping object of 1 in
              two spellings, decline the whole shard and confirm.
        Expected: The confirmation counts one mapping object.
        """
        questions = self.shard_maintenance_with_answers('on', '-l', 'acme', 'acme,False', answers=['no', 'yes'])

        self.assertIn('and 1 other mapping object(s)', questions[1])

    def acquire_exclusive_lock_and_delete(self, acquire_exclusive_lock, row):
        """
        Returns a replacement of ``acquire_exclusive_lock`` that takes the lock, and deletes ``row`` the first time that
        it is called, as another process does while the command waits for the lock.
        """
        calls = []

        def take_lock_while_the_row_is_deleted(*args, **kwargs):
            acquire_exclusive_lock(*args, **kwargs)

            if not calls:
                type(row).objects.filter(pk=row.pk).delete()

            calls.append(args)

        return take_lock_while_the_row_is_deleted

    def test_on_skips_a_mapping_object_that_is_deleted_while_the_command_waits_for_its_lock(self):
        """
        Case: Run `shard_maintenance on --all`, while another process deletes the mapping object of 1 as the command
              takes its lock.
        Expected: The output reports that the mapping object of 1 no longer exists. The command goes on: alpha, beta
                  and the mapping objects of 3 and 4 are in maintenance, and the record lists them but not the mapping
                  object of 1. No exclusive advisory lock is held afterwards.
        """
        with mock.patch(
            'djanquiltdb.management.commands.shard_maintenance.acquire_exclusive_lock_of_mapping_value_on_every_node',
            side_effect=self.acquire_exclusive_lock_and_delete(
                acquire_exclusive_lock_of_mapping_value_on_every_node, self.mapping_1
            ),
        ):
            output = self.shard_maintenance('on', '--all')

        self.assertIn("Mapping object of 'acme' (1) no longer exists; it is skipped.", output)
        self.assertEqual(self.states()['alpha'], State.MAINTENANCE)
        self.assertEqual(self.states()['beta'], State.MAINTENANCE)
        self.assertEqual(self.states()[3], State.MAINTENANCE)
        self.assertEqual(self.states()[4], State.MAINTENANCE)
        self.assertEqual(
            self.read_record(),
            {'shards': [self.alpha.id, self.beta.id], 'mappings': [self.mapping_3.id, self.mapping_4.id]},
        )
        self.assertEqual(self.count_exclusive_advisory_locks(), 0)

    def test_on_skips_a_shard_that_is_deleted_while_the_command_waits_for_its_lock(self):
        """
        Case: Run `shard_maintenance on --shard alpha beta`, while another process deletes alpha, with its mapping
              objects, as the command takes the lock of alpha.
        Expected: The output reports that alpha no longer exists. The command goes on with beta, which is in
                  maintenance with its mapping object of 3, and the record lists those two only. No exclusive advisory
                  lock is held afterwards.
        """
        with mock.patch(
            'djanquiltdb.management.commands.shard_maintenance.acquire_exclusive_lock_of_shard',
            side_effect=self.acquire_exclusive_lock_and_delete(acquire_exclusive_lock_of_shard, self.alpha),
        ):
            output = self.shard_maintenance('on', '--shard', 'alpha', 'beta')

        self.assertIn("Shard 'alpha' no longer exists; it is skipped.", output)
        self.assertEqual(self.states()['beta'], State.MAINTENANCE)
        self.assertEqual(self.states()[3], State.MAINTENANCE)
        self.assertEqual(self.read_record(), {'shards': [self.beta.id], 'mappings': [self.mapping_3.id]})
        self.assertEqual(self.count_exclusive_advisory_locks(), 0)

    def test_the_lock_of_a_shard_that_the_registry_no_longer_has_is_not_taken(self):
        """
        Case: Delete alpha, then take its lock as the command takes the lock of a shard.
        Expected: False, and no exclusive advisory lock is held.
        """
        Shard.objects.filter(pk=self.alpha.pk).delete()

        self.assertFalse(Command.acquire_exclusive_lock_of_shard_on_current_node(self.alpha))
        self.assertEqual(self.count_exclusive_advisory_locks(), 0)

    def test_off_skips_and_forgets_a_recorded_mapping_object_that_is_deleted_while_the_command_waits_for_its_lock(
        self,
    ):
        """
        Case: Run `shard_maintenance on -m 1 3`, then `shard_maintenance off`, while another process deletes the mapping
              object of 1 as off takes its lock.
        Expected: The output reports that the mapping object of 1 no longer exists. The mapping object of 3 is active
                  again, and the record file is gone, because it lists nothing any more.
        """
        self.shard_maintenance('on', '-m', '1', '3')

        with mock.patch(
            'djanquiltdb.management.commands.shard_maintenance.acquire_exclusive_lock_of_mapping_value_on_every_node',
            side_effect=self.acquire_exclusive_lock_and_delete(
                acquire_exclusive_lock_of_mapping_value_on_every_node, self.mapping_1
            ),
        ):
            output = self.shard_maintenance('off')

        self.assertIn("Mapping object of 'acme' (1) no longer exists; it is skipped.", output)
        self.assertEqual(self.states()[3], State.ACTIVE)
        self.assertFalse(self.record_path.exists())
        self.assertEqual(self.count_exclusive_advisory_locks(), 0)

    def test_on_records_a_row_before_it_puts_the_row_into_maintenance(self):
        """
        Case: Run `shard_maintenance on --shard alpha` while saving the state of alpha fails, as when the process is
              killed at that moment, then run `shard_maintenance off`.
        Expected: The record lists alpha, which is still active. `shard_maintenance off` reports that alpha is no longer
                  in maintenance and removes the record.
        """
        with mock.patch(
            'djanquiltdb.management.commands.shard_maintenance.save_state', side_effect=RuntimeError('killed')
        ):
            with self.assertRaisesMessage(RuntimeError, 'killed'):
                self.shard_maintenance('on', '--shard', 'alpha')

        self.assertEqual(self.read_record(), {'shards': [self.alpha.id], 'mappings': []})
        self.assertEqual(self.states()['alpha'], State.ACTIVE)

        output = self.shard_maintenance('off')

        self.assertIn("Shard 'alpha' is no longer in maintenance", output)
        self.assertFalse(self.record_path.exists())

    def test_on_removes_the_temporary_file_when_the_record_cannot_be_rewritten(self):
        """
        Case: Run `shard_maintenance on --shard alpha` while replacing the record file with the rewritten record fails,
              as when the disk is full.
        Expected: The error is raised, the temporary file is removed, the record is unchanged and alpha is still active,
                  because the record is rewritten before the state is saved. No exclusive advisory lock is held
                  afterwards.
        """
        with mock.patch(
            'djanquiltdb.management.commands.shard_maintenance.os.replace', side_effect=OSError('disk full')
        ):
            with self.assertRaisesMessage(OSError, 'disk full'):
                self.shard_maintenance('on', '--shard', 'alpha')

        self.assertEqual([path.name for path in self.record_path.parent.iterdir()], [self.record_path.name])
        self.assertEqual(self.read_record(), {'shards': [], 'mappings': []})
        self.assertEqual(self.states()['alpha'], State.ACTIVE)
        self.assertEqual(self.count_exclusive_advisory_locks(), 0)

    def shard_lock_that_moves_beta_to_default(self, lock_node_names):
        """
        Returns a replacement of ``acquire_exclusive_lock_of_shard()`` that adds the node of each shard that it locks to
        ``lock_node_names``, takes the lock, and then moves beta to the node 'default', as a move that ends while the
        command waits for the lock does.
        """

        def take_lock_while_beta_moves(shard):
            lock_node_names.append(shard.node_name)
            acquire_exclusive_lock_of_shard(shard)
            Shard.objects.filter(pk=self.beta.pk).update(node_name='default')

        return take_lock_while_beta_moves

    def test_on_takes_the_lock_of_a_shard_on_the_node_that_it_moved_to(self):
        """
        Case: Run `shard_maintenance on --shard beta`, while a move puts beta on the node 'default' as the command takes
              the lock of beta on the node 'other'.
        Expected: The command takes the lock of beta on 'other', takes it again on 'default' once it sees the move, and
                  puts beta into maintenance. No exclusive advisory lock is held afterwards.
        """
        lock_node_names = []

        with mock.patch(
            'djanquiltdb.management.commands.shard_maintenance.acquire_exclusive_lock_of_shard',
            side_effect=self.shard_lock_that_moves_beta_to_default(lock_node_names),
        ):
            self.shard_maintenance('on', '--shard', 'beta')

        self.assertEqual(lock_node_names, ['other', 'default'])
        self.assertEqual(self.states()['beta'], State.MAINTENANCE)
        self.assertEqual(self.count_exclusive_advisory_locks(), 0)

    def test_off_takes_the_lock_of_a_shard_on_the_node_that_it_moved_to(self):
        """
        Case: Run `shard_maintenance on --shard beta`, then `shard_maintenance off`, while a move puts beta on the node
              'default' as the command takes the lock of beta on the node 'other'.
        Expected: The command takes the lock of beta on 'other', takes it again on 'default' once it sees the move, and
                  makes beta active again. No exclusive advisory lock is held afterwards.
        """
        self.shard_maintenance('on', '--shard', 'beta')
        lock_node_names = []

        with mock.patch(
            'djanquiltdb.management.commands.shard_maintenance.acquire_exclusive_lock_of_shard',
            side_effect=self.shard_lock_that_moves_beta_to_default(lock_node_names),
        ):
            self.shard_maintenance('off')

        self.assertEqual(lock_node_names, ['other', 'default'])
        self.assertEqual(self.states()['beta'], State.ACTIVE)
        self.assertEqual(self.count_exclusive_advisory_locks(), 0)

    def write_record_by_hand_for_alpha_and_mapping_1(self):
        """
        Puts alpha and the mapping object of 1 into maintenance, and writes a record as another tool can write it: it
        lists alpha twice, once with its id as text, and the mapping object of 1 with its id as text.
        """
        Shard.objects.filter(pk=self.alpha.pk).update(state=State.MAINTENANCE)
        OrganizationShard.objects.filter(pk=self.mapping_1.pk).update(state=State.MAINTENANCE)
        self.record_path.write_text(
            json.dumps({'shards': [str(self.alpha.id), self.alpha.id], 'mappings': [str(self.mapping_1.id)]})
        )

    def test_off_reads_each_id_of_record_as_primary_key(self):
        """
        Case: Write a record that lists alpha twice, once with its id as text, and the mapping object of 1 with its id
              as text, as another tool can write it. Run `shard_maintenance off`.
        Expected: Alpha and the mapping object of 1 are active again, no id is reported as missing, and the record file
                  is gone.
        """
        self.write_record_by_hand_for_alpha_and_mapping_1()

        output = self.shard_maintenance('off')

        self.assertNotIn('no longer exists', output)
        self.assertEqual(self.states()['alpha'], State.ACTIVE)
        self.assertEqual(self.states()[1], State.ACTIVE)
        self.assertFalse(self.record_path.exists())

    def test_off_shard_reads_each_id_of_record_as_primary_key(self):
        """
        Case: Write a record that lists alpha twice, once with its id as text, and the mapping object of 1 with its id
              as text, as another tool can write it. Run `shard_maintenance off --shard alpha`.
        Expected: Alpha and the mapping object of 1 are active again, and the record file is gone.
        """
        self.write_record_by_hand_for_alpha_and_mapping_1()

        self.shard_maintenance('off', '--shard', 'alpha')

        self.assertEqual(self.states()['alpha'], State.ACTIVE)
        self.assertEqual(self.states()[1], State.ACTIVE)
        self.assertFalse(self.record_path.exists())

    def test_off_refuses_a_record_with_an_id_that_is_not_a_primary_key(self):
        """
        Case: Write a record that lists 'alpha', which is not an integer, as a shard id, and run
              `shard_maintenance off`. Do the same with null as the shard id.
        Expected: CommandError that names the id each time, and no state changes.
        """
        states = self.states()

        for key, name in (('alpha', "'alpha'"), (None, 'id None')):
            with self.subTest(key=key):
                self.record_path.write_text(json.dumps({'shards': [key], 'mappings': []}))

                with self.assertRaisesMessage(CommandError, name):
                    self.shard_maintenance('off')

                self.assertEqual(self.states(), states)

    def note_lock_calls(self):
        """
        Returns a list to which the command adds ``('take', target)`` or ``('release', target)`` each time that it takes
        or releases the exclusive lock of a shard or of a mapping value, until the test ends. The target is the alias
        of the shard or the mapping value. The locks are still taken and released.
        """
        lock_calls = []
        functions = (
            ('take', acquire_exclusive_lock_of_shard),
            ('release', release_exclusive_lock_of_shard),
            ('take', acquire_exclusive_lock_of_mapping_value_on_every_node),
            ('release', release_exclusive_lock_of_mapping_value_on_every_node),
        )

        for action, function in functions:

            def note_and_call(target, *args, action=action, function=function, **kwargs):
                lock_calls.append((action, target.alias if isinstance(target, Shard) else target))
                return function(target, *args, **kwargs)

            patcher = mock.patch(
                f'djanquiltdb.management.commands.shard_maintenance.{function.__name__}', side_effect=note_and_call
            )
            patcher.start()
            self.addCleanup(patcher.stop)

        return lock_calls

    def test_on_and_off_hold_one_lock_at_a_time(self):
        """
        Case: Run `shard_maintenance on --shard alpha`, then `shard_maintenance off`.
        Expected: Each command releases the lock of alpha before it takes the lock of the first mapping value, and the
                  lock of each mapping value before it takes the next one, so that it never holds two locks at once.
        """
        lock_calls = self.note_lock_calls()

        self.shard_maintenance('on', '--shard', 'alpha')

        self.assertEqual(
            lock_calls,
            [('take', 'alpha'), ('release', 'alpha'), ('take', 1), ('release', 1), ('take', 2), ('release', 2)],
        )

        lock_calls.clear()
        self.shard_maintenance('off')

        self.assertEqual(lock_calls, [('take', 'alpha'), ('release', 'alpha'), ('take', 1), ('release', 1)])
        self.assertEqual(self.count_exclusive_advisory_locks(), 0)

    def test_off_refuses_a_missing_record(self):
        """
        Case: Run `shard_maintenance off` with a record file that does not exist.
        Expected: CommandError that names the file.
        """
        with self.assertRaisesMessage(CommandError, str(self.record_path)):
            self.shard_maintenance('off')

    def test_off_refuses_a_record_that_is_not_valid_json(self):
        """
        Case: Write a record file that is not valid JSON, and run `shard_maintenance off`.
        Expected: CommandError that says the record is not valid JSON, and no state changes.
        """
        states = self.states()
        self.record_path.write_text('{')

        with self.assertRaisesMessage(CommandError, 'is not valid JSON'):
            self.shard_maintenance('off')

        self.assertEqual(self.states(), states)

    def test_off_refuses_a_record_without_both_lists(self):
        """
        Case: Write a record that is a list, a record without a list of mappings, and a record whose mappings are not a
              list, and run `shard_maintenance off` with each.
        Expected: CommandError that names both lists each time, and no state changes.
        """
        states = self.states()

        for record in ([], {'shards': []}, {'shards': [], 'mappings': 'none'}):
            with self.subTest(record=record):
                self.record_path.write_text(json.dumps(record))

                with self.assertRaisesMessage(CommandError, "needs a list of 'shards' and a list of 'mappings'"):
                    self.shard_maintenance('off')

                self.assertEqual(self.states(), states)

    def test_off_refuses_all(self):
        """
        Case: Run `shard_maintenance off --all`.
        Expected: CommandError, because off restores what its record lists.
        """
        self.shard_maintenance('on', '--all')

        with self.assertRaisesMessage(CommandError, '--all'):
            self.shard_maintenance('off', '--all')

        self.assertEqual(self.states()['alpha'], State.MAINTENANCE)

    def test_use_shard_for_raises_after_on_and_enters_after_off(self):
        """
        Case: Run `shard_maintenance on --mapping 1`, enter use_shard_for(1), run `shard_maintenance off`, and enter
              it again.
        Expected: The first entry raises StateException, the second enters alpha.
        """
        self.shard_maintenance('on', '--mapping', '1')

        with self.assertRaises(StateException):
            with use_shard_for(1):
                pass

        self.shard_maintenance('off')

        with use_shard_for(1) as context:
            self.assertEqual(context.options.schema_name, 'alpha_schema')


class ShardMaintenanceCommandLockTestCase(ShardMaintenanceCommandTestMixin, ShardingTransactionTestCase):
    def setUp(self):
        super().setUp()

        # The flush that ends a TransactionTestCase refuses a shard in maintenance.
        self.addCleanup(Shard.objects.update, state=State.ACTIVE)

    def test_on_waits_for_a_session_that_holds_the_shared_lock_of_the_shard(self):
        """
        Case: A second database session holds the shared lock of alpha, as a request inside use_shard does. Run
              `shard_maintenance on --shard alpha` in a thread, and release the lock once the command waits for it.
        Expected: Alpha is still active while the command waits, and in maintenance once the command finishes.
        """
        shard_key = LockCursorWrapperMixin.get_int_from_key('shard_{}'.format(self.alpha.id))
        request_session = DatabaseWrapper(connections['default'].settings_dict, 'default')
        self.addCleanup(request_session.close)

        def run_the_command():
            try:
                self.shard_maintenance('on', '--shard', 'alpha')
            finally:
                connections.close_all()

        with request_session.cursor() as cursor:
            cursor.execute('SELECT pg_advisory_lock_shared(%s)', [shard_key])

            command_thread = Thread(target=run_the_command)
            command_thread.start()

            # Wait until the command waits for the lock that the request session holds.
            for _ in range(100):
                cursor.execute(
                    'SELECT count(*) FROM pg_locks WHERE locktype = %s AND NOT granted AND database = '
                    '(SELECT oid FROM pg_database WHERE datname = current_database())',
                    ['advisory'],
                )
                if cursor.fetchone()[0]:
                    break
                time.sleep(0.05)

            cursor.execute('SELECT state FROM example_shard WHERE id = %s', [self.alpha.id])
            state_while_waiting = cursor.fetchone()[0]

            cursor.execute('SELECT pg_advisory_unlock_shared(%s)', [shard_key])

        command_thread.join(10)

        self.assertFalse(command_thread.is_alive())
        self.assertEqual(state_while_waiting, State.ACTIVE)
        self.assertEqual(self.states()['alpha'], State.MAINTENANCE)
