from io import StringIO
from unittest import mock

from django.core.management import CommandError, call_command
from django.core.management.commands.shell import Command as ShellCommand
from django.test import override_settings

from djanquiltdb.management.commands.shell import Command
from djanquiltdb.router import get_active_connection
from djanquiltdb.utils import StateException, use_shard_for
from djanquiltdb_tests import ShardingTransactionTestCase
from djanquiltdb_tests.shell import ShellShardTestMixin
from example.models import OrganizationShard

# The connections that record_the_active_connection() saw, in order. The commands that the tests run call it.
recorded_connections = []


def record_the_active_connection():
    recorded_connections.append(get_active_connection())


RECORD = 'from djanquiltdb_tests.management.commands.shell import record_the_active_connection; '


class ShellCommandTestCase(ShellShardTestMixin, ShardingTransactionTestCase):
    def setUp(self):
        super().setUp()
        recorded_connections.clear()

    def shell(self, *args, command='record_the_active_connection()'):
        """
        Runs the shell command with ``args``, and ``command`` as its --command, and returns what it wrote.
        """
        stdout = StringIO()
        call_command('shell', *args, '--command', RECORD + command, stdout=stdout)
        return stdout.getvalue()

    def recorded_shard_ids(self):
        return [getattr(connection, 'shard_id', None) for connection in recorded_connections]

    def test_without_options_the_command_runs_in_no_shard(self):
        """
        Case: Run `shell --command ...` without a shard.
        Expected: The command runs with the active connection that was active before.
        """
        self.shell()

        self.assertEqual(recorded_connections, [self.connection_before])

    def test_shard(self):
        """
        Case: Run `shell -s alpha --command ...` and `shell --shard beta --command ...`.
        Expected: The commands run in alpha and in beta.
        """
        self.shell('-s', 'alpha')
        self.shell('--shard', 'beta')

        self.assertEqual(self.recorded_shard_ids(), [self.alpha.id, self.beta.id])

    def test_mapping(self):
        """
        Case: Run `shell -m 2 --command ...` and `shell --mapping 1 --command ...`.
        Expected: The commands run in beta and in alpha, the shards of the mapping values 2 and 1.
        """
        self.shell('-m', '2')
        self.shell('--mapping', '1')

        self.assertEqual(self.recorded_shard_ids(), [self.beta.id, self.alpha.id])

    def test_lookup(self):
        """
        Case: Run `shell -l acme --command ...` and `shell --lookup globex --command ...`.
        Expected: The commands run in alpha and in beta, the shards of the slugs acme and globex.
        """
        self.shell('-l', 'acme')
        self.shell('--lookup', 'globex')

        self.assertEqual(self.recorded_shard_ids(), [self.alpha.id, self.beta.id])

    def test_lookup_of_a_slug_that_a_production_and_a_test_organization_share(self):
        """
        Case: Add a test organization with the slug acme on beta, and run `shell -l acme,1 --command ...`,
              `shell -l acme,is_test_tenant=True --command ...` and `shell -l acme --command ...`.
        Expected: The first two run in beta, the shard of the test organization, and the last in alpha, the shard of
                  the production one.
        """
        OrganizationShard.objects.create(shard=self.beta, organization_id=4, slug='acme', is_test_tenant=True)

        self.shell('-l', 'acme,1')
        self.shell('-l', 'acme,is_test_tenant=True')
        self.shell('-l', 'acme')

        self.assertEqual(self.recorded_shard_ids(), [self.beta.id, self.beta.id, self.alpha.id])

    def test_a_lookup_value_that_cannot_be_read(self):
        """
        Case: Run `shell -l acme,yes --command ...`, whose second part is not a boolean for is_test_tenant.
        Expected: CommandError that names the value and the reason, and the command does not run.
        """
        with self.assertRaisesMessage(
            CommandError, "The lookup value 'acme,yes' cannot be read: 'yes' is not a value of the lookup field"
        ):
            self.shell('-l', 'acme,yes')

        self.assertEqual(recorded_connections, [])

    def test_the_shell_leaves_its_shard_when_it_ends(self):
        """
        Case: Run `shell -l acme --command ...`.
        Expected: Afterwards, the active connection is the one from before, and the session holds no shared locks.
        """
        self.shell('-l', 'acme')

        self.assertEqual(get_active_connection(), self.connection_before)
        self.assertEqual(self.count_shared_advisory_locks(), 0)

    def test_switch_shard_is_imported_automatically(self):
        """
        Case: Run `shell -l acme --command "switch_shard('globex'); ..."`, without importing switch_shard.
        Expected: The command runs in beta, and afterwards the shell is in no shard.
        """
        self.shell('-l', 'acme', command="switch_shard('globex'); record_the_active_connection()")

        self.assertEqual(self.recorded_shard_ids(), [self.beta.id])
        self.assertEqual(get_active_connection(), self.connection_before)

    def test_auto_imports_have_switch_shard(self):
        """
        Case: Ask the shell command for its automatic imports.
        Expected: They have djanquiltdb.shell.switch_shard, next to the models.
        """
        auto_imports = Command().get_auto_imports()

        self.assertIn('djanquiltdb.shell.switch_shard', auto_imports)
        self.assertIn('example.models.Shard', auto_imports)

    def test_auto_imports_stay_off_when_the_shell_command_of_django_turns_them_off(self):
        """
        Case: Make the get_auto_imports() of Django's shell command return None, which turns off the automatic
              imports, and ask the shell command for its automatic imports.
        Expected: None, so that the shell imports nothing automatically, not even switch_shard.
        """
        with mock.patch.object(ShellCommand, 'get_auto_imports', return_value=None):
            auto_imports = Command().get_auto_imports()

        self.assertIsNone(auto_imports)

    def test_unknown_values(self):
        """
        Case: Run the shell with an alias that no shard has, a lookup value that no mapping object has, and a mapping
              value that the integer mapping field cannot read.
        Expected: A CommandError that names each value, and no command runs.
        """
        with self.assertRaisesMessage(CommandError, "No shard has the alias 'delta'."):
            self.shell('-s', 'delta')

        with self.assertRaisesMessage(CommandError, "No mapping object has the lookup value 'hooli'."):
            self.shell('-l', 'hooli')

        with self.assertRaisesMessage(CommandError, "No mapping object has the mapping value 'acme'."):
            self.shell('-m', 'acme')

        self.assertEqual(recorded_connections, [])

    def test_a_shard_in_maintenance(self):
        """
        Case: Run `shell -l initech --command ...`, `shell -s gamma --command ...` and `shell -m 3 --command ...`, which
              all name gamma, a shard in maintenance.
        Expected: Each gives a CommandError that mentions --ignore-maintenance, and no command runs.
        """
        for args in (['-l', 'initech'], ['-s', 'gamma'], ['-m', '3']):
            with self.subTest(args=args), self.assertRaisesMessage(CommandError, '--ignore-maintenance'):
                self.shell(*args)

        self.assertEqual(recorded_connections, [])

    def test_the_message_for_a_shard_in_maintenance_is_a_sentence(self):
        """
        Case: Run `shell -s gamma --command ...`, gamma being a shard in maintenance.
        Expected: A CommandError whose message is the message of the StateException, followed by the hint to pass
                  --ignore-maintenance, not the arguments of the StateException as a tuple.
        """
        with self.assertRaises(CommandError) as context:
            self.shell('-s', 'gamma')

        self.assertEqual(
            str(context.exception),
            f'Shard {self.gamma} state is M. Pass --ignore-maintenance to enter it anyway.',
        )

    def test_ignore_maintenance_does_not_suggest_itself_when_a_move_has_the_lock_of_the_shard(self):
        """
        Case: Run `shell -m 3 --ignore-maintenance --command ...` and type YES, while a move command has the lock of
              gamma, so that taking the lock of the shard raises StateException.
        Expected: A CommandError with the message of the StateException, without the hint to pass
                  --ignore-maintenance, which was passed.
        """
        error = StateException('Shard gamma is locked by a move command, which puts the shard in maintenance', 'M')

        with (
            mock.patch('builtins.input', return_value='YES'),
            mock.patch.object(use_shard_for, 'take_lock_of_shard_without_waiting', side_effect=error),
        ):
            with self.assertRaises(CommandError) as context:
                self.shell('-m', '3', '--ignore-maintenance')

        self.assertEqual(
            str(context.exception), 'Shard gamma is locked by a move command, which puts the shard in maintenance.'
        )
        self.assertEqual(recorded_connections, [])

    def test_ignore_maintenance_enters_a_shard_in_maintenance_once_the_risks_are_acknowledged(self):
        """
        Case: Run `shell -s gamma --ignore-maintenance --command ...`, and type YES.
        Expected: The warning is written, and the command runs in gamma.
        """
        with mock.patch('builtins.input', return_value='YES') as mock_input:
            output = self.shell('-s', 'gamma', '--ignore-maintenance')

        self.assertIn('WARNING', output)
        self.assertIn('YES', mock_input.call_args.args[0])
        self.assertEqual(self.recorded_shard_ids(), [self.gamma.id])

    def test_ignore_maintenance_needs_yes_in_capital_letters(self):
        """
        Case: Run `shell -s gamma --ignore-maintenance --command ...`, and type yes.
        Expected: CommandError, and the command does not run.
        """
        with mock.patch('builtins.input', return_value='yes'):
            with self.assertRaisesMessage(CommandError, 'not entered'):
                self.shell('-s', 'gamma', '--ignore-maintenance')

        self.assertEqual(recorded_connections, [])

    def test_ignore_maintenance_needs_a_shard(self):
        """
        Case: Run `shell --ignore-maintenance --command ...` without --shard, --mapping or --lookup.
        Expected: CommandError, and the command does not run.
        """
        with self.assertRaisesMessage(CommandError, '--ignore-maintenance'):
            self.shell('--ignore-maintenance')

        self.assertEqual(recorded_connections, [])

    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard', 'PRIMARY_DB_ALIAS': 'default'})
    def test_lookup_needs_a_mapping_model(self):
        """
        Case: Run `shell -l acme --command ...` in a project without a mapping model.
        Expected: CommandError that names MAPPING_MODEL.
        """
        with self.assertRaisesMessage(CommandError, 'MAPPING_MODEL'):
            self.shell('-l', 'acme')
