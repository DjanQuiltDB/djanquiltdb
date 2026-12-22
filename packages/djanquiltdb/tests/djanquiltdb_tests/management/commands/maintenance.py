from io import StringIO

from django.core.management import call_command

from djanquiltdb.utils import State
from djanquiltdb_tests import ShardingTestCase
from djanquiltdb_tests.management.commands.shard_maintenance import ShardMaintenanceCommandTestMixin


class MaintenanceCommandTestCase(ShardMaintenanceCommandTestMixin, ShardingTestCase):
    def deprecated_maintenance(self, *args):
        """
        Runs the deprecated maintenance command with ``args``, the record file and --noinput, asserts that it raises a
        DeprecationWarning, and returns the warning and what the command wrote to stdout and to stderr.
        """
        stdout = StringIO()
        stderr = StringIO()

        with self.assertWarns(DeprecationWarning) as context:
            call_command(
                'maintenance', *args, '--record', str(self.record_path), '--noinput', stdout=stdout, stderr=stderr
            )

        return str(context.warning), stdout.getvalue(), stderr.getvalue()

    def test_maintenance_is_deprecated_and_runs_shard_maintenance(self):
        """
        Case: Run `maintenance on --shard alpha`.
        Expected: A DeprecationWarning that names shard_maintenance and 5.0, the same message on stderr, and alpha and
                  its mapping objects in maintenance with the record, as shard_maintenance puts them.
        """
        warning, stdout, stderr = self.deprecated_maintenance('on', '--shard', 'alpha')

        self.assertIn('shard_maintenance', warning)
        self.assertIn('5.0', warning)
        self.assertEqual(stderr, f'{warning}\n')
        self.assertIn("Shard 'alpha' is in maintenance.", stdout)
        self.assertEqual(self.states()['alpha'], State.MAINTENANCE)
        self.assertEqual(self.states()[1], State.MAINTENANCE)
        self.assertEqual(self.read_record(), {'shards': [self.alpha.id], 'mappings': [self.mapping_1.id]})

    def test_quiet_keeps_the_deprecation_message(self):
        """
        Case: Run `maintenance on --shard alpha --quiet`.
        Expected: Nothing on stdout, and the deprecation message on stderr.
        """
        warning, stdout, stderr = self.deprecated_maintenance('on', '--shard', 'alpha', '--quiet')

        self.assertEqual(stdout, '')
        self.assertEqual(stderr, f'{warning}\n')

    def test_off_restores_the_record_of_shard_maintenance(self):
        """
        Case: Run `shard_maintenance on --all`, then `maintenance off` with its record.
        Expected: Everything that shard_maintenance put into maintenance is active again, and the record file is gone.
        """
        self.shard_maintenance('on', '--all')
        self.deprecated_maintenance('off')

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
