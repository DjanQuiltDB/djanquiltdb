import warnings

from djanquiltdb.management.commands.shard_maintenance import Command as ShardMaintenanceCommand


class Command(ShardMaintenanceCommand):
    """
    The deprecated name of the shard_maintenance command, which will be removed in djanquiltdb 5.0.
    """

    help = f'Deprecated, will be removed in djanquiltdb 5.0: use shard_maintenance. {ShardMaintenanceCommand.help}'

    def handle(self, *args, **options):
        """
        Writes the deprecation message to stderr, also with --quiet, and raises it as a DeprecationWarning, so that it
        shows in a terminal as well as in a test suite. Then runs shard_maintenance.
        """
        message = 'The maintenance command is deprecated and will be removed in djanquiltdb 5.0. Use shard_maintenance.'
        warnings.warn(message, DeprecationWarning, stacklevel=2)
        self.stderr.write(message)
        return super().handle(*args, **options)
