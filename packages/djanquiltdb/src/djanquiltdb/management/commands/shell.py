from django.core.exceptions import ObjectDoesNotExist, ValidationError
from django.core.management import CommandError
from django.core.management.commands.shell import Command as ShellCommand

from djanquiltdb.management.base import read_lookup_value_from_command_line
from djanquiltdb.shell import (
    acknowledges_the_risks_of_ignoring_maintenance,
    build_shell_context,
    enter_shell_context,
    leave_shell_shard,
)
from djanquiltdb.utils import StateException, get_mapping_class


class Command(ShellCommand):
    """
    Django's shell, in the shard that its options name. It holds the locks of that shard while it runs, as
    ``use_shard()`` and ``use_shard_for()`` do, and leaves the shard when it ends. ``switch_shard()`` is imported
    automatically, next to the models, to move the shell to another shard.
    """

    help = (
        'Runs a Python interactive interpreter, in the shard that --shard, --mapping or --lookup names. switch_shard() '
        'moves the shell to another shard.'
    )

    def add_arguments(self, parser):
        super().add_arguments(parser)
        selection = parser.add_mutually_exclusive_group()
        selection.add_argument('-s', '--shard', dest='shard_alias', metavar='ALIAS', help='The shard of this alias.')
        selection.add_argument(
            '-m', '--mapping', dest='mapping_value', metavar='VALUE', help='The shard of this mapping value.'
        )
        selection.add_argument(
            '-l', '--lookup', dest='lookup_value', metavar='VALUE', help='The shard of this lookup value.'
        )
        parser.add_argument(
            '--ignore-maintenance',
            action='store_true',
            dest='ignore_maintenance',
            help='Enter the shard also when it is in maintenance, after a warning that you acknowledge.',
        )

    def get_auto_imports(self):
        auto_imports = super().get_auto_imports()

        if auto_imports is None:
            return None

        return [*auto_imports, 'djanquiltdb.shell.switch_shard']

    def handle(self, **options):
        shard_alias = options['shard_alias']
        mapping_value = options['mapping_value']
        lookup_value = options['lookup_value']
        ignore_maintenance = options['ignore_maintenance']

        if ignore_maintenance and shard_alias is None and mapping_value is None and lookup_value is None:
            raise CommandError('--ignore-maintenance only applies to --shard, --mapping and --lookup.')

        if (mapping_value is not None or lookup_value is not None) and not get_mapping_class():
            raise CommandError("--mapping and --lookup need a mapping model, and QUILT_DB has no 'MAPPING_MODEL'.")

        lookup = (
            None if lookup_value is None else read_lookup_value_from_command_line(get_mapping_class(), lookup_value)
        )
        try:
            context = self.build_context(shard_alias, mapping_value, lookup_value, lookup, ignore_maintenance)

            if (
                context is not None
                and ignore_maintenance
                and not acknowledges_the_risks_of_ignoring_maintenance(self.stdout.write)
            ):
                raise CommandError('The shard is not entered, since the risks were not acknowledged.')

            enter_shell_context(context)
        except StateException as error:
            message = f'{error.args[0]}.'

            # With --ignore-maintenance, the state was not checked: the error says that a move has the lock of the
            # shard, which the option does not get past.
            if not ignore_maintenance:
                message += ' Pass --ignore-maintenance to enter it anyway.'

            raise CommandError(message)

        try:
            return super().handle(**options)
        finally:
            leave_shell_shard()

    @staticmethod
    def build_context(shard_alias, mapping_value, lookup_value, lookup, ignore_maintenance):
        """
        Returns the context of the shard that the options name, or None when they name none, as
        ``build_shell_context()`` builds it. ``lookup_value`` is the text of --lookup, and ``lookup`` the lookup value
        that it gives. Raises CommandError for a value that matches nothing, also when its field cannot read it, such as
        a slug for a UUIDField.
        """
        try:
            return build_shell_context(
                lookup, shard=shard_alias, mapping=mapping_value, ignore_maintenance=ignore_maintenance
            )
        except (ObjectDoesNotExist, ValidationError, ValueError):
            if shard_alias is not None:
                raise CommandError(f"No shard has the alias '{shard_alias}'.")

            if mapping_value is not None:
                raise CommandError(f"No mapping object has the mapping value '{mapping_value}'.")

            raise CommandError(f"No mapping object has the lookup value '{lookup_value}'.")
