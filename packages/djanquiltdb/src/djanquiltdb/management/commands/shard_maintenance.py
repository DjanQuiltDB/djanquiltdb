import json
import os
import tempfile
from pathlib import Path

from django.core.exceptions import ValidationError
from django.core.management import BaseCommand, CommandError

from djanquiltdb import State
from djanquiltdb.maintenance import (
    acquire_exclusive_lock_of_shard,
    mapping_value_of,
    release_exclusive_lock_of_shard,
    save_state,
)
from djanquiltdb.management.base import read_lookup_value_from_command_line
from djanquiltdb.utils import (
    acquire_exclusive_lock_of_mapping_value_on_every_node,
    get_mapping_class,
    get_primary_db_alias,
    get_shard_class,
    release_exclusive_lock_of_mapping_value_on_every_node,
)


def record_key(primary_key):
    """
    Returns ``primary_key`` as the record file holds it: an integer as it is, any other key, such as a UUID, as text.
    """
    return primary_key if isinstance(primary_key, int) else str(primary_key)


class Command(BaseCommand):
    """
    Puts shards and mapping objects into maintenance, and takes them out of it again, under the exclusive advisory locks
    of the move commands, so that work that is inside a shard finishes before the state changes.

    ``on`` writes the id of every shard and mapping object that it changes to a record file, and ``off`` restores
    exactly what the record lists, so that a shard that was in maintenance for a reason of its own stays there.
    """

    help = 'Put shards and mapping objects into maintenance, and take them out of it again.'

    def add_arguments(self, parser):
        parser.add_argument(
            'action',
            choices=['on', 'off'],
            help='on puts the selection into maintenance, off restores what the record lists.',
        )
        selection = parser.add_mutually_exclusive_group()
        selection.add_argument(
            '-s',
            '--shard',
            nargs='+',
            dest='shard_aliases',
            metavar='ALIAS',
            help='The shards, each with every mapping object on it.',
        )
        selection.add_argument(
            '-m',
            '--mapping',
            nargs='+',
            dest='mapping_values',
            metavar='VALUE',
            help='The mapping objects of these mapping values, without their shards unless --whole-shard is given.',
        )
        selection.add_argument(
            '-l',
            '--lookup',
            nargs='+',
            dest='lookup_values',
            metavar='VALUE',
            help='The mapping objects of these lookup values, without their shards unless --whole-shard is given.',
        )
        selection.add_argument(
            '--all',
            action='store_true',
            dest='all_shards',
            help='Every shard, each with every mapping object on it. Only for on.',
        )
        parser.add_argument(
            '-w',
            '--whole-shard',
            action='store_true',
            dest='whole_shard',
            help=(
                'With --mapping or --lookup, also the shard of each mapping object, with every mapping object on it. '
                'Without it, the command asks, unless --noinput is given.'
            ),
        )
        parser.add_argument(
            '--record',
            required=True,
            dest='record_path',
            metavar='PATH',
            help='The JSON file that on writes and off reads and rewrites.',
        )
        parser.add_argument(
            '-q', '--quiet', '--silent', action='store_true', dest='quiet', help='Suppress output.', default=False
        )
        parser.add_argument(
            '--noinput', '--no-input', action='store_true', dest='no_input', help='Skip confirmation.', default=False
        )

    def handle(self, *args, **options):
        self.quiet = options['quiet']
        self.no_input = options['no_input']
        self.record_path = Path(options['record_path'])
        shard_aliases = options['shard_aliases']
        mapping_values = options['mapping_values']
        lookup_values = options['lookup_values']
        self.whole_shard = options['whole_shard']

        if (mapping_values or lookup_values) and not get_mapping_class():
            raise CommandError("--mapping and --lookup need a mapping model, and QUILT_DB has no 'MAPPING_MODEL'.")

        if self.whole_shard and not (mapping_values or lookup_values):
            raise CommandError('--whole-shard only applies to --mapping and --lookup.')

        if options['action'] == 'on':
            if not (shard_aliases or mapping_values or lookup_values or options['all_shards']):
                raise CommandError(
                    'Name the shards with --shard, the mapping objects with --mapping or --lookup, or use --all.'
                )

            self.turn_on(shard_aliases=shard_aliases, mapping_values=mapping_values, lookup_values=lookup_values)
        else:
            if options['all_shards']:
                raise CommandError('--all only applies to on: off restores what the record lists.')

            self.turn_off(shard_aliases=shard_aliases, mapping_values=mapping_values, lookup_values=lookup_values)

    def turn_on(self, shard_aliases, mapping_values, lookup_values):
        """
        Puts the shards of ``shard_aliases``, or every shard when no argument is given, with their mapping objects, and
        the mapping objects of ``mapping_values`` or ``lookup_values`` into maintenance, and records what it changes.
        With the whole shard, as ``includes_whole_shards()`` decides, the shards of those mapping objects take their
        place.
        """
        if self.record_path.exists():
            raise CommandError(
                f'The record {self.record_path} exists already. Turn its maintenance off first, or name another file.'
            )

        named_mapping_objects = []

        if mapping_values or lookup_values:
            named_mapping_objects = self.get_mapping_objects(mapping_values, lookup_values)

            if self.includes_whole_shards(
                'Also put the shard of each of these mapping objects into maintenance, with every mapping object on it?'
            ):
                shards = self.get_shards_of(named_mapping_objects)
                mapping_objects = []
            else:
                shards = []
                mapping_objects = named_mapping_objects
        else:
            shards = self.get_shards(shard_aliases)
            mapping_objects = []

        message = (
            f'This command puts {len(shards)} shard(s), with every mapping object on them, and {len(mapping_objects)} '
            'other mapping object(s) into maintenance, once the work inside them has finished.'
        )
        mapping_objects_that_were_not_named = self.describe_mapping_objects_that_were_not_named(
            shards, named_mapping_objects
        )

        if mapping_objects_that_were_not_named:
            message += (
                ' These mapping objects were not named, and go into maintenance with their shard: '
                f'{mapping_objects_that_were_not_named}.'
            )

        if not self.confirm(message):
            return

        self.record = {'shards': [], 'mappings': []}
        self.write_record(create=True)

        mapping_model = get_mapping_class()

        for shard in shards:
            mapping_objects_of_shard = (
                mapping_model.objects.using(get_primary_db_alias()).for_shard(shard).order_by('pk')
                if mapping_model
                else []
            )
            self.switch(shard, mapping_objects_of_shard, State.MAINTENANCE)

        for mapping_object in mapping_objects:
            self.switch(None, [mapping_object], State.MAINTENANCE)

        if self.record['shards'] or self.record['mappings']:
            self.print(
                f'Put {len(self.record["shards"])} shard(s) and {len(self.record["mappings"])} mapping object(s) into '
                f'maintenance. Run shard_maintenance off --record {self.record_path} to restore them.'
            )
        else:
            self.record_path.unlink()
            self.print('Nothing was put into maintenance, so no record was kept.')

    def turn_off(self, shard_aliases, mapping_values, lookup_values):
        """
        Restores the shards and mapping objects that the record lists, restricted to the shards of ``shard_aliases``
        and their mapping objects, or to the mapping objects of ``mapping_values`` or ``lookup_values``, and removes
        them from the record. With the whole shard, as ``includes_whole_shards()`` decides, the shards of those mapping
        objects take their place.
        """
        if not self.record_path.exists():
            raise CommandError(f'The record {self.record_path} does not exist.')

        self.record = self.read_record()
        mapping_model = get_mapping_class()
        shard_class = get_shard_class()

        recorded_shards = list(
            shard_class.objects.using(get_primary_db_alias()).filter(pk__in=self.record['shards']).order_by('pk')
        )
        recorded_mapping_objects = (
            list(
                mapping_model.objects.using(get_primary_db_alias())
                .filter(pk__in=self.record['mappings'])
                .order_by('pk')
            )
            if mapping_model
            else []
        )

        selected_shard_ids = None

        if shard_aliases:
            selected_shard_ids = {shard.id for shard in self.get_shards(shard_aliases)}
        elif mapping_values or lookup_values:
            named_mapping_objects = self.get_mapping_objects(mapping_values, lookup_values)

            if self.includes_whole_shards(
                'Also take the shard of each of these mapping objects out of maintenance, with every mapping object on '
                'it that the record lists?'
            ):
                selected_shard_ids = {mapping_object.shard_id for mapping_object in named_mapping_objects}
            else:
                selected_keys = {mapping_object.pk for mapping_object in named_mapping_objects}
                recorded_shards = []
                recorded_mapping_objects = [
                    mapping_object for mapping_object in recorded_mapping_objects if mapping_object.pk in selected_keys
                ]

        if selected_shard_ids is not None:
            recorded_shards = [shard for shard in recorded_shards if shard.id in selected_shard_ids]
            recorded_mapping_objects = [
                mapping_object
                for mapping_object in recorded_mapping_objects
                if mapping_object.shard_id in selected_shard_ids
            ]

        if not self.confirm(
            f'This command takes {len(recorded_shards)} shard(s) and {len(recorded_mapping_objects)} mapping object(s) '
            f'that {self.record_path} lists out of maintenance.'
        ):
            return

        if not (shard_aliases or mapping_values or lookup_values):
            self.forget_rows_that_no_longer_exist(recorded_shards, recorded_mapping_objects)

        for shard in recorded_shards:
            self.switch(
                shard,
                [mapping_object for mapping_object in recorded_mapping_objects if mapping_object.shard_id == shard.id],
                State.ACTIVE,
            )

        restored_shard_ids = {shard.id for shard in recorded_shards}

        for mapping_object in recorded_mapping_objects:
            if mapping_object.shard_id not in restored_shard_ids:
                self.switch(None, [mapping_object], State.ACTIVE)

        if self.record['shards'] or self.record['mappings']:
            self.print(
                f'{self.record_path} still lists {len(self.record["shards"])} shard(s) and '
                f'{len(self.record["mappings"])} mapping object(s) in maintenance.'
            )
        else:
            self.record_path.unlink()
            self.print(f'Everything that {self.record_path} listed is out of maintenance, and the record is removed.')

    def switch(self, shard, mapping_objects, state):
        """
        Switches ``shard``, unless it is None, and then each mapping object of ``mapping_objects`` to ``state``. The
        record file is rewritten for each row, as ``switch_row()`` describes.

        Into maintenance, only a row that is active is switched and recorded. Out of maintenance, only a row that is in
        maintenance is switched, a row that is no longer in maintenance is reported, and both leave the record.

        The command holds one lock at a time: the exclusive lock of each row is taken before the row is switched and
        released right after, so that a shard with many mapping objects does not fill the lock table of Postgres. A
        ``use_shard()`` or ``use_shard_for()`` that enters after the lock of a row is released reads the new state. A
        ``use_shard_for()`` that waits for the lock of its mapping value takes the lock of the shard without waiting
        once it has it, and finds it free, because the lock of the shard is released before the first lock of a
        mapping value is taken.
        """
        if shard is not None:
            self.print_lock(f"shard '{shard.alias}'")

            if self.acquire_exclusive_lock_of_shard_on_current_node(shard):
                try:
                    self.switch_row(shard, 'shards', f"Shard '{shard.alias}'", state)
                finally:
                    release_exclusive_lock_of_shard(shard)
            else:
                self.skip_row_that_no_longer_exists(shard, 'shards', f"Shard '{shard.alias}'")

        for mapping_object in mapping_objects:
            mapping_value = mapping_value_of(mapping_object)
            self.print_lock(f"mapping value '{mapping_value}'")
            acquire_exclusive_lock_of_mapping_value_on_every_node(mapping_value)

            try:
                self.switch_row(
                    mapping_object,
                    'mappings',
                    f'Mapping object of {self.name_of_mapping_object(mapping_object)}',
                    state,
                )
            finally:
                release_exclusive_lock_of_mapping_value_on_every_node(mapping_value)

    @staticmethod
    def acquire_exclusive_lock_of_shard_on_current_node(shard):
        """
        Takes the exclusive lock of ``shard`` on the node that the shard registry names for it now, waits for it, and
        returns True. ``move_shard_to_node`` can move the shard to another node while the command waits for the lock:
        the lock is then released, and taken again on the new node, where ``use_shard()`` takes the shared lock of the
        shard. Returns False, without the lock, when the registry no longer has the shard, also when it is deleted while
        the command waits for the lock.
        """
        try:
            shard.refresh_from_db(fields=['node_name'])
        except type(shard).DoesNotExist:
            return False

        while True:
            locked_node_name = shard.node_name
            acquire_exclusive_lock_of_shard(shard)

            try:
                shard.refresh_from_db(fields=['node_name'])
            except type(shard).DoesNotExist:
                release_exclusive_lock_of_shard(shard, node_name=locked_node_name)
                return False

            if shard.node_name == locked_node_name:
                return True

            release_exclusive_lock_of_shard(shard, node_name=locked_node_name)

    def switch_row(self, row, kind, name, state):
        """
        Switches ``row``, a shard or a mapping object that this command holds the lock of, to ``state``, as
        ``switch()`` describes, and rewrites the record. ``kind`` is the key of the record that lists the row.

        Into maintenance, the record lists the row before its state is saved, and out of maintenance, the record lists
        it until its state is saved. When the command stops in between, the record lists a row that is active, which
        ``off`` reports and removes, but never a row in maintenance that ``off`` would leave there.

        A row that is deleted while the command waits for its lock is skipped, as ``skip_row_that_no_longer_exists()``
        describes.
        """
        # The state is read again now that the lock is held: it may have changed while the command waited.
        try:
            row.refresh_from_db(fields=['state'])
        except type(row).DoesNotExist:
            self.skip_row_that_no_longer_exists(row, kind, name)
            return

        key = record_key(row.pk)

        if state == State.MAINTENANCE:
            if row.state != State.ACTIVE:
                self.print(f'{name} is in maintenance already; it is not recorded, so off leaves it there.')
                return

            self.record[kind].append(key)
            self.write_record()
            save_state(row, State.MAINTENANCE)
            self.print(f'{name} is in maintenance.')
        else:
            if row.state == State.MAINTENANCE:
                save_state(row, State.ACTIVE)
                self.print(f'{name} is active.')
            else:
                self.print(f'{name} is no longer in maintenance; it is left alone.')

            self.record[kind].remove(key)
            self.write_record()

    def skip_row_that_no_longer_exists(self, row, kind, name):
        """
        Reports that ``row``, a shard or a mapping object, no longer exists, and removes it from the record when the
        record lists it under ``kind``, so that the command goes on with the next row.
        """
        self.print(f'{name} no longer exists; it is skipped.')
        key = record_key(row.pk)

        if key in self.record[kind]:
            self.record[kind].remove(key)
            self.write_record()

    def forget_rows_that_no_longer_exist(self, shards, mapping_objects):
        """
        Removes the ids of the record that no shard or mapping object has any more, and reports them, so that the
        record can become empty.
        """
        for kind, rows in (('shards', shards), ('mappings', mapping_objects)):
            existing_keys = {record_key(row.pk) for row in rows}

            for key in list(self.record[kind]):
                if key not in existing_keys:
                    self.print(f'The record lists {kind} id {key}, which no longer exists; it is left out.')
                    self.record[kind].remove(key)

        self.write_record()

    def get_shards(self, aliases):
        """
        Returns the shards of ``aliases``, or every shard when ``aliases`` is empty, read on the primary node, where the
        command saves them. Raises CommandError for an alias that no shard has.
        """
        shards = get_shard_class().objects.using(get_primary_db_alias()).order_by('pk')

        if not aliases:
            return list(shards)

        shards = list(shards.filter(alias__in=aliases))
        unknown_aliases = sorted(set(aliases) - {shard.alias for shard in shards})

        if unknown_aliases:
            raise CommandError('No shard has the alias {}.'.format(', '.join(f"'{a}'" for a in unknown_aliases)))

        return shards

    def get_mapping_objects(self, mapping_values, lookup_values):
        """
        Returns the mapping objects of ``mapping_values``, or of ``lookup_values`` when they are given, read on the
        primary node, where the command saves them. Each mapping object is returned once, also when two values name it,
        such as ``1`` and ``01``. Raises CommandError for a lookup value that cannot be read, as
        ``lookup_value_from_command_line()`` reads it, and for a value that no mapping object has, also when its field
        cannot read it, such as a slug for a UUIDField.
        """
        mapping_model = get_mapping_class()
        queryset = mapping_model.objects.using(get_primary_db_alias())

        if lookup_values:
            kind = 'lookup'
            values_by_text = {text: read_lookup_value_from_command_line(mapping_model, text) for text in lookup_values}
            read = queryset.for_lookup
        else:
            kind = 'mapping'
            values_by_text = {text: text for text in mapping_values}
            read = queryset.for_target

        mapping_objects_by_key = {}
        unknown_values = []

        for text, value in values_by_text.items():
            try:
                mapping_object = read(value)
            except (mapping_model.DoesNotExist, ValidationError, ValueError):
                unknown_values.append(text)
            else:
                mapping_objects_by_key.setdefault(mapping_object.pk, mapping_object)

        if unknown_values:
            raise CommandError(
                'No mapping object has the {} value {}.'.format(kind, ', '.join(f"'{v}'" for v in unknown_values))
            )

        return list(mapping_objects_by_key.values())

    def get_shards_of(self, mapping_objects):
        """
        Returns the shards of ``mapping_objects``, each once, read on the primary node, where the command saves them.
        """
        shard_ids = {mapping_object.shard_id for mapping_object in mapping_objects}
        return list(get_shard_class().objects.using(get_primary_db_alias()).filter(pk__in=shard_ids).order_by('pk'))

    def includes_whole_shards(self, question):
        """
        Returns whether the command includes the whole shard of each mapping object that --mapping or --lookup names:
        True with --whole-shard, False with --noinput, and otherwise the answer to ``question``.
        """
        if self.whole_shard:
            return True

        if self.no_input:
            return False

        # This question comes before the confirmation, because the confirmation lists the mapping objects that the
        # answer adds. A script that answers the questions of the command needs --whole-shard or --noinput.
        return (
            input(f"{question} Type 'yes' to include the whole shard, or anything else for only the mapping objects: ")
            == 'yes'
        )

    def describe_mapping_objects_that_were_not_named(self, shards, named_mapping_objects):
        """
        Returns the mapping objects on ``shards`` that ``named_mapping_objects`` does not have, by shard alias, as in
        ``alpha: 'globex' (2), 'hooli' (5)``, or an empty string when there are none.
        """
        mapping_model = get_mapping_class()

        if not (mapping_model and named_mapping_objects):
            return ''

        named_keys = {mapping_object.pk for mapping_object in named_mapping_objects}
        descriptions = []

        for shard in shards:
            names = [
                self.name_of_mapping_object(mapping_object)
                for mapping_object in mapping_model.objects.using(get_primary_db_alias())
                .for_shard(shard)
                .order_by('pk')
                if mapping_object.pk not in named_keys
            ]

            if names:
                descriptions.append('{}: {}'.format(shard.alias, ', '.join(names)))

        return '; '.join(descriptions)

    @staticmethod
    def name_of_mapping_object(mapping_object):
        """
        Returns the name of ``mapping_object`` in the output: the lookup value that --lookup reads, in quotes, followed
        by its mapping value in parentheses when the lookup field is another field than the mapping field. The lookup
        value has the values of the lookup fields, separated by commas, without the last ones that have their default,
        such as 'acme' or 'acme,True'.
        """
        mapping_value = mapping_value_of(mapping_object)
        mapping_model = type(mapping_object)

        if mapping_model.lookup_field == (mapping_model.mapping_field,):
            return f"'{mapping_value}'"

        field_names = list(mapping_model.lookup_field)
        values = [mapping_object.serializable_value(field_name) for field_name in field_names]
        defaults = mapping_model.lookup_defaults

        while field_names and field_names[-1] in defaults and values[-1] == defaults[field_names[-1]]:
            field_names.pop()
            values.pop()

        return "'{}' ({})".format(','.join(str(value) for value in values), mapping_value)

    def read_record(self):
        """
        Returns the record. Each id is read as the primary key field of its model reads it and written as
        ``record_key()`` returns it, and an id that the record lists twice is kept once, so that the command finds each
        id of a record that another tool wrote, such as ``"3"`` for 3. Raises CommandError for a record that is not
        valid JSON, that does not have both lists, or that lists an id that is not a primary key.
        """
        try:
            record = json.loads(self.record_path.read_text())
        except ValueError as error:
            raise CommandError(f'The record {self.record_path} is not valid JSON: {error}')

        if not isinstance(record, dict) or not all(
            isinstance(record.get(kind), list) for kind in ('shards', 'mappings')
        ):
            raise CommandError(f"The record {self.record_path} needs a list of 'shards' and a list of 'mappings'.")

        mapping_model = get_mapping_class()

        return {
            'shards': self.read_record_keys(record['shards'], 'shards', get_shard_class()),
            'mappings': (
                self.read_record_keys(record['mappings'], 'mappings', mapping_model)
                if mapping_model
                else record['mappings']
            ),
        }

    def read_record_keys(self, keys, kind, model):
        """
        Returns ``keys``, the ids that the record lists under ``kind``, each read by the primary key field of ``model``
        and written as ``record_key()`` returns it, without the ids that are listed twice. Raises CommandError for an id
        that the field cannot read.
        """
        primary_key_field = model._meta.pk
        read_keys = []

        for key in keys:
            try:
                primary_key = primary_key_field.to_python(key)
            except ValidationError:
                primary_key = None

            if primary_key is None:
                raise CommandError(
                    f'The record {self.record_path} lists {kind} id {key!r}, which is not a primary key of '
                    f'{model._meta.label}.'
                )

            read_keys.append(record_key(primary_key))

        return list(dict.fromkeys(read_keys))

    def write_record(self, create=False):
        """
        Writes the record. The first write creates the file, and fails when it exists, so that two commands cannot
        share a record. Every later write replaces the file in one step, so that the file is never half written.
        """
        content = json.dumps(self.record)

        if create:
            with self.record_path.open('x') as record_file:
                record_file.write(content)
            return

        descriptor, temporary_path = tempfile.mkstemp(dir=self.record_path.parent, prefix=f'.{self.record_path.name}.')

        try:
            with os.fdopen(descriptor, 'w') as record_file:
                record_file.write(content)
            os.replace(temporary_path, self.record_path)
        except BaseException:
            Path(temporary_path).unlink(missing_ok=True)
            raise

    def confirm(self, message):
        if self.no_input:
            return True

        return input(f"{message} Type 'yes' if you want to continue: ") == 'yes'

    def print_lock(self, name):
        """
        Writes which lock the command is about to take, and flushes, so that the last line names the lock that the
        command waits for while work inside the shard holds it up.
        """
        self.print(f'Taking the lock of {name}...')
        self.stdout.flush()

    def print(self, message):
        if not self.quiet:
            self.stdout.write(message)
