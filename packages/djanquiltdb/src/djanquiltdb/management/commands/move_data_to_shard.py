import csv
import filecmp
import functools
import subprocess  # nosec
from io import StringIO
from tempfile import NamedTemporaryFile, TemporaryDirectory, gettempdir

import progressbar
from django.apps import apps
from django.contrib.admin.utils import NestedObjects
from django.core.exceptions import ValidationError
from django.core.management import BaseCommand, CommandError
from django.db import IntegrityError, connections
from django.db.models.signals import post_delete, pre_delete

from djanquiltdb import ShardingMode, State
from djanquiltdb.collector import SimpleCollector, key_collected_rows_by_concrete_model
from djanquiltdb.plugins import entered_plugin_hook_contexts, run_plugin_hooks
from djanquiltdb.utils import (
    acquire_exclusive_lock_of_mapping_value_on_every_node,
    disable_signals,
    get_all_sharded_models,
    get_mapping_class,
    get_model_sharding_mode,
    get_primary_db_alias,
    get_shard_class,
    pgtrigger_triggers_ignored,
    release_exclusive_lock_of_mapping_value_on_every_node,
    shard_lock_key,
    transaction_for_nodes,
    use_shard,
)


def indent(text, indentation=1):
    return '{}{}'.format(' ' * indentation * 4, text)


def color(text, code):
    return '\033[{}m{}\033[0m'.format(code, text)


green = functools.partial(color, code='32')
magenta = functools.partial(color, code='35')
bold = functools.partial(color, code='1')


class Command(BaseCommand):
    """
    This command migrates all data belonging to a single root_object from one shard to another.
    A root_object is the top object of a data hierarchy.

    With a mapping model configured, the mapping objects being moved are locked and put into maintenance for the
    duration; without one, the source shard is. The shards themselves stay ACTIVE and the target shard is never
    locked, so other tenants on either side keep working throughout.
    """

    help = 'Move all data belonging to a single root_object from one shard to another.'

    def add_arguments(self, parser):
        parser.add_argument(
            '--source-shard-alias',
            '-n',
            action='store',
            dest='source_shard_alias',
            help='Name of the shard where the root_object will be migrated from.',
            required=True,
        )
        parser.add_argument(
            '--target-shard-alias',
            '-t',
            action='store',
            dest='target_shard_alias',
            help='Name of the shard which will receive the data.',
            required=True,
        )
        parser.add_argument(
            '--model-name',
            action='store',
            dest='model_name',
            required=True,
            help='app_label.model_name of the root object.',
        )
        parser.add_argument(
            '--root-object-id', action='store', dest='root_object_id', help='ID of the root object.', required=True
        )
        parser.add_argument(
            '--reuse-simple-collector-for-delete',
            action='store_true',
            dest='reuse_simple_collector_for_delete',
            help="Do not use Django's original delete collector to determine what needs to be "
            'deleted from the source_shard, but reuse the data collector for copy.',
            default=False,
        )
        parser.add_argument(
            '-q', '--quiet', '--silent', action='store_true', dest='quiet', help='Suppress output.', default=False
        )
        parser.add_argument(
            '--noinput', '--no-input', action='store_true', dest='no_input', help='Skip confirmation.', default=False
        )
        parser.add_argument(
            '--nodelete',
            '--no-delete',
            action='store_true',
            dest='no_delete',
            help='Skip deleting data from the old shard.',
            default=False,
        )
        parser.add_argument(
            '--keep-validation-files',
            action='store_true',
            dest='keep_validation_files',
            help='Keep the two artifacts the validation step creates in /tmp/ containing the postgres '
            'dump of all collected and written data.',
            default=False,
        )

    def handle(self, *args, **options):
        """
        Move data, based on model name and id, from the source shard to the target shard.
        The mapping objects being moved (or, without a mapping model, the source shard) are put into maintenance
        during this; the target shard stays live.
        Delete the original data (if --no-delete is not provided) and release the transaction only after the migration
        is verified.
        """
        self.quiet = options['quiet']
        self.no_input = options['no_input']
        self.reuse_data = options['reuse_simple_collector_for_delete']
        self.root_object_id = options['root_object_id']
        self.old_source_state = {}  # Used to keep track of the old source states
        self.pk_set_of_copied_rows = None

        self.model_name = options['model_name']
        source_shard_alias = options['source_shard_alias']

        if not self.no_input:
            confirm = input(
                'This command will move data from one shard to another. This will start with putting the '
                'mapping objects being moved (or, without a mapping model, the source shard) in maintenance '
                "and acquiring an exclusive lock. Type 'yes' if you want to continue: "
            )
            if confirm != 'yes':
                return

        self.source_shard = self.get_shard(alias=source_shard_alias)
        self.target_shard = self.get_target_shard(options=options)

        if self.source_shard.node_name != self.target_shard.node_name:
            raise ValidationError(
                f'The source shard {self.source_shard} and target shard {self.target_shard} are on '
                'different database nodes. This command does not work across nodes.'
                'Move data to a shard on the same node as the source, then use the '
                'move_shard_to_node command to migrate the data to a different node.'
            )

        objects = self.get_objects(self.source_shard)

        try:
            # Inside the try: a failure while entering maintenance must restore whatever states were already flipped,
            # exactly like a failure of the move itself.
            self.pre_execution(root_objects=objects)

            self.print('Gathering data:')

            collector = self.get_data_collector(objects=objects)
            data = collector.data
            # A hook can remove rows from the collected data, so they are neither copied nor deleted.
            run_plugin_hooks('move_data_to_shard.post_collect', self, data)

            # Get the pk_set, which is needed for moving and confirming the data integrity
            with use_shard(self.source_shard, active_only_schemas=False, lock=False):
                pk_set = {model: [instance.pk for instance in instances] for model, instances in data.items()}

            if not self.confirm(data):
                # We don't want to continue, let's make sure we release the locks and set the shards to active again
                self.post_execution(succeeded=False)
                return

            # Pushing the node names through a set means we end up with a list of unique names.
            nodes = list({self.source_shard.node_name, self.target_shard.node_name})
            with (
                transaction_for_nodes(nodes=nodes),
                # The rows only change shards, so no django-pgtrigger trigger acts on the copy or the delete. The
                # command rejects a target shard on another node, so the node of the source shard is the node of both.
                pgtrigger_triggers_ignored(self.source_shard),
                entered_plugin_hook_contexts('move_data_to_shard.move_context', self),
            ):
                run_plugin_hooks('move_data_to_shard.pre_copy', self, pk_set)
                model_fields = self.copy_data(pk_set=pk_set)
                self.pk_set_of_copied_rows = pk_set
                self.reset_sequencers(data=data)

                if not self.confirm_data_integrity(pk_set=pk_set, model_fields=model_fields, options=options):
                    raise IntegrityError('Data was not successfully copied.')

                run_plugin_hooks('move_data_to_shard.post_copy', self, pk_set)

                if not options.get('no_delete'):
                    # Delete the data. Pick the current collector if we reuse the data and pick Django's nested
                    # collector if we want to use the original collector.
                    delete_collector = (
                        collector
                        if self.reuse_data
                        else self.get_data_collector(objects=objects, use_original_collector=True)
                    )
                    self.delete_data(collector=delete_collector, pk_set=pk_set)
                else:
                    self.print('Skipped deleting data from the source shard.')

                # After the delete, not before: refreshing the source while it still holds the rows it is about to
                # lose would leave its stored views describing a state that no longer exists.
                self.refresh_materialized_views()
        except Exception as error:
            self.post_execution(succeeded=False)
            raise error
        else:
            self.post_execution(succeeded=True)

        self.print(green('Done. Moved {} data points'.format(sum(map(len, data.values())))))

    def print(self, *args):
        if not self.quiet:
            print(*args)

    def confirm(self, data):
        if not self.no_input or not self.quiet:
            print()
            print('Data:')
            for model, instances in data.items():
                print(magenta(model))
                print(indent('{} datapoints'.format(len(instances))))

            if not self.no_input:
                confirm = input(
                    "Type 'yes' if you are sure if you want to move this data from {} to {}: ".format(
                        bold(self.source_shard), bold(self.target_shard)
                    )
                )
                if confirm != 'yes':
                    return False

        return True

    def get_objects(self, shard):
        """
        Get the objects based on the top level object's model name and object id. Note that this returns a list of
        objects.
        """
        with use_shard(shard, active_only_schemas=False):
            model = apps.get_model(self.model_name)
            if not get_model_sharding_mode(model) == ShardingMode.SHARDED:
                raise CommandError("'{}' is not a sharded model.".format(model))
            return [model.objects.get(id=self.root_object_id)]

    @staticmethod
    def get_shard(alias):
        """
        Get shard based on alias.
        """
        # The shard registry is mirrored, so the command saves the shard on the primary node. The command reads it there
        # too, so that it starts from the row that it saves.
        shard = get_shard_class().objects.using(get_primary_db_alias()).filter(alias=alias).first()
        if not shard:
            raise CommandError("No shard could be found with alias '{}'".format(alias))
        return shard

    @staticmethod
    def get_target_shard(options):
        """
        Get the target shard based on the root_object and options.
        This function is here so one can easily override it for their own needs.
        """
        return Command.get_shard(alias=options.get('target_shard_alias'))

    def get_data_collector(self, objects, use_original_collector=False):
        sharded_models = get_all_sharded_models(include_auto_created=True)

        with use_shard(self.source_shard, active_only_schemas=False, lock=False) as env:
            if use_original_collector:
                collector = NestedObjects(using=env.options)
            else:
                collector = SimpleCollector(connection=env.connection, verbose=(not self.quiet))

            # Collect the data
            collector.collect(objects)
            key_collected_rows_by_concrete_model(collector)

            # And make sure we only collect data from sharded models
            for model in list(collector.data.keys()):
                if model not in sharded_models:
                    self.print(
                        'There might be something wrong with your data structure, because the collector '
                        'collected mirrored models. Check your data points closely to see if no unexpected '
                        'model instances are collected.'
                    )
                    del collector.data[model]

            return collector

    def copy_data(self, pk_set):
        """
        Copy all given data from the source to the target.
        Return a dict with the models as key and their exported fields as value.
        """
        model_fields = {}
        if not self.quiet:
            bar = progressbar.ProgressBar(
                max_value=progressbar.UnknownLength,
                widgets=[
                    progressbar.RotatingMarker(),
                    ' Moving data from {} to {}; '.format(self.source_shard, self.target_shard),
                    progressbar.Timer(),
                ],
            )

        with use_shard(self.source_shard, active_only_schemas=False, lock=False) as env:
            columns_by_table = env.connection.get_copyable_column_names_by_table()

        for model, pk_set in pk_set.items():
            # Export
            io = StringIO()
            with use_shard(self.source_shard, active_only_schemas=False, lock=False) as env:
                cursor = env.connection.cursor()
                # Name columns instead of using SELECT * so we omit generated columns
                quote_name = env.connection.ops.quote_name
                columns = ', '.join(quote_name(column) for column in columns_by_table[model._meta.db_table])
                query = cursor.mogrify(
                    'COPY (SELECT {columns} FROM "{t}" WHERE {pk} = ANY(%s)) '  # nosec
                    "TO STDOUT WITH CSV DELIMITER ';' HEADER".format(  # nosec
                        columns=columns, t=model._meta.db_table, pk=quote_name(model._meta.pk.column)
                    ),
                    [list(pk_set)],
                )
                self.copy_data_stream(cursor, query.decode() if isinstance(query, bytes) else query, io)

            # Read the csv headers from the output, and save them as a list of field names.
            # We will use this for importing and validation.
            io.seek(0)
            reader = csv.reader(io, delimiter=';')
            fields = next(reader)
            fields = ','.join('"{}"'.format(f) for f in fields)
            model_fields[model] = fields

            # Import
            io.seek(0)
            with use_shard(self.target_shard, active_only_schemas=False, lock=False) as env:
                cursor = env.connection.cursor()
                copy_sql = 'COPY "{t}" ({f}) FROM STDIN WITH CSV DELIMITER \';\' HEADER'.format(  # nosec
                    t=model._meta.db_table, f=fields
                )
                self.copy_data_stream(cursor, copy_sql, io)

            if not self.quiet:
                bar.update()

        if not self.quiet:
            bar.finish()

        return model_fields

    def reset_sequencers(self, data):
        """
        Reset the sequencers for all models on the target schema
        """
        with use_shard(self.target_shard, active_only_schemas=False, lock=False) as env:
            env.connection.reset_sequence(model_list=list(data.keys()))

    def refresh_materialized_views(self):
        """
        Repopulate the materialized views of both shards.

        The rows moved left one schema and arrived at the other, so a stored view on either side still holds what its
        tables said before the move. Unlike a shard move, both schemas were already there with rows of their own, so
        each side's own populated set is the gate: a view either schema deliberately leaves unpopulated stays that way.
        """
        for shard in (self.source_shard, self.target_shard):
            with use_shard(shard, active_only_schemas=False, lock=False) as env:
                env.connection.refresh_materialized_views()

    def _sort(self, source_file_name):
        """
        PostgreSQL's copy command will dump the data for the given table rows into a file for us. But it does not do so
        in a guaranteed order. So if we were to compare two data dumps, as we do in confirm_data_integrity, than
        we will find the resulting files to differ in order. Since we only need to know the same data is in both tables,
        we do not care for the export order. We use the external 'sort' command to order the data dumps alphabetically,
        so make them identical to each other if their contents are the same.
        """
        source_file_sorted_name = '{}-sorted'.format(source_file_name)

        try:
            subprocess.run(  # nosec
                ['sort', source_file_name, '-o', source_file_sorted_name], shell=False, check=True, timeout=60
            )
        except FileNotFoundError:
            raise CommandError("'sort' command is not available on your system")
        except subprocess.CalledProcessError as error:
            raise CommandError("'sort' failed with exit code {}".format(error.returncode))

        return source_file_sorted_name

    def validate_data_integrity(self, pk_set, model_fields, temp_dir):
        """
        Let both the source_shard and the target_shard export the data to a file and compare them.
        This happens in the following steps:
         - Create two temporary files
         - Per model, export the pk set to the files
         - Sort the two files to new files
         - Compare the two sorted files
        """
        if not self.quiet:
            bar = progressbar.ProgressBar(
                max_value=progressbar.UnknownLength,
                widgets=[progressbar.RotatingMarker(), ' Confirming data integrity; ', progressbar.Timer()],
            )

        with (
            NamedTemporaryFile(dir=temp_dir, prefix='source_', delete=False) as source_file,
            NamedTemporaryFile(dir=temp_dir, prefix='target_', delete=False) as target_file,
        ):
            for model, keys in pk_set.items():
                fields = model_fields.get(model)
                # Export
                query_string = 'COPY (SELECT {f} FROM "{t}" WHERE "{pk}" = ANY(%s)) TO STDOUT'.format(  # nosec
                    t=model._meta.db_table, f=fields, pk=model._meta.pk.column
                )

                # We let the copy functions just append to the output file
                with use_shard(self.source_shard, active_only_schemas=False, lock=False) as env:
                    cursor = env.connection.cursor()
                    query = cursor.mogrify(query_string, [keys])
                    self.copy_data_stream(cursor, query.decode() if isinstance(query, bytes) else query, source_file)

                with use_shard(self.target_shard, active_only_schemas=False, lock=False) as env:
                    cursor = env.connection.cursor()
                    query = cursor.mogrify(query_string, [keys])
                    self.copy_data_stream(cursor, query.decode() if isinstance(query, bytes) else query, target_file)

                if not self.quiet:
                    bar.update()

        # Sort the files alphabetically
        source_file_sorted_name = self._sort(source_file.name)
        if not self.quiet:
            bar.update()

        target_file_sorted_name = self._sort(target_file.name)
        if not self.quiet:
            bar.update()

        # Compare
        return filecmp.cmp(source_file_sorted_name, target_file_sorted_name)

    def confirm_data_integrity(self, pk_set, model_fields, options):
        """
        Call validate_data_integrity with or without a temporaryDirectory wrapped around it.
        For details about how the validation process works, see validate_data_integrity.
        """
        if not options.get('keep_validation_files', False):
            # We create a temporary directory so all temporary files and 'sort' artifacts are all neatly removed
            # at the end. Even when something fails halfway.
            with TemporaryDirectory(prefix='move_data_to_shard_validation_') as temp_dir:
                return self.validate_data_integrity(pk_set=pk_set, model_fields=model_fields, temp_dir=temp_dir)
        else:
            self.print('Validation artifacts can be found in: {}'.format(gettempdir()))
            return self.validate_data_integrity(pk_set=pk_set, model_fields=model_fields, temp_dir=None)

    def delete_data(self, collector, pk_set=None):
        """
        Delete the copied rows from the source shard, with the pre_delete and post_delete hooks of the plugins around
        the delete.

        Only the rows in pk_set are deleted, which are the rows that were copied. Django's collector finds the rows to
        delete again, and would also delete a row that a post_collect hook left out of the copy. When such a row still
        refers to a deleted row through a foreign key with a constraint, the transaction of the move fails instead.
        Without pk_set, the rows that the command copied are deleted, and the hooks receive their primary keys. When the
        command has not copied any rows, it raises TypeError.

        The delete and the hooks run with pre_delete and post_delete disconnected, the way purge_shard_data does: the
        rows deleted here were just copied to the target shard, so a handler cleaning up external resources keyed by
        them would destroy things the moved copy still references.
        """
        if pk_set is None:
            pk_set = getattr(self, 'pk_set_of_copied_rows', None)

        if pk_set is None:
            raise TypeError('delete_data() needs pk_set when the command has not copied any rows.')

        for model, instances in list(collector.data.items()):
            copied_pks = set(pk_set.get(model, ()))
            collector.data[model] = {instance for instance in instances if instance.pk in copied_pks}

        with disable_signals([pre_delete, post_delete]):
            run_plugin_hooks('move_data_to_shard.pre_delete', self, pk_set)

            with use_shard(self.source_shard, active_only_schemas=False, lock=False):
                collector.delete()

            run_plugin_hooks('move_data_to_shard.post_delete', self, pk_set)

    def pre_execution(self, root_objects):
        """
        Runs before the transaction of the move starts. With a mapping model, takes the exclusive advisory lock of the
        mapping value of each root object, which is the id of the root object, on every node, and puts the mapping
        object of that mapping value in maintenance. Without a mapping model, takes the exclusive advisory lock of the
        source shard on the node of the shard and puts the source shard in maintenance.

        An exclusive lock waits until every use_shard that holds the shared lock of the same key is left, and makes each
        use_shard that is entered later wait until the command releases the lock.
        """
        source_connection = connections[self.source_shard.node_name]
        mapping_model = get_mapping_class()

        if not self.quiet:
            bar = progressbar.ProgressBar(
                max_value=progressbar.UnknownLength,
                widgets=[progressbar.RotatingMarker(), ' Acquiring lock; ', progressbar.Timer()],
            )

        if mapping_model:
            for root_object in root_objects:
                root_object_id = root_object.id
                mapping_object = mapping_model.objects.for_target(root_object_id)

                # Take the exclusive advisory lock of the mapping value, whose shared lock use_shard_for() takes.
                acquire_exclusive_lock_of_mapping_value_on_every_node(root_object_id)

                self.old_source_state[root_object_id] = mapping_object.state
                mapping_object.state = State.MAINTENANCE
                mapping_object.save(update_fields=['state'])
        else:
            # Take the exclusive advisory lock of the source shard, whose shared lock use_shard takes.
            source_connection.acquire_advisory_lock(key=shard_lock_key(self.source_shard.id), shared=False)

            self.old_shard_state = self.source_shard.state
            self.source_shard.state = State.MAINTENANCE
            self.source_shard.save(update_fields=['state'])

        if not self.quiet:
            bar.finish()

    def post_execution(self, succeeded):
        """
        Runs after the move, whether the move succeeds, fails, or is cancelled at the confirmation. With a mapping
        model, restores the state of each mapping object that pre_execution puts in maintenance, and points the mapping
        object to the target shard when the move succeeds. Only then does it release the lock of each mapping value.
        When a release raises, this method goes on with the other releases and raises the first error afterwards, so
        that a node that cannot be reached leaves no mapping object in maintenance. Without a mapping model, restores
        the state of the source shard and releases the lock of the source shard.
        """
        source_connection = connections[self.source_shard.node_name]
        mapping_model = get_mapping_class()

        if mapping_model:
            # The loops read the mapping values and the old states from old_source_state, so the root objects are not
            # read from the shards.
            for root_object_id, state in self.old_source_state.items():
                mapping_object = mapping_model.objects.for_target(root_object_id)
                mapping_object.state = state

                if succeeded:
                    mapping_object.shard = self.target_shard

                mapping_object.save(update_fields=['state', 'shard'])

            first_error = None

            for root_object_id in self.old_source_state:
                try:
                    release_exclusive_lock_of_mapping_value_on_every_node(root_object_id)
                except Exception as error:
                    if first_error is None:
                        first_error = error

            if first_error is not None:
                raise first_error
        else:
            # pre_execution records the old state of the source shard just before it puts the shard in maintenance. When
            # pre_execution fails before that point, the shard is not in maintenance and has no state to restore.
            if hasattr(self, 'old_shard_state'):
                self.source_shard.state = self.old_shard_state
                self.source_shard.save(update_fields=['state'])
            source_connection.release_advisory_lock(key=shard_lock_key(self.source_shard.id), shared=False)

    @staticmethod
    def copy_data_stream(cursor, sql, file_obj):
        """
        Copy data using psycopg3's copy() API.
        For export (TO STDOUT): reads from copy and writes to file_obj
        For import (FROM STDIN): reads from file_obj and writes to copy
        """
        with cursor.copy(sql) as copy:
            # Check if it's TO STDOUT (export) or FROM STDIN (import)
            if 'TO STDOUT' in sql.upper():
                # Export: read from copy and write to file_obj
                # psycopg3 copy.read() returns bytes or memoryview
                while True:
                    data = copy.read()
                    if not data:
                        break
                    # Convert memoryview to bytes if needed
                    if isinstance(data, memoryview):
                        data = data.tobytes()
                    elif not isinstance(data, bytes):
                        data = bytes(data)
                    # Check if file_obj is in binary mode
                    if hasattr(file_obj, 'mode') and 'b' in file_obj.mode:
                        file_obj.write(data)
                    else:
                        file_obj.write(data.decode('utf-8'))
            else:
                # Import: read from file_obj and write to copy
                while True:
                    data = file_obj.read(8192)  # Read in 8KB blocks
                    if not data:
                        break
                    # Ensure data is bytes
                    if isinstance(data, str):
                        data = data.encode('utf-8')
                    copy.write(data)
