import copy
import functools
from collections import defaultdict
from io import StringIO

import progressbar
from django.core.management import BaseCommand, CommandError
from django.db import connections, models
from django.db.models.fields import AutoFieldMixin

from djanquiltdb import ShardingMode, State
from djanquiltdb.options import ShardOptions
from djanquiltdb.plugins import entered_plugin_hook_contexts, run_plugin_hooks
from djanquiltdb.utils import (
    acquire_exclusive_lock_of_mapping_value_on_every_node,
    create_schema_on_node,
    get_all_databases,
    get_all_public_models,
    get_all_sharded_models,
    get_mapping_class,
    get_model_sharding_mode,
    get_primary_db_alias,
    get_shard_class,
    release_exclusive_lock_of_mapping_value_on_every_node,
    shard_lock_key,
    transaction_for_nodes,
)


def indent(text, indentation=1):
    return '{}{}'.format(' ' * indentation * 4, text)


def color(text, code):
    return '\033[{}m{}\033[0m'.format(code, text)


green = functools.partial(color, code='32')
gray = functools.partial(color, code='8')


class Command(BaseCommand):
    def add_arguments(self, parser):
        parser.add_argument(
            '--source-shard-alias',
            '-n',
            action='store',
            dest='source_shard_alias',
            help='Name of the shard which will move.',
            required=True,
        )
        parser.add_argument(
            '--target-node-alias',
            '-t',
            action='store',
            dest='target_node_alias',
            help='Name of the node which will receive the shard.',
            required=True,
        )
        parser.add_argument(
            '--batch-size',
            '-b',
            action='store',
            dest='batch_size',
            type=int,
            help='Size of the fetch batches during retargeting. 10k is the default',
            required=False,
            default=10000,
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
        self.batch_size = options['batch_size']

        source_shard_alias = options['source_shard_alias']
        self.source_shard = self.get_source_shard(alias=source_shard_alias)
        self.target_node = self.get_target_node(options=options)
        source_node = self.source_shard.node_name

        self.old_source_states = {}  # Used to keep track of the old source states

        if (not isinstance(self.batch_size, int)) or self.batch_size < 1:
            raise CommandError(f"Batch size must be an int of 1 or higher, not '{self.batch_size}'")

        if not self.no_input:
            confirm = input(
                'This command will move a shard from one node to another. This will start with putting the '
                'shard (and if applicable, all mapping objects on it) in maintenance and acquiring an '
                'exclusive lock.'
                "Type 'yes' if you want to continue: "
            )
            if confirm != 'yes':
                return

        try:
            # Inside the try: a failure while flipping mapping objects into maintenance must restore the ones already
            # flipped, exactly like a failure of the move itself.
            self.pre_execution()

            self.print('Moving shard...')
            self.move_shard()
        except Exception as error:
            self.post_execution(succeeded=False)
            raise error
        else:
            self.post_execution(succeeded=True)
        self.print(green(f'Done. Shard {self.source_shard} moved to node {self.target_node}'))
        self.print(
            f'The source data is still at {source_node}|{self.source_shard.schema_name}. Verify the move, then '
            'remove that schema with the purge_schema command; the shard cannot move back to '
            f'{source_node} until it is gone.'
        )

    def print(self, *args):
        if not self.quiet:
            print(*args)

    def bar_update(self, bar):
        if not self.quiet:
            bar.update()

    def bar_finish(self, bar):
        if not self.quiet:
            bar.finish()

    def get_source_shard(self, alias):
        """
        Get shard based on alias.
        """
        # The shard registry is mirrored, so the command saves the shard on the primary node. The command reads it there
        # too, so that it starts from the row that it saves.
        shard = get_shard_class().objects.using(get_primary_db_alias()).filter(alias=alias).first()
        if not shard:
            raise CommandError("No shard could be found with alias '{}'".format(alias))
        return shard

    def get_target_node(self, options):
        node = options['target_node_alias']
        if node not in get_all_databases():
            raise CommandError("Could not find node '{}' in known set of databases".format(node))
        if connections[node].get_ps_schema(self.source_shard.schema_name):
            raise CommandError("Shard '{}' already exists on target node '{}'".format(self.source_shard, node))

        return node

    def pre_execution(self):
        """
        Runs before the move. Takes the exclusive advisory lock of the source shard on the node of the shard and puts
        the source shard in maintenance. Then, for each mapping object of the source shard, takes the exclusive advisory
        lock of its mapping value on every node and puts the mapping object in maintenance.

        An exclusive lock waits until every use_shard that holds the shared lock of the same key is left, and makes each
        use_shard that is entered later wait until the command releases the lock. A use_shard that is given the shard
        and a mapping value takes the lock of the shard before the lock of the mapping value, as this method does, so it
        can always take the lock of its mapping value and be left. use_shard_for() takes the lock of the mapping value
        first, and does not wait for the lock of the shard. So the command and the use_shard contexts do not wait for
        each other.
        """
        source_connection = connections[self.source_shard.node_name]
        mapping_model = get_mapping_class()

        if not self.quiet:
            bar = progressbar.ProgressBar(
                max_value=progressbar.UnknownLength,
                widgets=[progressbar.RotatingMarker(), ' Acquiring locks; ', progressbar.Timer()],
            )

        # Take the exclusive advisory lock of the source shard, whose shared lock use_shard takes.
        source_connection.acquire_advisory_lock(key=shard_lock_key(self.source_shard.id), shared=False)

        self.old_shard_state = self.source_shard.state
        self.source_shard.state = State.MAINTENANCE
        self.source_shard.save(update_fields=['state'])

        if mapping_model:
            for mapping_object in mapping_model.objects.for_shard(self.source_shard).iterator():
                # Take the exclusive advisory lock of the mapping value, whose shared lock use_shard_for() takes. For a
                # foreign key, serializable_value() returns the value that the field stores without reading the related
                # row.
                mapping_value = mapping_object.serializable_value(mapping_model.mapping_field)
                acquire_exclusive_lock_of_mapping_value_on_every_node(mapping_value)

                self.old_source_states[mapping_object.id] = mapping_object.state
                mapping_object.state = State.MAINTENANCE
                mapping_object.save(update_fields=['state'])

        if not self.quiet:
            bar.finish()

    def move_shard(self):
        """
        Steps to move a shard are as following (inside a transaction):
        1) Make a schema on the target node
        2) Copy the data from the source schema to the target schema
        3) Retarget the relations between the target schema and the public schema if needed
        4) Move every sequence to its position on the source schema, then reset the sequences of the models to match
           the new data
        5) Upon transaction close, all fkeys constrains will be checked by postgres

        Steps 2 and 3 run with the user triggers of the target schema disabled. The rows already went through the
        triggers of the source schema when they were written, so a trigger, such as one that records history, would
        act on them a second time. The triggers can only be enabled again once the foreign keys of the copied rows are
        checked, so those checks run when step 3 ends.
        """
        nodes = list({self.source_shard.node_name, self.target_node})
        with transaction_for_nodes(nodes=nodes):
            create_schema_on_node(schema_name=self.source_shard.schema_name, node_name=self.target_node, migrate=True)

            self.target_shard_options = ShardOptions(
                node_name=self.target_node, schema_name=self.source_shard.schema_name
            )

            with entered_plugin_hook_contexts('move_shard_to_node.move_context', self):
                run_plugin_hooks('move_shard_to_node.pre_copy', self)

                with self.target_shard_options.use() as env:
                    with env.connection.user_triggers_disabled(env.connection.get_all_table_headers()):
                        self.copy_data()
                        self.retarget_relations()

                run_plugin_hooks('move_shard_to_node.post_copy', self)

                self.copy_sequence_positions()
                self.reset_sequences()
                self.refresh_materialized_views()

    def copy_data(self):
        """
        Copy all given data from the source to the target.
        Return a dict with the models as key and their exported fields as value.
        """
        bar = progressbar.ProgressBar(
            max_value=progressbar.UnknownLength,
            widgets=[
                progressbar.RotatingMarker(),
                ' Moving data from {} to {}; '.format(self.source_shard, self.target_node),
                progressbar.Timer(),
            ],
        )

        with self.source_shard.use(include_public=False, active_only_schemas=False, lock=False) as env:
            tables = env.connection.get_all_table_headers()
            tables.remove('django_migrations')  # No need to copy this one. It's already done by clone_schema

            columns_by_table = env.connection.get_copyable_column_names_by_table()

        for table in tables:
            # Export
            io = StringIO()
            with self.source_shard.use(include_public=False, active_only_schemas=False, lock=False) as env:
                cursor = env.connection.cursor()
                # Name the columns rather than selecting everything: a generated column cannot be written by COPY, and
                # the header line of this export is what the import below names on its own COPY. Leaving one out here
                # keeps it out of both.
                quote_name = env.connection.ops.quote_name
                columns = ', '.join(quote_name(column) for column in columns_by_table[table])
                query = cursor.mogrify(
                    'COPY (SELECT {columns} FROM "{t}") '  # nosec
                    "TO STDOUT WITH (FORMAT CSV, DELIMITER ';', HEADER, FORCE_QUOTE *)".format(  # nosec
                        columns=columns, t=table
                    )
                )
                self.copy_data_stream(cursor, query.decode() if isinstance(query, bytes) else query, io)

            # Import
            io.seek(0)
            headers = io.readline().strip().split(';')
            headers = ', '.join([f'"{h}"' for h in headers])
            io.seek(0)
            with self.target_shard_options.use() as env:
                cursor = env.connection.cursor()
                copy_sql = 'COPY "{t}" ({headers}) FROM STDIN WITH (FORMAT CSV, DELIMITER \';\', HEADER)'.format(  # nosec
                    t=table, headers=headers
                )
                self.copy_data_stream(cursor, copy_sql, io)

            self.bar_update(bar)

        self.bar_finish(bar)

    def refresh_materialized_views(self):
        """
        Re-populate the target's materialized views from the copied rows.

        clone_schema 'populates' them while the base tables are still empty, so we need to manually update them based on
        the complete newly formed destination schema. Views the source keeps unpopulated stay unpopulated. Dependencies
        refresh before any view depending on them.
        """
        with self.source_shard.use(include_public=False, active_only_schemas=False, lock=False) as env:
            populated = env.connection.get_populated_materialized_views()

        with self.target_shard_options.use() as env:
            env.connection.refresh_materialized_views(names=populated)

    @staticmethod
    def get_related_model(field):
        # Django < 2.0
        remote_field = 'rel' if hasattr(field, 'rel') else 'remote_field'
        related_model = getattr(field, remote_field)
        if not related_model.concrete:  # auto_created
            # The model is a mapping table for a many-to-one/many-to-many relation.
            # We want the target model in this case
            return related_model.model

    def get_mapped_value(self, model, nat_keys_value):
        """
        Give a set of natural keys.
        Get mapped value (so id on node A -> natural keys, natural keys -> id on node B).
        If the target object does not exist on the target node, copy it.
        Regardless if the target object is fetches or copied, put it through the same retargeting process as the
        source object.
        """

        # If the natural key fields consist of a relation field. Fetch and translate that object first (recursive).
        org_nat_keys_value = copy.deepcopy(nat_keys_value)
        for index, field_name in enumerate(model._meta.unique_together[0]):
            field = model._meta._forward_fields_map[field_name]
            if field.is_relation:
                related_nat_keys_value = self.look_up_source_natural_key(field.related_model, nat_keys_value[index])
                new_nat_keys_value = list(nat_keys_value)
                new_nat_keys_value[index] = self.get_mapped_value(field.related_model, related_nat_keys_value)
                nat_keys_value = tuple(new_nat_keys_value)

        mapped_value = self.look_up_target_primary_key(model, nat_keys_value)

        # If the target data does not contain the natural keys, then the object does not exist on the target node.
        # If we are allowed to copy it, we do so here (and call for it's retargeting) and add it to the target_data
        # dict.
        if not mapped_value:
            if getattr(model, '__allow_copy', True):
                with self.source_shard.use(active_only_schemas=False, lock=False):
                    source_object = model.objects.get_by_natural_key(*org_nat_keys_value)
                    self.clear_generated_primary_key(source_object)
                    timestamps = self.get_auto_now_timestamps(source_object)
                    self.print(indent(gray(f'Creating <{source_object._meta.object_name}>{source_object}'), 2))
                    source_object.save(using=self.target_shard_options, force_insert=True)

                    if timestamps:
                        model._base_manager.using(self.target_shard_options).filter(pk=source_object.pk).update(
                            **timestamps
                        )
                    self.print(
                        indent(
                            gray(f'Saved <{source_object._meta.object_name}>{source_object} to id {source_object.pk}'),
                            3,
                        )
                    )

                    self._check_relations(model, source_object)  # Recurse on the newly copied object.
                    mapped_value = source_object.pk
                    self.target_data[model][nat_keys_value] = mapped_value
            else:
                with self.source_shard.use(active_only_schemas=False, lock=False):
                    # Look the source object up by the original key: nat_keys_value holds relation ids already
                    # translated to the target node's numbering, which the source does not know.
                    source_object = model.objects.get_by_natural_key(*org_nat_keys_value)
                raise ValueError(
                    'Data "{}.{}: {} - {}" not found for on target shard "{}", and the model does not '
                    'allow the data to be copied.'.format(
                        model._meta.app_label,
                        model.__name__,
                        nat_keys_value,
                        source_object,
                        self.target_shard_options.node_name,
                    )
                )

        return mapped_value

    @staticmethod
    def get_auto_now_timestamps(source_object):
        """
        Returns the value of each field of a row that has auto_now or auto_now_add, by attname. Saving the row as a new
        row on the target node sets those fields to the current time, so the copy gets these values back after it is
        saved, and keeps the timestamps of the row that it copies. A queryset update writes them, because it does not
        set the fields again, and it reaches the fields of a parent model too. The update fires the triggers of the
        table of the public row, as its insert does.
        """
        return {
            field.attname: getattr(source_object, field.attname)
            for field in source_object._meta.concrete_fields
            if getattr(field, 'auto_now', False) or getattr(field, 'auto_now_add', False)
        }

    @staticmethod
    def clear_generated_primary_key(source_object):
        """
        Clear the primary key of a row that is about to be copied to the target node, when the database generates it.
        The target node then generates a key of its own, which does not collide with its other rows. Any other primary
        key, such as a UUID that the model generates, belongs to the row, and is kept. With multi-table inheritance, the
        key is generated for the table of the root model, and every child table takes its key from there through its
        parent link. The parent links are cleared too, because Django copies a parent link that is still set into the
        key of the parent when it saves the parent row.
        """
        key_fields = [source_object._meta.pk]

        while key_fields[-1].remote_field and key_fields[-1].remote_field.parent_link:
            key_fields.append(key_fields[-1].target_field)

        if isinstance(key_fields[-1], AutoFieldMixin):
            for key_field in key_fields:
                setattr(source_object, key_field.attname, None)

    def read_source_natural_keys(self, model, primary_keys):
        """
        Reads the natural key of each row of a public model whose primary key is in primary_keys from the source node,
        in one query, into source_data. A primary key that source_data has already is not read again. A primary key
        without a row on the source node gets None.
        """
        natural_keys_by_primary_key = self.source_data.setdefault(model, {})
        unread_primary_keys = [key for key in primary_keys if key not in natural_keys_by_primary_key]

        if not unread_primary_keys:
            return

        natural_keys_by_primary_key.update(dict.fromkeys(unread_primary_keys))

        with self.source_shard.use(active_only_schemas=False, lock=False):
            rows = model.objects.filter(pk__in=unread_primary_keys).values_list('pk', *model._meta.unique_together[0])

            for primary_key, *natural_key in rows:
                natural_keys_by_primary_key[primary_key] = tuple(natural_key)

    def read_target_primary_keys(self, model, natural_keys):
        """
        Reads the primary key of each row of a public model whose natural key is in natural_keys from the target node,
        in one query, into target_data. A natural key that target_data has already is not read again. A natural key
        without a row on the target node gets None. A natural key that has a foreign key holds the primary key of the
        row on the target node that the foreign key refers to.
        """
        primary_keys_by_natural_key = self.target_data.setdefault(model, {})
        unread_natural_keys = [key for key in natural_keys if key not in primary_keys_by_natural_key]

        if not unread_natural_keys:
            return

        primary_keys_by_natural_key.update(dict.fromkeys(unread_natural_keys))
        natural_key_field_names = model._meta.unique_together[0]

        if len(natural_key_field_names) == 1:
            condition = models.Q(**{f'{natural_key_field_names[0]}__in': [key[0] for key in unread_natural_keys]})

            # An __in lookup leaves out None, so a natural key that is NULL needs a condition of its own.
            if (None,) in unread_natural_keys:
                condition |= models.Q(**{f'{natural_key_field_names[0]}__isnull': True})
        else:
            condition = models.Q()

            for key in unread_natural_keys:
                condition |= models.Q(**dict(zip(natural_key_field_names, key)))

        with self.target_shard_options.use():
            for primary_key, *natural_key in model.objects.filter(condition).values_list(
                'pk', *natural_key_field_names
            ):
                primary_keys_by_natural_key[tuple(natural_key)] = primary_key

    def look_up_source_natural_key(self, model, primary_key):
        """
        Returns the natural key of the row of a public model with the primary key on the source node, or None when the
        source node has no such row.
        """
        self.read_source_natural_keys(model, [primary_key])
        return self.source_data[model][primary_key]

    def look_up_target_primary_key(self, model, natural_key):
        """
        Returns the primary key of the row of a public model with the natural key on the target node, or None when the
        target node has no such row.
        """
        self.read_target_primary_keys(model, [natural_key])
        return self.target_data[model][natural_key]

    def read_keys_of_public_rows_that_batch_refers_to(self, model, objects):
        """
        Reads the keys that _check_relations needs for a batch of rows of the model: the natural keys of the public rows
        that their foreign keys refer to, from the source node, and the primary keys of the rows with those natural keys
        on the target node. It reads them with one query per public model and node, so that _check_relations does not
        need a query per row. A natural key that has a foreign key is left to _check_relations, because it has to be
        translated to the target node first.
        """
        primary_keys_by_related_model = defaultdict(set)

        for field_name, field_data in self.field_definitions[model].items():
            primary_keys_by_related_model[field_data['related_model']].update(
                getattr(obj, field_name) for obj in objects if getattr(obj, field_name)
            )

        for related_model, primary_keys in primary_keys_by_related_model.items():
            self.read_source_natural_keys(related_model, primary_keys)

            natural_key_field_names = related_model._meta.unique_together[0]
            if any(related_model._meta._forward_fields_map[name].is_relation for name in natural_key_field_names):
                continue

            natural_keys = {self.source_data[related_model][key] for key in primary_keys}
            natural_keys.discard(None)
            self.read_target_primary_keys(related_model, natural_keys)

    def _check_relations(self, model, object):
        """
        For the given object, loop over each relation field and fetch the related objects that matches on the target
        node. Save the object with the new relations.
        """
        self.print(indent(gray(f'Retargeting <{object._meta.object_name}>{object.pk}, '), 0))
        alter = False

        for field_name, field_data in self.field_definitions[model].items():
            related_model = field_data['related_model']

            object_field_value = getattr(object, field_name)
            if not object_field_value:
                # This field is empty; no need to map it to anything.
                self.print(
                    indent(
                        gray(f"Retargeting <{object._meta.object_name}>{object.pk}, field '{field_name}' is empty"), 1
                    )
                )
                continue

            nat_keys_value = self.look_up_source_natural_key(related_model, object_field_value)
            if not nat_keys_value and not model._meta.get_field(field_name).db_constraint:
                # A foreign key without a database constraint, such as the snapshot of a foreign key in an event of
                # django-pghistory, can outlive the row that it refers to. Neither node has a row to retarget it to, so
                # it keeps its value.
                self.print(
                    indent(
                        gray(
                            f'Retargeting <{object._meta.object_name}>{object.pk}, field {field_name} refers to a row '
                            f'that the source node does not have, and keeps its value'
                        ),
                        1,
                    )
                )
                continue

            if not nat_keys_value:
                raise ValueError(
                    f'No related data found for <{object._meta.object_name}>{object.pk}.{field_name}:'
                    f' {getattr(object, field_name)} on source shard'
                )

            mapped_value = self.get_mapped_value(related_model, nat_keys_value)
            # If the mapping is the same, this fields does not need to be translated
            if mapped_value == object_field_value:
                continue

            self.print(
                indent(
                    gray(f'Retargeting <{object._meta.object_name}>{object.pk}, field {field_name} to {mapped_value}'),
                    1,
                )
            )
            setattr(object, field_name, mapped_value)
            alter = True

        if alter:
            object.save(update_fields=self.field_definitions[model].keys(), force_update=True)

    def retarget_relations(self):
        """
        Retargeting of foreign keys from sharded data to public data goes as follows:
        1)  Gather a list of models that have relation fields to public models.
        2)  For each of these models, note down its relation fields and the natural key names of the related models.
        3)  Walk through the sharded models, in batches of their objects on the target node:
            4)  Read the natural keys of the public rows that the batch refers to from the source node. This is saved in
                `source_data`, with key: id and value: natural key values. Read the ids of the rows with those natural
                keys from the target node. This is saved in `target_data` with reverse mapping, so the key is the
                natural-key values, and the value is the id. Only the rows that the batch refers to are read.
            5)  For each object of the batch:
                6) Read the related id
                7) Look up the natural keys in `source_data`
                8A) Look up the new id on the target node in `target_data`
                8B) If it does not exist on the target node, copy it and go back to step 6 for that object.
                9) Write the new id to the object and save the model.
            A key that `source_data` or `target_data` does not have yet, such as a key of a copied public row, is read
            with a query of its own.

        You might reason: Why not just loop over the moved objects and use .get_natural_keys() and
        .by.natural.keys() to translate them one by one?
        Because I think this will be used to migrate millions of rows. And iterating over them and doing three
        queries for each, does not scale well.
        """
        # Select models that have a related field to a PUBLIC model
        sharded_models = [
            m
            for m in get_all_sharded_models(include_auto_created=True)
            if any(
                f
                for f in m._meta.fields
                if f.is_relation and get_model_sharding_mode(self.get_related_model(f)) == ShardingMode.PUBLIC
            )
        ]
        public_models = [
            m
            for m in get_all_public_models(include_auto_created=True)
            if any(
                f
                for f in m._meta.fields
                if f.is_relation and get_model_sharding_mode(self.get_related_model(f)) == ShardingMode.PUBLIC
            )
        ]

        self.field_definitions = defaultdict(lambda: defaultdict(dict))
        # <model>: {<field_name>: ('natural_keys': (nat key name 1, name 2), 'related_model': <related model name>)}
        self.source_data = defaultdict(dict)  # <model>: {<id>: (<natural key value>, natural key value 2>, etc)}
        self.target_data = defaultdict(dict)  # <model>: {(<natural key value>, natural key value 2>, etc): <id>}

        bar = progressbar.ProgressBar(
            max_value=progressbar.UnknownLength,
            widgets=[progressbar.RotatingMarker(), ' Retargeting relations;', progressbar.Timer()],
        )

        # Note down the relation fields of each model. Public models are included, because a public row that is copied
        # to the target node can relate to other public models as well.
        for model in sharded_models + public_models:
            self.field_definitions[model] = {}
            fields = list(
                f
                for f in model._meta.fields
                if f.is_relation and get_model_sharding_mode(self.get_related_model(f)) == ShardingMode.PUBLIC
            )
            for field in fields:
                related_model = self.get_related_model(field)
                natural_keys = related_model._meta.unique_together
                if not natural_keys:
                    raise ValueError('Model {} does not appear to have natural keys!'.format(related_model))
                self.field_definitions[model][field.attname] = {
                    'natural_keys': natural_keys[0],
                    'related_model': related_model,
                }

            self.bar_update(bar)

        # Use the source_data and target_data dicts to translate ids
        for model in sharded_models:
            with self.target_shard_options.use():
                # Check for all entries that need retargeting
                bounds = model.objects.aggregate(lowest=models.Min('pk'), highest=models.Max('pk'))
                if bounds['lowest'] is None:
                    # The shard holds no rows for this model, so there is nothing to retarget.
                    continue
                current_id, end_id = bounds['lowest'], bounds['highest']

                while current_id <= end_id:
                    object_batch = list(
                        model.objects.filter(pk__gte=current_id, pk__lt=current_id + self.batch_size).only(
                            *list(self.field_definitions[model].keys()) + ['pk']
                        )
                    )

                    self.read_keys_of_public_rows_that_batch_refers_to(model, object_batch)

                    for obj in object_batch:
                        self._check_relations(model, obj)
                        self.bar_update(bar)

                    current_id += self.batch_size

        self.bar_finish(bar)

    def copy_sequence_positions(self):
        """
        Move every sequence of the target schema forward to the position of the matching sequence on the source schema.
        The target was cloned from the template, so its sequences start at the template's positions, and
        reset_sequences only covers the sequences of the models' primary keys. A sequence is never moved back: the
        migration table's rows come from the target's template, not from the source, and its sequence must stay past
        them.

        Reading the positions requires SELECT on every sequence of the source schema. If the role can use a sequence
        but not read it, the move stops, the same as a clone does. Skipping the sequence would silently leave the
        matching target sequence at the template's position, and a role that cannot read the shard it moves is an
        operator error.
        """
        with self.source_shard.use(include_public=False, active_only_schemas=False, lock=False) as env:
            positions = env.connection.read_sequence_positions()

        with self.target_shard_options.use() as env:
            env.connection.move_sequences_to_positions(positions)

    def reset_sequences(self):
        """
        Reset the sequencers for all models on the target schema, including the auto-created many-to-many
        through models: their tables received rows in the copy just the same.
        """
        with self.target_shard_options.use() as env:
            env.connection.reset_sequence(model_list=get_all_sharded_models(include_auto_created=True))

    def post_execution(self, succeeded):
        """
        Runs after the move, whether the move succeeds or fails. Restores the state of the source shard and sets its
        node to the target node when the move succeeds, then restores the state of each mapping object, and only then
        releases the exclusive advisory locks that pre_execution takes. When a release raises, this method goes on with
        the other releases and raises the first error afterwards, so that a node that cannot be reached leaves no
        mapping object in maintenance.

        A use_shard_for() that waits for the lock of a mapping value tries to take the lock of the shard without waiting
        once it holds the lock of the mapping value. When the move failed, the shard stays on the node where this
        command holds the lock of the shard, so this method releases that lock before the locks of the mapping values.
        When the move succeeded, use_shard_for() tries to take the lock of the shard on the target node, where this
        command holds no lock.
        """
        source_connection = connections[self.source_shard.node_name]
        shard_key = shard_lock_key(self.source_shard.id)
        mapping_model = get_mapping_class()

        # Restore the state of the source shard, and set the node of the shard to the target node when the move
        # succeeds. pre_execution records the old state of the source shard just before it puts the shard in
        # maintenance. When pre_execution fails before that point, the shard is not in maintenance and has no state to
        # restore.
        if hasattr(self, 'old_shard_state'):
            self.source_shard.state = self.old_shard_state
            if succeeded:
                self.source_shard.node_name = self.target_node
            self.source_shard.save(update_fields=['state', 'node_name'])

        mapping_values = []

        if mapping_model:
            # old_source_states has the id and the old state of each mapping object that pre_execution puts in
            # maintenance.
            for root_object_id, state in self.old_source_states.items():
                mapping_object = mapping_model.objects.get(id=root_object_id)
                mapping_object.state = state
                mapping_object.save(update_fields=['state'])
                mapping_values.append(mapping_object.serializable_value(mapping_model.mapping_field))

        # Release the locks only after the shard and the mapping objects are saved: a use_shard_for that waits for the
        # lock of a mapping value, and a use_shard that waits for the lock of the shard, read the shard once they hold
        # the lock, and must read the shard where it is after the move.
        lock_releases = [
            functools.partial(release_exclusive_lock_of_mapping_value_on_every_node, mapping_value)
            for mapping_value in mapping_values
        ]
        shard_lock_release = functools.partial(source_connection.release_advisory_lock, key=shard_key, shared=False)

        if succeeded:
            lock_releases.append(shard_lock_release)
        else:
            lock_releases.insert(0, shard_lock_release)

        first_error = None

        for release_locks in lock_releases:
            try:
                release_locks()
            except Exception as error:
                if first_error is None:
                    first_error = error

        if first_error is not None:
            raise first_error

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
