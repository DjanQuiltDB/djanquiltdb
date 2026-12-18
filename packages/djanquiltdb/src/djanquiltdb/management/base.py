from collections import defaultdict

from django.conf import settings
from django.core.management import CommandError
from django.db import DEFAULT_DB_ALIAS, connections

from djanquiltdb.postgresql_backend.base import PUBLIC_SCHEMA_NAME
from djanquiltdb.utils import (
    get_all_databases,
    get_primary_db_alias,
    get_shard_class,
    get_template_name,
    table_exists,
    use_shard,
)


def read_lookup_value_from_command_line(mapping_model, text):
    """
    Returns the lookup value of the command-line option ``text``, as ``lookup_value_from_command_line()`` reads it.
    Raises CommandError with the reason when the text cannot be read.
    """
    # The database backend imports this module, which can be before the models of djanquiltdb can be imported.
    from djanquiltdb.models import lookup_value_from_command_line

    try:
        return lookup_value_from_command_line(mapping_model, text)
    except ValueError as error:
        raise CommandError(f"The lookup value '{text}' cannot be read: {error}")


def shard_table_exists(node_name=DEFAULT_DB_ALIAS):
    """
    Returns whether the public schema of the node has the table of the Shard model.
    """
    return table_exists(connections[node_name], get_shard_class()._meta.db_table)


def get_shards_by_node(node_names):
    """
    Read the shard registry once, from the primary connection, and group the selected nodes' shards by the node they
    live on. Reading the registry per node instead hands back every shard once per node that mirrors the registry table.
    """
    primary = settings.QUILT_DB.get('PRIMARY_DB_ALIAS', DEFAULT_DB_ALIAS)
    if not shard_table_exists(primary):
        return {}

    shards_by_node = defaultdict(list)
    with use_shard(node_name=primary, schema_name=PUBLIC_SCHEMA_NAME):
        for shard in get_shard_class().objects.filter(node_name__in=node_names):
            shards_by_node[shard.node_name].append(shard)

    return shards_by_node


def get_databases_and_schema_from_options(options):
    database = options.pop('database', None)
    schema_name = options.pop('schema_name', None)

    # Note that this option is only used internal in the sharding library and cannot be called from the command line.
    check_shard = options.pop('check_shard', True)

    # Get the database we're operating from
    if not database or database == 'all':
        databases = get_all_databases()
    elif database not in get_all_databases():
        raise CommandError('The database you provided does not exist.')
    else:
        databases = [database]

    if schema_name and check_shard and schema_name not in ['public', get_template_name()]:
        if not shard_table_exists(get_primary_db_alias()):
            raise CommandError(
                'You cannot check whether a shard exists because the public schema does not contain the shard table.'
            )

        shards = get_shard_class().objects.using(get_primary_db_alias())
        for database_ in databases:
            if not shards.filter(schema_name=schema_name, node_name=database_).exists():
                raise CommandError('Shard {}|{} does not exist.'.format(database_, schema_name))

    return databases, schema_name
