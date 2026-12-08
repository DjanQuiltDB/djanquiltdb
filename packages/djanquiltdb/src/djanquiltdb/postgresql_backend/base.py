"""
Taken, changed and adopted from:
    https://github.com/bernardopires/django-tenant-schemas/blob/master/tenant_schemas/postgresql_backend/base.py
Credits goes to bernardopires

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.  IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
IN THE SOFTWARE.
"""

import contextlib
import functools
import logging
import re
from collections import Counter

from django.conf import settings
from django.core.signals import setting_changed
from django.db.backends.base.base import NO_DB_ALIAS
from django.db.backends.postgresql.base import DatabaseWrapper as BaseDatabaseWrapper
from django.db.utils import DatabaseError, IntegrityError
from django.dispatch import receiver
from django.utils.module_loading import import_string
from psycopg.errors import InternalError

from djanquiltdb.postgresql_backend.introspection import DatabaseSchemaIntrospection
from djanquiltdb.postgresql_backend.utils import CursorDebugWrapper, CursorWrapper

logger = logging.getLogger(__name__)

# The SQL fragments below are inserted into the bodies of the functions that set_clone_function installs. They are
# Python strings, not SQL helper functions, to limit what the library stores in the public schema.


def identity_sequence_condition(sequence_oid):
    """
    Return an SQL condition that is true when the sequence with the given OID expression belongs to an identity column.
    An identity sequence has an internal ('i') dependency on its column, while a sequence owned by a serial column has
    an automatic ('a') one.
    """
    return (
        'EXISTS (SELECT 1 FROM pg_catalog.pg_depend identity_dep'
        f" WHERE identity_dep.classid = 'pg_catalog.pg_class'::regclass AND identity_dep.objid = {sequence_oid}"
        " AND identity_dep.deptype = 'i')"
    )


def column_owned_sequence_condition(sequence_oid):
    """
    Return an SQL condition that is true when the sequence with the given OID expression is owned by a column, either
    a serial column ('a') or an identity column ('i').
    """
    return (
        'EXISTS (SELECT 1 FROM pg_catalog.pg_depend column_owner_dep'
        f" WHERE column_owner_dep.classid = 'pg_catalog.pg_class'::regclass AND column_owner_dep.objid = {sequence_oid}"
        " AND column_owner_dep.refclassid = 'pg_catalog.pg_class'::regclass AND column_owner_dep.deptype IN ('a', 'i'))"
    )


def sequence_settings_clause(pg_sequence_alias):
    """
    Return an SQL expression that renders the settings in the pg_sequence row with the given alias as the options of a
    CREATE or ALTER SEQUENCE statement.
    """
    return (
        "format('AS %s INCREMENT BY %s MINVALUE %s MAXVALUE %s START WITH %s CACHE %s %s',"
        f' pg_catalog.format_type({pg_sequence_alias}.seqtypid, NULL), {pg_sequence_alias}.seqincrement,'
        f' {pg_sequence_alias}.seqmin, {pg_sequence_alias}.seqmax, {pg_sequence_alias}.seqstart,'
        f" {pg_sequence_alias}.seqcache, CASE WHEN {pg_sequence_alias}.seqcycle THEN 'CYCLE' ELSE 'NO CYCLE' END)"
    )


def sequence_settings_differ_condition(source_alias, dest_alias):
    """
    Return an SQL condition that is true when the pg_sequence rows with the two given aliases differ in any of the
    settings that sequence_settings_clause renders.
    """
    columns = ('seqtypid', 'seqincrement', 'seqmin', 'seqmax', 'seqstart', 'seqcache', 'seqcycle')
    return '({}) IS DISTINCT FROM ({})'.format(
        ', '.join(f'{source_alias}.{column}' for column in columns),
        ', '.join(f'{dest_alias}.{column}' for column in columns),
    )


def sequence_next_value_expression(last_value, is_called, increment):
    """
    Return a numeric SQL expression for the value that nextval() returns next for a sequence at the given position:
    the last value plus the increment if the last value was already returned (is_called), or else the last value
    itself.
    """
    return f'({last_value})::numeric + CASE WHEN {is_called} THEN ({increment}) ELSE 0 END'


def sequence_position_ahead_condition(next_value, current_next_value, increment):
    """
    Return an SQL condition that is true when a sequence with the given increment, at a position whose next value is
    next_value, is ahead of the position whose next value is current_next_value. "Ahead" means further in the
    direction the sequence counts, so for a descending sequence it means lower. Both sides are multiplied by the sign
    of the increment to cover that. The comparison is done in numeric, so it cannot overflow the sequence type's
    bounds, and does not lose the precision that a double precision sign() would.
    """
    return f'({next_value}) * sign(({increment})::numeric) > ({current_next_value}) * sign(({increment})::numeric)'


# Pairs each sequence in source_schema with its copy in dest_schema. The pairing goes by the role of the sequence, not
# by its name, because the names can differ between the two schemas:
# - an identity sequence ('identity') is paired with the identity sequence of the same table and column in the
#   destination;
# - a sequence owned by a serial column ('serial') is paired with the sequence of the same column in the destination.
#   That is the sequence the column owns, which is the one pg_get_serial_sequence() finds. If the column owns none, it
#   is the sequence the column's default takes its values from. If there is no such sequence either, it is the
#   destination sequence with the same name, unless that sequence is owned by a column. The name is the only link left
#   when a shard's defaults still take their values from the source's sequences. Only a default that uses a sequence
#   in the destination schema counts, and never one that uses an identity sequence, because a pair consists of two of
#   a shard's own sequences with the same role. (reset_sequence does follow a default into any schema, because it looks
#   for the sequence that inserts use, wherever that is);
# - any other sequence ('standalone') is paired with the destination sequence with the same name, unless that sequence
#   is owned by a column.
# A destination sequence in another schema is never paired, and an identity sequence is only paired as 'identity'. Each
# destination sequence is paired at most once. An identity pairing comes first, then a standalone one (for example
# when a serial column's default uses the sequence in the destination, while the source has it as a standalone
# sequence), and then the serial pairing whose source sequence name sorts first.
TEMPLATE_SEQUENCE_PAIRS_QUERY = f"""
SELECT DISTINCT ON (pair.dest_seq_oid) pair.*
  FROM (
SELECT src_seq.oid AS src_seq_oid, src_seq.relname AS src_seq_name, dest_seq.oid AS dest_seq_oid,
    dest_seq.relname AS dest_seq_name, 'identity' AS sequence_role, dest_cls.oid AS dest_table_oid,
    dest_cls.relname AS dest_table_name, dest_att.attname AS dest_column_name, dest_att.attnum AS dest_column_number
  FROM pg_catalog.pg_depend src_dep
  JOIN pg_catalog.pg_class src_seq ON src_seq.oid = src_dep.objid AND src_seq.relkind = 'S'
  JOIN pg_catalog.pg_class src_cls ON src_cls.oid = src_dep.refobjid AND src_cls.relkind IN ('r', 'p')
  JOIN pg_catalog.pg_attribute src_att ON src_att.attrelid = src_cls.oid AND src_att.attnum = src_dep.refobjsubid
  JOIN pg_catalog.pg_namespace src_nsp ON src_nsp.oid = src_cls.relnamespace
  JOIN pg_catalog.pg_namespace dest_nsp ON dest_nsp.nspname = dest_schema
  JOIN pg_catalog.pg_class dest_cls ON dest_cls.relnamespace = dest_nsp.oid AND dest_cls.relname = src_cls.relname
  JOIN pg_catalog.pg_attribute dest_att ON dest_att.attrelid = dest_cls.oid AND dest_att.attname = src_att.attname
    AND NOT dest_att.attisdropped
  JOIN pg_catalog.pg_depend dest_dep ON dest_dep.refobjid = dest_cls.oid AND dest_dep.refobjsubid = dest_att.attnum
    AND dest_dep.classid = 'pg_catalog.pg_class'::regclass AND dest_dep.refclassid = 'pg_catalog.pg_class'::regclass
    AND dest_dep.deptype = 'i'
  JOIN pg_catalog.pg_class dest_seq ON dest_seq.oid = dest_dep.objid AND dest_seq.relkind = 'S'
  WHERE src_nsp.nspname = source_schema AND src_dep.deptype = 'i'
    AND src_dep.classid = 'pg_catalog.pg_class'::regclass AND src_dep.refclassid = 'pg_catalog.pg_class'::regclass
UNION ALL
SELECT src_seq.oid, src_seq.relname, dest_seq.oid, dest_seq.relname, 'serial', dest_cls.oid, dest_cls.relname,
    dest_att.attname, dest_att.attnum
  FROM pg_catalog.pg_depend src_dep
  JOIN pg_catalog.pg_class src_seq ON src_seq.oid = src_dep.objid AND src_seq.relkind = 'S'
  JOIN pg_catalog.pg_class src_cls ON src_cls.oid = src_dep.refobjid AND src_cls.relkind IN ('r', 'p')
    AND src_cls.relnamespace = src_seq.relnamespace
  JOIN pg_catalog.pg_attribute src_att ON src_att.attrelid = src_cls.oid AND src_att.attnum = src_dep.refobjsubid
  JOIN pg_catalog.pg_namespace src_nsp ON src_nsp.oid = src_seq.relnamespace
  JOIN pg_catalog.pg_namespace dest_nsp ON dest_nsp.nspname = dest_schema
  JOIN pg_catalog.pg_class dest_cls ON dest_cls.relnamespace = dest_nsp.oid AND dest_cls.relname = src_cls.relname
  JOIN pg_catalog.pg_attribute dest_att ON dest_att.attrelid = dest_cls.oid AND dest_att.attname = src_att.attname
    AND NOT dest_att.attisdropped
  JOIN pg_catalog.pg_class dest_seq ON dest_seq.oid = coalesce(
      (SELECT owned_seq.oid FROM pg_catalog.pg_depend owned_dep
        JOIN pg_catalog.pg_class owned_seq ON owned_seq.oid = owned_dep.objid AND owned_seq.relkind = 'S'
        WHERE owned_dep.classid = 'pg_catalog.pg_class'::regclass
          AND owned_dep.refclassid = 'pg_catalog.pg_class'::regclass AND owned_dep.refobjid = dest_cls.oid
          AND owned_dep.refobjsubid = dest_att.attnum AND owned_dep.deptype = 'a'
        ORDER BY owned_seq.relname LIMIT 1),
      (SELECT default_seq.oid FROM pg_catalog.pg_attrdef dest_def
        JOIN pg_catalog.pg_depend default_dep ON default_dep.classid = 'pg_catalog.pg_attrdef'::regclass
          AND default_dep.objid = dest_def.oid AND default_dep.refclassid = 'pg_catalog.pg_class'::regclass
        JOIN pg_catalog.pg_class default_seq ON default_seq.oid = default_dep.refobjid AND default_seq.relkind = 'S'
          AND default_seq.relnamespace = dest_nsp.oid
        WHERE dest_def.adrelid = dest_cls.oid AND dest_def.adnum = dest_att.attnum
          AND NOT {identity_sequence_condition('default_seq.oid')}
        ORDER BY default_seq.relname LIMIT 1),
      (SELECT named_seq.oid FROM pg_catalog.pg_class named_seq
        WHERE named_seq.relnamespace = dest_nsp.oid AND named_seq.relname = src_seq.relname
          AND named_seq.relkind = 'S' AND NOT {column_owned_sequence_condition('named_seq.oid')}))
  WHERE src_nsp.nspname = source_schema AND src_dep.deptype = 'a'
    AND src_dep.classid = 'pg_catalog.pg_class'::regclass AND src_dep.refclassid = 'pg_catalog.pg_class'::regclass
UNION ALL
SELECT src_seq.oid, src_seq.relname, dest_seq.oid, dest_seq.relname, 'standalone', NULL, NULL, NULL, NULL
  FROM pg_catalog.pg_class src_seq
  JOIN pg_catalog.pg_namespace src_nsp ON src_nsp.oid = src_seq.relnamespace
  JOIN pg_catalog.pg_namespace dest_nsp ON dest_nsp.nspname = dest_schema
  JOIN pg_catalog.pg_class dest_seq ON dest_seq.relnamespace = dest_nsp.oid AND dest_seq.relname = src_seq.relname
    AND dest_seq.relkind = 'S'
  WHERE src_nsp.nspname = source_schema AND src_seq.relkind = 'S'
    AND NOT EXISTS (
      SELECT 1 FROM pg_catalog.pg_depend owner_dep
        WHERE owner_dep.classid = 'pg_catalog.pg_class'::regclass AND owner_dep.objid = src_seq.oid
          AND owner_dep.refclassid = 'pg_catalog.pg_class'::regclass AND owner_dep.deptype IN ('a', 'i')
    )
    AND NOT {column_owned_sequence_condition('dest_seq.oid')}
  ) pair
  ORDER BY pair.dest_seq_oid, array_position(ARRAY['identity', 'standalone', 'serial'], pair.sequence_role),
    pair.src_seq_name
"""


def definition_without_schema_qualifiers(definition):
    """
    Return an SQL expression for the given definition text without the names of source_schema and dest_schema as
    qualifiers. The definition of a schema's index renders a reference into its own schema unqualified or qualified,
    depending on the search_path, and an expression of a shard cloned before 4.0.0 can still refer to the template's
    functions. Without the qualifiers, an object and its copy in the other schema have the same definition text. The
    longer schema name is removed first, so that removing the shorter one cannot cut into it. The text is only compared,
    never run.
    """
    return (
        f'replace(replace({definition},'
        ' quote_ident(CASE WHEN length(source_schema) >= length(dest_schema) THEN source_schema ELSE dest_schema END)'
        " || '.', ''),"
        ' quote_ident(CASE WHEN length(source_schema) >= length(dest_schema) THEN dest_schema ELSE source_schema END)'
        " || '.', '')"
    )


def pairs_by_definition_query(candidates_query):
    """
    Return a query that pairs each object of dest_schema with the object of source_schema that it is a copy of, for
    objects that are paired by their definition rather than by their name. candidates_query(schema) returns a query for
    the objects of the schema that the given SQL expression names, with the columns table_name, index_oid, name and
    definition.

    An object of dest_schema that has the name and the definition of an object of source_schema on the same table is
    aligned already, so neither takes part in the pairing. The other objects pair up by table and definition. Objects
    with the same definition on one table pair in the order of their names: their definitions are the same, so any
    pairing gives the destination the names of the source. An object without a partner is not paired, and keeps its
    name.
    """
    return f"""
WITH src AS ({candidates_query('source_schema')}),
  dest AS ({candidates_query('dest_schema')}),
  src_left AS (
    SELECT src.*, row_number() OVER (PARTITION BY src.table_name, src.definition ORDER BY src.name) AS position
      FROM src
      WHERE NOT EXISTS (
        SELECT 1 FROM dest WHERE dest.table_name = src.table_name AND dest.name = src.name
          AND dest.definition = src.definition
      )
  ),
  dest_left AS (
    SELECT dest.*, row_number() OVER (PARTITION BY dest.table_name, dest.definition ORDER BY dest.name) AS position
      FROM dest
      WHERE NOT EXISTS (
        SELECT 1 FROM src WHERE src.table_name = dest.table_name AND src.name = dest.name
          AND src.definition = dest.definition
      )
  )
SELECT dest_left.table_name, dest_left.index_oid AS dest_index_oid, dest_left.name AS dest_name,
    src_left.name AS src_name
  FROM src_left
  JOIN dest_left ON dest_left.table_name = src_left.table_name AND dest_left.definition = src_left.definition
    AND dest_left.position = src_left.position
"""


def index_candidates_query(schema):
    """
    Return a query for the indexes of the tables in the schema that the given SQL expression names, except the indexes
    of primary keys, unique constraints and exclusion constraints. The definition leaves out the name of the index, and
    starts with UNIQUE for a unique index, so that a unique index and a plain index on the same columns do not pair.
    """
    definition = definition_without_schema_qualifiers(
        "CASE WHEN idx.indisunique THEN 'UNIQUE ' ELSE '' END"
        ' || substr(pg_catalog.pg_get_indexdef(idx.indexrelid, 0, true),'
        " length(format('CREATE %sINDEX %I ON ', CASE WHEN idx.indisunique THEN 'UNIQUE ' ELSE '' END,"
        ' idx_cls.relname)) + 1)'
    )
    return f"""
    SELECT cls.relname AS table_name, idx_cls.oid AS index_oid, idx_cls.relname AS name, {definition} AS definition
      FROM pg_catalog.pg_index idx
      JOIN pg_catalog.pg_class idx_cls ON idx_cls.oid = idx.indexrelid
      JOIN pg_catalog.pg_class cls ON cls.oid = idx.indrelid
      JOIN pg_catalog.pg_namespace nsp ON nsp.oid = cls.relnamespace
      WHERE nsp.nspname = {schema} AND cls.relkind IN ('r', 'p')
        AND NOT EXISTS (
          SELECT 1 FROM pg_catalog.pg_constraint con
            WHERE con.conindid = idx.indexrelid AND con.contype IN ('p', 'u', 'x')
        )
"""


def unique_and_exclusion_constraint_candidates_query(schema):
    """
    Return a query for the unique and exclusion constraints of the tables in the schema that the given SQL expression
    names. The definition is the constraint's own, which leaves out its name and its table.
    """
    definition = definition_without_schema_qualifiers('pg_catalog.pg_get_constraintdef(con.oid, true)')
    return f"""
    SELECT cls.relname AS table_name, con.conindid AS index_oid, con.conname AS name, {definition} AS definition
      FROM pg_catalog.pg_constraint con
      JOIN pg_catalog.pg_class cls ON cls.oid = con.conrelid
      JOIN pg_catalog.pg_namespace nsp ON nsp.oid = cls.relnamespace
      WHERE nsp.nspname = {schema} AND cls.relkind IN ('r', 'p') AND con.contype IN ('u', 'x')
"""


# Pairs each index of a table in dest_schema, other than the index of a primary key, unique constraint or exclusion
# constraint, with the index of the same table in source_schema that it is a copy of. See pairs_by_definition_query.
TEMPLATE_INDEX_PAIRS_QUERY = pairs_by_definition_query(index_candidates_query)

# Pairs each unique and exclusion constraint of a table in dest_schema with the constraint of the same table in
# source_schema that it is a copy of. See pairs_by_definition_query.
TEMPLATE_UNIQUE_AND_EXCLUSION_CONSTRAINT_PAIRS_QUERY = pairs_by_definition_query(
    unique_and_exclusion_constraint_candidates_query
)

# Clone function is from the PostgreSQL wiki by Emanuel '3manuek'.
# Adjusted to set the value of the created sequences to the same value as those we clone.
clone_schema_function = f"""
CREATE OR REPLACE FUNCTION public.clone_schema(source_schema TEXT, dest_schema TEXT) RETURNS VOID AS
$BODY$
DECLARE
  dest_table TEXT;
  seq_rec_ RECORD;
  dest_seq_oid_ OID;
  last_val_ BIGINT;
  is_called_ BOOLEAN;
  alignment_stmt_ TEXT;
  trigger_defs_ TEXT[];
  trigger_def_ TEXT;
  trigger_state_stmts_ TEXT[];
  trigger_state_stmt_ TEXT;
  func_def TEXT;
  header_kw_ TEXT;
  header_prefix_ TEXT;
  copyable_columns_ TEXT;
  rebind_stmts_ TEXT[];
  rebind_drops_ TEXT[];
  rebind_adds_ TEXT[];
  rebind_stmt_ TEXT;
  entry_search_path_ TEXT;

BEGIN
  /* SET LOCAL survives function return until the transaction ends, so remember the caller's search_path: a caller
   * running inside an open transaction (a Shard saved under transaction.atomic()) must not keep resolving unqualified
   * names against the schemas this function switches to.
   */
  entry_search_path_ := current_setting('search_path');

  /* Set search_path to include source_schema and public, so that unqualified references in the statements below
   * resolve against the schema being cloned and then against public, the same way the application sees them.
   */
  EXECUTE 'SET LOCAL search_path = ' || quote_ident(source_schema) || ',public,pg_catalog';

  /* Create every sequence of the source schema in the destination schema, with the source sequence's settings,
   * persistence and position. This runs before the tables are created, so that the copies get the source sequences'
   * names: CREATE TABLE ... (LIKE ...) in the table loop below picks a name that is not in use yet for each identity
   * sequence it creates.
   *
   * Identity sequences are skipped, since LIKE recreates them together with their identity columns. An identity
   * sequence has an internal ('i') dependency on its column, and a serial column's sequence an automatic ('a') one. If
   * the destination already has a sequence with the same name, that sequence is reused and gets the source's settings
   * and position, and the alignment statements below give it the source's persistence. If that existing sequence is
   * owned by a column, as a serial or identity sequence, it belongs to a table in the destination, so it keeps its
   * settings and position, and the alignment statements do not change it either. A sequence on which the cloning role
   * has no privileges at all is skipped, like a table it cannot see. If the role can see a sequence but not read it,
   * the clone fails when it reads the sequence's position.
   */
  FOR seq_rec_ IN
    SELECT seq_cls.relname::text AS sequence_name,
        CASE WHEN seq_cls.relpersistence = 'u' THEN 'UNLOGGED ' ELSE '' END AS persistence,
        {sequence_settings_clause('seq')} AS settings
      FROM pg_catalog.pg_class seq_cls
      JOIN pg_catalog.pg_sequence seq ON seq.seqrelid = seq_cls.oid
      JOIN pg_catalog.pg_namespace nsp ON nsp.oid = seq_cls.relnamespace
      WHERE nsp.nspname = source_schema AND seq_cls.relkind = 'S'
        /* Guarded, since the planner may evaluate this before the relkind test and it raises for anything else. */
        AND CASE WHEN seq_cls.relkind = 'S'
          THEN pg_catalog.has_sequence_privilege(seq_cls.oid, 'SELECT, UPDATE, USAGE') END
        AND NOT {identity_sequence_condition('seq_cls.oid')}
      ORDER BY seq_cls.relname
  LOOP
    dest_seq_oid_ := pg_catalog.to_regclass(format('%I.%I', dest_schema, seq_rec_.sequence_name));
    CONTINUE WHEN {column_owned_sequence_condition('dest_seq_oid_')};
    EXECUTE format('CREATE %sSEQUENCE IF NOT EXISTS %I.%I', seq_rec_.persistence, dest_schema, seq_rec_.sequence_name);
    /* Change the settings and the position in one statement, for a new sequence and a reused one alike. PostgreSQL
     * then checks the position against the source's bounds, not against the sequence's current bounds. RESTART sets
     * is_called to false, and setval then copies the source's is_called.
     */
    EXECUTE format('SELECT last_value, is_called FROM %I.%I', source_schema, seq_rec_.sequence_name)
      INTO last_val_, is_called_;
    EXECUTE format('ALTER SEQUENCE %I.%I %s RESTART WITH %s',
      dest_schema, seq_rec_.sequence_name, seq_rec_.settings, last_val_);
    PERFORM setval(format('%I.%I', dest_schema, seq_rec_.sequence_name)::regclass, last_val_, is_called_);
  END LOOP;

  /* Only base tables are copied here (views are handled separately below) */
  FOR dest_table IN
    SELECT TABLE_NAME::text FROM information_schema.TABLES
      WHERE table_schema = source_schema AND table_type = 'BASE TABLE'
  LOOP
    /* Create all tables on the target schema. */
    EXECUTE format('CREATE TABLE %I.%I (LIKE %I.%I INCLUDING ALL)', dest_schema, dest_table, source_schema, dest_table);

    /* Copy over rows naming each column explicitly to avoid errors on generated columns (i.e. without SELECT *). Keep
     * this predicate in sync with DatabaseWrapper.get_copyable_column_names and get_copyable_column_names_by_table.
     */
    SELECT string_agg(quote_ident(attname), ', ' ORDER BY attnum)
      INTO copyable_columns_
      FROM pg_catalog.pg_attribute
      WHERE attrelid = format('%I.%I', source_schema, dest_table)::regclass
        AND attnum > 0
        AND NOT attisdropped
        AND attgenerated = '';

    IF copyable_columns_ IS NOT NULL THEN
      EXECUTE format('INSERT INTO %I.%I (%s) SELECT %s FROM %I.%I',
        dest_schema, dest_table, copyable_columns_, copyable_columns_, source_schema, dest_table);
    END IF;
  END LOOP;

  /* Now that the tables exist, make the copies created above match the source where they still differ from it, with
   * the statements from template_alignment_statements(). These make the serial sequences owned by their columns, give
   * a reused sequence the source's persistence, and give the primary keys, identity sequences, indexes and unique and
   * exclusion constraints the names that LIKE did not keep. This runs before the expressions are rebound below,
   * because an expression may refer to one of those objects by the source's name. If a source name is already in use
   * in the destination, template_alignment_statements() raises an error that lists it.
   *
   * Some of these statements point a serial column's default at the sequence created for this schema, which the
   * rebinding below does again, and the rebinding drops and recreates the renamed indexes and constraints under the
   * source's names. They are kept, so that a new clone and an existing shard are aligned by the same code. They cost a
   * few statements on tables that this transaction created, which no other transaction can have locked.
   */
  FOREACH alignment_stmt_ IN ARRAY (public.template_alignment_statements(source_schema, dest_schema, false)).statements
  LOOP
    EXECUTE alignment_stmt_;
  END LOOP;

  /* Clone all functions from the source schema to the destination schema.
   * This must be done after tables are cloned, because functions may reference tables.
   * This is also necessary because triggers (cloned below) may reference functions in the same schema.
   *
   * Only the header's schema qualification is adapted, matched as an exact prefix, so the body is never touched:
   * an unqualified reference in a body resolves through the caller's search_path at runtime, per schema, while an
   * explicitly qualified one (or a string literal that happens to contain a schema name) survives untouched.
   * Aggregates are skipped: pg_get_functiondef cannot render them, so they are not carried into clones.
   */
  FOR func_def IN
    SELECT pg_get_functiondef(p.oid) AS func_def
    FROM pg_catalog.pg_proc p
    JOIN pg_catalog.pg_namespace n ON p.pronamespace = n.oid
    WHERE n.nspname = source_schema AND p.prokind IN ('f', 'p', 'w')
  LOOP
    FOREACH header_kw_ IN ARRAY ARRAY['FUNCTION', 'PROCEDURE'] LOOP
      header_prefix_ := 'CREATE OR REPLACE ' || header_kw_ || ' ' || quote_ident(source_schema) || '.';
      IF left(func_def, length(header_prefix_)) = header_prefix_ THEN
        func_def := 'CREATE OR REPLACE ' || header_kw_ || ' ' || quote_ident(dest_schema) || '.'
          || substr(func_def, length(header_prefix_) + 1);
        EXIT;
      END IF;
    END LOOP;
    EXECUTE func_def;
  END LOOP;

  /* CREATE TABLE ... (LIKE ... INCLUDING ALL) above copies parsed expression trees, so every expression that calls a
   * function keeps the source schema's function OID, and every default reading a sequence keeps the source schema's
   * sequence OID. Column defaults, generated columns, CHECK constraints and expression or partial indexes on the
   * clone would therefore keep using the source schema's objects rather than the copies made for this schema.
   *
   * Rebind them by name. Render each expression with only the source schema on the search_path: pg_get_expr() and
   * friends schema-qualify a reference when it is invisible on the current path, so same-schema references print
   * unqualified while references into other schemas (public, most notably) print qualified. Re-applying that text
   * with the destination schema first on the path then resolves the unqualified names against this schema's own
   * copies while leaving the qualified ones alone. This is the same principle the view cloning below relies on, and
   * like it, it never rewrites the definition text, so string literals holding a schema name survive untouched.
   *
   * This must run after the functions were cloned above, since the copies have to exist to be bound to, and before
   * the triggers and views are created below, so nothing fires or depends on the columns while they are altered.
   * Every rendering below is a single statement, so the search_path cannot change midway through evaluating it.
   * Only the source tables that have a copy in the destination are read. A table that the cloning role cannot see is
   * not copied above, so the destination has nothing of it to rebind.
   */
  EXECUTE 'SET LOCAL search_path = ' || quote_ident(source_schema);

  /* Plain column defaults. This is also what re-points a nextval() default at the sequence created for this schema:
   * a regclass literal prints schema-qualified only when the sequence is not visible on the path. Identity columns
   * stay clear of this by themselves, since an identity is not a default and has no pg_attrdef row.
   */
  SELECT coalesce(array_agg(
      format('ALTER TABLE %I.%I ALTER COLUMN %I SET DEFAULT %s',
             dest_schema, cls.relname, att.attname, pg_catalog.pg_get_expr(def.adbin, def.adrelid, true))
      ORDER BY cls.relname, att.attnum), ARRAY[]::text[])
    INTO rebind_stmts_
    FROM pg_catalog.pg_attrdef def
    JOIN pg_catalog.pg_attribute att ON att.attrelid = def.adrelid AND att.attnum = def.adnum
    JOIN pg_catalog.pg_class cls ON cls.oid = def.adrelid
    JOIN pg_catalog.pg_namespace nsp ON nsp.oid = cls.relnamespace
    WHERE nsp.nspname = source_schema AND cls.relkind = 'r' AND att.attgenerated = ''
      AND pg_catalog.to_regclass(format('%I.%I', dest_schema, cls.relname)) IS NOT NULL;

  /* Generated columns. SET EXPRESSION swaps in the re-rendered expression and rewrites the table to recompute the
   * stored values, which is harmless: the rows were copied above through the source schema's copy of the function,
   * whose body is identical to the copy made for this schema.
   *
   * Only stored columns are rebound. PostgreSQL 18 rejects user-defined functions in a virtual generation
   * expression, so a virtual column can only call built-ins out of pg_catalog, which are never cloned and so never
   * left pointing at the wrong schema.
   */
  SELECT rebind_stmts_ || coalesce(array_agg(
      format('ALTER TABLE %I.%I ALTER COLUMN %I SET EXPRESSION AS (%s)',
             dest_schema, cls.relname, att.attname, pg_catalog.pg_get_expr(def.adbin, def.adrelid, true))
      ORDER BY cls.relname, att.attnum), ARRAY[]::text[])
    INTO rebind_stmts_
    FROM pg_catalog.pg_attrdef def
    JOIN pg_catalog.pg_attribute att ON att.attrelid = def.adrelid AND att.attnum = def.adnum
    JOIN pg_catalog.pg_class cls ON cls.oid = def.adrelid
    JOIN pg_catalog.pg_namespace nsp ON nsp.oid = cls.relnamespace
    WHERE nsp.nspname = source_schema AND cls.relkind = 'r' AND att.attgenerated = 's'
      AND pg_catalog.to_regclass(format('%I.%I', dest_schema, cls.relname)) IS NOT NULL;

  /* CHECK constraints have no ALTER ... SET form, so drop the copies LIKE made and add them back from the source's
   * definition. The copies are dropped by the name they actually carry on the destination and added back under the
   * name they have on the source, which keeps the clone's constraints named after the template's whatever LIKE
   * decided to call them. Restrict this to contype 'c': PostgreSQL 18 also keeps NOT NULL constraints in
   * pg_constraint, as contype 'n', and those must be left alone. pg_get_constraintdef() carries NOT VALID and
   * NO INHERIT along.
   */
  SELECT coalesce(array_agg(format('ALTER TABLE %I.%I DROP CONSTRAINT %I', dest_schema, cls.relname, con.conname)
      ORDER BY cls.relname, con.conname), ARRAY[]::text[])
    INTO rebind_drops_
    FROM pg_catalog.pg_constraint con
    JOIN pg_catalog.pg_class cls ON cls.oid = con.conrelid
    JOIN pg_catalog.pg_namespace nsp ON nsp.oid = cls.relnamespace
    WHERE nsp.nspname = dest_schema AND cls.relkind = 'r' AND con.contype = 'c';

  SELECT coalesce(array_agg(format('ALTER TABLE %I.%I ADD CONSTRAINT %I %s',
      dest_schema, cls.relname, con.conname, pg_catalog.pg_get_constraintdef(con.oid, true))
      ORDER BY cls.relname, con.conname), ARRAY[]::text[])
    INTO rebind_adds_
    FROM pg_catalog.pg_constraint con
    JOIN pg_catalog.pg_class cls ON cls.oid = con.conrelid
    JOIN pg_catalog.pg_namespace nsp ON nsp.oid = cls.relnamespace
    WHERE nsp.nspname = source_schema AND cls.relkind = 'r' AND con.contype = 'c'
      AND pg_catalog.to_regclass(format('%I.%I', dest_schema, cls.relname)) IS NOT NULL;
  rebind_stmts_ := rebind_stmts_ || rebind_drops_ || rebind_adds_;

  /* Unique and exclusion constraints, for their names. LIKE brings the constraints themselves across but names them
   * by PostgreSQL's own rules, so a unique_together Django called <table>_<cols>_<hash>_uniq arrives as
   * <table>_<cols>_key and the shard stops agreeing with the template about what its constraints are called. The
   * index rebinding below cannot repair that: an index backing a constraint cannot be dropped on its own, so the
   * constraint has to be dropped and added back the way the CHECK constraints above are.
   *
   * This runs before the foreign keys are added, so nothing references these yet: dropping a unique constraint that
   * an FK had already been pointed at would fail. Restricted to contype 'u' and 'x'; primary keys are renamed in
   * place above.
   */
  SELECT coalesce(array_agg(format('ALTER TABLE %I.%I DROP CONSTRAINT %I', dest_schema, cls.relname, con.conname)
      ORDER BY cls.relname, con.conname), ARRAY[]::text[])
    INTO rebind_drops_
    FROM pg_catalog.pg_constraint con
    JOIN pg_catalog.pg_class cls ON cls.oid = con.conrelid
    JOIN pg_catalog.pg_namespace nsp ON nsp.oid = cls.relnamespace
    WHERE nsp.nspname = dest_schema AND cls.relkind = 'r' AND con.contype IN ('u', 'x');

  SELECT coalesce(array_agg(format('ALTER TABLE %I.%I ADD CONSTRAINT %I %s',
      dest_schema, cls.relname, con.conname, pg_catalog.pg_get_constraintdef(con.oid, true))
      ORDER BY cls.relname, con.conname), ARRAY[]::text[])
    INTO rebind_adds_
    FROM pg_catalog.pg_constraint con
    JOIN pg_catalog.pg_class cls ON cls.oid = con.conrelid
    JOIN pg_catalog.pg_namespace nsp ON nsp.oid = cls.relnamespace
    WHERE nsp.nspname = source_schema AND cls.relkind = 'r' AND con.contype IN ('u', 'x')
      AND pg_catalog.to_regclass(format('%I.%I', dest_schema, cls.relname)) IS NOT NULL;
  rebind_stmts_ := rebind_stmts_ || rebind_drops_ || rebind_adds_;

  /* Foreign keys. LIKE copies none at all, so add each of the source's from its own definition, rendered under the
   * source-only path like the CHECK constraints above: a parent in this schema prints unqualified and binds to the
   * destination's copy at execution, while a parent in another schema (public) stays qualified. The definition
   * carries composite column lists, MATCH, ON DELETE/ON UPDATE actions, deferrability and NOT VALID along, so the
   * clone gets exactly what the source declared.
   */
  SELECT coalesce(array_agg(format('ALTER TABLE %I.%I ADD CONSTRAINT %I %s',
      dest_schema, cls.relname, con.conname, pg_catalog.pg_get_constraintdef(con.oid, true))
      ORDER BY cls.relname, con.conname), ARRAY[]::text[])
    INTO rebind_adds_
    FROM pg_catalog.pg_constraint con
    JOIN pg_catalog.pg_class cls ON cls.oid = con.conrelid
    JOIN pg_catalog.pg_namespace nsp ON nsp.oid = cls.relnamespace
    WHERE nsp.nspname = source_schema AND cls.relkind = 'r' AND con.contype = 'f'
      AND pg_catalog.to_regclass(format('%I.%I', dest_schema, cls.relname)) IS NOT NULL;
  rebind_stmts_ := rebind_stmts_ || rebind_adds_;

  /* Indexes that do not back a constraint. An index owned by a primary key, unique or exclusion constraint cannot
   * be dropped on its own, and a plain key index holds no expression to rebind anyway.
   *
   * LIKE names the indexes it creates by the default rules rather than after the originals, so the copies cannot be
   * addressed by the source's names: drop whatever non-constraint indexes the destination table ended up with, then
   * create the source's again from their own definitions. That restores the template's index names on the shard as
   * well. The pretty form of pg_get_indexdef() respects path visibility (the materialized view index cloning below
   * leans on the same property), and a recreated index lands in the destination schema because an index always
   * follows the schema of its table.
   */
  SELECT coalesce(array_agg(format('DROP INDEX %I.%I', dest_schema, idx_cls.relname)
      ORDER BY idx_cls.relname), ARRAY[]::text[])
    INTO rebind_drops_
    FROM pg_catalog.pg_index idx
    JOIN pg_catalog.pg_class idx_cls ON idx_cls.oid = idx.indexrelid
    JOIN pg_catalog.pg_class cls ON cls.oid = idx.indrelid
    JOIN pg_catalog.pg_namespace nsp ON nsp.oid = cls.relnamespace
    WHERE nsp.nspname = dest_schema AND cls.relkind = 'r'
      AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint con WHERE con.conindid = idx.indexrelid);

  SELECT coalesce(array_agg(pg_catalog.pg_get_indexdef(idx.indexrelid, 0, true)
      ORDER BY idx_cls.relname), ARRAY[]::text[])
    INTO rebind_adds_
    FROM pg_catalog.pg_index idx
    JOIN pg_catalog.pg_class idx_cls ON idx_cls.oid = idx.indexrelid
    JOIN pg_catalog.pg_class cls ON cls.oid = idx.indrelid
    JOIN pg_catalog.pg_namespace nsp ON nsp.oid = cls.relnamespace
    WHERE nsp.nspname = source_schema AND cls.relkind = 'r'
      AND pg_catalog.to_regclass(format('%I.%I', dest_schema, cls.relname)) IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint con WHERE con.conindid = idx.indexrelid);
  rebind_stmts_ := rebind_stmts_ || rebind_drops_ || rebind_adds_;

  EXECUTE 'SET LOCAL search_path = ' || quote_ident(dest_schema) || ',public,pg_catalog';
  FOREACH rebind_stmt_ IN ARRAY rebind_stmts_ LOOP
    EXECUTE rebind_stmt_;
  END LOOP;

  /* Restore the path the surrounding phases run under. */
  EXECUTE 'SET LOCAL search_path = ' || quote_ident(source_schema) || ',public,pg_catalog';

  /* Copy the position of every identity sequence from the source schema. CREATE TABLE ... (LIKE ... INCLUDING ALL)
   * recreates an identity column with a new sequence that starts at 1, and the sequence loop at the top skips identity
   * sequences. TEMPLATE_SEQUENCE_PAIRS_QUERY pairs each source identity sequence with its copy in the destination. A
   * source identity sequence without a copy, such as the sequence of a table that the table loop did not copy, is
   * skipped.
   */
  FOR seq_rec_ IN
    SELECT pair.src_seq_name::text AS src_seq_name, pair.dest_seq_oid
      FROM ({TEMPLATE_SEQUENCE_PAIRS_QUERY}) pair
      WHERE pair.sequence_role = 'identity'
      ORDER BY pair.src_seq_name
  LOOP
    EXECUTE format('SELECT setval(%s::regclass, last_value, is_called) FROM %I.%I',
      seq_rec_.dest_seq_oid, source_schema, seq_rec_.src_seq_name);
  END LOOP;

  /* Clone all views and materialized views from the source schema to the destination schema. Named with its schema,
   * since the search_path here is the source schema's and both functions are installed on public.
   */
  PERFORM public.clone_schema_views(source_schema, dest_schema);

  /* Reset the search path. clone_schema_views narrows it to read definitions, and a SET LOCAL issued inside a
   * function is not guaranteed to survive its return, so set it here rather than rely on what it left behind.
   */
  EXECUTE 'SET LOCAL search_path = ' || quote_ident(source_schema) || ',public,pg_catalog';

  /* For all tables and views, clone their triggers. This runs after the views were created above, since a trigger needs
   * its relation to exist, and after the data copy above, so no trigger fires during the copy. (Note that INSTEAD OF
   * triggers are what make a non-auto-updatable view writable).
   *
   * Definitions are read with only the source schema on the search_path, the same principle as the expression
   * rebinding above: the trigger's table and a same-schema function print unqualified and bind to this schema's
   * copies when the statement runs with the destination schema first on the path, while functions from other
   * schemas (public, most notably) stay qualified. The definition text itself is never rewritten, so WHEN clauses
   * and argument string literals survive untouched. A relation without a copy in the destination, such as a table that
   * the cloning role cannot see, gets no triggers.
   *
   * A definition creates an enabled trigger, so a trigger that is disabled, enabled always or enabled for replicas in
   * the source gets that state with an ALTER TABLE after it is created.
   */
  EXECUTE 'SET LOCAL search_path = ' || quote_ident(source_schema);

  SELECT coalesce(array_agg(pg_get_triggerdef(tg.oid, true) ORDER BY cls.relname, tg.tgname), ARRAY[]::text[]),
         coalesce(
           array_agg(
             format(
               'ALTER TABLE %I.%I %s TRIGGER %I',
               dest_schema,
               cls.relname,
               CASE tg.tgenabled WHEN 'D' THEN 'DISABLE' WHEN 'A' THEN 'ENABLE ALWAYS' ELSE 'ENABLE REPLICA' END,
               tg.tgname
             )
             ORDER BY cls.relname, tg.tgname
           ) FILTER (WHERE tg.tgenabled <> 'O'),
           ARRAY[]::text[]
         )
    INTO trigger_defs_, trigger_state_stmts_
    FROM pg_catalog.pg_trigger tg
    JOIN pg_catalog.pg_class cls ON tg.tgrelid = cls.oid
    JOIN pg_catalog.pg_namespace nsp ON cls.relnamespace = nsp.oid
    WHERE nsp.nspname = source_schema
      AND pg_catalog.to_regclass(format('%I.%I', dest_schema, cls.relname)) IS NOT NULL
      AND NOT tg.tgisinternal;  /* Exclude internal triggers (e.g., for foreign keys) */

  EXECUTE 'SET LOCAL search_path = ' || quote_ident(dest_schema) || ',public,pg_catalog';
  FOREACH trigger_def_ IN ARRAY trigger_defs_ LOOP
    EXECUTE trigger_def_;
  END LOOP;

  FOREACH trigger_state_stmt_ IN ARRAY trigger_state_stmts_ LOOP
    EXECUTE trigger_state_stmt_;
  END LOOP;

  /* Restore the caller's search_path (see the note at the top). */
  PERFORM set_config('search_path', entry_search_path_, true);
END;
$BODY$
LANGUAGE plpgsql VOLATILE;
"""

clone_views_function = """
CREATE OR REPLACE FUNCTION public.clone_schema_views(source_schema TEXT, dest_schema TEXT) RETURNS VOID AS
$VIEWS$
DECLARE
  view_names_ TEXT[];
  view_defs_ TEXT[];
  view_opts_ TEXT[];
  view_kinds_ TEXT[];
  view_populated_ BOOLEAN[];
  view_done_ BOOLEAN[];
  view_count_ INT;
  view_created_ INT;
  view_idx_ INT;
  view_progress_ BOOLEAN;
  view_errors_ TEXT;
  view_index_def_ TEXT;
  view_index_defs_ TEXT[];
  view_stmt_ TEXT;
  view_stmts_ TEXT[];
  view_default_columns_ TEXT[];
  view_defaults_ TEXT[];
  view_default_idx_ INT;
  adapted_view_def TEXT;
  entry_search_path_ TEXT;

BEGIN
  /* SET LOCAL survives function return until the transaction ends, so remember the caller's search_path;
   * move_sharded_models calls this function on its own inside an open transaction.
   */
  entry_search_path_ := current_setting('search_path');

  /* Recreate every view and materialized view of the source schema on the destination schema, rather than copy them,
   * to keep proper view semantics.
   *
   * Read the definitions with only the source schema on the search_path: pg_get_viewdef() and related functions
   * schema-qualify a reference when invisible on the current path, so same-schema references print unqualified while
   * references into other schemas print qualified. That is what rebinds a cloned view to the tables of its own schema.
   */
  EXECUTE 'SET LOCAL search_path = ' || quote_ident(source_schema);

  SELECT
      array_agg(v.relname ORDER BY v.relname),
      array_agg(v.viewdef ORDER BY v.relname),
      array_agg(v.reloptions ORDER BY v.relname),
      array_agg(v.relkind ORDER BY v.relname),
      array_agg(v.relispopulated ORDER BY v.relname)
    INTO view_names_, view_defs_, view_opts_, view_kinds_, view_populated_
    FROM (
      SELECT
        c.relname::text AS relname,
        pg_catalog.pg_get_viewdef(c.oid, true) AS viewdef,
        coalesce(array_to_string(c.reloptions, ', '), '') AS reloptions,
        c.relkind::text AS relkind,
        c.relispopulated AS relispopulated
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = source_schema AND c.relkind IN ('v', 'm')
    ) AS v;

  view_count_ := coalesce(array_length(view_names_, 1), 0);

  IF view_count_ > 0 THEN
    EXECUTE 'SET LOCAL search_path = ' || quote_ident(dest_schema) || ',public,pg_catalog';

    /* Build every CREATE statement exactly once; the retry loop below may visit a view many times. */
    view_stmts_ := ARRAY[]::text[];
    FOR view_idx_ IN 1 .. view_count_ LOOP
      /* pg_get_viewdef() terminates its output with a semicolon. */
      adapted_view_def := regexp_replace(view_defs_[view_idx_], ';\\s*$', '');

      IF view_kinds_[view_idx_] = 'm' THEN
        view_stmt_ := 'CREATE MATERIALIZED VIEW ';
      ELSE
        view_stmt_ := 'CREATE VIEW ';
      END IF;

      view_stmt_ := view_stmt_ || quote_ident(dest_schema) || '.' || quote_ident(view_names_[view_idx_]);

      IF view_opts_[view_idx_] <> '' THEN
        view_stmt_ := view_stmt_ || ' WITH (' || view_opts_[view_idx_] || ')';
      END IF;

      view_stmt_ := view_stmt_ || ' AS ' || adapted_view_def;

      IF view_kinds_[view_idx_] = 'm' AND NOT view_populated_[view_idx_] THEN
        view_stmt_ := view_stmt_ || ' WITH NO DATA';
      END IF;

      view_stmts_ := view_stmts_ || view_stmt_;
    END LOOP;

    view_done_ := array_fill(false, ARRAY[view_count_]);
    view_created_ := 0;

    /* A view may select from another view, and a materialized view may select from a view, so the dependency order is
     * hard to determine. Rather than try to decude it, simply trial-and-error-retry until a full round creates nothing
     * new.
     */
    LOOP
      view_progress_ := false;
      view_errors_ := '';

      FOR view_idx_ IN 1 .. view_count_ LOOP
        CONTINUE WHEN view_done_[view_idx_];

        BEGIN
          EXECUTE view_stmts_[view_idx_];

          view_done_[view_idx_] := true;
          view_created_ := view_created_ + 1;
          view_progress_ := true;
        EXCEPTION
          WHEN OTHERS THEN
            /* If we create this view out of order and haven't fulfilled a dependency yet, this will error. Keep
             * every error of the round around, so that when a round only produces errors and no progress, each
             * genuine failure is reported rather than just whichever view happened to error last.
             */
            view_errors_ := view_errors_ || E'\n  ' || SQLERRM || ' -- while running: ' || view_stmts_[view_idx_];
        END;
      END LOOP;

      EXIT WHEN view_created_ = view_count_;

      IF NOT view_progress_ THEN
        RAISE EXCEPTION 'clone_schema could not create all views on schema %:%', dest_schema, view_errors_;
      END IF;
    END LOOP;

    FOR view_idx_ IN 1 .. view_count_ LOOP
      IF view_kinds_[view_idx_] = 'm' THEN
        /* CREATE MATERIALIZED VIEW copies no indexes, and without a unique index a materialized view cannot be
         * refreshed concurrently. Materialize the definitions with only the source schema visible (same principle
         * as the view definitions above), then execute them against the destination.
         */
        EXECUTE 'SET LOCAL search_path = ' || quote_ident(source_schema);
        /* The pretty form respects path visibility, so use that instead of the plain form. */
        SELECT coalesce(array_agg(pg_catalog.pg_get_indexdef(i.indexrelid, 0, true)), ARRAY[]::text[])
          INTO view_index_defs_
          FROM pg_catalog.pg_index i
          WHERE i.indrelid = format('%I.%I', source_schema, view_names_[view_idx_])::regclass;

        EXECUTE 'SET LOCAL search_path = ' || quote_ident(dest_schema) || ',public,pg_catalog';
        FOREACH view_index_def_ IN ARRAY view_index_defs_ LOOP
          EXECUTE view_index_def_;
        END LOOP;
      ELSE
        /* Column defaults set with ALTER VIEW ... SET DEFAULT are not part of the view definition, so restore those
         * manually to the cloned view.
         */
        EXECUTE 'SET LOCAL search_path = ' || quote_ident(source_schema);
        SELECT
          coalesce(array_agg(a.attname::text ORDER BY a.attnum), ARRAY[]::text[]),
          coalesce(array_agg(pg_catalog.pg_get_expr(d.adbin, d.adrelid, true) ORDER BY a.attnum), ARRAY[]::text[])
          INTO view_default_columns_, view_defaults_
          FROM pg_catalog.pg_attrdef d
          JOIN pg_catalog.pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum
          WHERE d.adrelid = format('%I.%I', source_schema, view_names_[view_idx_])::regclass;

        EXECUTE 'SET LOCAL search_path = ' || quote_ident(dest_schema) || ',public,pg_catalog';
        FOR view_default_idx_ IN 1 .. coalesce(array_length(view_default_columns_, 1), 0) LOOP
          EXECUTE 'ALTER VIEW ' || quote_ident(dest_schema) || '.' || quote_ident(view_names_[view_idx_])
            || ' ALTER COLUMN ' || quote_ident(view_default_columns_[view_default_idx_]) || ' SET DEFAULT '
            || view_defaults_[view_default_idx_];
        END LOOP;
      END IF;
    END LOOP;

  END IF;

  /* Restore the caller's search_path (the definition load above narrowed it even if there were no views to create). */
  PERFORM set_config('search_path', entry_search_path_, true);
END;
$VIEWS$
LANGUAGE plpgsql VOLATILE;
"""

# The format string, for format(), of a statement that moves the paired sequence of a serial column to the position of
# the sequence that the column's default currently uses, unless the paired sequence is already ahead of it. The format
# arguments are the qualified name of the paired sequence, the schema and name of the sequence the default uses, the
# schema and name of the paired sequence, and the increment to compare the positions with.
MOVE_PAIRED_SEQUENCE_STATEMENT_FORMAT = (
    'SELECT setval(%1$L::regclass, default_seq.last_value, default_seq.is_called)'
    ' FROM %2$I.%3$I default_seq, %4$I.%5$I paired_seq WHERE '
    + sequence_position_ahead_condition(
        sequence_next_value_expression('default_seq.last_value', 'default_seq.is_called', '%6$s'),
        sequence_next_value_expression('paired_seq.last_value', 'paired_seq.is_called', '%6$s'),
        '%6$s',
    )
)

template_alignment_function = f"""
CREATE OR REPLACE FUNCTION public.template_alignment_statements(
    source_schema TEXT, dest_schema TEXT, skip_clashes BOOLEAN, OUT statements TEXT[], OUT clashes TEXT[]) AS
$ALIGNMENT$
DECLARE
  rename_relation_oids_ OID[];
  rename_current_names_ TEXT[];
  rename_target_names_ TEXT[];
  renames_to_placeholder_ TEXT[];
  renames_to_target_ TEXT[];
  renames_kept_ BOOLEAN[];
  blocked_rename_positions_ BIGINT[];
  blocked_rename_clashes_ TEXT[];
  blocked_rename_position_ BIGINT;
  rebind_rec_ RECORD;
  rebound_seq_oids_ OID[];
  default_seq_last_value_ BIGINT;
  default_seq_is_called_ BOOLEAN;
  paired_last_value_ BIGINT;
  paired_is_called_ BOOLEAN;
  default_seq_next_value_ NUMERIC;
  paired_next_value_ NUMERIC;

BEGIN
  /* Set statements to the statements that make the destination's sequences, primary keys and identity sequences
   * match the source's, in the order in which they must run. If the destination already matches, statements is an
   * empty array. Every name in the statements is schema-qualified, so they work the same under any search_path.
   *
   * A rename to a name that another relation in the destination already has is a clash. Clashes raise an error that
   * lists all of them, unless skip_clashes is set. In that case the clashing renames are left out, and clashes
   * describes each of them.
   *
   * TEMPLATE_SEQUENCE_PAIRS_QUERY is inserted into each section below instead of being computed once. That way each
   * section stays a single statement, no temporary table or helper function is needed in public, and the query only
   * reads the catalog rows of these two schemas.
   *
   * Sequences of serial columns: each paired serial sequence in the destination becomes owned by its column, if it is
   * not already. pg_get_serial_sequence() follows that link, and it makes dropping the table drop the sequence too.
   */
  SELECT coalesce(array_agg(format('ALTER SEQUENCE %I.%I OWNED BY %I.%I.%I',
        dest_schema, pair.dest_seq_name, dest_schema, pair.dest_table_name, pair.dest_column_name)
        ORDER BY pair.dest_seq_name), ARRAY[]::text[])
    INTO statements
    FROM ({TEMPLATE_SEQUENCE_PAIRS_QUERY}) pair
    WHERE pair.sequence_role = 'serial'
      AND NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_depend dest_dep
          WHERE dest_dep.classid = 'pg_catalog.pg_class'::regclass AND dest_dep.objid = pair.dest_seq_oid
            AND dest_dep.refclassid = 'pg_catalog.pg_class'::regclass AND dest_dep.deptype = 'a'
            AND dest_dep.refobjid = pair.dest_table_oid AND dest_dep.refobjsubid = pair.dest_column_number
      );

  /* A serial column whose default takes its values from a sequence in another schema, such as the source's, is changed
   * to take them from its paired sequence. First the paired sequence moves to the position of the sequence that the
   * default uses now, unless the paired sequence is already ahead of it. The sequence the default uses returned every
   * value the column has, while the paired sequence was not used. A default that uses a sequence outside the source
   * schema is left unchanged if the source's column uses the same sequence, because the source then shares that
   * sequence with its clones. The positions are compared with the source sequence's increment, since the paired
   * sequence counts with that increment from then on. Only a default that is a plain nextval() call, like a serial
   * column's default, is changed. Its rendered text must match as a whole, so a default that does more with the value
   * is left unchanged.
   *
   * If the paired sequence's settings differ from the source's, it gets the settings and the position in one
   * statement, with the position read here. The position may lie outside the sequence's current bounds, and the new
   * bounds may exclude the sequence's current position, so neither change can be made on its own first. The settings
   * section below then skips this sequence.
   */
  rebound_seq_oids_ := ARRAY[]::oid[];
  FOR rebind_rec_ IN
    SELECT pair.dest_seq_oid, pair.dest_seq_name, pair.dest_table_name, pair.dest_column_name,
        default_nsp.nspname AS default_seq_schema, default_seq.relname AS default_seq_name,
        src.seqincrement AS increment,
        {sequence_settings_differ_condition('src', 'dest')} AS settings_differ,
        {sequence_settings_clause('src')} AS settings
      FROM ({TEMPLATE_SEQUENCE_PAIRS_QUERY}) pair
      JOIN pg_catalog.pg_sequence src ON src.seqrelid = pair.src_seq_oid
      JOIN pg_catalog.pg_sequence dest ON dest.seqrelid = pair.dest_seq_oid
      JOIN pg_catalog.pg_attrdef dest_def
        ON dest_def.adrelid = pair.dest_table_oid AND dest_def.adnum = pair.dest_column_number
      JOIN pg_catalog.pg_depend default_dep ON default_dep.classid = 'pg_catalog.pg_attrdef'::regclass
        AND default_dep.objid = dest_def.oid AND default_dep.refclassid = 'pg_catalog.pg_class'::regclass
      JOIN pg_catalog.pg_class default_seq ON default_seq.oid = default_dep.refobjid AND default_seq.relkind = 'S'
      JOIN pg_catalog.pg_namespace default_nsp ON default_nsp.oid = default_seq.relnamespace
      WHERE pair.sequence_role = 'serial' AND default_nsp.nspname <> dest_schema
        AND pg_catalog.pg_get_expr(dest_def.adbin, dest_def.adrelid, true) ~ '^nextval\\(''[^'']*''::regclass\\)$'
        AND (default_nsp.nspname = source_schema OR NOT EXISTS (
          SELECT 1 FROM pg_catalog.pg_depend src_owner_dep
            JOIN pg_catalog.pg_attrdef src_def
              ON src_def.adrelid = src_owner_dep.refobjid AND src_def.adnum = src_owner_dep.refobjsubid
            JOIN pg_catalog.pg_depend src_default_dep ON src_default_dep.classid = 'pg_catalog.pg_attrdef'::regclass
              AND src_default_dep.objid = src_def.oid AND src_default_dep.refclassid = 'pg_catalog.pg_class'::regclass
              AND src_default_dep.refobjid = default_seq.oid
            WHERE src_owner_dep.classid = 'pg_catalog.pg_class'::regclass AND src_owner_dep.objid = pair.src_seq_oid
              AND src_owner_dep.refclassid = 'pg_catalog.pg_class'::regclass AND src_owner_dep.deptype = 'a'))
      ORDER BY pair.dest_seq_name
  LOOP
    rebound_seq_oids_ := rebound_seq_oids_ || rebind_rec_.dest_seq_oid;
    IF rebind_rec_.settings_differ THEN
      EXECUTE format('SELECT last_value, is_called FROM %I.%I',
          rebind_rec_.default_seq_schema, rebind_rec_.default_seq_name)
        INTO default_seq_last_value_, default_seq_is_called_;
      EXECUTE format('SELECT last_value, is_called FROM %I.%I', dest_schema, rebind_rec_.dest_seq_name)
        INTO paired_last_value_, paired_is_called_;
      default_seq_next_value_ :=
        {sequence_next_value_expression('default_seq_last_value_', 'default_seq_is_called_', 'rebind_rec_.increment')};
      paired_next_value_ :=
        {sequence_next_value_expression('paired_last_value_', 'paired_is_called_', 'rebind_rec_.increment')};
      IF {sequence_position_ahead_condition('default_seq_next_value_', 'paired_next_value_', 'rebind_rec_.increment')}
      THEN
        paired_next_value_ := default_seq_next_value_;
      END IF;
      statements := statements || format('ALTER SEQUENCE %I.%I %s RESTART WITH %s',
        dest_schema, rebind_rec_.dest_seq_name, rebind_rec_.settings, paired_next_value_);
    ELSE
      statements := statements || format('{MOVE_PAIRED_SEQUENCE_STATEMENT_FORMAT}',
        format('%I.%I', dest_schema, rebind_rec_.dest_seq_name), rebind_rec_.default_seq_schema,
        rebind_rec_.default_seq_name, dest_schema, rebind_rec_.dest_seq_name, rebind_rec_.increment);
    END IF;
    statements := statements || format('ALTER TABLE %I.%I ALTER COLUMN %I SET DEFAULT nextval(%L::regclass)',
      dest_schema, rebind_rec_.dest_table_name, rebind_rec_.dest_column_name,
      format('%I.%I', dest_schema, rebind_rec_.dest_seq_name));
  END LOOP;

  /* Settings and persistence of every sequence except identity sequences. LIKE copies an identity sequence's settings
   * together with its identity column.
   */
  SELECT statements || coalesce(array_agg(stmt ORDER BY sequence_name, stmt), ARRAY[]::text[])
    INTO statements
    FROM (
      SELECT pair.dest_seq_name AS sequence_name,
          format('ALTER SEQUENCE %I.%I %s', dest_schema, pair.dest_seq_name, {sequence_settings_clause('src')}) AS stmt
        FROM ({TEMPLATE_SEQUENCE_PAIRS_QUERY}) pair
        JOIN pg_catalog.pg_sequence src ON src.seqrelid = pair.src_seq_oid
        JOIN pg_catalog.pg_sequence dest ON dest.seqrelid = pair.dest_seq_oid
        WHERE pair.sequence_role <> 'identity' AND NOT (pair.dest_seq_oid = ANY (rebound_seq_oids_))
          AND {sequence_settings_differ_condition('src', 'dest')}
      UNION ALL
      SELECT pair.dest_seq_name AS sequence_name,
          format('ALTER SEQUENCE %I.%I SET %s', dest_schema, pair.dest_seq_name,
                 CASE WHEN src_seq.relpersistence = 'u' THEN 'UNLOGGED' ELSE 'LOGGED' END) AS stmt
        FROM ({TEMPLATE_SEQUENCE_PAIRS_QUERY}) pair
        JOIN pg_catalog.pg_class src_seq ON src_seq.oid = pair.src_seq_oid
        JOIN pg_catalog.pg_class dest_seq ON dest_seq.oid = pair.dest_seq_oid
        WHERE pair.sequence_role <> 'identity' AND src_seq.relpersistence <> dest_seq.relpersistence
    ) settings_and_persistence;

  /* Give the destination's objects the names of their source objects. CREATE TABLE ... (LIKE ... INCLUDING ALL) in
   * clone_schema names every object it copies along with a table, such as the primary key or an index, after the new
   * table and its columns. The source's objects keep the names they were created with, and a table that was renamed
   * later keeps those old names. Each destination object below is renamed to the name of the source object it was
   * copied from. clone_schema has kept the names of indexes, unique constraints and exclusion constraints since 4.0.0,
   * so those of a shard cloned before then are named by PostgreSQL's rules.
   *
   * One table can have the name that another table's object needs, for example when a newer table was created under
   * a renamed table's old name. So every rename first moves the destination object to a placeholder name, and only
   * then to the source's name. Each placeholder is named after the pg_class OID of the relation being renamed, which
   * keeps the placeholders unique across all kinds of objects renamed here. A partitioned source table ('p') is paired
   * like a plain one, since LIKE copies it as a plain table.
   *
   * Primary keys are renamed first. Renaming the constraint also renames its index, and a foreign key refers to the
   * index itself, not to its name. Identity sequences come next, paired through TEMPLATE_SEQUENCE_PAIRS_QUERY. Then
   * unique and exclusion constraints, which are renamed like primary keys, and last the other indexes. A table can have
   * several of each, so they are paired by their definitions, through
   * TEMPLATE_UNIQUE_AND_EXCLUSION_CONSTRAINT_PAIRS_QUERY and TEMPLATE_INDEX_PAIRS_QUERY.
   */
  SELECT coalesce(array_agg(rename.relation_oid ORDER BY rename.rename_order, rename.sort_name), ARRAY[]::oid[]),
      coalesce(array_agg(rename.current_name ORDER BY rename.rename_order, rename.sort_name), ARRAY[]::text[]),
      coalesce(array_agg(rename.target_name ORDER BY rename.rename_order, rename.sort_name), ARRAY[]::text[]),
      coalesce(array_agg(rename.to_placeholder ORDER BY rename.rename_order, rename.sort_name), ARRAY[]::text[]),
      coalesce(array_agg(rename.to_target ORDER BY rename.rename_order, rename.sort_name), ARRAY[]::text[])
    INTO rename_relation_oids_, rename_current_names_, rename_target_names_, renames_to_placeholder_,
      renames_to_target_
    FROM (
      SELECT 1 AS rename_order, dest_cls.relname::text AS sort_name, dest_con.conindid AS relation_oid,
          dest_con.conname::text AS current_name, src_con.conname::text AS target_name,
          format('ALTER TABLE %I.%I RENAME CONSTRAINT %I TO %I',
            dest_schema, dest_cls.relname, dest_con.conname, 'clone_placeholder_' || dest_con.conindid)
            AS to_placeholder,
          format('ALTER TABLE %I.%I RENAME CONSTRAINT %I TO %I',
            dest_schema, dest_cls.relname, 'clone_placeholder_' || dest_con.conindid, src_con.conname) AS to_target
        FROM pg_catalog.pg_constraint src_con
        JOIN pg_catalog.pg_class src_cls ON src_cls.oid = src_con.conrelid
        JOIN pg_catalog.pg_namespace src_nsp ON src_nsp.oid = src_cls.relnamespace
        JOIN pg_catalog.pg_namespace dest_nsp ON dest_nsp.nspname = dest_schema
        JOIN pg_catalog.pg_class dest_cls ON dest_cls.relnamespace = dest_nsp.oid AND dest_cls.relname = src_cls.relname
        JOIN pg_catalog.pg_constraint dest_con ON dest_con.conrelid = dest_cls.oid AND dest_con.contype = 'p'
        WHERE src_nsp.nspname = source_schema AND src_cls.relkind IN ('r', 'p') AND src_con.contype = 'p'
          AND dest_con.conname <> src_con.conname
      UNION ALL
      SELECT 2, pair.dest_seq_name::text, pair.dest_seq_oid, pair.dest_seq_name::text, pair.src_seq_name::text,
          format('ALTER SEQUENCE %I.%I RENAME TO %I',
            dest_schema, pair.dest_seq_name, 'clone_placeholder_' || pair.dest_seq_oid),
          format('ALTER SEQUENCE %I.%I RENAME TO %I',
            dest_schema, 'clone_placeholder_' || pair.dest_seq_oid, pair.src_seq_name)
        FROM ({TEMPLATE_SEQUENCE_PAIRS_QUERY}) pair
        WHERE pair.sequence_role = 'identity' AND pair.dest_seq_name <> pair.src_seq_name
      UNION ALL
      SELECT 3, pair.dest_name::text, pair.dest_index_oid, pair.dest_name::text, pair.src_name::text,
          format('ALTER TABLE %I.%I RENAME CONSTRAINT %I TO %I',
            dest_schema, pair.table_name, pair.dest_name, 'clone_placeholder_' || pair.dest_index_oid),
          format('ALTER TABLE %I.%I RENAME CONSTRAINT %I TO %I',
            dest_schema, pair.table_name, 'clone_placeholder_' || pair.dest_index_oid, pair.src_name)
        FROM ({TEMPLATE_UNIQUE_AND_EXCLUSION_CONSTRAINT_PAIRS_QUERY}) pair
      UNION ALL
      SELECT 4, pair.dest_name::text, pair.dest_index_oid, pair.dest_name::text, pair.src_name::text,
          format('ALTER INDEX %I.%I RENAME TO %I',
            dest_schema, pair.dest_name, 'clone_placeholder_' || pair.dest_index_oid),
          format('ALTER INDEX %I.%I RENAME TO %I',
            dest_schema, 'clone_placeholder_' || pair.dest_index_oid, pair.src_name)
        FROM ({TEMPLATE_INDEX_PAIRS_QUERY}) pair
    ) rename;

  /* A destination object cannot be renamed to a source name that another relation in the destination already has.
   * The placeholder renames only free up the names of the relations renamed here. A primary key, unique constraint or
   * exclusion constraint also cannot be renamed to the name of another constraint on its table, unless that constraint
   * is renamed here as well. A rename that is left out keeps its relation under its current name, which can block
   * another rename in turn, so the renames are checked again until none is blocked.
   */
  renames_kept_ := array_fill(true, ARRAY[cardinality(rename_relation_oids_)]);
  clashes := ARRAY[]::text[];
  LOOP
    SELECT coalesce(array_agg(rename.position ORDER BY rename.position), ARRAY[]::bigint[]),
        coalesce(array_agg(format('%I.%I already exists, so %I cannot be renamed to it',
          dest_schema, rename.target_name, rename.current_name) ORDER BY rename.position), ARRAY[]::text[])
      INTO blocked_rename_positions_, blocked_rename_clashes_
      FROM unnest(rename_relation_oids_, rename_current_names_, rename_target_names_, renames_kept_)
        WITH ORDINALITY AS rename(relation_oid, current_name, target_name, kept, position)
      WHERE rename.kept AND (EXISTS (
        SELECT 1 FROM pg_catalog.pg_class taken
          JOIN pg_catalog.pg_namespace dest_nsp ON dest_nsp.oid = taken.relnamespace
          WHERE dest_nsp.nspname = dest_schema AND taken.relname = rename.target_name
            AND taken.oid NOT IN (
              SELECT kept_rename.relation_oid
                FROM unnest(rename_relation_oids_, renames_kept_) AS kept_rename(relation_oid, kept)
                WHERE kept_rename.kept
            )
      ) OR EXISTS (
        /* A constraint's rename is identified by the OID of its index, and the constraint gives its table. The rename
         * of an index that backs no constraint, or of a sequence, finds no constraint here. A foreign key refers to
         * the index of the key it references, so only the constraints that own their index count.
         */
        SELECT 1 FROM pg_catalog.pg_constraint renamed_con
          JOIN pg_catalog.pg_constraint taken_con ON taken_con.conrelid = renamed_con.conrelid
          WHERE renamed_con.conindid = rename.relation_oid AND renamed_con.contype IN ('p', 'u', 'x')
            AND taken_con.conname = rename.target_name AND taken_con.oid <> renamed_con.oid
            AND NOT (taken_con.contype IN ('p', 'u', 'x') AND taken_con.conindid IN (
              SELECT kept_rename.relation_oid
                FROM unnest(rename_relation_oids_, renames_kept_) AS kept_rename(relation_oid, kept)
                WHERE kept_rename.kept
            ))
      ));
    EXIT WHEN cardinality(blocked_rename_positions_) = 0;
    clashes := clashes || blocked_rename_clashes_;
    EXIT WHEN NOT skip_clashes;
    FOREACH blocked_rename_position_ IN ARRAY blocked_rename_positions_ LOOP
      renames_kept_[blocked_rename_position_] := false;
    END LOOP;
  END LOOP;

  IF cardinality(clashes) > 0 AND NOT skip_clashes THEN
    RAISE EXCEPTION 'Schema % cannot be aligned with schema %: %', dest_schema, source_schema,
      array_to_string(clashes, '; ');
  END IF;

  SELECT statements
      || coalesce(array_agg(rename.to_placeholder ORDER BY rename.position) FILTER (WHERE rename.kept), ARRAY[]::text[])
      || coalesce(array_agg(rename.to_target ORDER BY rename.position) FILTER (WHERE rename.kept), ARRAY[]::text[])
    INTO statements
    FROM unnest(renames_to_placeholder_, renames_to_target_, renames_kept_)
      WITH ORDINALITY AS rename(to_placeholder, to_target, kept, position);
END;
$ALIGNMENT$
LANGUAGE plpgsql STABLE;
"""

# All three functions are installed together. clone_schema calls clone_schema_views and template_alignment_statements.
# move_sharded_models calls clone_schema_views on its own, to add the template's views to a schema whose tables were
# created some other way. The align_shards_with_template command calls template_alignment_statements on its own.
clone_function = clone_views_function + template_alignment_function + clone_schema_function

# Every sequence in the current schema, with the table and column of the serial or identity column that owns it. Both
# are null for a sequence that no column owns.
SEQUENCES_WITH_OWNING_COLUMN_QUERY = """
SELECT seq_cls.oid AS sequence_oid, seq_cls.relname::text AS sequence_name, owner_cls.relname::text AS table_name,
    owner_att.attname::text AS column_name, coalesce(owner_dep.deptype = 'i', false) AS owned_by_identity
  FROM pg_catalog.pg_class seq_cls
  JOIN pg_catalog.pg_namespace nsp ON nsp.oid = seq_cls.relnamespace
  LEFT JOIN pg_catalog.pg_depend owner_dep ON owner_dep.classid = 'pg_catalog.pg_class'::regclass
    AND owner_dep.objid = seq_cls.oid AND owner_dep.refclassid = 'pg_catalog.pg_class'::regclass
    AND owner_dep.deptype IN ('a', 'i') AND owner_dep.refobjsubid > 0
  LEFT JOIN pg_catalog.pg_class owner_cls ON owner_cls.oid = owner_dep.refobjid
  LEFT JOIN pg_catalog.pg_attribute owner_att ON owner_att.attrelid = owner_dep.refobjid
    AND owner_att.attnum = owner_dep.refobjsubid
  WHERE nsp.nspname = current_schema() AND seq_cls.relkind = 'S'
"""

PUBLIC_SCHEMA_NAME = 'public'

#: The ALTER TABLE clause that gives a trigger each enabled state of pg_trigger.tgenabled. A disabled trigger ('D') has
#: no entry, because it is disabled already.
ENABLE_TRIGGER_CLAUSE_BY_STATE = {
    'O': 'ENABLE TRIGGER',
    'A': 'ENABLE ALWAYS TRIGGER',
    'R': 'ENABLE REPLICA TRIGGER',
}


def get_validated_schema_name(schema_name, is_template=False):
    from djanquiltdb.utils import get_template_name  # Prevent cyclic imports

    if not isinstance(schema_name, str):
        raise ValueError("Schema name '{}' needs to be a string".format(schema_name))

    if not re.match(r'^[A-Za-z][0-9A-Za-z_]*$', schema_name):
        raise ValueError(
            "Schema name '{}' contains illegal characters and/or does not start with a letter".format(schema_name)
        )

    if not is_template and schema_name == get_template_name():
        raise ValueError(
            "Schema name '{}' cannot be the same as the template name '{}' ".format(schema_name, get_template_name())
        )
    if schema_name in [PUBLIC_SCHEMA_NAME, 'information_schema', 'default']:
        raise ValueError("Schema name '{}' is not allowed ".format(schema_name))

    if schema_name.startswith('pg_'):
        raise ValueError(
            "Schema name '{}' is not allowed to mimic PostgreSQL native schema names (starting with 'pg_')".format(
                schema_name
            )
        )

    return schema_name


@functools.cache
def get_database_creation_class():
    """
    Returns the class that creates the test databases: the class that QUILT_DB['DATABASE_CREATION_CLASS'] points to, or
    DatabaseCreation when QUILT_DB does not have that key. The class is cached until QUILT_DB changes.
    """
    return import_string(
        settings.QUILT_DB.get('DATABASE_CREATION_CLASS', 'djanquiltdb.postgresql_backend.creation.DatabaseCreation')
    )


@receiver(setting_changed)
def reset_cached_database_creation_class(setting, **kwargs):
    """
    Clears the cached database creation class when override_settings() changes QUILT_DB.
    """
    if setting == 'QUILT_DB':
        get_database_creation_class.cache_clear()


class DatabaseWrapper(BaseDatabaseWrapper):
    """
    Adds the capability to manipulate the search_path using set_schema and set_schema_to_public
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        # Replace the default introspection with DatabaseSchemaIntrospection, which only returns the tables of the
        # selected schema.
        self.introspection = DatabaseSchemaIntrospection(self)

        # Projects can replace the database creation class with QUILT_DB['DATABASE_CREATION_CLASS'], to change how the
        # test database is created, for example to create a default shard.
        self.creation = get_database_creation_class()(self)

        self.current_search_paths = [PUBLIC_SCHEMA_NAME]

        # For each advisory lock key, the number of use_shard contexts that are entered and not left yet and that hold
        # the key for the session of this connection, and the number of those contexts that also checked that their
        # shard is active. A use_shard that is entered inside these contexts finds its locks in these counters and takes
        # no locks of its own.
        self.session_locks_of_entered_use_shards = Counter()
        self.session_locks_of_entered_use_shards_that_checked_the_state = Counter()
        # The keys among those that this session took the exclusive lock of while the use_shard contexts that hold them
        # were entered. A move command can have changed the shard under that lock, so a use_shard that is entered inside
        # those contexts does not rely on their read of the shard, until the last of them is left.
        self.session_lock_keys_whose_check_is_stale = set()

        # For each advisory lock key that a use_shard took for the transaction of this connection before it checked its
        # shard, the number of savepoints that were open when it took the key, and the keys among them that a use_shard
        # also checked that its shard is active under. PostgreSQL holds such a lock until the transaction ends, or until
        # a rollback to a savepoint that was set before the lock was taken, also after the use_shard is left. So a
        # use_shard that is entered later in the transaction finds its locks here, and takes no locks of its own: the
        # shard cannot have moved since the lock was taken and the shard was checked.
        self.transaction_locks_of_entered_use_shards = {}
        self.transaction_locks_of_entered_use_shards_that_checked_the_state = set()

        # The savepoints of the transaction of this connection that are set and not released or rolled back past yet,
        # in the order in which they were set. Django keeps savepoint_ids for atomic() only, and this list also has the
        # savepoints of transaction.savepoint().
        self.open_savepoint_ids = []

        self.schema_name = PUBLIC_SCHEMA_NAME
        self.include_public_schema = True

        # Django versions before 2.0 require this attribute. The function that it is set to does nothing.
        if hasattr(self, '_start_transaction_under_autocommit'):
            self._start_transaction_under_autocommit = lambda x: None

    def __str__(self):
        return self.alias

    def close(self):
        self.current_search_paths = [PUBLIC_SCHEMA_NAME]
        # Closing the connection ends the session and releases the advisory locks of the session, so the lock counts
        # start at zero.
        self.session_locks_of_entered_use_shards = Counter()
        self.session_locks_of_entered_use_shards_that_checked_the_state = Counter()
        self.session_lock_keys_whose_check_is_stale = set()
        self.forget_transaction_locks()
        super().close()

    def entered_use_shards_hold_locks(self, lock_keys, *, only_if_the_state_was_checked):
        """
        Returns whether this connection holds every one of ``lock_keys`` for a use_shard that took them before it
        checked its shard: for the session, while the use_shard contexts that took them are entered, or for the
        transaction, until it ends. When ``only_if_the_state_was_checked`` is True, only the locks of a use_shard that
        also checked that its shard is active count. Returns False when ``lock_keys`` is empty.

        The move commands take the exclusive lock of a shard before they change the shard, so these locks keep the move
        commands of other sessions from changing it. PostgreSQL gives this session the exclusive lock while it holds
        these locks, so a move command on this session ends the validity of the reads of the shard, with or without a
        check of the state: see ``forget_the_checks_of_the_shards()``. Code that saves the state of a shard without the
        exclusive lock does not wait for these locks, and a use_shard that relies on them does not see that change.
        """
        if only_if_the_state_was_checked:
            session_locks = self.session_locks_of_entered_use_shards_that_checked_the_state
            transaction_locks = self.transaction_locks_of_entered_use_shards_that_checked_the_state
        else:
            session_locks = self.session_locks_of_entered_use_shards
            transaction_locks = self.transaction_locks_of_entered_use_shards

        return bool(lock_keys) and all(
            (session_locks[key] and key not in self.session_lock_keys_whose_check_is_stale) or key in transaction_locks
            for key in lock_keys
        )

    def forget_the_checks_of_the_shards(self, lock_keys):
        """
        Forgets that a use_shard read the shards of ``lock_keys`` under their locks, with or without a check of the
        state, because this session takes their exclusive locks, under which a move command can change the shards. A
        use_shard that is entered later takes the locks and reads the shard itself.
        """
        for key in lock_keys:
            self.transaction_locks_of_entered_use_shards.pop(key, None)

        self.transaction_locks_of_entered_use_shards_that_checked_the_state.difference_update(lock_keys)
        self.session_lock_keys_whose_check_is_stale.update(
            key for key in lock_keys if self.session_locks_of_entered_use_shards[key]
        )

    def record_transaction_locks(self, lock_keys, *, with_a_check_of_the_state):
        """
        Records that a use_shard took ``lock_keys`` for the transaction of this connection and then checked its shard,
        and, when ``with_a_check_of_the_state`` is True, that it also checked that its shard is active. A use_shard that
        is entered later in the transaction then takes no locks of its own.
        """
        for key in lock_keys:
            self.transaction_locks_of_entered_use_shards.setdefault(key, len(self.open_savepoint_ids))

        if with_a_check_of_the_state:
            self.transaction_locks_of_entered_use_shards_that_checked_the_state.update(lock_keys)

    def forget_transaction_locks(self):
        """
        Forgets every transaction-scoped lock and open savepoint, because the transaction ended.
        """
        self.transaction_locks_of_entered_use_shards = {}
        self.transaction_locks_of_entered_use_shards_that_checked_the_state = set()
        self.open_savepoint_ids = []

    def rollback(self):
        try:
            super().rollback()
        finally:
            self.current_search_paths = None
            self.forget_transaction_locks()

    # The savepoint statements do not depend on the search_path, so they run on a cursor that does not set it and takes
    # no advisory locks. A cursor of _cursor() checks that the schema exists first, and that check fails in a
    # transaction that an error aborted.
    def _savepoint(self, sid):
        with self._get_cursor(skip_lock=True) as cursor:
            cursor.execute(self.ops.savepoint_create_sql(sid))
        self.open_savepoint_ids.append(sid)

    def _savepoint_rollback(self, sid):
        # A rollback to a savepoint undoes a SET search_path that ran after the savepoint was set, so the search_path of
        # the session can differ from current_search_paths afterwards. With current_search_paths set to None, the next
        # _cursor() call sets the search_path again.
        try:
            with self._get_cursor(skip_lock=True) as cursor:
                cursor.execute(self.ops.savepoint_rollback_sql(sid))
        finally:
            self.current_search_paths = None
            self._forget_transaction_locks_after(sid)

    def _forget_transaction_locks_after(self, sid):
        """
        Forgets the transaction-scoped locks that were taken after the savepoint ``sid`` was set, which a rollback to
        that savepoint releases, and the savepoints that were set after it, which the rollback destroys. The savepoint
        itself stays open. For a savepoint that this connection did not see being set, every lock is forgotten, so that
        the next use_shard takes its locks again rather than relying on a lock that may be gone.
        """
        if sid not in self.open_savepoint_ids:
            self.transaction_locks_of_entered_use_shards = {}
            self.transaction_locks_of_entered_use_shards_that_checked_the_state = set()
            return

        index = self.open_savepoint_ids.index(sid)
        self.open_savepoint_ids = self.open_savepoint_ids[: index + 1]
        self.transaction_locks_of_entered_use_shards = {
            key: depth for key, depth in self.transaction_locks_of_entered_use_shards.items() if depth <= index
        }
        # A key that is kept is held by a lock that was taken before its shard was checked, so the check stays valid.
        # The check of a key whose exclusive lock this session took after the check is forgotten already.
        self.transaction_locks_of_entered_use_shards_that_checked_the_state &= set(
            self.transaction_locks_of_entered_use_shards
        )

    def _savepoint_commit(self, sid):
        with self._get_cursor(skip_lock=True) as cursor:
            cursor.execute(self.ops.savepoint_commit_sql(sid))

        # Releasing a savepoint also releases the savepoints that were set after it, and hands the locks that were taken
        # after it to the enclosing savepoint or transaction, which holds them until it ends.
        if sid in self.open_savepoint_ids:
            index = self.open_savepoint_ids.index(sid)
            self.open_savepoint_ids = self.open_savepoint_ids[:index]
            self.transaction_locks_of_entered_use_shards = {
                key: min(depth, index) for key, depth in self.transaction_locks_of_entered_use_shards.items()
            }

    def commit(self):
        # With current_search_paths set to None, the next _cursor() call sets the search_path again. This is needed for
        # PgBouncer in transaction pooling mode, where the next transaction can run on another server connection, which
        # has another search_path. None is never equal to a list of schemas, so _cursor() always sets the search_path.
        try:
            super().commit()
        finally:
            self.current_search_paths = None
            self.forget_transaction_locks()

    def get_schema(self):
        return self.schema_name

    def is_public_schema(self):
        return self.schema_name == PUBLIC_SCHEMA_NAME

    def get_ps_schema(self, schema_name, _cursor=None):
        cursor = _cursor or self.cursor()
        cursor.execute('SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = %s);', [schema_name])
        if cursor.fetchall()[0][0]:
            return schema_name

    def get_all_pg_schemas(self, _cursor=None):
        return self.introspection.get_schema_names(_cursor or self.cursor())

    def get_all_table_headers(self, schema_name=None, _cursor=None):
        cursor = _cursor or self.cursor()
        schema = schema_name or self.get_schema()
        cursor.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema=%s AND table_type='BASE TABLE';",
            [schema],
        )
        return [x[0] for x in cursor.fetchall()]  # We get a list of single tuples

    @contextlib.contextmanager
    def user_triggers_disabled(self, table_names, schema_name=None, _cursor=None):
        """
        Disable the user triggers of the given tables of the schema while the block runs, and give each one its own
        state again after it: enabled, enabled always, enabled for replicas, or disabled. Triggers that enforce foreign
        keys stay enabled.

        Run this inside a transaction. ALTER TABLE locks each table until the transaction ends, and when the block
        raises, the triggers are left disabled for the rollback to restore. Postgres cannot alter a table while a
        deferred foreign key check of a row that the block wrote is still pending, so the deferred checks run when the
        block ends, before the triggers are enabled, and not when the transaction commits.
        """
        cursor = _cursor or self.cursor()
        schema = schema_name or self.get_schema()
        quote_name = self.ops.quote_name
        cursor.execute(
            """
            SELECT cls.relname::text, tg.tgname::text, tg.tgenabled::text
              FROM pg_catalog.pg_trigger tg
              JOIN pg_catalog.pg_class cls ON tg.tgrelid = cls.oid
              JOIN pg_catalog.pg_namespace nsp ON cls.relnamespace = nsp.oid
             WHERE nsp.nspname = %s AND cls.relname = ANY(%s) AND NOT tg.tgisinternal
            """,
            [schema, list(table_names)],
        )
        trigger_states = cursor.fetchall()

        for table in table_names:
            cursor.execute(
                'ALTER TABLE {}.{} DISABLE TRIGGER USER'.format(quote_name(schema), quote_name(table))  # nosec
            )

        yield

        self.check_constraints()

        for table, trigger, state in trigger_states:
            if state in ENABLE_TRIGGER_CLAUSE_BY_STATE:
                cursor.execute(
                    'ALTER TABLE {}.{} {} {}'.format(  # nosec
                        quote_name(schema),
                        quote_name(table),
                        ENABLE_TRIGGER_CLAUSE_BY_STATE[state],
                        quote_name(trigger),
                    )
                )

    def get_copyable_column_names(self, table_name, schema_name=None, _cursor=None):
        """
        Return writable column names for a table (i.e. excluding generated columns) in declaration order.

        Must be kept in sync with the row-copy block in clone_schema's plpgsql body.
        """
        cursor = _cursor or self.cursor()
        schema = schema_name or self.get_schema()
        cursor.execute(
            """
            SELECT att.attname::text
            FROM pg_catalog.pg_attribute att
            JOIN pg_catalog.pg_class cls ON att.attrelid = cls.oid
            JOIN pg_catalog.pg_namespace nsp ON cls.relnamespace = nsp.oid
            WHERE nsp.nspname = %s
              AND cls.relname = %s
              AND att.attnum > 0
              AND NOT att.attisdropped
              AND att.attgenerated = ''
            ORDER BY att.attnum
        """,
            [schema, table_name],
        )
        return [x[0] for x in cursor.fetchall()]  # We get a list of single tuples

    def get_copyable_column_names_by_table(self, schema_name=None, _cursor=None):
        """
        Writable column names for every table in the schema. Same rules as get_copyable_column_names.

        Must be kept in sync with the row-copy block in clone_schema's plpgsql body.
        """
        cursor = _cursor or self.cursor()
        schema = schema_name or self.get_schema()
        cursor.execute(
            """
            SELECT cls.relname::text, array_agg(att.attname::text ORDER BY att.attnum)
            FROM pg_catalog.pg_attribute att
            JOIN pg_catalog.pg_class cls ON att.attrelid = cls.oid
            JOIN pg_catalog.pg_namespace nsp ON cls.relnamespace = nsp.oid
            WHERE nsp.nspname = %s
              AND cls.relkind IN ('r', 'p')
              AND att.attnum > 0
              AND NOT att.attisdropped
              AND att.attgenerated = ''
            GROUP BY cls.relname
        """,
            [schema],
        )
        return {table: columns for table, columns in cursor.fetchall()}

    def get_populated_materialized_views(self, schema_name=None, _cursor=None):
        cursor = _cursor or self.cursor()
        schema = schema_name or self.get_schema()
        cursor.execute(
            """
            SELECT cls.relname::text
            FROM pg_catalog.pg_class cls
            JOIN pg_catalog.pg_namespace nsp ON cls.relnamespace = nsp.oid
            WHERE nsp.nspname = %s AND cls.relkind = 'm' AND cls.relispopulated
        """,
            [schema],
        )
        return {name for (name,) in cursor.fetchall()}

    def get_materialized_views_in_dependency_order(self, schema_name=None, _cursor=None):
        """
        Return the schema's materialized views, each listed after every materialized view it reads.

        The order is worked out over the whole view graph, plain views included, because a materialized view may read
        a plain view. Only the materialized ends of such a chain can be refreshed, but leaving the plain view out of the
        graph loses the edge between them and lets the dependent refresh first, against rows that are still stale.
        """
        cursor = _cursor or self.cursor()
        schema = schema_name or self.get_schema()
        relkinds = dict(self.get_all_views(schema_name=schema, _cursor=cursor))
        cursor.execute(
            """
            SELECT DISTINCT dependent.relname::text, referenced.relname::text
            FROM pg_catalog.pg_depend dep
            JOIN pg_catalog.pg_rewrite rew ON dep.objid = rew.oid
            JOIN pg_catalog.pg_class dependent ON rew.ev_class = dependent.oid
            JOIN pg_catalog.pg_namespace nsp ON dependent.relnamespace = nsp.oid
            JOIN pg_catalog.pg_class referenced ON dep.refobjid = referenced.oid
            JOIN pg_catalog.pg_namespace refnsp ON referenced.relnamespace = refnsp.oid
            WHERE nsp.nspname = %s AND refnsp.nspname = %s
              AND dependent.relkind IN ('v', 'm') AND referenced.relkind IN ('v', 'm')
              AND dependent.oid <> referenced.oid
        """,
            [schema, schema],
        )
        depends_on = {}
        for dependent, referenced in cursor.fetchall():
            depends_on.setdefault(dependent, set()).add(referenced)

        ordered = []
        # Both sides of the query above stay inside the one schema. A refresh is per-schema, so a view reaching
        # through another schema is not something this ordering could act on anyway.
        remaining = set(relkinds)
        while remaining:
            ready = sorted(name for name in remaining if not (depends_on.get(name, set()) & remaining))
            if not ready:
                # Views cannot form a dependency cycle; guard against an infinite loop anyway.
                ordered.extend(sorted(remaining))
                break
            ordered.extend(ready)
            remaining.difference_update(ready)
        # The plain views were only in the graph to carry the edges between materialized ones through.
        return [name for name in ordered if relkinds[name] == 'm']

    def refresh_materialized_views(self, names=None, schema_name=None, _cursor=None):
        """
        Repopulate the schema's materialized views, each after the ones it reads.

        `names` limits the refresh to the views named, which is how a caller keeps a view unpopulated if it was left
        that way on purpose. The default is every populated view of the schema.
        """
        cursor = _cursor or self.cursor()
        schema = schema_name or self.get_schema()
        if names is None:
            names = self.get_populated_materialized_views(schema_name=schema, _cursor=cursor)

        quote_name = self.ops.quote_name
        for name in self.get_materialized_views_in_dependency_order(schema_name=schema, _cursor=cursor):
            if name in names:
                # Schema-qualified: a shard's search path covers the public schema too, so an unqualified refresh
                # could reach whichever copy the path finds first rather than the one asked for.
                cursor.execute(
                    'REFRESH MATERIALIZED VIEW "{schema}".{name}'.format(schema=schema, name=quote_name(name))  # nosec
                )

    def get_all_table_sequences(self, schema_name=None, _cursor=None):
        cursor = _cursor or self.cursor()
        schema = schema_name or self.get_schema()
        cursor.execute(
            """
            SELECT cls.relname::text
            FROM pg_catalog.pg_sequence seq
            JOIN pg_catalog.pg_class cls ON seq.seqrelid = cls.oid
            JOIN pg_catalog.pg_namespace nsp ON cls.relnamespace = nsp.oid
            WHERE nsp.nspname = %s
        """,
            [schema],
        )
        return [x[0] for x in cursor.fetchall()]  # We get a list of single tuples

    def get_all_views(self, schema_name=None, _cursor=None):
        """
        Return a (name, relkind) tuple for every view ('v') and materialized view ('m') on the given schema.
        """
        cursor = _cursor or self.cursor()
        schema = schema_name or self.get_schema()
        cursor.execute(
            """
            SELECT cls.relname::text, cls.relkind::text
            FROM pg_catalog.pg_class cls
            JOIN pg_catalog.pg_namespace nsp ON cls.relnamespace = nsp.oid
            WHERE nsp.nspname = %s
              AND cls.relkind IN ('v', 'm')
        """,
            [schema],
        )
        return cursor.fetchall()

    def truncate_all_tables(self, schema_name=None, _cursor=None):
        cursor = _cursor or self.cursor()
        table_headers = self.get_all_table_headers(schema_name, cursor)
        cursor.execute('TRUNCATE ONLY {} CASCADE;'.format(', '.join('"{}"'.format(header) for header in table_headers)))

    def flush_schema(self, schema_name=None, _cursor=None):
        """
        Drops all tables on the given schema
        """
        cursor = _cursor or self.cursor()
        schema = schema_name or self.get_schema()
        # Get all sequences first, before dropping tables
        sequences = self.get_all_table_sequences(schema_name=schema)
        # Drop views before the tables they read from. Dropping one view cascades to anything built on top of it, so
        # the next one in the list may already be gone by the time we get to it.
        for view, relkind in self.get_all_views(schema_name=schema):
            statement = 'DROP MATERIALIZED VIEW IF EXISTS' if relkind == 'm' else 'DROP VIEW IF EXISTS'
            cursor.execute(
                '{statement} "{schema}"."{view}" CASCADE'.format(statement=statement, schema=schema, view=view)
            )
        # Drop tables with CASCADE (this will also drop sequences owned by tables)
        # Use schema-qualified table names to ensure we drop from the correct schema
        for table in self.get_all_table_headers(schema_name=schema):
            cursor.execute('DROP TABLE "{schema}"."{table}" CASCADE'.format(schema=schema, table=table))
        # Drop any remaining sequences that weren't owned by tables
        # (DROP TABLE CASCADE drops sequences owned by tables, but sequences can exist independently)
        for sequence in sequences:
            cursor.execute(
                'DROP SEQUENCE IF EXISTS "{schema}"."{sequence}" CASCADE'.format(schema=schema, sequence=sequence)
            )

    def get_schema_for_model(self, model, _cursor=None):
        """
        Returns the schema the given model lives on.
        """
        cursor = _cursor or self.cursor()
        # Note: read from pg_class rather than information_schema.tables: a model's db_table may be a view, and
        # materialized views do not appear in information_schema.tables at all.
        cursor.execute(
            'SELECT n.nspname FROM pg_catalog.pg_class c'
            ' JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace'
            " WHERE c.relname = %s AND c.relkind IN ('r', 'p', 'v', 'm');",
            [model._meta.db_table],
        )
        return cursor.fetchall()

    def get_schema_for_sequence(self, sequence_name, _cursor=None):
        cursor = _cursor or self.cursor()
        cursor.execute(
            """
            SELECT nspname::text
            FROM pg_catalog.pg_sequence seq
            JOIN pg_catalog.pg_class cls ON seq.seqrelid = cls.oid
            JOIN pg_catalog.pg_namespace nsp ON cls.relnamespace = nsp.oid
            WHERE cls.relname = %s
        """,
            [sequence_name],
        )
        return cursor.fetchall()

    def create_schema(self, schema_name, is_template=False):
        schema_name = get_validated_schema_name(schema_name, is_template=is_template)
        cursor = self.cursor()
        cursor.execute(
            'CREATE SCHEMA IF NOT EXISTS "{}";'.format(schema_name)
        )  # Params cannot be used for schema names

    def delete_schema(self, schema_name, is_template=False):
        schema_name = get_validated_schema_name(schema_name, is_template=is_template)
        cursor = self.cursor()
        cursor.execute('DROP SCHEMA "{}" CASCADE;'.format(schema_name))  # Params cannot be used for schema names

    def clone_schema(self, from_schema, to_schema):
        cursor = self.cursor()
        if not self.get_ps_schema(from_schema, cursor):
            raise ValueError("Schema '{}' does not exist on node '{}'.".format(from_schema, self))
        if not self.get_ps_schema(to_schema, cursor):
            raise ValueError("Schema '{}' does not exist on node '{}'.".format(to_schema, self))

        self.set_clone_function()

        cursor.execute('SELECT clone_schema(%s, %s);', [from_schema, to_schema])

    def set_clone_function(self, _cursor=None):
        cursor = _cursor or self.cursor()
        cursor.execute(clone_function)

    def list_template_alignment_statements(self, template_schema, schema_name, skip_clashes=False, _cursor=None):
        """
        Return the statements that make the sequences, primary keys and identity sequences of the given schema match
        the template schema's, in the order in which they must run. Also return a description of each rename that was
        left out because its name is already in use in the schema. Such a clash raises an error instead, unless
        skip_clashes is set. The functions that set_clone_function installs must already be installed.
        """
        cursor = _cursor or self.cursor()
        cursor.execute(
            'SELECT statements, clashes FROM public.template_alignment_statements(%s, %s, %s)',
            [template_schema, schema_name, skip_clashes],
        )
        return cursor.fetchone()

    def reset_sequence(self, model_list, _cursor=None):
        from django.db import models

        cursor = _cursor or self.cursor()
        qn = self.ops.quote_name
        auto_columns = []
        for model in model_list:
            for f in model._meta.local_fields:
                if isinstance(f, models.AutoField):
                    auto_columns.append((model._meta.db_table, f.column))
                    break  # Only one AutoField is allowed per model, so don't bother continuing.
        if not auto_columns:
            return

        # Look up each column's sequence through the column itself, since a table that was renamed keeps the sequence
        # it was created with. The column's sequence is the one its default takes values from, which is the one inserts
        # use. A column without such a default uses the sequence it owns, which is how an identity column is backed. If
        # the default takes values from several sequences, the one whose name sorts first is used. The sequence may be
        # in any schema. If a column has no sequence, or the schema has no such table or column, a ValueError is raised
        # before any sequence is moved.
        cursor.execute(
            'SELECT coalesce(('
            'SELECT dep.refobjid::regclass FROM pg_catalog.pg_attrdef def'
            ' JOIN pg_catalog.pg_attribute att ON att.attrelid = def.adrelid AND att.attnum = def.adnum'
            " JOIN pg_catalog.pg_depend dep ON dep.classid = 'pg_catalog.pg_attrdef'::regclass AND dep.objid = def.oid"
            " JOIN pg_catalog.pg_class seq_cls ON seq_cls.oid = dep.refobjid AND seq_cls.relkind = 'S'"
            " WHERE dep.refclassid = 'pg_catalog.pg_class'::regclass"
            ' AND def.adrelid = pg_catalog.to_regclass(pk_columns.table_name)'
            ' AND att.attname = pk_columns.column_name'
            ' ORDER BY seq_cls.relname LIMIT 1),'
            ' CASE WHEN EXISTS ('
            'SELECT 1 FROM pg_catalog.pg_attribute att'
            ' WHERE att.attrelid = pg_catalog.to_regclass(pk_columns.table_name) AND att.attname = pk_columns.column_name'
            ' AND NOT att.attisdropped)'
            ' THEN pg_get_serial_sequence(pk_columns.table_name, pk_columns.column_name)::regclass END)::oid'
            ' FROM unnest(%s::text[], %s::text[]) WITH ORDINALITY AS pk_columns(table_name, column_name, position)'
            ' ORDER BY pk_columns.position',
            [[qn(table_name) for table_name, _ in auto_columns], [column for _, column in auto_columns]],
        )
        sequence_oids = [row[0] for row in cursor.fetchall()]
        columns_without_sequence = [
            '{}.{}'.format(table_name, column)
            for (table_name, column), sequence_oid in zip(auto_columns, sequence_oids)
            if sequence_oid is None
        ]
        if columns_without_sequence:
            raise ValueError('The column(s) {} have no sequence.'.format(', '.join(columns_without_sequence)))

        # Move each sequence to at least the max pk value, or 1 if there are no records. A sequence that is already
        # past that value keeps its own. Set the `is_called` property (the third argument to `setval`) to true when the
        # value is in use, otherwise set it to false.
        statement_template = (
            'SELECT setval({s}, GREATEST(coalesce(max({f}), 1), coalesce(pg_sequence_last_value({s}), 1)),'
            ' max({f}) IS NOT null OR pg_sequence_last_value({s}) IS NOT null) FROM {qnm}'
        )
        statements = [
            statement_template.format(s='{:d}::regclass'.format(sequence_oid), f=qn(column), qnm=qn(table_name))  # nosec
            for (table_name, column), sequence_oid in zip(auto_columns, sequence_oids)
        ]
        cursor.execute(';\n'.join(statements))

    def read_sequence_positions(self, _cursor=None):
        """
        Return the position of every sequence in the current schema, as (sequence name, owning table, owning column,
        last value, is_called) tuples. The owning table and column are those of the serial or identity column that owns
        the sequence, or None for a sequence that no column owns.
        """
        cursor = _cursor or self.cursor()
        cursor.execute(
            'SELECT sequence_name, table_name, column_name FROM ({}) sequence ORDER BY sequence_name'.format(
                SEQUENCES_WITH_OWNING_COLUMN_QUERY
            )
        )
        sequences = cursor.fetchall()
        if not sequences:
            return []

        # Read every position in one statement. Only the sequence's own relation has its position whether or not
        # nextval() was ever called on it.
        cursor.execute(
            ' UNION ALL '.join(
                'SELECT {:d}, last_value, is_called FROM {}'.format(index, self.ops.quote_name(sequence_name))  # nosec
                for index, (sequence_name, _, _) in enumerate(sequences)
            )
        )
        positions_by_index = {index: (last_value, is_called) for index, last_value, is_called in cursor.fetchall()}
        return [
            (sequence_name, table_name, column_name, *positions_by_index[index])
            for index, (sequence_name, table_name, column_name) in enumerate(sequences)
        ]

    def move_sequences_to_positions(self, positions, _cursor=None):
        """
        Move each sequence in the current schema forward to the position that read_sequence_positions returned for the
        matching sequence. The matching sequence is the one owned by the same table and column. If there is none, it is
        the sequence with the same name that no column owns. For the position of a sequence that no column owns, it can
        also be the sequence with the same name that a serial column owns: the name is the only link between a sequence
        owned by a serial column and one that no column owns. A sequence that is already at or past the position, in
        the direction it counts, keeps its own position. A position without a matching sequence is skipped.
        """
        if not positions:
            return

        cursor = _cursor or self.cursor()
        sequence_names, table_names, column_names, _, _ = zip(*positions)
        cursor.execute(
            """
            SELECT DISTINCT ON (position.index) position.index::int, sequence.sequence_oid, sequence.sequence_name,
                seq.seqincrement
              FROM unnest(%s::text[], %s::text[], %s::text[])
                WITH ORDINALITY AS position(sequence_name, table_name, column_name, index)
              JOIN ({}) sequence
                ON sequence.table_name = position.table_name AND sequence.column_name = position.column_name
                OR sequence.sequence_name = position.sequence_name AND (
                  sequence.table_name IS NULL OR position.table_name IS NULL AND NOT sequence.owned_by_identity
                )
              JOIN pg_catalog.pg_sequence seq ON seq.seqrelid = sequence.sequence_oid
              ORDER BY position.index,
                coalesce(sequence.table_name = position.table_name AND sequence.column_name = position.column_name,
                  false) DESC,
                sequence.sequence_name
            """.format(SEQUENCES_WITH_OWNING_COLUMN_QUERY),
            [list(sequence_names), list(table_names), list(column_names)],
        )
        matching_sequences = cursor.fetchall()
        if not matching_sequences:
            return

        # The position's next value is computed with the matching sequence's increment, since the sequence counts with
        # that increment once it is at the position.
        statement_template = (
            'SELECT setval({sequence_oid:d}::regclass, {last_value:d}, {is_called}) FROM {qn} WHERE '
            + sequence_position_ahead_condition(
                sequence_next_value_expression('{last_value:d}', '{is_called}', '{increment:d}'),
                sequence_next_value_expression('last_value', 'is_called', '{increment:d}'),
                '{increment:d}',
            )
        )
        statements = []
        for index, sequence_oid, sequence_name, increment in matching_sequences:
            _, _, _, last_value, is_called = positions[index - 1]
            statements.append(
                statement_template.format(  # nosec
                    sequence_oid=sequence_oid,
                    qn=self.ops.quote_name(sequence_name),
                    last_value=last_value,
                    is_called='true' if is_called else 'false',
                    increment=increment,
                )
            )
        cursor.execute(';\n'.join(statements))

    def make_debug_cursor(self, cursor, skip_lock=False):
        """
        Creates a cursor that logs all queries in self.queries_log, and that can set advisory locks as well.
        """
        return CursorDebugWrapper(cursor, self, lock=getattr(self, 'lock_on_execute', False) and not skip_lock)

    def make_cursor(self, cursor, skip_lock=False):
        """
        Creates a cursor without debug logging, and that can set advisory locks as well.
        """
        return CursorWrapper(cursor, self, lock=getattr(self, 'lock_on_execute', False) and not skip_lock)

    def acquire_advisory_lock(self, key, shared=True, xact=False, _cursor=None):
        """
        Set a shared or exclusive advisory lock on a given key, session-scoped or transaction-scoped.

        Without ``_cursor``, this method uses a cursor that does not set the search_path, because the lock functions do
        not depend on the search_path. Entering and leaving a shard without running a query in the shard then does not
        change the search_path of the node.
        """
        cursor = _cursor or self._get_lock_cursor()
        cursor.acquire_advisory_lock(key, shared=shared, xact=xact)

        if not shared:
            self.forget_the_checks_of_the_shards([key])

    def release_advisory_lock(self, key, shared=True, _cursor=None):
        """
        Release a shared or exclusive advisory lock on a given key. Like acquire_advisory_lock, this method uses a
        cursor that does not set the search_path, unless ``_cursor`` is passed.
        """
        cursor = _cursor or self._get_lock_cursor()
        cursor.release_advisory_lock(key, shared=shared)

    def acquire_advisory_lock_for_each_key(self, keys, shared=True, xact=False):
        """
        Sets a shared or exclusive advisory lock on each of ``keys`` in one statement, session-scoped or
        transaction-scoped, in the order of ``keys``. Like acquire_advisory_lock, this method uses a cursor that does
        not set the search_path.
        """
        self._get_lock_cursor().acquire_advisory_lock_for_each_key(keys, shared=shared, xact=xact)

        if not shared:
            self.forget_the_checks_of_the_shards(keys)

    def release_advisory_lock_for_each_key(self, keys, shared=True):
        """
        Releases a shared or exclusive advisory lock on each of ``keys`` in one statement, in the order of ``keys``.
        Like acquire_advisory_lock, this method uses a cursor that does not set the search_path.
        """
        self._get_lock_cursor().release_advisory_lock_for_each_key(keys, shared=shared)

    def try_to_acquire_shared_advisory_lock(self, key, xact=False):
        """
        Sets a shared advisory lock on ``key``, session-scoped or transaction-scoped, unless another session holds or
        waits for the exclusive lock of ``key``, and returns whether it set the lock. Like acquire_advisory_lock, this
        method uses a cursor that does not set the search_path.
        """
        return self._get_lock_cursor().try_to_acquire_shared_advisory_lock(key, xact=xact)

    def _get_lock_cursor(self):
        """
        Returns a cursor for the advisory lock statements. Like _cursor(), this method closes the connection when errors
        make it unusable, so that the cursor comes from a new connection. Unlike _cursor(), this method does not set the
        search_path, and so does not check that the schema exists: a use_shard of a shard whose schema does not exist
        takes its locks and is entered, and the first query in the shard raises IntegrityError.
        """
        self._close_if_errors_made_unusable()
        return self._get_cursor(skip_lock=True)

    def cursor(self):
        """
        Note that this is backported from Django 1.11 to have the same behaviour between Django 1.8 to Django 1.11.
        """
        return self._cursor()

    def _cursor(self, name=None):
        """
        Returns a cursor for the schema of this connection. When the session has another search_path, this method sets
        the search_path to the schema, followed by the public schema when ``include_public_schema`` is True, and raises
        IntegrityError when the schema does not exist. Before that, a connection that is unusable after errors is
        closed, so that the cursor comes from a new connection.
        """
        self._close_if_errors_made_unusable()

        cursor = self._get_cursor(name=name)

        if self.include_public_schema and self.schema_name != PUBLIC_SCHEMA_NAME:
            search_paths = [self.schema_name, PUBLIC_SCHEMA_NAME]
        else:
            search_paths = [self.schema_name]

        # No search_path is set for a connection without a database, or when current_search_paths has these schemas
        # already.
        if self.alias == NO_DB_ALIAS or self.current_search_paths == search_paths:
            return cursor

        # The schema operations use unnamed cursors, because a named cursor only runs SELECT statements and cannot run
        # SET search_path.
        with self._get_cursor(name=None, skip_lock=True) as cursor_for_get_ps_schema:
            if self.schema_name != PUBLIC_SCHEMA_NAME and not self.get_ps_schema(
                self.schema_name, cursor_for_get_ps_schema
            ):
                raise IntegrityError("Schema '{}' does not exist.".format(self.schema_name))

        with self._get_cursor(name=None, skip_lock=True) as cursor_for_search_path:
            # When an earlier error in this transaction makes the transaction roll back, setting the search_path fails
            # too. That failure is logged and ignored, and current_search_paths is not updated: the next statement that
            # is not a rollback fails on the transaction anyway.
            try:
                # The statement is a plain string, because Django documents the sql argument of an execute wrapper as a
                # string, and the wrapper that pghistory.context() registers fails on a psycopg Composed object. A
                # schema that is created outside DjanQuiltDB can have any name, so each name is quoted here, with every
                # double quote in it doubled, as Postgres escapes an identifier. quote_name() does not do that.
                identifiers = ', '.join('"{}"'.format(schema.replace('"', '""')) for schema in search_paths)
                sql_ = 'SET search_path = {}'.format(identifiers)
                cursor_for_search_path.execute(sql_)
                logger.debug(sql_)
            except (DatabaseError, InternalError):
                logger.warning('Something went wrong with setting the search path.', exc_info=True)
            else:
                self.current_search_paths = search_paths

        return cursor

    def _close_if_errors_made_unusable(self):
        """
        Outside a transaction, closes the connection when the errors_occurred flag is set and the connection is not
        usable, so that the next cursor comes from a new connection, and clears the flag when the connection is usable.

        Inside a transaction, this method does nothing. A failed statement aborts the transaction, so is_usable() fails
        on a connection that still works, and the rollback of the transaction or of its savepoint recovers from the
        error.
        """
        if self.connection is None or not self.errors_occurred or not self.autocommit:
            return

        if self.is_usable():
            self.errors_occurred = False
        else:
            logger.warning('Database connection is unusable. Reconnecting and continuing.')
            self.close()

    def _get_cursor(self, name=None, skip_lock=False):
        """
        Copied from Django 1.11's _cursor() method with the addition of `skip_lock`. Note that this is different from
        the _cursor() method from previous versions. For this library to work easily with multiple Django versions, we
        backported this from Django 1.11.
        """
        self.ensure_connection()
        with self.wrap_database_errors:
            cursor = self.create_cursor(name)
            return self._prepare_cursor(cursor, skip_lock=skip_lock)

    def _prepare_cursor(self, cursor, skip_lock=False):
        """
        Validate the connection is usable and perform database cursor wrapping. Copied from Django 1.11, but with an
        addition of `skip_lock`, which will return a cursor that doesn't do locking if `skip_lock` is True.
        """
        self.validate_thread_sharing()
        if self.queries_logged:
            wrapped_cursor = self.make_debug_cursor(cursor, skip_lock=skip_lock)
        else:
            wrapped_cursor = self.make_cursor(cursor, skip_lock=skip_lock)
        return wrapped_cursor


class MainConnectionField:
    """
    A field of ShardDatabaseWrapper that reads and sets the field of the same name on the main connection. While the
    shard connection is initialized, setting the field stores the value on the shard connection itself, so that
    DatabaseWrapper.__init__() does not reset the state of the main connection.
    """

    def __init__(self, name):
        self.name = name

    def __get__(self, instance, owner=None):
        if instance is None:
            return self

        return getattr(instance._main_connection, self.name)

    def __set__(self, instance, value):
        if instance._initialized:
            setattr(instance._main_connection, self.name, value)
        else:
            instance.__dict__[self.name] = value


def add_main_connection_fields(cls):
    """
    Class decorator that adds a MainConnectionField to the class for each name in its _PROXY_FIELDS.
    """
    for name in cls._PROXY_FIELDS:
        setattr(cls, name, MainConnectionField(name))

    return cls


@add_main_connection_fields
class ShardDatabaseWrapper(DatabaseWrapper):
    """
    Wrapper around DatabaseWrapper that handles shard routing. This class shares the connection of the database wrapper
    it wraps (from now on called the main connection), so that switching to another schema does not make a new
    connection to the database. Each field in _PROXY_FIELDS is a MainConnectionField, which reads and sets the field on
    the main connection. These are the fields that the constructor of Django's BaseDatabaseWrapper sets, except for
    `alias`, plus `current_search_paths`, the lock counts and records of the entered use_shard contexts, and
    `open_savepoint_ids`.

    Note that this class should not be used for connections to the public schema. You can use the main connection for
    that one.
    """

    _PROXY_FIELDS = (
        'connection',
        'settings_dict',
        'queries_log',
        'force_debug_cursor',
        'autocommit',
        'in_atomic_block',
        'atomic_blocks',
        'savepoint_state',
        'savepoint_ids',
        'commit_on_exit',
        'needs_rollback',
        'close_at',
        'closed_in_transaction',
        'errors_occurred',
        '_thread_ident',
        'current_search_paths',
        'session_locks_of_entered_use_shards',
        'session_locks_of_entered_use_shards_that_checked_the_state',
        'session_lock_keys_whose_check_is_stale',
        'transaction_locks_of_entered_use_shards',
        'transaction_locks_of_entered_use_shards_that_checked_the_state',
        'open_savepoint_ids',
        'run_on_commit',
        'run_commit_hooks_on_set_autocommit_on',
        'rollback_exc',
        'health_check_enabled',
        'health_check_done',
        'execute_wrappers',
    )

    _present_shard_options_as_alias = False

    def __init__(self, main_connection, options):
        self._main_connection = main_connection
        self.shard_options = options

        # super().__init__() sets every field in _PROXY_FIELDS. While _initialized is False, those values are stored on
        # this connection, so that they do not reset the fields of the main connection.
        self._initialized = False
        super().__init__(
            settings_dict=main_connection.settings_dict,
            alias=main_connection.alias,
        )
        self._initialized = True

        if self.shard_options.schema_name == PUBLIC_SCHEMA_NAME:
            raise ValueError('Connection to the public schema should be handled by the default DatabaseWrapper.')

        self.schema_name = options.schema_name
        self.include_public_schema = options.kwargs.get('include_public', True)

        # Determine whether we need to set an advisory lock or not. If use_shard on the options is True, this means that
        # we activated this connection in a context manager, meaning that we already activated the lock and we don't
        # have to do that in the cursor's execute method.
        self.lock_on_execute = bool(options.lock and not options.use_shard and options.lock_keys)

    @property
    def alias(self):
        # See postgresql_backend.operations.patch_in_lookup() for information on this switch
        if self._present_shard_options_as_alias:
            return self.shard_options

        return '{}|{}'.format(self._main_connection.alias, self.schema_name)

    @alias.setter
    def alias(self, value):
        if value != self._main_connection.alias:
            raise ValueError('The alias is managed by the main connection and cannot be changed.')
