=============================
Management command overrides
=============================

DjanQuiltDB replaces some of Django's management commands under their own names, so that they run on every node and in
every schema of the project instead of on one connection, or, for ``shell``, in the shard that you name. This page lists
them. The commands that DjanQuiltDB adds for shard operations have pages of their own:
:doc:`/operations/align_shards_with_template`, :doc:`/operations/move_data_to_shard`,
:doc:`/operations/move_shard_to_node`, :doc:`/operations/purge_shard_data` and :doc:`/operations/shard_maintenance`.


createsuperuser
---------------

The contrib app ``djanquiltdb.contrib.quilt_auth`` replaces ``createsuperuser`` with a command that creates the
superuser in a shard that you name when your user model is sharded, and on every node when it is mirrored. See
:doc:`/contrib/authentication`.


dumpdata
--------

``dumpdata`` writes fixtures in which each entry has a ``_schema`` property that names the schema of the entry, so that
``loaddata`` loads the entry back into that schema. :doc:`/guides/fixtures` describes the property, the special schema
names and the ``--database`` option.


flush
-----

``flush`` empties the tables of every schema of every node, as Django's ``flush`` empties the tables of one database.
On each node, it flushes the template schema first, then every shard that the shard registry has on the node, and the
public schema last, because rows of a shard can point at public rows. It asks for a confirmation once, for the whole
run::

    python manage.py flush

``--database`` names one node to flush. Without it, every node is flushed. ``--schema-name`` names one schema to flush
on the node, or on every node without ``--database``::

    python manage.py flush --database default --schema-name acme

A shard in maintenance is not flushed. Pass ``--ignore-maintenance`` to flush such a shard too::

    python manage.py flush --ignore-maintenance

.. warning::

    ``flush --ignore-maintenance`` destroys data that a running move may be copying. Wait for the move to finish first
    (see :ref:`ignore_maintenance_option`).

A shard that cannot be flushed does not stop the other schemas. ``flush`` goes on with the next shard, the public schema
of the node and the other nodes, and then exits with an error that names each shard that it could not flush and why. A
shard in maintenance is named in that error too, when ``--ignore-maintenance`` is not passed.


loaddata
--------

``loaddata`` loads each entry of a fixture into the schema that the ``_schema`` property of the entry names.
:doc:`/guides/fixtures` describes the property, the special schema names and the ``--database`` option.


migrate
-------

``migrate`` applies each migration to the public schema, the template schema and every shard of every node, one
migration at a time, and it is the only migration command of a sharded project. :doc:`/guides/migrations` describes how
it plans and applies the migrations, what it does when a migration fails on a schema, and its ``--database`` and
``--schema-name`` options.


shell
-----

``shell`` is Django's ``shell``, run in a shard. Name the shard by its alias, by a mapping value, or by a lookup value,
such as the slug of a tenant (see :ref:`lookup_field`)::

    python manage.py shell -s north
    python manage.py shell -m 17
    python manage.py shell -l acme

With the lookup field ``('tenant_slug', 'is_test_tenant')`` and the default ``False`` for ``is_test_tenant``, ``-l``
takes the values separated by commas (see :ref:`lookup_values_on_the_command_line`)::

    python manage.py shell -l acme  # The production tenant acme
    python manage.py shell -l acme,True  # The test tenant acme
    python manage.py shell -l acme,is_test_tenant=1  # The test tenant acme

Without ``-s``, ``-m`` or ``-l``, the shell is in no shard, as Django's ``shell`` is. ``-c`` runs a command in the
shard instead of an interactive shell, as it does for Django's ``shell``::

    python manage.py shell -l acme -c "print(User.objects.count())"

The shell imports ``switch_shard()`` automatically, next to the models, to move the shell to another shard::

    >>> switch_shard('acme')  # The shard of the lookup value acme
    >>> switch_shard(('acme', True))  # The shard of the test tenant acme, with the lookup field above
    >>> switch_shard(shard='north')  # The shard whose alias is north
    >>> switch_shard(mapping=17)  # The shard of the mapping value 17
    >>> switch_shard()  # The public schema

The shell is in one shard at a time: ``switch_shard()`` leaves the shard that the shell is in before it enters the next
one. A value that matches nothing raises the ``DoesNotExist`` of its model, and a shard or mapping object in
maintenance raises ``StateException``. The shell then stays where it is. While a ``use_shard()`` or ``use_shard_for()``
of your own is entered, ``switch_shard()`` raises ``RuntimeError``, and the shell stays where it is too: leave that
context first.

.. warning::

    A move command or ``shard_maintenance on`` can take the lock of the shard after ``switch_shard()`` reads that the
    shard is active, and before the shell enters it. ``switch_shard()`` then raises ``StateException`` after the shell
    has left the shard that it was in, so the shell is in no shard and its queries run on the public schema. The shell
    prints a warning that says so. Call ``switch_shard()`` again to enter a shard.

While the shell is in a shard, it holds the shared locks of the shard, as ``use_shard()`` and ``use_shard_for()`` do
(see :ref:`mapping_model_locks`). ``shard_maintenance on`` and the move commands wait for them, so they wait until the
shell leaves the shard or ends. ``shard_maintenance`` writes which lock it waits for.

The shell does not enter a shard that is in maintenance, or whose mapping object is in maintenance.
``--ignore-maintenance``, and ``switch_shard(..., ignore_maintenance=True)``, enter such a shard too, after a warning
that you acknowledge by typing ``YES``. No option skips that question.

.. warning::

    With ``--ignore-maintenance`` or ``ignore_maintenance=True``, the shell can change data that a running move may be
    copying. Wait for the move to finish first (see :ref:`ignore_maintenance_option`).


sqlflush
--------

``sqlflush`` prints the SQL that ``flush`` would run, for each schema in the same order. It takes the same
``--database``, ``--schema-name`` and ``--ignore-maintenance`` options as ``flush``. Like ``flush``, it skips a shard in
maintenance, prints the SQL of the other schemas, and then exits with an error that names the shards that it skipped.
``--ignore-maintenance`` prints the SQL of such a shard too (see :ref:`ignore_maintenance_option`).
