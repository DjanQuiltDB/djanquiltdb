=================
Shard Maintenance
=================

Introduction
============

A shard or a tenant is in maintenance while work is done on it. A new shard starts in maintenance until you activate it
(see :doc:`/guides/shard_model`), and ``move_shard_to_node`` and ``move_data_to_shard`` put the shards and tenants that
they move in maintenance until the move ends. Entering a shard or a tenant in maintenance raises ``StateException``:
its requests get a 503 response, or the response of the view that ``STATE_EXCEPTION_VIEW`` names (see
:ref:`exception_middleware`), the tasks of the celery plugin are retried, and commands such as ``flush`` skip it.

The move commands also hold exclusive locks of what they move until the move ends. Most requests and tasks of a shard
or a tenant that is moved wait for these locks, and enter the shard once the move is done. Some get the response of a
shard in maintenance instead, such as a request that comes in while the command waits for the lock of the shard (see
:ref:`mapping_model_locks`, :doc:`move_shard_to_node` and :doc:`move_data_to_shard`).

``shard_maintenance`` gives you the same for a maintenance window of your own, such as an upgrade whose migration
rewrites the data in the shards (for example, the migration in :ref:`giving_a_mode_to_a_model_that_had_none`), work on
a node, or any other change during which the tenants have to stay out. It puts shards and tenants into maintenance
under the same exclusive advisory locks that the move commands take, so that the requests and tasks that are inside a
shard finish before the window starts. Unlike the move commands, it releases the locks once the window has started, so
every request gets the response of a shard in maintenance until ``shard_maintenance off``. Setting ``state`` by hand
skips those locks: a request or task that entered a shard before keeps writing after the window has started.

``shard_maintenance on`` writes what it changed to a record file, and ``shard_maintenance off`` ends the window for
exactly what the record lists. A shard that was in maintenance before ``on``, such as a new shard that is not activated
yet, is not recorded, so ``off`` leaves it in maintenance.

Command usage
=============

.. code-block:: console

  manage.py shard_maintenance on --all --record /var/tmp/maintenance.json
  manage.py shard_maintenance off --record /var/tmp/maintenance.json

To put one tenant into maintenance with its shard, name it by its lookup value, such as its slug (see
:ref:`lookup_field`), and add ``--whole-shard``:

.. code-block:: console

  manage.py shard_maintenance on -l acme -w --record /var/tmp/acme.json
  manage.py shard_maintenance off --record /var/tmp/acme.json

``maintenance`` is a deprecated name of ``shard_maintenance``, and will be removed in DjanQuiltDB 5.0. It writes a
deprecation warning to stderr, and then does what ``shard_maintenance`` does. Its record files are the same, so
``shard_maintenance off`` ends a window that ``maintenance on`` started.

Steps
-----
1. ``on`` refuses a record file that exists, and an alias, mapping value or lookup value that no shard or mapping
   object has, before it changes anything. With ``--mapping`` or ``--lookup``, it then decides whether to include the
   whole shard of each mapping object, as ``--whole-shard`` describes. It then creates the record file.

2. For each shard, it takes the exclusive advisory lock of the shard on the node of the shard, switches the shard as
   step 3 describes, and releases the lock. Then, for each mapping object on the shard, it takes the exclusive advisory
   lock of its mapping value on every node, switches the mapping object, and releases that lock. An exclusive lock
   waits until every ``use_shard()`` and ``use_shard_for()`` that holds the shared lock of the same key has left, and
   makes each one that enters later wait until the command releases it. The command holds one lock at a time, so a
   shard with many mapping objects does not fill the lock table of Postgres. When ``move_shard_to_node`` moves the shard
   to another node while the command waits for the lock of the shard, the command takes that lock again on the new
   node. Before it takes a lock, the command writes which shard or mapping value it locks, so while it waits, its last
   line names the work that holds it up.

3. Holding the lock of a row, it reads the state of the row again. When the row is active, it adds the id of the row to
   the record, rewrites the record file, and then puts the row into maintenance, so that at any moment the record lists
   every row that the command has put into maintenance. The state stays after the lock is released: every
   ``use_shard()`` and ``use_shard_for()`` that enters later raises ``StateException``.

4. ``off`` takes the same locks, one at a time, for the rows that the record lists, puts each row that is still in
   maintenance back to active, and removes it from the record. A row that the record lists but that is no longer in
   maintenance is left alone, reported, and removed from the record as well. Once the record is empty, ``off`` deletes
   it.

The record
----------
The record is a JSON file with the primary keys of the shards and of the mapping objects that ``on`` put into
maintenance::

    {"shards": [3, 7], "mappings": [12, 13, 31]}

``on`` creates it, and refuses to run when it exists, so that two runs cannot write the same record. Use another record
file for each maintenance window that ends on its own. Another tool can write a record in this format too, such as a
script that creates shards, which start in maintenance, so that ``off`` activates them when the window ends. ``off``
reads each id as the primary key field of its model reads it, so ``"3"`` and ``3`` are the same id, and an id that the
record lists twice counts once.

Options
-------

``on`` and ``off``
~~~~~~~~~~~~~~~~~~
Whether to put the selection into maintenance, or to restore what the record lists.

``--record``
~~~~~~~~~~~~
The record file. Required for both.

``-s``, ``--shard``
~~~~~~~~~~~~~~~~~~~
One or more shard aliases. With ``on``, each shard and every mapping object on it go into maintenance. With ``off``,
only these shards and their mapping objects that the record lists are restored.

``-m``, ``--mapping``
~~~~~~~~~~~~~~~~~~~~~
One or more mapping values. With ``on``, the mapping objects of these values go into maintenance, and their shards do
not, unless the whole shard is included (see ``--whole-shard``). With ``off``, only these mapping objects are restored,
if the record lists them. Needs a mapping model.

``-l``, ``--lookup``
~~~~~~~~~~~~~~~~~~~~
One or more values of the lookup field of the mapping model, such as slugs (see :ref:`lookup_field`). Otherwise the
same as ``--mapping``. Without a lookup field, the lookup field is the mapping field, and ``--lookup`` is the same as
``--mapping``. When the lookup field has several fields, each value has a part for each field, separated by commas,
such as ``acme,True`` or ``acme,is_test_tenant=1``, in the order of the fields in the ``lookup_field`` of
``@shard_mapping_model()`` (see :ref:`lookup_values_on_the_command_line`).

``-w``, ``--whole-shard``
~~~~~~~~~~~~~~~~~~~~~~~~~
With ``--mapping`` or ``--lookup``, include the whole shard of each mapping object, as ``--shard`` does for that shard.
With ``on``, the shard of each mapping object goes into maintenance with every mapping object on it, also the ones that
you did not name. The confirmation lists those by shard. With ``off``, the shard of each mapping object is restored
with every mapping object on it that the record lists.

Without ``--whole-shard``, the command asks whether to include the whole shard. With ``--no-input``, it does not ask,
and includes only the mapping objects.

``--all``
~~~~~~~~~
Every shard of the shard registry, each with every mapping object on it. Only for ``on``: ``off`` restores what the
record lists.

``--quiet``
~~~~~~~~~~~
Silence the output.

``--no-input``
~~~~~~~~~~~~~~
Skip the confirmation prompt, and the question whether to include the whole shard.

Output
------
The output names a shard by its alias, and a mapping object by its lookup value, followed by its mapping value in
parentheses when the lookup field is another field than the mapping field, as in
``Mapping object of 'acme' (17) is in maintenance.`` When the lookup field has several fields, the lookup value has
their values separated by commas, without the last ones that have their default, as in ``'acme,True' (18)`` for a
test tenant and ``'acme' (17)`` for a production one. You can pass it to ``--lookup`` as it is. The line about the
lock of a mapping object names the mapping value, because the lock is named after the mapping value.

Operational notes
-----------------
A mapping object in maintenance stops ``use_shard_for()`` only. ``use_shard()`` with the shard, ``UseShardMiddleware``,
and a task that is sent with the shard rather than with a mapping value still enter the shard. Put the shard into
maintenance, with ``--shard``, ``--all`` or ``--whole-shard``, when nothing may write to it.

The command saves each state on the primary node, because the shard registry and the mapping table are mirrored. With
replication lag, a process on another node can read the row as active for a moment after the command saved it, as
:doc:`move_shard_to_node` describes for a move.

A task of the celery plugin that meets a shard in maintenance raises ``StateException``, retries it
``QUILT_CELERY['MAX_RETRIES']`` times with a backoff, and then fails. With the default settings, it has given up after
about two minutes. Stop the workers for a maintenance window that lasts longer, or the tasks of that window are lost.

The state outlives the command. When the process dies while it runs ``on``, the record file still lists every row that
it put into maintenance, and ``off`` restores them. The record can also list the row that the command was about to put
into maintenance, which is still active: ``off`` reports it and removes it from the record. A lock that the command
held is released when its connection closes.
