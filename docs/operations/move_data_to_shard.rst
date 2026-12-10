==================
Move Data To Shard
==================

Introduction
============

Ideally you take sharding in consideration at the moment you first conceptualize the project. And you might start to use
this library from day one. In that case, your data will always be created on the shards you want them to, and add shards
as you go.

If you have not, and discover after years your project needs sharding: you are faced with some problems. One of which
is, all the data is in a single place: the default database on the public schema. The ``move_sharded_models`` command
looks after that, and will relocate all sharded tables from the public schema to a single sharded schema. Next is to
move data away from that 'main' schema, and into their own schemas. After all, you won't see any benefit from sharding
if you use only a single shard. This can be done with the ``move_data_to_shard`` command.


Command usage
=============

Root-object
-----------
With a 'root-object' we mean the top-level object of a data structure. This can be a User, a Tenant, a Server,
whatever tops your data structure. You often want to move this root object and all data that hangs beneath this over to
another shard. That is exactly what this command does.

Steps
-----
The command will do its thing in several steps:

1. Create a data set based on the root-object given.

2. Puts the source shard, or relevant mapping object (if any) into MAINTENANCE mode.

3. Copy the data from the source shard to the target shard.

4. Check if the data is copied completely and it is the same as one on the source shard.

5. Delete the data from the source shard.

6. Refresh the materialized views of both shards, so neither is left describing the state before the move.

7. Return both shards back to their original state (probably ACTIVE).


Locking and concurrency
-----------------------
Be precise about what the command protects. With a mapping model configured, only the mapping objects being moved are
locked (exclusively, on every node) and put into MAINTENANCE - the source and target shards themselves stay ACTIVE, and
other tenants on either shard keep working throughout. A request takes the shared lock of its mapping value on the node
where the mapping table is read (the primary node unless :ref:`route_to_primary_db <route_to_primary_db>` is set to
False), so every node has to be reachable while the command runs. Without a mapping model, the source shard is locked
and put into maintenance; the target shard never is. Requests holding a shard's shared advisory lock inside a
transaction finish before the exclusive lock is granted.

Because the target shard stays live, its sequences may advance while the move runs; the sequence reset at the end
only ever moves a sequence forward, never back, so a concurrent writer's ids are not reissued. Id *collisions* with
pre-existing target data remain the operator's responsibility, as described under ``get_target_shard`` below. The reset
looks up each model's sequence through its auto-incrementing primary key column, so it also works for a table that was
renamed after it was created. If a model's auto-incrementing column has no sequence, or the shard has no such table or
column, the command stops with an error that names the column. It stops before any sequence is reset.


Replication lag
---------------
The command saves the mapping objects, or the source shard without a mapping model, as in maintenance when it starts,
and with the target shard and their previous state when it ends. The mapping model and the Shard model are mirrored, so
these saves go to the primary node, and the replication of the project copies them to the other nodes later.

``use_shard_for()`` reads the mapping table on the primary node, unless the mapping model sets ``route_to_primary_db``
to ``False``, so it sees the target shard as soon as the command ends. A process on another node that reads the copy
of that node instead:

* raises ``StateException`` while that copy has the mapping object or the shard in maintenance, and a task of the
  celery plugin tries again later;
* enters the source shard while that copy is behind by longer than the whole move, and what it writes there is not in
  the target shard.

Keep the lag of the replication well below the time that a move takes.


Operational notes
-----------------
The rows deleted from the source in step 5 are the rows just copied to the target, so the
``pre_delete``/``post_delete`` signals are disconnected during that deletion - a handler cleaning up external
resources keyed by those rows would destroy things the moved copy still references. The copy buffers each table's
export in memory, so peak memory use is proportional to the largest table being moved.

The rows went through the triggers of the source shard when they were written, so the copy and the delete run inside
``pgtrigger.ignore()``, and no trigger that django-pgtrigger installs fires for them. A trigger that records history,
for example, would otherwise record every moved row a second time, and the check in step 4 would find a row that a
trigger changed during the copy. The triggers are ignored for the statements of the move only, so the other tenants of
both shards keep their triggers. A trigger that was created in another way, for example with ``RunSQL``, still fires.
The target shard stays in use during the move, so the command does not disable the triggers of its tables, as
``move_shard_to_node`` does for its new schema.

Because no django-pgtrigger trigger fires for the moved rows, a trigger that keeps another row up to date, such as a
counter, does not count them in the target shard, and still counts them in the source shard. Check what the triggers of
the project do before you move data.

Plugins can hook into the move. ``move_data_to_shard.post_collect`` runs once the rows are collected, and can leave
rows out of the move. Inside the transaction, ``move_context`` wraps the copy and the delete, ``pre_copy`` and
``post_copy`` run around the copy, and ``pre_delete`` and ``post_delete`` around the delete from the source shard.
``post_delete`` is where a plugin deletes moved rows that Django's collector does not find. The delete only removes
rows that were copied. See :ref:`command_hooks`.

The command's ``delete_data(collector, pk_set)`` runs the ``pre_delete`` and ``post_delete`` hooks, and deletes only the
rows in ``pk_set``. If you override it in a subclass of the command, call ``super().delete_data(collector, pk_set)``
from your override, or the hooks of the plugins do not run, and rows that were not copied are deleted too. Without
``pk_set``, it deletes the rows that the command copied.


``get_target_shard``
--------------------

By default, the command assumes the target shard exists and won't suffer from receiving the data. Since it just copies
the data over, no modification is done on the ids found within that data. So if there already exists data on the target
shard that shares ids, you will get in trouble.

We advise you to move data over to a new, empty shard. Or know for sure that there won't be id collisions. If you want
the command to create the target shard for you, you will discover it cannot do that out of the box. The library does not
know what naming scheme you use, and what fields your Shard model might have in addition to the base. And if you use
mapping models, there are even more considerations.

To solve this, you can easily extend the command and override the function it calls to retrieve its target:


.. code-block:: python

    from example.models import Shard
    from djanquiltdb.management.commands.move_data_to_shard import Command as BaseCommand
    from djanquiltdb.utils import get_new_shard_node


    class Command(BaseCommand):
        def get_target_shard(self, root_object, options):
            """
            Create a new shard to receive the data.
            """
            return Shard.objects.create(alias='new Shard', node_name=get_new_shard_node(), tenant=root_object)


Options
-------
Most options the command recognizes are mandatory. For example:

.. code-block:: console

    manage.py move_data_to_shard --source-shard-alias earth --target-shard-alias mars \
        --model-name example.tenant --root-object-id 1

``--source-shard-alias``
~~~~~~~~~~~~~~~~~~~~~~~~
The ``--source-shard-alias`` argument must be the name of the shard the data is currently located.

``--target-shard-alias``
~~~~~~~~~~~~~~~~~~~~~~~~
The ``--target-shard-alias`` argument must be the name of the shard that will receive the data.

``--model-name``
~~~~~~~~~~~~~~~~
The ``--model-name`` argument must contain the app name and the model name of the model the ``root_object`` belongs to,
separated by a dot, e.g. ``--model-name example.Tenant``.

``--root-object-id``
~~~~~~~~~~~~~~~~~~~~
The ``--root-object-id`` argument must be the id of the ``root_object``.

``--reuse-simple-collector-for-delete``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The ``--reuse-simple-collector-for-delete`` argument forces the command to reuse the data gathered for the copy step for
deletion as well. During the data collection for copy step, it uses the ``SimpleCollector`` within this library. This
collector does not follow delete constraints or patterns (such as ``on_delete=CASCADE`` or ``on_delete=PROTECT``) to get
the complete picture. Per default it will run Django's delete collector to collect data to delete from the source shard.
Naturally, this collector does take constraints into account and will not delete data that might be used by objects
outside the collected objects. Passing this option will allow the command to use the same data to delete from the source
shard. Be careful when using this: for it might remove data used by other objects. But not using it leads to duplication
of that data, since it will get copied and not deleted.

``--keep-validation-files``
~~~~~~~~~~~~~~~~~~~~~~~~~~~
Keep the two files that the validation step writes to the temporary directory, with the PostgreSQL dumps of all
collected and written data, instead of deleting them after the move.

``--quiet``
~~~~~~~~~~~
The ``--quiet`` option allows you to silence the output of the command. It will normally notify the user what it is
doing by printing the step it is performing and listing per model that it is copying data.

``--no-input``
~~~~~~~~~~~~~~
The ``--no-input`` argument allows you to suppress the confirmation the command will prompt.

``--no-delete``
~~~~~~~~~~~~~~~
The ``--no-delete`` argument will make sure that the data you copy to the target shard will remain on the source shard.
This allows you to confirm that the data has been copied correctly, before deleting the data from the source shard.
When using a mapping model, reverting back to the old data is as simple as pointing the shard in the mapping table to
the source shard.
