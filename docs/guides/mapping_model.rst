=================
The mapping model
=================

A row of the Shard model describes a schema (see :doc:`/guides/shard_model`). A row of the mapping model describes a
tenant: the mapping model is a table with one row for each tenant, which names the shard that the data of the tenant is
in. They are separate tables because a shard can hold more than one tenant.


Why a mapping model
-------------------

* **Several tenants on one shard.** Small tenants can share a shard, a large tenant can have a shard of its own, and
  tenants that stopped using the project can move to an archive shard together. The Shard model knows which shards
  there are; the mapping model knows which tenant is on which of them.
* **Tenants are found by a value of their own.** Code enters the shard of a tenant with its mapping value, such as the
  slug of the tenant from the URL, a subdomain or the login form: ``use_shard_for('acme')``. It never needs the id of a
  shard, which says where data is stored, not whose data it is. When the mapping value is an internal id instead, a
  second field of the mapping model, such as the slug, can find the tenant: ``use_shard_for(lookup='acme')`` (see
  :ref:`lookup_field`).
* **A tenant can move.** ``move_data_to_shard`` moves the data of one tenant to another shard, and points its row at
  that shard. Code finds the tenant by the same slug before and after the move.
* **Each tenant has a state.** A move puts the row of the tenant in maintenance while it runs, and the other tenants of
  both shards keep working.

The mapping model is optional, but strongly recommended for convenience. A project without one enters shards by the
shard itself or by its id, with ``use_shard()``, which can suit a project with one tenant per shard that names the shard
after the tenant. A mapping model is required when using the session backend ``djanquiltdb.sessions``, because that
finds the shard of a session through it (see :doc:`/guides/sessions`).


Defining the mapping model
--------------------------

The mapping model needs three fields:

* ``shard``: a foreign key to the Shard model.
* ``state``: a ``CharField`` with ``max_length=1`` and ``choices=STATES``, from ``djanquiltdb``.
* The mapping field, whose name ``@shard_mapping_model(mapping_field=...)`` gives. It has the mapping value of the row,
  such as the slug of the tenant, and it must be unique.

Decorate it with ``@shard_mapping_model()`` and with ``@mirrored_model()``, give it ``MappingQuerySet`` as its manager,
and name it in the ``MAPPING_MODEL`` setting (see :doc:`/reference/settings`)::

    from django.db import models

    from djanquiltdb import STATES, State
    from djanquiltdb.decorators import mirrored_model, shard_mapping_model
    from djanquiltdb.models import MappingQuerySet


    @mirrored_model()
    @shard_mapping_model(mapping_field='tenant_slug')
    class TenantShard(models.Model):
        shard = models.ForeignKey('myapp.Shard', on_delete=models.CASCADE)
        tenant_slug = models.SlugField(unique=True)
        state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

        objects = MappingQuerySet.as_manager()

        class Meta:
            app_label = 'myapp'

    # settings.py
    QUILT_DB = {
        'SHARD_CLASS': 'myapp.models.Shard',
        'MAPPING_MODEL': 'myapp.models.TenantShard',
    }

When you put a tenant on a shard, create its row::

    TenantShard.objects.create(shard=shard, tenant_slug='acme')

A project has one mapping model at most: the decorator raises ``ImproperlyConfigured`` on a second one.

The mapping model is mirrored, like the Shard model, so that every node has the mapping table. The system check
``djanquiltdb.E003`` reports a mapping model that is not mirrored (see :doc:`/reference/checks`), and
:ref:`making_an_existing_model_mirrored` describes how a project with more than one node gets there. Like every mirrored
model, it is written on the primary node, and you have to keep the copies on the other nodes the same.

The mapping field
~~~~~~~~~~~~~~~~~

The mapping field is usually a plain value, such as the slug of a tenant. A value that people and URLs use, rather than
a number, is easy to tell apart from the id of a shard. A foreign key from the mapping table to a sharded model is not
possible, because the mapping table is in the public schema and the rows of a sharded model are in
the schemas of the shards. The mapping field can be a foreign key to a public or mirrored model, which every node has.
``use_shard_for()`` and ``get_shard_for()`` then take a model instance as well as the value that the field stores: the
primary key of the instance, or the field that ``to_field`` names on the foreign key.

The mapping field must be unique, because ``use_shard_for()`` and ``get_shard_for()`` read one row for a mapping value.
Declare it with ``unique=True``, make it a ``OneToOneField`` instead of a ``ForeignKey``, or add a ``UniqueConstraint``
without a condition on it or on an expression of it, such as ``Lower('tenant_slug')``. The system check
``djanquiltdb.E011`` reports a mapping field that is not unique, and ``djanquiltdb.E013`` a mapping model without the
``@shard_mapping_model`` decorator (see :doc:`/reference/checks`).

.. _lookup_field:

The lookup field
~~~~~~~~~~~~~~~~

Sometimes the mapping value cannot be the slug. For example, the mapping value ends up in sessions and tokens, where a
tenant must keep the same value when it changes its slug. Then make an internal id the mapping field, and name the slug
as the lookup field of the mapping model::

    @mirrored_model()
    @shard_mapping_model(mapping_field='tenant_id', lookup_field='tenant_slug')
    class TenantShard(models.Model):
        shard = models.ForeignKey('myapp.Shard', on_delete=models.CASCADE)
        tenant_id = models.UUIDField(unique=True)
        tenant_slug = models.SlugField(unique=True)
        state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

        objects = MappingQuerySet.as_manager()

        class Meta:
            app_label = 'myapp'

Code that knows the id keeps using it, and code that only has the slug, such as a login form, passes it as ``lookup``::

    with use_shard_for(lookup=form.cleaned_data['tenant_slug']):
        user = authenticate(request, username=username, password=password)

``get_shard_for(lookup=...)`` and ``TenantShard.objects.for_lookup(...)`` read the lookup field too, and so do the
``-l`` option of ``shell`` and ``shard_maintenance`` and ``switch_shard()`` in the shell (see
:doc:`/reference/commands` and :doc:`/operations/shard_maintenance`). Without ``lookup_field``, the lookup field is the
mapping field, so
``use_shard_for(lookup='acme')`` and ``use_shard_for('acme')`` find the same row.

A lookup field can also be several fields that find a tenant together. For example, a production tenant and a test
tenant may have the same slug, so the slug finds a tenant together with the environment of the tenant. Name the fields
as a tuple, and give the fields that a lookup may leave out a default in ``lookup_defaults``::

    @mirrored_model()
    @shard_mapping_model(
        mapping_field='tenant_id',
        lookup_field=('tenant_slug', 'is_test_tenant'),
        lookup_defaults={'is_test_tenant': False},
    )
    class TenantShard(models.Model):
        shard = models.ForeignKey('myapp.Shard', on_delete=models.CASCADE)
        tenant_id = models.UUIDField(unique=True)
        tenant_slug = models.SlugField()
        is_test_tenant = models.BooleanField(default=False)
        state = models.CharField(choices=STATES, max_length=1, default=State.ACTIVE)

        objects = MappingQuerySet.as_manager()

        class Meta:
            app_label = 'myapp'
            constraints = [
                models.UniqueConstraint(
                    fields=['tenant_slug', 'is_test_tenant'], name='unique_slug_per_environment'
                ),
            ]

A lookup value then works like the arguments of a function whose parameters are the lookup fields. Give the values in
the order of the lookup fields as a tuple, by field name as a dict, or the value of the first field on its own. A field
that a lookup value leaves out takes its default::

    use_shard_for(lookup='acme')  # The production tenant acme
    use_shard_for(lookup=('acme',))  # The production tenant acme
    use_shard_for(lookup=('acme', True))  # The test tenant acme
    use_shard_for(lookup={'tenant_slug': 'acme', 'is_test_tenant': True})  # The test tenant acme

.. attention::

    The order of the fields in ``lookup_field`` matters: a lookup value as a tuple, and the ``-l`` option of certain
    management commands (e.g. ``shard_maintenance`` and ``shell``), give the values of the fields in that order. The
    fields with a default come after the fields without one, like the parameters of a Python function do, so the
    values of a tuple are never ambiguous.

``lookup_defaults`` is separate from the defaults of the model fields: the default of a model field is the value of a
new row, and the default of a lookup field is the tenant that a lookup finds when it leaves the field out.

The lookup fields must be unique together: one of them is unique, or a ``unique_together`` entry or a
``UniqueConstraint`` without a condition covers some of them, or expressions of some of them. The system check
``djanquiltdb.E012`` reports lookup fields that are not unique together (see :doc:`/reference/checks`).

.. _lookup_values_on_the_command_line:

Lookup values on the command line
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The ``-l`` option of certain management commands (e.g. ``shard_maintenance`` and ``shell``) takes a lookup value as
text. When the lookup field has several fields, ``-l`` takes a value for each of them, separated by commas. Give the
values in the order of the lookup fields, or by name after the values by position. A value by name starts with the
name of its field and ``=``. A field with a default in ``lookup_defaults`` may be left out. Each value is converted by
its field, so a boolean is ``True`` or ``False``, or ``1`` or ``0``. With the lookup field
``('tenant_slug', 'is_test_tenant')`` and the default ``False`` for ``is_test_tenant``::

    python manage.py shell -l acme  # The production tenant acme
    python manage.py shell -l acme,True  # The test tenant acme
    python manage.py shell -l acme,is_test_tenant=1  # The test tenant acme
    python manage.py shard_maintenance on -l tenant_slug=acme,is_test_tenant=True --record /var/tmp/acme.json

A value of a lookup field with several fields cannot contain a comma. A single lookup field takes the whole text of
``-l``, commas included.

.. _route_to_primary_db:

``route_to_primary_db``
~~~~~~~~~~~~~~~~~~~~~~~

``@shard_mapping_model()`` reads the mapping table on the primary node by default. The mapping table changes during
``move_data_to_shard``, and the primary node has a change before the other nodes do, so a lookup on the primary node
finds the shard that the command moved the data to as soon as the command is done.

With ``route_to_primary_db=False``, the mapping table is read on the active node, like every other mirrored model.
The copy of the active node can be behind the primary node, as the replication lag section of
:doc:`/operations/move_data_to_shard` describes. The mapping model is mirrored, so it is written on the primary node
either way. ``use_shard_for()`` takes the lock of its mapping value on the node where it reads the mapping table, so
with ``route_to_primary_db=False`` and another node active, it runs statements on the primary node only when the shard
is there.


Finding and entering the shard of a value
-----------------------------------------

``use_shard_for(value)`` enters the shard of a mapping value, as ``use_shard(shard)`` enters a shard::

    from djanquiltdb.utils import use_shard_for

    with use_shard_for('acme'):
        ...  # Queries of sharded models run in the shard of the tenant acme.

``get_shard_for(value)`` returns the shard without entering it. Both raise ``StateException`` when the row or its shard
is in maintenance, unless ``active_only_schemas=False`` (``active_only=False`` for ``get_shard_for()``), and the
``DoesNotExist`` of the mapping model when the table has no row for the value. ``use_shard_for()`` reads the row when it
is entered, so it raises these exceptions when it is entered, not when it is constructed. ``get_shard_for(value,
field=...)`` looks up the row on another unique field of the mapping model than the mapping field. Both take
``lookup=`` instead of a mapping value to look up the row on the lookup field (see :ref:`lookup_field`).

``ShardOptions.from_shard(shard, check_active_mapping_values=True)`` refuses a shard that has a row in maintenance,
also when the shard itself is active.

``UseShardForMiddleware`` enters the shard of the mapping value of each request (see :doc:`/guides/requests`), and the
admin shard switcher lists the mapping values when the project has a mapping model (see
:doc:`/contrib/admin_shard_switcher`).

The queryset
~~~~~~~~~~~~

``MappingQuerySet`` adds these methods to the manager of the mapping model:

* ``for_target(value, field=None)``: the row of a mapping value, looked up on the mapping field or on ``field``.
* ``for_lookup(value)``: the row of a lookup value, looked up on the lookup field.
* ``for_shard(shard)``: the rows of a shard.
* ``in_maintenance()``: the rows that are in maintenance, or whose shard is.
* ``active()``: the rows that are active, and whose shard is active.


.. _mapping_model_locks:

Locks and the move commands
---------------------------

``use_shard_for()`` takes two shared advisory locks while it is entered: the lock of the mapping value, on the node
where the mapping table is read (the primary node unless :ref:`route_to_primary_db <route_to_primary_db>` is set to
False), and the lock of the shard, on the node of the shard, as ``use_shard()`` takes it. The name of the lock of a
mapping value has the value that the mapping field stores, so a model instance and its stored value take the same
lock, and so do two spellings of the same value, such as ``'007'`` and 7 for an integer field, or a UUID in upper case
and in lower case. The move commands take the exclusive lock of a mapping value on every node, so every node has to be
reachable while they run.

``use_shard_for(lookup=...)`` does not know the mapping value until it reads the row of the lookup value. It reads the
row once to find the mapping value, takes the lock of that mapping value, and reads the row again under the lock. When
the lookup value has moved to another row in between, such as a slug that was renamed, it releases the lock and starts
again with the mapping value of that row. Inside a transaction, the locks of ``use_shard_for()`` are transaction-scoped,
so the lock of the first mapping value stays until the transaction ends. A move command for that mapping value waits
until then.

``use_shard_for()`` takes the lock of the mapping value first, and then reads the row of its value, once. The move
commands take the exclusive locks of what they change, so they wait for the ``use_shard_for()`` contexts that are
entered, and the contexts that are entered later wait for the command:

* ``move_data_to_shard`` takes the exclusive lock of the mapping value that it moves, puts its row in maintenance,
  copies the data, and then points the row at the target shard and gives it back its state. The other values of both
  shards stay active. A ``use_shard_for()`` that waits for the lock reads the row once the command is done, and enters
  the target shard. See :doc:`/operations/move_data_to_shard`.
* ``move_shard_to_node`` takes the exclusive lock of the shard, puts the shard in maintenance, and then takes the
  exclusive lock of each of its mapping values and puts their rows in maintenance until the shard is on its new node.
  When the move succeeds, a ``use_shard_for()`` that waits for the lock of one of those mapping values reads the row
  once the shard is on its new node, and enters the shard there. A ``use_shard_for()`` of a mapping value that the
  command does not lock, such as a value created during the move, reads the shard in maintenance, and raises
  ``StateException``. See :doc:`/operations/move_shard_to_node`.

``use_shard_for()`` does not wait for the lock of the shard: a move command that holds it waits for the locks of the
mapping values, so waiting for it would make both wait for each other. When a move command holds or waits for the lock
of the shard, ``use_shard_for()`` raises ``StateException`` with the state ``MAINTENANCE``, also when
``active_only_schemas`` is False. PostgreSQL does not grant a shared lock without waiting while another session waits
for the exclusive lock, so ``use_shard_for()`` also raises while the command still waits for the requests in the shard
to end, and the shard is still active.

Inside a transaction, ``use_shard_for()`` takes the lock of the mapping value for the transaction, and PostgreSQL holds
it until the transaction ends, also after ``use_shard_for()`` is left and also when entering it raises. A move command
of that mapping value waits until then, and ``move_shard_to_node`` keeps the shard in maintenance while it waits. Keep
such a transaction short, and do not enter ``use_shard()`` of the same shard later in it: ``move_shard_to_node`` holds
the lock of the shard while it waits for the lock of the mapping value, so the two would wait for each other.
PostgreSQL cannot detect this when the lock of the mapping value and the lock of the shard are on different nodes.

``use_shard(shard, mapping_value=...)`` takes the same two locks, so keep such a transaction short for it as well. A
transaction that is open on the primary node only, while the shard is on another node, keeps the lock of the mapping
value until it ends, but the lock of the shard is released when ``use_shard()`` is left. So do not enter
``use_shard(shard, mapping_value=...)`` of the same shard twice in such a transaction: the second entry waits for the
lock of the shard, which ``move_shard_to_node`` holds while it waits for the lock of the mapping value.
