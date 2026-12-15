=====================================
Running tasks in a shard or on a node
=====================================

The ``task_for_*`` methods of a :class:`~djanquiltdb.base.celery.QuiltCelery` app and the ``shared_task_for_*``
decorators turn a function into a Celery task that runs in one shard, with ``app.task_for_shard`` or
``shared_task_for_shard``, or in the public schema of one node, with ``app.task_for_node`` or ``shared_task_for_node``.
That shard or schema is the *target* of the task.


Tasks of the Celery app and shared tasks
----------------------------------------

Celery creates a task in two ways: ``app.task()`` creates a task of the app ``app``, and ``celery.shared_task()``
creates a shared task. Celery's documentation describes both in `How do I import the task decorator?
<https://docs.celeryq.dev/en/stable/userguide/tasks.html#how-do-i-import-the-task-decorator>`__ and `Using the
@shared_task decorator
<https://docs.celeryq.dev/en/stable/django/first-steps-with-django.html#using-the-shared-task-decorator>`__, and the
options of ``app.task()`` in its `API reference
<https://docs.celeryq.dev/en/stable/reference/celery.html#celery.Celery.task>`__. The plugin follows both. The
``task_for_*`` methods of a ``QuiltCelery`` app create a task of that app (see :doc:`installation`), and the
``shared_task_for_*`` decorators create a shared task. For each method, a decorator whose name starts with ``shared_``
takes the same options, and the target of the task works the same for both. The examples on these pages show both. The
text names the methods, and what it says holds for the decorators too:

.. code-block:: python

    from djanquiltdb.decorators.celery import shared_task_for_shard
    from myproject.celery import app


    # A task of the app:
    @app.task_for_shard
    def send_invoice(invoice_id):
        Invoice.objects.get(pk=invoice_id).send()


    # The same task, shared:
    @shared_task_for_shard
    def send_invoice(invoice_id):
        Invoice.objects.get(pk=invoice_id).send()

The two differ in the Celery app that a task belongs to:

* A shared task belongs to the app that is current each time the task is used, so ``delay()`` publishes it through the
  current app. A task of one app always belongs to that app, and is published through it, whichever app is current.
* A shared task is registered at once in every app that is finalized already, and in every app that is finalized
  later. A task of one app is registered in its app when that app is finalized, or at once with ``lazy=False``. With
  ``shared=True``, the default, every app that is finalized later registers it too. With ``shared=False``, no other
  app registers it. An app other than its own that is finalized already does not register it in either case.
* Each app that registers the task gives it the task class of that app, for both kinds of task.

The methods take the options of ``app.task()``, so also ``shared``, ``lazy`` and ``filter``, and the decorators take the
options of ``celery.shared_task()``. Neither takes ``app``: passing ``app`` to a decorator or a method raises
``TypeError``.

In a project with one Celery app, which is current from the start, the two kinds of task behave the same. The
difference matters in a project with more than one Celery app, in code that sends a task while another app is current,
and for a task that only its own app may register.


Sending a task to a shard
-------------------------

``app.task_for_shard`` and ``shared_task_for_shard`` run a task in a shard. ``for_shard()`` takes the shard separately
from the arguments of the task: a shard, its primary key, or a mapping value that is passed as the keyword argument for
a mapping value. It returns an object with the methods of a task that send it: ``delay()``, ``apply_async()``,
``delay_on_commit()``, ``apply_async_on_commit()``, ``s()``, ``si()`` and ``signature()``. Each of these methods takes
the same arguments as the method of the task.

.. code-block:: python

    from djanquiltdb.decorators.celery import shared_task_for_shard
    from myproject.celery import app


    # A task of the app:
    @app.task_for_shard
    def send_invoice(invoice_id):
        Invoice.objects.get(pk=invoice_id).send()


    # The same task, shared:
    @shared_task_for_shard
    def send_invoice(invoice_id):
        Invoice.objects.get(pk=invoice_id).send()


    send_invoice.for_shard(shard).delay(invoice_id=12)
    send_invoice.for_shard(tenant_slug='acme').apply_async(kwargs={'invoice_id': 12}, countdown=60)

``delay_for_shard()``, ``apply_async_for_shard()``, ``delay_on_commit_for_shard()`` and
``apply_async_on_commit_for_shard()`` do the same in one call. They take a shard or its primary key as their first
argument, and the arguments of the method without ``_for_shard`` after it:

.. code-block:: python

    send_invoice.delay_for_shard(shard, invoice_id=12)
    send_invoice.apply_async_for_shard(shard, kwargs={'invoice_id': 12}, countdown=60)

The keyword arguments of the task can identify the shard too:

* ``shard_id`` identifies a shard by its primary key.
* The mapping field of the ``MAPPING_MODEL``, such as ``tenant_slug``, identifies a shard by its mapping value. A
  mapping value, such as the slug of a tenant, is a value of that field, and the ``MAPPING_MODEL`` maps it to a
  shard. The task enters that shard with ``use_shard_for()``, which also checks the state of the mapping. In a project
  that has a ``MAPPING_MODEL``, ``QUILT_CELERY['MAPPING_KWARG']`` can be set to another keyword argument for the mapping
  value.

.. code-block:: python

    send_invoice.delay(invoice_id=12, tenant_slug='acme')

A keyword argument whose value is None does not identify a shard. ``node_name`` is an ordinary keyword argument for a
task of ``task_for_shard``, and does not identify its target.

A function that declares ``shard_id`` or the keyword argument for a mapping value can also receive it by position, as
any argument of a function can be passed, so ``send_invoice_of_tenant(tenant_slug, invoice_id)`` is sent as
``send_invoice_of_tenant.delay('acme', 12)``. A task that runs once in every shard is the exception: its fan-out sends
``shard_id`` by keyword, so a positional argument is never its target.

Sending the task without a shard, or with two shards, raises ``TaskShardError`` at the call, before anything is
published. A task that is sent through ``for_shard()`` and has a shard in its arguments as well has two shards. When the
keyword arguments have a ``node_name``, the message of the error points at the tasks that run on a node. The method
takes the options of ``app.task()``, and the decorator those of ``celery.shared_task()``, such as ``name``, ``queue``
and ``bind``. A function that is decorated with ``bind=True`` receives the task as its first argument, as with Celery's
own decorators.

Calling the task as a function, as ``send_invoice(invoice_id=12, tenant_slug='acme')``, runs the function in the shard of
its keyword arguments too, without sending a message.


What the function receives
--------------------------

The function receives a keyword argument that identifies the target only when the function declares that keyword
argument by name. ``**kwargs`` does not receive it. So ``send_invoice(invoice_id)`` above takes no ``shard_id`` and no
``tenant_slug``. When the task is sent, its arguments are checked against the function in the form in which the function
receives them, so ``send_invoice.delay(invoice_id=12, tenant_slug='acme')`` passes the check, and
``send_invoice.delay(12, 13)`` raises ``TypeError``. A task that is decorated with ``typing=False`` is sent without this
check, as with Celery's own decorator.

A function that declares ``shard_id`` receives the primary key of the shard that the task runs in, also when the task is
sent through ``for_shard()``, with a mapping value, or in the active shard. A function that declares the keyword
argument for a mapping value receives the mapping value that is sent, or, when no mapping value is sent, the default of
its parameter:

.. code-block:: python

    # A task of the app:
    @app.task_for_shard
    def rebuild_search_index(shard_id):
        SearchIndex.rebuild(shard_id)


    # The same task, shared:
    @shared_task_for_shard
    def rebuild_search_index(shard_id):
        SearchIndex.rebuild(shard_id)


    rebuild_search_index.delay_for_shard(shard)  # receives shard.pk


Sending a task to a node
------------------------

``app.task_for_node`` and ``shared_task_for_node`` run a task in the public schema of a node: the node that
``for_node()`` is given, or the node that the ``node_name`` keyword argument identifies. ``delay_for_node()``,
``apply_async_for_node()``, ``delay_on_commit_for_node()`` and ``apply_async_on_commit_for_node()`` take the name of the
node as their first argument:

.. code-block:: python

    from djanquiltdb.decorators.celery import shared_task_for_node
    from myproject.celery import app


    # A task of the app:
    @app.task_for_node
    def refresh_exchange_rates():
        ExchangeRate.objects.refresh()


    # The same task, shared:
    @shared_task_for_node
    def refresh_exchange_rates():
        ExchangeRate.objects.refresh()


    refresh_exchange_rates.for_node('other').delay()
    refresh_exchange_rates.delay_for_node('other')
    refresh_exchange_rates.delay(node_name='other')

The function receives ``node_name`` only when it declares it by name, and then also when the task is sent through
``for_node()``. Sending the task without a node raises ``TaskNodeError``. When the keyword arguments identify a shard,
the message of the error points at the tasks that run in a shard. ``shard_id`` and the keyword argument for a mapping
value are ordinary keyword arguments for a task of ``task_for_node``. The method takes the options that
``task_for_shard`` takes, but no ``lock``, because the public schema of a node has none. ``for_shard()`` on a task of
``task_for_node``, and ``for_node()`` on a task that runs in a shard, raise ``TypeError``.

``TaskShardError`` and ``TaskNodeError`` both inherit from ``TaskQuiltError``, so ``except TaskQuiltError`` catches a
task without a target of either kind. All three are imported from ``djanquiltdb.utils.celery``.


The target in the message
-------------------------

The task resolves its target when the task is sent, in ``apply_async()`` and ``apply()``, or when its signature is
built, in ``signature()``, ``s()`` and ``si()``. The target is sent in the ``djanquiltdb_target`` message header. Every
way of sending a task goes through one of these methods: ``delay()``, a group, a chain, a chord, a link callback and a
retry too. The worker enters the target in the header, so the task runs in its shard or node on a worker thread on
which no shard is active.

A signature needs its target when the signature is built. The worker sends a later task of a chain, the body of a chord
and a link callback after the task before them has run, and the shard of the sender is not active on the worker.
Building a signature without a target raises ``TaskShardError`` or ``TaskNodeError``, so that a canvas fails before
anything is published:

.. code-block:: python

    chain(import_invoices.si(tenant_slug='acme'), send_invoices.si(tenant_slug='acme')).delay()  # both run in the shard
    chain(import_invoices.si(tenant_slug='acme'), send_invoices.si()).delay()  # TaskShardError

A message that is not sent through the task, such as a message from ``app.send_task('myapp.tasks.send_invoice', ...)``,
has no target header. The worker then reads the target from the arguments of the message, and fails with
``TaskShardError`` or ``TaskNodeError`` when they do not identify one.

During a rolling deploy, the workers of one release read the messages that the other release queued, and the plugin
does not translate those messages. A message that a release before the plugin queued has no target header, so it fails
with ``TaskShardError`` or ``TaskNodeError`` on a worker with the plugin, unless its arguments identify the target, for
example a task that already took ``tenant_slug``. A message whose arguments no longer fit the function of the task fails
on the worker, as with any Celery task whose parameters change. The plugin accepts that a deploy can lose such a
message: keep the window short, and write tasks that are safe to lose and to run again.


Shards in maintenance
---------------------

A shard that is being created, moved or purged is in maintenance, and ``use_shard()`` raises ``StateException`` for it.
The task is then retried with an exponential backoff: after 5, 10, 20, 40 and 60 seconds by default. After the last
retry it fails with the ``StateException``. The ``max_retries``, ``retry_backoff``, ``retry_backoff_max`` and
``retry_jitter`` options of ``task_for_shard`` set the retries of one task, and the ``QUILT_CELERY`` settings set the
defaults:

.. code-block:: python

    # A task of the app:
    @app.task_for_shard(max_retries=20, retry_backoff=10, retry_backoff_max=600)
    def rebuild_search_index():
        ...


    # The same task, shared:
    @shared_task_for_shard(max_retries=20, retry_backoff=10, retry_backoff_max=600)
    def rebuild_search_index():
        ...

The plugin retries the task with Celery's ``autoretry_for`` option, and adds ``StateException`` to the exceptions that
are passed to the method or the decorator in ``autoretry_for``. So a ``StateException`` that the function raises
itself, such as for another mapping value that is in maintenance, is retried too.

A task that runs eagerly, with ``task_always_eager``, is only retried when ``task_eager_propagates`` is off. When
``task_eager_propagates`` is on, the caller receives Celery's ``Retry`` exception, and the task is not retried. The
retries of an eager task run at once, without their countdown. A task that is called as a function raises the
``StateException`` without a retry.


The lock of the shard
---------------------

The task enters its shard with ``use_shard()``, or with ``use_shard_for()`` for a mapping value. As a request does, the
task holds the shared advisory lock of the shard, and of the mapping value, while it runs. ``move_data_to_shard`` and
``move_shard_to_node`` take the exclusive lock before they put the shard in maintenance, so these commands wait for the
tasks that run in the shard. A task of a shard that starts while one of these commands holds the exclusive lock waits
for that lock, and once the task holds the shared lock, the shard is read again. ``StateException`` is raised when the
shard is in maintenance at that point, or has moved. A task of a mapping value waits for the lock of the mapping value,
and then reads the mapping value and its shard, once. ``StateException`` is raised when the shard is in maintenance, or
when a command holds or waits for the lock of the shard, because the task does not wait for that lock. In each case,
the task is retried. A task of ``task_for_node`` holds no lock, because a public schema has none.
``lock=False`` turns the lock off for a task that has to run while these commands run:

.. code-block:: python

    # A task of the app:
    @app.task_for_shard(lock=False)
    def record_page_view(page_id):
        ...


    # The same task, shared:
    @shared_task_for_shard(lock=False)
    def record_page_view(page_id):
        ...


Inheriting the active shard
---------------------------

A task of ``app.task_for_active_shard`` or ``shared_task_for_active_shard`` that is sent without a shard runs in the
shard that is active where the task is sent. The active shard is the shard of ``use_shard()``, of ``use_shard_for()`` or
of a request that the DjanQuiltDB middleware wraps. ``task_for_shard(inherit_active_shard=True)`` does the same.

.. code-block:: python

    from djanquiltdb.decorators.celery import shared_task_for_active_shard
    from myproject.celery import app


    # A task of the app:
    @app.task_for_active_shard
    def recount_invoices():
        Invoice.objects.recount()


    # The same task, shared:
    @shared_task_for_active_shard
    def recount_invoices():
        Invoice.objects.recount()


    def invoice_view(request):
        ...
        recount_invoices.delay()  # runs in the shard of the request
        recount_invoices.delay_for_shard(archive_shard)  # runs in archive_shard

So ``delay()`` and ``apply_async()`` need no shard inside ``use_shard()``. The shard of ``for_shard()`` and a shard in
the keyword arguments take precedence over the active shard. Sending the task without a shard while no shard is active
raises ``TaskShardError``, so that the task does not run in a shard that nobody chose. The public schema of a node is
not a shard, so a task that is sent inside ``use_shard(node_name=..., schema_name='public')`` raises ``TaskShardError``
too. A signature that is built inside ``use_shard()`` gets the active shard as its target, so a chain that is built in a
request runs each of its tasks in the shard of the request. Calling the task as a function inside ``use_shard()`` runs
the function in the active shard too.

``delay_on_commit()`` and ``apply_async_on_commit()``, also those of ``for_shard()``, resolve the target of the task
when they are called. They send the task once the transactions that are open at the call have committed, on every node,
and at once when no transaction is open. So the task runs in the shard that is active at the call, also when the
transaction commits after ``use_shard()`` has exited. The call raises ``TaskShardError`` at once when there is no shard.
Both methods also wait for a transaction that is opened on one node before ``use_shard()`` enters a shard on another
node. When one of the transactions rolls back, the task is not sent.
