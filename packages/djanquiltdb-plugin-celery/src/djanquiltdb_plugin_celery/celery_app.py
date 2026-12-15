"""
The Celery app class of the plugin. DjanQuiltDB serves it from ``djanquiltdb.base.celery``.
"""

from celery import Celery
from celery.fixups.django import DjangoFixup

from djanquiltdb_plugin_celery.decorators import (
    attributes_of_every_node_task,
    attributes_of_every_shard_task,
    attributes_of_shard_task,
    task_decorator_or_task,
)

#: The task class that Celery's Django fixup gives an app without a task class of its own.
DJANGO_TASK_CLASS = 'celery.contrib.django.task:DjangoTask'


class QuiltCelery(Celery):
    """
    A Celery app whose ``task_for_*`` methods create a task of this app, as ``app.task()`` does, which runs in a shard
    or on a node, as each method describes. The task belongs to this app whichever app is current, and is published
    through this app. Each method takes the options of ``app.task()``:
    ``shared``, which is True by default, also registers the task in each app that is finalized later, and ``lazy`` and
    ``filter`` work as they do for ``app.task()``.

    Celery's Django fixup makes ``DjangoTask`` the task class of a plain ``Celery`` app without a task class of its own,
    but treats every subclass of ``Celery`` as an app with a task class of its own. So ``QuiltCelery`` gives
    ``DjangoTask`` to its own apps, when the Django fixup is installed and neither the arguments nor a class of the app
    set a task class.

    :Example:
        .. code-block:: python

            # myproject/celery.py
            from djanquiltdb.base.celery import QuiltCelery

            app = QuiltCelery('myproject')

            # myapp/tasks.py
            from myproject.celery import app


            @app.task_for_shard
            def send_invoice(invoice_id):
                Invoice.objects.get(pk=invoice_id).send()
    """

    def __init__(self, *args, task_cls=None, **kwargs):
        super().__init__(*args, task_cls=task_cls, **kwargs)

        task_class_is_set = task_cls is not None or any(
            'task_cls' in vars(app_class) for app_class in type(self).__mro__ if app_class is not Celery
        )
        django_fixup_is_installed = any(isinstance(fixup, DjangoFixup) for fixup in self._fixups)

        if django_fixup_is_installed and not task_class_is_set:
            self.task_cls = DJANGO_TASK_CLASS

    def task_for_shard(self, func=None, *, inherit_active_shard=False, lock=None, **options):
        """
        Turns a function into a Celery task of this app that runs in a shard: the shard that ``for_shard()`` is given,
        else the shard that its keyword arguments identify. That shard is the target of the task. ``shard_id``
        identifies a shard by its primary key. The mapping field of the ``MAPPING_MODEL``, such as ``tenant_slug``,
        identifies a shard by its mapping value, and ``QUILT_CELERY['MAPPING_KWARG']`` can set another keyword argument
        for the mapping value.

        The function receives ``shard_id`` and the keyword argument for a mapping value only when it declares them by
        name, and ``**kwargs`` does not receive them. A function that declares ``shard_id`` receives the primary key of
        the shard that the task runs in, also when the task is sent without ``shard_id``. ``node_name`` is an ordinary
        keyword argument for the function. For a task that runs on a node, use :meth:`task_for_node`. The arguments of
        the task are checked against the function when the task is sent, unless the task is created with
        ``typing=False``.

        Sending the task without a shard raises TaskShardError, unless the task inherits the active shard and a shard
        is active where the task is sent. Sending the task with two shards raises TaskShardError too. While the shard is
        in maintenance, the task is retried with an exponential backoff, and after the last retry the task fails with
        the StateException.

        :param inherit_active_shard: When True, a task that is sent without a shard in its keyword arguments runs in the
            shard that is active where it is sent, as :meth:`task_for_active_shard` does.
        :param lock: Passed on to ``use_shard()`` as ``lock``. By default, ``use_shard()`` locks the shard while the
            task runs.
        :param options: The options of ``app.task()``, also ``shared``, ``lazy`` and ``filter``. ``max_retries``,
            ``retry_backoff``, ``retry_backoff_max`` and ``retry_jitter`` default to the QUILT_CELERY settings, and
            StateException is added to the exceptions of ``autoretry_for``. ``base`` defaults to the class that
            ``QUILT_CELERY['TASK_BASE']`` names, else to :class:`~djanquiltdb.base.celery.QuiltTask` combined with the
            task class of this app, and a ``base`` that does not inherit from QuiltTask raises TypeError. ``app``
            raises TypeError, because the task belongs to this app.

        :Example:
            .. code-block:: python

                from myproject.celery import app


                @app.task_for_shard
                def send_invoice(invoice_id):
                    Invoice.objects.get(pk=invoice_id).send()


                send_invoice.for_shard(shard).delay(invoice_id=12)
                send_invoice.delay_for_shard(shard, invoice_id=12)  # the same
                send_invoice.delay(invoice_id=12, tenant_slug='acme')

        .. Keep this text in sync with the docstring of shared_task_for_shard in decorators.py.
        """
        return task_decorator_or_task(attributes_of_shard_task(inherit_active_shard, lock), func, options, app=self)

    def task_for_node(self, func=None, **options):
        """
        Turns a function into a Celery task of this app that runs in the public schema of a node: the node that
        ``for_node()`` is given, else the node that its ``node_name`` keyword argument identifies. That schema is the
        target of the task. The function receives ``node_name`` only when it declares it by name, and then also when the
        task is sent without ``node_name``. ``shard_id`` and the keyword argument for a mapping value are ordinary
        keyword arguments for the function. Sending the task without a node raises TaskNodeError. The public schema of a
        node has no lock, so the task takes no ``lock``. ``options`` work as they do for :meth:`task_for_shard`.

        :Example:
            .. code-block:: python

                from myproject.celery import app


                @app.task_for_node
                def refresh_exchange_rates():
                    ExchangeRate.objects.refresh()


                refresh_exchange_rates.for_node('other').delay()
                refresh_exchange_rates.delay(node_name='other')  # the same

        .. Keep this text in sync with the docstring of shared_task_for_node in decorators.py.
        """
        return task_decorator_or_task({'runs_in': 'node'}, func, options, app=self)

    def task_for_active_shard(self, func=None, **options):
        """
        :meth:`task_for_shard` for a task that runs in the shard that is active where the task is sent: inside
        ``use_shard()``, ``use_shard_for()`` or a request that the DjanQuiltDB middleware wraps. The shard is resolved
        when the task is sent, and is sent in the message header. The shard of ``for_shard()`` and a shard in the
        keyword arguments take precedence over the active shard. Sending the task without a shard while no shard is
        active, or while only the public schema of a node is active, raises TaskShardError.

        :Example:
            .. code-block:: python

                from myproject.celery import app


                @app.task_for_active_shard
                def recount_invoices():
                    Invoice.objects.recount()


                with use_shard(shard):
                    recount_invoices.delay()  # runs in shard
                    recount_invoices.delay_for_shard(other_shard)  # runs in other_shard

        .. Keep this text in sync with the docstring of shared_task_for_active_shard in decorators.py.
        """
        return self.task_for_shard(func, inherit_active_shard=True, **options)

    def task_for_every_shard(
        self, func=None, *, queue=None, spread=None, include_maintenance=False, lock=None, **options
    ):
        """
        :meth:`task_for_shard` for a task that runs once in every active shard when it is sent without a shard. The
        message that is sent without a shard starts a fan-out where it runs: the task sends itself once for each active
        shard, with the ``shard_id`` of the shard added to the keyword arguments. So a periodic task in the beat
        schedule needs only the name of the task. A task that is sent with a shard, in ``for_shard()`` or in its keyword
        arguments, runs in that shard only. The task does not inherit the active shard, so that it also runs in every
        active shard when it is sent inside ``use_shard()``.

        The function receives ``shard_id`` only when it declares it by name, as for :meth:`task_for_shard`. A function
        that declares ``shard_id`` can declare it without a default, because the check of the arguments of a message
        counts ``shard_id`` as given. The parameters after ``shard_id`` are passed by keyword, as ``shard_id`` is.

        :param queue: The name of the queue of each task that the fan-out sends. Defaults to
            ``QUILT_CELERY['FANOUT_QUEUE']``, else the routing of the Celery app, whose ``task_routes`` can route each
            task by its ``shard_id``. A queue that is not a string raises ValueError.
        :param spread: Delays each task that the fan-out sends by a random number of seconds: from 0 to an integer, or
            between a pair of integers, which are not negative and in ascending order. Defaults to
            ``QUILT_CELERY['FANOUT_SPREAD']``. Any other value raises ValueError.
        :param include_maintenance: When True, the fan-out also sends the task to the shards in maintenance, where it is
            retried as in any shard in maintenance, and fails with the StateException after the last retry.

        :Example:
            .. code-block:: python

                from myproject.celery import app


                @app.task_for_every_shard(queue='fanout', spread=(0, 300))
                def clean_up_drafts():
                    Draft.objects.filter(updated_at__lt=a_month_ago()).delete()


                clean_up_drafts.delay()  # runs once in every active shard

        .. Keep this text in sync with the docstring of shared_task_for_every_shard in decorators.py.
        """
        task_attributes = attributes_of_every_shard_task(queue, spread, include_maintenance, lock)

        return task_decorator_or_task(task_attributes, func, options, app=self)

    def task_for_every_node(self, func=None, *, queue=None, spread=None, **options):
        """
        :meth:`task_for_node` for a task that runs once in the public schema of every node when it is sent without a
        ``node_name``. The message that is sent without a ``node_name`` starts a fan-out where it runs: the task sends
        itself once for each node in ``DATABASES``, with the ``node_name`` of the node added to the keyword arguments.
        A task that is sent with a node, in ``for_node()`` or in its keyword arguments, runs on that node only. The
        function receives ``node_name`` only when it declares it by name. A function that declares ``node_name`` can
        declare it without a default, and the parameters after ``node_name`` are passed by keyword. ``queue`` and
        ``spread`` work as they do for :meth:`task_for_every_shard`.

        :Example:
            .. code-block:: python

                from myproject.celery import app


                @app.task_for_every_node
                def refresh_exchange_rates():
                    ExchangeRate.objects.refresh()

        .. Keep this text in sync with the docstring of shared_task_for_every_node in decorators.py.
        """
        return task_decorator_or_task(attributes_of_every_node_task(queue, spread), func, options, app=self)
