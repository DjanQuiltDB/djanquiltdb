=======================
Requests and middleware
=======================

This chapter is about Django views. For views in the database, see :doc:`/database_objects/views`.

To prevent the need to use ``with use_shard():`` in every view your project has, this library provides a middleware to
do that for you.

The ``UseShardMiddleware`` will enable a ``use_shard`` context manager in ``process_request`` and close it in
``process_response`` or ``process_exception``.

.. image:: /images/view_flow.svg
   :alt: DjanQuiltDB request flow
   :align: center

Since it inherits ``ExceptionMiddlewareMixin``, it returns a 503 response, or the response of the view that
``STATE_EXCEPTION_VIEW`` names, when the shard of the request is not active (see :ref:`exception_middleware`).


.. _exception_middleware:

Handling unavailable shards
---------------------------

The ``djanquiltdb.middleware.ExceptionMiddlewareMixin`` class allows you to deal with exceptions raised by accessing
unavailable shards. It is not required, but recommended to add to the middleware settings.

The middleware returns a 503 response when a shard availability error or a database connection error pops up during
view processing. You can also tell it to render a specific view instead. To do that, set ``STATE_EXCEPTION_VIEW``
(for shard state errors) and/or ``CONNECTION_EXCEPTION_VIEW`` (for connection errors) in the ``QUILT_DB`` setting to
a view of your choice e.g.::

    MIDDLEWARE = [
        (...)
        'djanquiltdb.middleware.ExceptionMiddlewareMixin',
        (...)
    ]

    QUILT_DB = {
        'SHARD_CLASS': 'myapp.models.Shard',
        'STATE_EXCEPTION_VIEW': 'myapp.views.ShardExceptionView',
        'CONNECTION_EXCEPTION_VIEW': 'myapp.views.ConnectionExceptionView',
    }

.. _exception_view:

Writing an exception view
~~~~~~~~~~~~~~~~~~~~~~~~~

The middleware handles two errors, and each has a setting of its own. For a ``StateException``, such as for a shard in
maintenance, it calls the view that ``STATE_EXCEPTION_VIEW`` names. For an ``OperationalError``, such as for a database
connection that fails, it calls the view that ``CONNECTION_EXCEPTION_VIEW`` names. They are two separate views, so set
each setting that you need: an error whose setting is not set gets an empty 503 response, also when the other setting
is set. The middleware calls each view as ``View.as_view()(request)``, and returns the response of the view as it is.
So, for each view:

* Make it a class-based view. A function view raises ``AttributeError``.
* Set the status of the response yourself, such as 503. The middleware does not change the response, so a page that
  ``render()`` returns has the status 200.
* Answer every HTTP method. The view gets the request with its own method, so a ``TemplateView``, which only answers
  GET, answers a POST with 405. Override ``dispatch()`` to answer every method.
* Word the page of ``STATE_EXCEPTION_VIEW`` so that it fits every reason that the view is called for. The view gets
  only the request, and not the exception or the arguments of the URL, so it cannot tell a shard or a tenant in
  maintenance from a shard that a move command holds (see :doc:`/operations/shard_maintenance`). With
  ``BaseUseShardMiddleware`` or ``BaseUseShardForMiddleware``, it also answers a request whose shard id or mapping value
  no longer exists. ``UseShardMiddleware`` and ``UseShardForMiddleware`` serve such a request without a shard instead.
* Make it work without the rest of the middleware. When the shard of the request cannot be entered, the shard middleware
  calls the view from its ``process_request()``, before the middleware that comes after it in ``MIDDLEWARE``.
  ``AuthenticationMiddleware`` has not set ``request.user`` yet, ``LocaleMiddleware`` has not activated the language of
  the user, so the page is in ``LANGUAGE_CODE``, and ``MessageMiddleware`` has not set up messages. Django's own
  context processors work without them, but a context processor or a template tag of your own that reads
  ``request.user`` raises ``AttributeError``. When a view of your project raises the exception, the view is called after
  all middleware has run. No shard is active in either case, so do not read sharded models.

For example, a view that renders its template without the request, so that no context processor runs::

    # views.py
    from django.http import HttpResponse
    from django.template.loader import render_to_string
    from django.views import View


    class ShardExceptionView(View):
        def dispatch(self, request, *args, **kwargs):
            return HttpResponse(render_to_string('shard_unavailable.html'), status=503)

.. _use_shard_middleware:

Selecting a shard per request
-----------------------------

The ``djanquiltdb.middleware.BaseUseShardMiddleware`` class extends ``ExceptionMiddlewareMixin`` and adds the option
to wrap views in a ``use_shard`` context manager. This prevents the need to take note of sharding in each of your
views.

How the middleware determines which shard to use is up to you however. To use the ``BaseUseShardMiddleware`` you have
to extend it and implement its ``get_shard_id()`` method yourself.

Don't forget you can assign your own view as error page like in :ref:`exception_middleware`. A request whose shard id
the shard registry no longer has gets the same response as a request for a shard that is not active, and so does a
request whose mapping value the mapping table no longer has.

.. code-block:: python

    # settings.py
    MIDDLEWARE = [
        (...)
        'django.contrib.sessions.middleware.SessionMiddleware',
        'middleware.UseShardMiddleware',
        (...)
    ]

    QUILT_DB = {
        'SHARD_CLASS': 'myapp.models.Shard',
        'STATE_EXCEPTION_VIEW': 'myapp.views.ShardExceptionView'
    }

    # middleware.py
    class UseShardMiddleware(BaseUseShardMiddleware):
        def get_shard_id(self, request):
            # A common way is to alter the login flow to set the shard_id in the session.
            return request.session.get('shard_id')


    # views.py
    from django.contrib.auth import views as django_auth_views

    # Example way of obtaining a shard_id is to add an additional input field in the login form.
    # Use the additional slug field to get the shard_id and save that to the session.
    def login_view(request):
        response = django_auth_views.login(request=request)

        if request.user.is_authenticated():
            slug = request.POST.get('slug')
            request.session['shard_id'] = get_shard_for_slug(slug).id

        return response

If you are using a mapping model in your project, you can also use the ``BaseUseShardForMiddleware`` in the same
fashion as the ``BaseUseShardMiddleware``. The only difference is that you now have to define the
``get_mapping_value()`` method instead of the ``get_shard_id()``.

.. code-block:: python

    # settings.py
    MIDDLEWARE = [
        (...)
        'django.contrib.sessions.middleware.SessionMiddleware',
        'middleware.UseShardForMiddleware',
        (...)
    ]

    QUILT_DB = {
        'SHARD_CLASS': 'myapp.models.Shard',
        'MAPPING_MODEL': 'myapp.models.ShardMappingModel',
        'STATE_EXCEPTION_VIEW': 'myapp.views.ShardExceptionView',
    }

    # middleware.py
    class UseShardForMiddleware(BaseUseShardForMiddleware):
        def get_mapping_value(self, request):
            # A common way is to alter the login flow to set the mapping value in the session.
            return request.session.get('mapping_value')


Reading the shard selector from the session
-------------------------------------------

``djanquiltdb.middleware.UseShardForMiddleware`` implements ``get_mapping_value()`` for you: it reads the shard selector
from the ``shard_selector`` attribute of the session, which the ``djanquiltdb.sessions`` session backend provides.
``djanquiltdb.middleware.UseShardMiddleware`` reads the same attribute as the id of a shard. ``SESSION_SHARD_SELECTOR_KEY``
in ``QUILT_DB`` names another attribute. :doc:`/guides/sessions` describes the backend,
and how the login flow sets the selector.

A request that has an OAuth2 client id or an API token can name its shard in the same way. See
:doc:`/guides/oauth2`.
