import logging

from django.conf import settings
from django.core.exceptions import ObjectDoesNotExist
from django.db import OperationalError
from django.http import HttpResponse
from django.utils.deprecation import MiddlewareMixin
from django.utils.module_loading import import_string

from djanquiltdb.plugins import install_plugin_importer, served_plugin_module
from djanquiltdb.utils import (
    StateException,
    get_shard_class,
    public_schema_alias_for_reading,
    session_shard_selector_attribute_name,
    use_shard,
    use_shard_for,
)

# A plugin's middleware module is served as the submodule djanquiltdb.middleware.<plugin>, and the import system only
# asks PluginImporter for a submodule when the parent module has a __path__. The list is empty, because no submodule is
# found by searching it.
__path__ = []

install_plugin_importer()

logger = logging.getLogger(__name__)


class ExceptionProcessor(object):
    """
    A processor that turns one kind of exception into the response of the exception middleware. When the setting that
    ``view_setting`` names is set, the response is that of ``View.as_view()(request)`` for the class-based view that
    the setting names, as the view returns it. The view gets only the request. Otherwise, the response is empty and
    has ``status_code``.
    """

    exception = NotImplementedError('ExceptionMiddlewareMixin must have `exception` defined on the implementing class')
    view_setting = NotImplementedError(
        'ExceptionMiddlewareMixin must have `view_setting` defined on the implementing class'
    )
    status_code = NotImplementedError(
        'ExceptionMiddlewareMixin must have `status_code` defined on the implementingclass'
    )

    @classmethod
    def process_exception(cls, request, exception):
        if settings.QUILT_DB.get(cls.view_setting, None):  # call custom view
            response = import_string(settings.QUILT_DB[cls.view_setting]).as_view()(request)
            # If we get a TemplateView that is not yet rendered, call for that here. Otherwise, just pass it.
            if getattr(response, 'is_rendered', True):
                return response
            return response.render()
        else:  # No view set, return error
            response = HttpResponse()
            response.status_code = cls.status_code
            return response


class StateExceptionProcessor(ExceptionProcessor):
    view_setting = 'STATE_EXCEPTION_VIEW'
    exception = StateException
    status_code = 503


class ConnectionExceptionProcessor(ExceptionProcessor):
    view_setting = 'CONNECTION_EXCEPTION_VIEW'
    exception = OperationalError
    status_code = 503


class ExceptionMiddlewareMixin(object):
    processors = (StateExceptionProcessor, ConnectionExceptionProcessor)

    def process_exception(self, request, exception):
        for processor in self.processors:
            if isinstance(exception, processor.exception):
                return processor.process_exception(request, exception)

        return None


class _BaseShardMiddleware(ExceptionMiddlewareMixin, object):
    def process_exception(self, request, exception):
        self._disable_shard(request)
        return super().process_exception(request, exception)

    def process_response(self, request, response):
        self._disable_shard(request)
        return response

    def _disable_shard(self, request):
        shard_context_manager = self.get_shard_context_manager(request)
        if shard_context_manager:
            shard_context_manager.disable()
            self.set_shard_context_manager(request, None)

    def get_shard_context_manager(self, request):
        """
        We cannot properly keep state on a middleware, because it will be shared among multiple requests. Therefore we
        keep the state on the request. Since it can happen that BaseUseShardMiddleware will be used in multiple
        middleware classes, we make sure we add the class name so that the middleware knows which shard context manager
        it has to pick.
        """
        if not hasattr(request, '_middleware_shard_context_manager'):
            return None

        return request._middleware_shard_context_manager.get(self.__class__)

    def set_shard_context_manager(self, request, value):
        if not hasattr(request, '_middleware_shard_context_manager'):
            request._middleware_shard_context_manager = {}

        request._middleware_shard_context_manager[self.__class__] = value
        return request._middleware_shard_context_manager[self.__class__]


class BaseUseShardMiddleware(_BaseShardMiddleware):
    def get_shard_id(self, request):
        """
        The primary key of the shard this request belongs to, or a falsy value to leave the request unsharded.

        Abstract: implement it on your subclass. A common source is the session, written there by the login flow.
        """
        raise NotImplementedError(
            'The `BaseUseShardMiddleware` middleware class requires that `get_shard_id` is implemented.'
        )

    def process_request(self, request):
        self.set_shard_context_manager(request, None)

        try:
            request._shard_id = self.get_shard_id(request)
            if request._shard_id:
                try:
                    self._enable_shard(request, request._shard_id)
                except ObjectDoesNotExist:
                    # A shard that no longer exists cannot be entered, as a shard that is not active cannot. The
                    # exception becomes a StateException here, and not in process_exception(), because
                    # process_exception() also gets the exceptions of the view, where an ObjectDoesNotExist is not
                    # about the shard of the request.
                    raise StateException(
                        'The shard registry has no shard with the id {}.'.format(request._shard_id), state=None
                    ) from None
        except (StateException, OperationalError) as exception:
            return self.process_exception(request, exception)

    def _enable_shard(self, request, shard_id):
        shard_class = get_shard_class()
        shard = shard_class.objects.using(public_schema_alias_for_reading(shard_class)).get(id=shard_id)
        shard_context_manager = self.set_shard_context_manager(request, use_shard(shard))
        shard_context_manager.enable()


class BaseUseShardForMiddleware(_BaseShardMiddleware):
    def get_mapping_value(self, request):
        """
        The mapping value this request belongs to, or a falsy value to leave the request unsharded. The shard is
        then looked up through the ``MAPPING_MODEL``.

        Abstract: implement it on your subclass.
        """
        raise NotImplementedError(
            'The `BaseUseShardForMiddleware` middleware class requires that `get_mapping_value` is implemented.'
        )

    def process_request(self, request):
        self.set_shard_context_manager(request, None)

        try:
            request._mapping_value = self.get_mapping_value(request)
            if request._mapping_value:
                try:
                    self._enable_shard_for(request, request._mapping_value)
                except ObjectDoesNotExist:
                    # As in BaseUseShardMiddleware.process_request().
                    raise StateException(
                        'The mapping table has no mapping value {}.'.format(request._mapping_value), state=None
                    ) from None
        except (StateException, OperationalError) as exception:
            return self.process_exception(request, exception)

    def _enable_shard_for(self, request, target_value):
        # use_shard_for() reads the mapping value when it is entered, so the request gets the context manager once it
        # is entered. A request whose shard cannot be entered then has no context manager to leave.
        shard_context_manager = use_shard_for(target_value)
        shard_context_manager.enable()
        self.set_shard_context_manager(request, shard_context_manager)


# noinspection PyAbstractClass
class ExceptionMiddlewareMixin(MiddlewareMixin, ExceptionMiddlewareMixin):  # nosec
    """
    Turns an unreachable shard into a response instead of a traceback.

    A ``StateException`` or an ``OperationalError`` raised while processing a view becomes a 503, or the response of
    the class-based view that the ``STATE_EXCEPTION_VIEW`` or ``CONNECTION_EXCEPTION_VIEW`` setting names, with the
    status that the view sets.
    """

    pass


# noinspection PyAbstractClass
class BaseUseShardMiddleware(MiddlewareMixin, BaseUseShardMiddleware):  # nosec
    """
    Wraps each request in ``use_shard``, so views need not know the project is sharded.

    Abstract: subclass it and implement :meth:`get_shard_id`. The shard is released again when the response is
    returned. A shard that is unreachable, not active or no longer in the shard registry is handled as
    :class:`ExceptionMiddlewareMixin` describes.
    """

    pass


# noinspection PyAbstractClass
class BaseUseShardForMiddleware(MiddlewareMixin, BaseUseShardForMiddleware):  # nosec
    """
    :class:`BaseUseShardMiddleware` for a project with a mapping model: the request names a mapping value rather
    than a shard. A mapping value that is no longer in the mapping table is handled as a shard that is not active.

    Abstract: subclass it and implement :meth:`get_mapping_value`.
    """

    pass


class UseShardMiddleware(BaseUseShardMiddleware, ExceptionMiddlewareMixin):
    """
    Default UseShardMiddleware compatible with djanquiltdb.sessions backend.
    """

    def get_shard_id(self, request):
        """The shard id the session carries, under the key ``SESSION_SHARD_SELECTOR_KEY`` names."""
        return getattr(request.session, session_shard_selector_attribute_name())

    def _enable_shard(self, request, shard_id):
        try:
            super()._enable_shard(request, shard_id)
        except ObjectDoesNotExist:
            # A session of a shard that the registry no longer has: the request goes on without a shard. The shard
            # comes from the session of a logged-in user, and that user has no shard to be in any more, so the request
            # is served as for a visitor without a shard, instead of with the response of a shard that is not active.
            request._shard_id = None


class UseShardForMiddleware(BaseUseShardForMiddleware, ExceptionMiddlewareMixin):
    """
    Default UseShardForMiddleware compatible with djanquiltdb.sessions backend.
    """

    def get_mapping_value(self, request):
        """The mapping value the session carries, under the key ``SESSION_SHARD_SELECTOR_KEY`` names."""
        return getattr(request.session, session_shard_selector_attribute_name())

    def _enable_shard_for(self, request, target_value):
        try:
            super()._enable_shard_for(request, target_value)
        except ObjectDoesNotExist:
            # A session of a mapping value that the mapping table no longer has: the request goes on without a shard,
            # and djanquiltdb.sessions reads the session as empty, so the user is logged out, instead of getting the
            # response of a shard that is not active.
            request._mapping_value = None


def __getattr__(name):
    """
    Serves the middleware module of a plugin under the plugin's registered name, for plain attribute access.
    :class:`~djanquiltdb.plugins.PluginImporter` handles import statements, and also the ``import_string()`` with which
    Django loads a ``MIDDLEWARE`` entry such as ``'djanquiltdb.middleware.<name>.<class>'``. A name that this module
    defines itself is found before this function runs, so a plugin cannot replace it.
    """
    module = served_plugin_module(__name__, name)

    if module is None:
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')

    return module
