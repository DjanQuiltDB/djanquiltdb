from contextlib import ContextDecorator

from django.conf import settings
from django.db import DEFAULT_DB_ALIAS
from django.db.transaction import Atomic

from djanquiltdb.db import DefaultConnectionProxy, connection, connections
from djanquiltdb.postgresql_backend.base import DatabaseWrapper
from djanquiltdb.utils import get_connection_alias, transaction_for_nodes

"""
Both get_connection and atomic are copied from django native functions and altered.
atomic is monkey-patched in in sharding.apps._patch_transactions.
See django.db.transaction for their original.
"""


def get_connection(using=None):
    """
    Get a database connection by name, or the default database connection
    if no name is provided. This is a private API.
    """
    if using is None:
        using = connection
    if isinstance(using, DefaultConnectionProxy) or isinstance(using, DatabaseWrapper):
        return using
    else:
        return connections[using]


class AtomicOnActiveAndPrimaryNodes(ContextDecorator):
    """
    An atomic block on the connection that is active when the block is entered, and on the primary node as well when
    that connection is on another node. ``atomic()`` returns it when it is not given a connection. It chooses the nodes
    each time that it is entered, so a function that it decorates opens its transaction on the nodes of the connection
    that is active when the function is called.
    """

    def __init__(self, savepoint, durable):
        self.savepoint = savepoint
        self.durable = durable
        # The blocks that this object entered and has not left yet, the last one entered last.
        self._entered_blocks = []

    def _recreate_cm(self):
        # Each call of a decorated function enters an object of its own, so that a call inside another call, and a call
        # from another thread, do not share the list of entered blocks.
        return type(self)(self.savepoint, self.durable)

    def block_for_active_connection(self):
        """
        Returns Django's ``Atomic`` when the active connection is on the primary node, and otherwise a
        ``transaction_for_nodes`` of the primary node and the active connection.
        """
        primary_connection_name = settings.QUILT_DB.get('PRIMARY_DB_ALIAS', DEFAULT_DB_ALIAS)
        current_connection = get_connection(None)

        if get_connection_alias(current_connection) == primary_connection_name:
            return Atomic(None, self.savepoint, durable=self.durable)

        return transaction_for_nodes(
            nodes=[primary_connection_name, current_connection], savepoint=self.savepoint, durable=self.durable
        )

    def __enter__(self):
        block = self.block_for_active_connection()
        block.__enter__()
        self._entered_blocks.append(block)

    def __exit__(self, exc_type, exc_value, traceback):
        return self._entered_blocks.pop().__exit__(exc_type, exc_value, traceback)


def atomic(using=None, savepoint=True, durable=False):
    """
    Django's ``atomic``, extended to the node a mirrored write has to reach.

    Naming a connection in ``using`` behaves exactly as Django's does. Without one, the block is on the connection that
    is active when the block is entered, and when that connection is not the ``PRIMARY_DB_ALIAS`` node, the block opens
    a transaction on both that node and the active one, so a write to a mirrored model and one to a sharded model commit
    or roll back together. A decorated function chooses its nodes each time that it is called. Installed over Django's
    own by the app config, so ``django.db.transaction.atomic`` is this function in a sharded project.
    """
    # Bare decorator: @atomic -- although the first argument is called
    # `using`, it's actually the function being decorated.
    if callable(using):
        return atomic(using=None, savepoint=savepoint, durable=durable)(using)

    # Decorator: @atomic(...) or context manager: with atomic(...): ...
    if using:
        # If we specify which node to use, do not cascade with the primary node
        return Atomic(using, savepoint, durable=durable)

    return AtomicOnActiveAndPrimaryNodes(savepoint, durable)
