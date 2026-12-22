"""
Enters and leaves the shard of the ``shell`` command. The command enters the shard that its options name before the
shell starts, and
``switch_shard()``, which the shell imports automatically, moves the shell to another shard. The shell is in one shard
at a time: entering another shard leaves the one that the shell was in first, so that the shell holds the locks of one
shard only.
"""

from djanquiltdb.router import get_active_connection
from djanquiltdb.utils import (
    get_shard_class,
    get_shard_for,
    public_schema_alias_for_reading,
    use_shard,
    use_shard_for,
)

IGNORE_MAINTENANCE_WARNING = (
    'WARNING: you are about to enter a shard regardless of whether it or its mapping object is in maintenance. A shard '
    'is in maintenance while move_shard_to_node or move_data_to_shard copies, checks or deletes its data, and while '
    'the shard_maintenance command keeps its tenants out. What you write in such a shard can be lost when a move '
    'deletes the data that it copied, or can change data that a move has already checked. Make sure that no move is '
    'running on this shard.'
)

LEFT_SHARD_WITHOUT_ENTERING_WARNING = (
    '\nWARNING: the shell left the shard in schema {schema_name} on node {node_name}, and could not enter the shard '
    'that you named. The shell is now in NO shard: your queries run on the public schema. Call switch_shard() again '
    'to enter a shard.\n'
)

# The use_shard or use_shard_for context of the shard that the shell is in, or None while it is in no shard.
entered_shell_context = None


def acknowledges_the_risks_of_ignoring_maintenance(write):
    """
    Writes the warning about entering a shard in maintenance with ``write``, and returns whether the answer is exactly
    ``YES``. Nothing skips this question.
    """
    write(IGNORE_MAINTENANCE_WARNING)
    return input('Type YES in capital letters to acknowledge these risks and enter the shard: ') == 'YES'


def check_that_one_target_is_given(lookup, shard, mapping):
    """
    Raises ValueError when more than one of ``lookup``, ``shard`` and ``mapping`` is given.
    """
    if sum(target is not None for target in (lookup, shard, mapping)) > 1:
        raise ValueError('Give a lookup value, a shard alias or a mapping value, not more than one.')


def build_shell_context(lookup=None, *, shard=None, mapping=None, ignore_maintenance=False):
    """
    Returns the context that enters the shard of ``lookup``, a lookup value, ``shard``, a shard alias, or ``mapping``,
    a mapping value, without entering it, or None when none of them is given. Reads the shard registry or the mapping
    table, so that a value that matches nothing raises the DoesNotExist of its model, and a shard or mapping object in
    maintenance raises StateException, before the shell leaves the shard that it is in. With ``ignore_maintenance``,
    the context enters a shard in maintenance too.
    """
    check_that_one_target_is_given(lookup, shard, mapping)
    active_only = not ignore_maintenance

    if shard is not None:
        shard_class = get_shard_class()
        shard_object = shard_class.objects.using(public_schema_alias_for_reading(shard_class)).get(alias=shard)
        return use_shard(shard_object, active_only_schemas=active_only)

    if mapping is not None:
        get_shard_for(mapping, active_only=active_only)
        return use_shard_for(mapping, active_only_schemas=active_only)

    if lookup is not None:
        get_shard_for(lookup=lookup, active_only=active_only)
        return use_shard_for(lookup=lookup, active_only_schemas=active_only)

    return None


def check_that_no_other_use_shard_is_entered():
    """
    Raises RuntimeError when a use_shard or use_shard_for context other than the one that the shell entered is the
    active context. Leaving the shard of the shell under such a context would leave the contexts out of order: when the
    other context is left, it makes the shard that the shell left the active connection again, without its locks.
    """
    active_connection = get_active_connection()

    if entered_shell_context is not None:
        other_context_is_entered = active_connection is not entered_shell_context.options
    else:
        other_context_is_entered = getattr(active_connection, 'use_shard', False)

    if other_context_is_entered:
        raise RuntimeError(
            'switch_shard() cannot move the shell while another use_shard() or use_shard_for() is entered. Leave it '
            'first.'
        )


def enter_shell_context(context):
    """
    Leaves the shard that the shell is in, and enters ``context``, unless it is None. When entering ``context`` raises,
    the shell is in no shard.
    """
    global entered_shell_context

    leave_shell_shard()

    if context is not None:
        context.enable()
        entered_shell_context = context


def leave_shell_shard():
    """
    Leaves the shard that the shell is in, if it is in one, and releases its locks.
    """
    global entered_shell_context

    context, entered_shell_context = entered_shell_context, None

    if context is not None:
        context.disable()


def switch_shard(lookup=None, *, shard=None, mapping=None, ignore_maintenance=False):
    """
    Moves the shell to the shard of ``lookup``, a lookup value such as a slug, of ``shard``, a shard alias, or of
    ``mapping``, a mapping value. Without any of them, it moves the shell out of its shard, to the public schema. When
    the lookup field has several fields, ``lookup`` is a tuple or a dict, as ``use_shard_for(lookup=...)`` takes it.

    The shell leaves the shard that it was in first, and releases its locks, so that it holds the locks of one shard
    at a time. A value that matches nothing raises the DoesNotExist of its model, and a shard or mapping object in
    maintenance raises StateException. The shell then stays where it is. It raises RuntimeError while a use_shard or
    use_shard_for context of your own is entered, and the shell stays where it is too: leave that context first.

    A move command or ``shard_maintenance on`` can take the lock of the shard after this function reads that the shard
    is active, and before the shell enters it. Entering the shard then raises StateException after the shell has left
    the shard that it was in, so the shell is in no shard: its queries run on the public schema. This function then
    prints a warning that says so before it raises the error.

    With ``ignore_maintenance``, it enters a shard that is in maintenance too, once you type ``YES`` to acknowledge the
    risks that it describes. Any other answer leaves the shell where it is.

    :Example:
        .. code-block:: python

            switch_shard('acme')  # The shard of the tenant whose lookup value is acme
            switch_shard(('acme', True))  # With the lookup field ('slug', 'is_test_tenant'): the test tenant acme
            switch_shard(shard='north')  # The shard whose alias is north
            switch_shard(mapping=17)  # The shard of the mapping value 17
            switch_shard()  # The public schema
    """
    check_that_no_other_use_shard_is_entered()
    context = build_shell_context(lookup, shard=shard, mapping=mapping, ignore_maintenance=ignore_maintenance)

    if ignore_maintenance and context is not None and not acknowledges_the_risks_of_ignoring_maintenance(print):
        print('The shell stays where it is.')  # noqa: T201
        return

    previous_context = entered_shell_context

    try:
        enter_shell_context(context)
    except BaseException:
        if previous_context is not None:
            options = previous_context.options
            print(  # noqa: T201
                LEFT_SHARD_WITHOUT_ENTERING_WARNING.format(node_name=options.node_name, schema_name=options.schema_name)
            )
        raise
