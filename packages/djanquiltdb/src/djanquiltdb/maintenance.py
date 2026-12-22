"""
Putting shards and mapping objects into maintenance and back, under the exclusive advisory locks that the shared locks
of ``use_shard()`` and ``use_shard_for()`` wait for.

``use_shard()`` takes the shared lock of its shard on the node of the shard, and ``use_shard_for()`` takes the shared
lock of its mapping value on the node where the mapping table is read. Each reads the state once it holds its lock.
Taking the exclusive lock before saving a new state therefore waits until every context that is inside the shard has
left it, and every context that enters later reads the new state. ``move_shard_to_node``, ``move_data_to_shard`` and
``shard_maintenance`` take and release their locks with these functions.
"""

from django.db import connections

from djanquiltdb.utils import shard_lock_key


def acquire_exclusive_lock_of_shard(shard):
    """
    Takes the exclusive advisory lock of ``shard`` on the node of the shard, and waits for it.
    """
    connections[shard.node_name].acquire_advisory_lock(key=shard_lock_key(shard.id), shared=False)


def release_exclusive_lock_of_shard(shard, node_name=None):
    """
    Releases the exclusive advisory lock of ``shard`` on ``node_name``, which is the node of the shard unless it is
    given. A command that saves the shard on another node before it releases the lock, as a move does, names the node
    where it took the lock.
    """
    connections[node_name or shard.node_name].release_advisory_lock(key=shard_lock_key(shard.id), shared=False)


def mapping_value_of(mapping_object):
    """
    Returns the mapping value of ``mapping_object``, as its mapping field stores it. For a foreign key,
    ``serializable_value()`` returns the stored value without reading the related row.
    """
    return mapping_object.serializable_value(type(mapping_object).mapping_field)


def save_state(instance, state, *other_fields):
    """
    Saves ``state`` as the state of ``instance``, a shard or a mapping object, together with ``other_fields``. Both
    models are mirrored, so the row is saved on the primary node.
    """
    instance.state = state
    instance.save(update_fields=['state', *other_fields])


def release_each(releases):
    """
    Calls each callable of ``releases`` in order. When one raises, the others are still called, so that a node that
    cannot be reached does not keep the locks of the other nodes, and the first error is raised afterwards.
    """
    first_error = None

    for release in releases:
        try:
            release()
        except Exception as error:
            if first_error is None:
                first_error = error

    if first_error is not None:
        raise first_error
