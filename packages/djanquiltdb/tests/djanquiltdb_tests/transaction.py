from unittest import mock

from django.db import transaction
from django.test import SimpleTestCase, TestCase, override_settings

from djanquiltdb.db import connection, connections
from djanquiltdb.transaction import atomic, get_connection
from djanquiltdb.utils import State, create_template_schema, transaction_for_every_node, use_shard
from djanquiltdb_tests import ShardingTestCase, ShardingTransactionTestCase
from example.models import Organization, Shard


@mock.patch('djanquiltdb.transaction.Atomic')
@mock.patch('djanquiltdb.transaction.transaction_for_nodes')
class AtomicTestCase(SimpleTestCase):
    def test_default_node(self, mock_transaction_for_nodes, mock_atomic):
        """
        Case: Call atomic from a default connection, and the default is also the primary.
        Expected: transaction_for_nodes not called. Just the normal Atomic.
        """
        with use_shard(node_name='default', schema_name='public'):
            atomic(using=None, savepoint=True)

        self.assertFalse(mock_transaction_for_nodes.called)
        mock_atomic.assert_called_once_with(None, True, durable=False)

    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard', 'PRIMARY_DB_ALIAS': 'other'})
    def test_primary_node_sharded(self, mock_transaction_for_nodes, mock_atomic):
        """
        Case: Call atomic from a sharded context that is not the same as the primary.
        Expected: transaction_for_nodes called for both the primary and the current connection.
        """
        with use_shard(node_name='default', schema_name='public') as env:
            atomic(using=None, savepoint=True)

            mock_transaction_for_nodes.assert_called_once_with(
                nodes=['other', env.connection], savepoint=True, durable=False
            )
            self.assertFalse(mock_atomic.called)

    @override_settings(QUILT_DB={'SHARD_CLASS': 'example.models.Shard', 'PRIMARY_DB_ALIAS': 'other'})
    def test_primary_node(self, mock_transaction_for_nodes, mock_atomic):
        """
        Case: Call atomic from the default connection, which is not the same as the primary.
        Expected: transaction_for_nodes called for both the primary and the current connection.
        """
        atomic(using=None, savepoint=True)

        mock_transaction_for_nodes.assert_called_once_with(nodes=['other', connection], savepoint=True, durable=False)
        self.assertFalse(mock_atomic.called)

    def test_non_primary_node_sharded(self, mock_transaction_for_nodes, mock_atomic):
        """
        Case: Call atomic from a non-primary connection from a sharded context.
        Expected: transaction_for_nodes called for both the primary and the current connection.
        """
        with use_shard(node_name='other', schema_name='public') as env:
            atomic(using=None, savepoint=True)

            mock_transaction_for_nodes.assert_called_once_with(
                nodes=['default', env.connection], savepoint=True, durable=False
            )
            self.assertFalse(mock_atomic.called)

    def test_using_sharded(self, mock_transaction_for_nodes, mock_atomic):
        """
        Case: Call atomic for a non-primary connection sharded context, and provide a `using` argument.
        Expected: transaction_for_nodes not called. Just the normal Atomic.
        """
        with use_shard(node_name='other', schema_name='public'):
            atomic(using='other', savepoint=True)

        self.assertFalse(mock_transaction_for_nodes.called)
        mock_atomic.assert_called_once_with('other', True, durable=False)

    def test_using(self, mock_transaction_for_nodes, mock_atomic):
        """
        Case: Call atomic for a non-primary connection, and provide a `using` argument.
        Expected: transaction_for_nodes not called. Just the normal Atomic.
        """
        atomic(using='other', savepoint=True)

        self.assertFalse(mock_transaction_for_nodes.called)
        mock_atomic.assert_called_once_with('other', True, durable=False)

    def test_callable(self, mock_transaction_for_nodes, mock_atomic):
        """
        Case: Call atomic with a function as using argument.
        Expected: atomic calls itself with using=None, and normal behavior resumes.
        """

        def some_function():
            pass

        with self.subTest('From a sharded context'):
            mock_transaction_for_nodes.reset_mock()
            mock_atomic.reset_mock()

            with use_shard(node_name='other', schema_name='public') as env:
                atomic(some_function)

                mock_transaction_for_nodes.assert_called_once_with(
                    nodes=['default', env.connection], savepoint=True, durable=False
                )
                self.assertFalse(mock_atomic.called)

        with self.subTest('Not in a sharded context'):
            mock_transaction_for_nodes.reset_mock()
            mock_atomic.reset_mock()

            atomic(some_function)

            self.assertFalse(mock_transaction_for_nodes.called)
            mock_atomic.assert_called_once_with(None, True, durable=False)


class GetConnectionTestCase(TestCase):
    def test_no_context(self):
        """
        Case: Call get_connection without using or context and the primary is just 'default'
        Expected: 'default' connection returned.
        """
        self.assertEqual(get_connection(using=None), connections['default'])

    def test_conext(self):
        """
        Case: Call get_connection with context for 'other'.
        Expected: 'other' connection returned.
        """
        with use_shard(node_name='other', schema_name='public'):
            # We get a DatabaseWrapper returned. Which is difficult to compare.
            self.assertEqual(get_connection(using=None).db_alias.node_name, 'other')

    def test_using_argument(self):
        """
        Case: Call get_connection with providing using as argument
        Expected: Suggested connection returned.
        """
        with self.subTest('string as argument'):
            self.assertEqual(get_connection(using='other').alias, 'other')

        with self.subTest('DatabaseWrapper as argument'):
            self.assertEqual(get_connection(using=connections['other']).alias, 'other')


class NestedAtomicOnAnotherNodeTestCase(ShardingTransactionTestCase):
    def setUp(self):
        super().setUp()

        create_template_schema('default')
        create_template_schema('other')
        self.other_shard = Shard.objects.create(
            alias='other', node_name='other', schema_name='test_other_schema', state=State.ACTIVE
        )

    def test_nested_blocks_enter_and_exit(self):
        """
        Case: Nest two transaction.atomic() blocks inside use_shard() of a shard on another node than the primary node.
        Expected: Both blocks are entered and left without an error, and the row that the inner block creates is
                  committed.
        """
        with use_shard(self.other_shard):
            with transaction.atomic():
                with transaction.atomic():
                    Organization.objects.create(name='Seafarer')

            self.assertTrue(Organization.objects.filter(name='Seafarer').exists())

    def test_rolling_back_the_inner_block_keeps_the_rows_of_the_outer_block(self):
        """
        Case: Inside use_shard() of a shard on another node than the primary node, the outer transaction.atomic() block
              creates a sharded row, and the inner block creates another one and raises. The exception is caught
              between the two blocks.
        Expected: Only the row of the outer block exists.
        """
        with use_shard(self.other_shard):
            with transaction.atomic():
                Organization.objects.create(name='Seafarer')

                with self.assertRaises(ValueError):
                    with transaction.atomic():
                        Organization.objects.create(name='Mariner')
                        raise ValueError()

            self.assertTrue(Organization.objects.filter(name='Seafarer').exists())
            self.assertFalse(Organization.objects.filter(name='Mariner').exists())

    def test_rolling_back_the_inner_block_rolls_back_the_primary_node_too(self):
        """
        Case: Inside use_shard() of a shard on another node than the primary node, the outer transaction.atomic() block
              creates a shard, and the inner block creates another shard and raises. The router sends the writes of
              the Shard model to the primary node. The exception is caught between the two blocks.
        Expected: Only the shard of the outer block exists on the primary node.
        """
        with use_shard(self.other_shard):
            with transaction.atomic():
                Shard.objects.create(alias='Windswept Wastes', node_name='default', schema_name='wastes', state='A')

                with self.assertRaises(ValueError):
                    with transaction.atomic():
                        Shard.objects.create(alias='Sunken Sea', node_name='default', schema_name='sunken', state='A')
                        raise ValueError()

        with use_shard(node_name='default', schema_name='public'):
            self.assertTrue(Shard.objects.filter(alias='Windswept Wastes').exists())
            self.assertFalse(Shard.objects.filter(alias='Sunken Sea').exists())

    def test_an_inner_block_commits_in_the_shard_when_the_outer_block_was_opened_before_use_shard(self):
        """
        Case: Open transaction.atomic() on the primary node, and inside it, enter use_shard() of a shard on another node
              than the primary node and a transaction.atomic() block that creates a sharded row. The outer block raises
              after the inner block exits.
        Expected: The row stays, because the inner block is the outermost block on the node of the shard and commits
                  there when it exits, and the outer block rolls back the primary node only.
        """
        with self.assertRaises(ValueError):
            with transaction.atomic():
                with use_shard(self.other_shard), transaction.atomic():
                    Organization.objects.create(name='Seafarer')

                raise ValueError()

        with use_shard(self.other_shard):
            self.assertTrue(Organization.objects.filter(name='Seafarer').exists())

    def test_durable_block_inside_another_block_raises(self):
        """
        Case: Enter transaction.atomic(durable=True) inside another transaction.atomic(), inside use_shard() of a shard
              on another node than the primary node.
        Expected: RuntimeError, because a durable block refuses to be nested.
        """
        with use_shard(self.other_shard):
            with transaction.atomic():
                with self.assertRaisesMessage(RuntimeError, 'A durable atomic block cannot be nested'):
                    with transaction.atomic(durable=True):
                        pass

    def test_transaction_for_every_node_inside_another_block_raises(self):
        """
        Case: Enter transaction_for_every_node() inside transaction.atomic(), inside use_shard() of a shard on another
              node than the primary node.
        Expected: RuntimeError, because transaction_for_every_node() is durable.
        """
        with use_shard(self.other_shard):
            with transaction.atomic():
                with self.assertRaisesMessage(RuntimeError, 'A durable atomic block cannot be nested'):
                    with transaction_for_every_node():
                        pass


class NestedAtomicOnAnotherNodeInsideTestCaseTestCase(ShardingTestCase):
    """
    TestCase runs each test inside an atomic block of its own, so the outermost transaction.atomic() of a test is nested
    in that block.
    """

    def setUp(self):
        super().setUp()

        create_template_schema('other')
        self.other_shard = Shard.objects.create(
            alias='other', node_name='other', schema_name='test_other_schema', state=State.ACTIVE
        )

    def test_nested_blocks_enter_and_exit(self):
        """
        Case: Inside a TestCase, nest two transaction.atomic() blocks inside use_shard() of a shard on another node than
              the primary node.
        Expected: Both blocks are entered and left without an error.
        """
        with use_shard(self.other_shard):
            with transaction.atomic():
                with transaction.atomic():
                    Organization.objects.create(name='Seafarer')

            self.assertTrue(Organization.objects.filter(name='Seafarer').exists())
