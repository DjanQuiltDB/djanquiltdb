import io
from contextlib import redirect_stdout
from unittest import mock

from django.db import connections

from djanquiltdb.router import get_active_connection
from djanquiltdb.shell import leave_shell_shard, switch_shard
from djanquiltdb.utils import State, StateException, create_template_schema, use_shard, use_shard_for
from djanquiltdb_tests import ShardingTransactionTestCase
from example.models import OrganizationShard, Shard


class ShellShardTestMixin:
    """
    Creates three shards on the node 'default': alpha and beta, which are active, and gamma, which is in maintenance.
    The mapping objects acme (1), globex (2) and initech (3) are on alpha, beta and gamma, and are active production
    organizations; slug and is_test_tenant are the lookup field. Each test leaves the shard of the shell at its end.
    """

    def setUp(self):
        super().setUp()

        create_template_schema('default')

        self.alpha = Shard.objects.create(
            alias='alpha', node_name='default', schema_name='alpha_schema', state=State.ACTIVE
        )
        self.beta = Shard.objects.create(
            alias='beta', node_name='default', schema_name='beta_schema', state=State.ACTIVE
        )
        self.gamma = Shard.objects.create(
            alias='gamma', node_name='default', schema_name='gamma_schema', state=State.MAINTENANCE
        )

        OrganizationShard.objects.create(shard=self.alpha, organization_id=1, slug='acme', state=State.ACTIVE)
        OrganizationShard.objects.create(shard=self.beta, organization_id=2, slug='globex', state=State.ACTIVE)
        OrganizationShard.objects.create(shard=self.gamma, organization_id=3, slug='initech', state=State.ACTIVE)

        self.connection_before = get_active_connection()
        # The flush that ends a TransactionTestCase refuses a shard in maintenance. Cleanups run in reverse order, so
        # the shell leaves its shard first.
        self.addCleanup(Shard.objects.update, state=State.ACTIVE)
        self.addCleanup(leave_shell_shard)

    def active_shard_id(self):
        """
        Returns the id of the shard that is active on this thread, or None when no shard is.
        """
        return getattr(get_active_connection(), 'shard_id', None)

    def count_shared_advisory_locks(self):
        """
        Returns the number of shared advisory locks that the session of the node 'default' holds.
        """
        with connections['default'].cursor() as cursor:
            cursor.execute(
                'SELECT count(*) FROM pg_locks WHERE locktype = %s AND mode = %s AND pid = pg_backend_pid()',
                ['advisory', 'ShareLock'],
            )
            return cursor.fetchone()[0]


class SwitchShardTestCase(ShellShardTestMixin, ShardingTransactionTestCase):
    def test_lookup_value(self):
        """
        Case: Call switch_shard('acme').
        Expected: The shell is in alpha, the shard of the mapping object whose slug is acme.
        """
        switch_shard('acme')

        self.assertEqual(self.active_shard_id(), self.alpha.id)

    def test_lookup_value_of_several_fields(self):
        """
        Case: Add a test organization with the slug acme on beta, and call switch_shard(('acme', True)), then
              switch_shard({'slug': 'acme'}).
        Expected: The shell is in beta, the shard of the test organization, and then in alpha, the shard of the
                  production one, because is_test_tenant is False when it is not given.
        """
        OrganizationShard.objects.create(shard=self.beta, organization_id=4, slug='acme', is_test_tenant=True)

        switch_shard(('acme', True))
        self.assertEqual(self.active_shard_id(), self.beta.id)

        switch_shard({'slug': 'acme'})
        self.assertEqual(self.active_shard_id(), self.alpha.id)

    def test_shard_alias(self):
        """
        Case: Call switch_shard(shard='beta').
        Expected: The shell is in beta.
        """
        switch_shard(shard='beta')

        self.assertEqual(self.active_shard_id(), self.beta.id)

    def test_mapping_value(self):
        """
        Case: Call switch_shard(mapping=2).
        Expected: The shell is in beta, the shard of the mapping value 2.
        """
        switch_shard(mapping=2)

        self.assertEqual(self.active_shard_id(), self.beta.id)

    def test_switching_leaves_the_shard_that_the_shell_was_in(self):
        """
        Case: Call switch_shard('acme'), then switch_shard('globex'), then switch_shard().
        Expected: After each switch to a shard, the session holds two shared locks, those of one mapping value and one
                  shard, because the shell leaves the shard that it was in. After switch_shard(), the session holds no
                  shared locks, and the active connection is the one from before the first switch.
        """
        switch_shard('acme')
        self.assertEqual(self.count_shared_advisory_locks(), 2)

        switch_shard('globex')
        self.assertEqual(self.count_shared_advisory_locks(), 2)
        self.assertEqual(self.active_shard_id(), self.beta.id)

        switch_shard()
        self.assertEqual(self.count_shared_advisory_locks(), 0)
        self.assertEqual(get_active_connection(), self.connection_before)

    def test_a_value_that_matches_nothing_leaves_the_shell_where_it_is(self):
        """
        Case: Call switch_shard('acme'), then switch_shard('hooli'), a slug that no mapping object has, and
              switch_shard(shard='delta'), an alias that no shard has.
        Expected: Both raise the DoesNotExist of their model, and the shell stays in alpha.
        """
        switch_shard('acme')

        with self.assertRaises(OrganizationShard.DoesNotExist):
            switch_shard('hooli')

        with self.assertRaises(Shard.DoesNotExist):
            switch_shard(shard='delta')

        self.assertEqual(self.active_shard_id(), self.alpha.id)

    def test_a_shard_in_maintenance_leaves_the_shell_where_it_is(self):
        """
        Case: Call switch_shard('acme'), then switch_shard('initech'), switch_shard(shard='gamma') and
              switch_shard(mapping=3), which all name gamma, a shard in maintenance.
        Expected: Each raises StateException, and the shell stays in alpha with its two shared locks.
        """
        switch_shard('acme')

        with self.assertRaises(StateException):
            switch_shard('initech')

        with self.assertRaises(StateException):
            switch_shard(shard='gamma')

        with self.assertRaises(StateException):
            switch_shard(mapping=3)

        self.assertEqual(self.active_shard_id(), self.alpha.id)
        self.assertEqual(self.count_shared_advisory_locks(), 2)

    def test_a_mapping_object_in_maintenance_leaves_the_shell_where_it_is(self):
        """
        Case: Put globex, whose shard beta is active, into maintenance, and call switch_shard('acme'), then
              switch_shard('globex').
        Expected: StateException, and the shell stays in alpha with its two shared locks.
        """
        OrganizationShard.objects.filter(slug='globex').update(state=State.MAINTENANCE)
        switch_shard('acme')

        with self.assertRaises(StateException):
            switch_shard('globex')

        self.assertEqual(self.active_shard_id(), self.alpha.id)
        self.assertEqual(self.count_shared_advisory_locks(), 2)

    def test_a_shard_that_a_move_locks_after_the_check_leaves_the_shell_in_no_shard_with_a_warning(self):
        """
        Case: Call switch_shard('acme'), then switch_shard('globex'), while a move command takes the lock of beta after
              switch_shard() read that beta is active, so that taking the lock of the shard raises StateException.
        Expected: A warning that says that the shell is in no shard, and then the StateException. The shell has left
                  alpha: the active connection is the one from before the first switch, and the session holds no
                  shared locks.
        """
        switch_shard('acme')
        error = StateException('Shard beta is locked by a move command, which puts the shard in maintenance', 'M')
        output = io.StringIO()

        with (
            mock.patch.object(use_shard_for, 'take_lock_of_shard_without_waiting', side_effect=error),
            redirect_stdout(output),
        ):
            with self.assertRaises(StateException):
                switch_shard('globex')

        self.assertIn('WARNING', output.getvalue())
        self.assertIn('NO shard', output.getvalue())
        self.assertIn('schema alpha_schema on node default', output.getvalue())
        self.assertEqual(get_active_connection(), self.connection_before)
        self.assertEqual(self.count_shared_advisory_locks(), 0)

    def test_a_shard_that_a_move_locks_after_the_check_from_no_shard_has_no_warning(self):
        """
        Case: Call switch_shard('globex') while the shell is in no shard, and a move command takes the lock of beta
              after switch_shard() read that beta is active.
        Expected: The StateException without a warning, because the shell left no shard, and the shell is in no shard.
        """
        error = StateException('Shard beta is locked by a move command, which puts the shard in maintenance', 'M')
        output = io.StringIO()

        with (
            mock.patch.object(use_shard_for, 'take_lock_of_shard_without_waiting', side_effect=error),
            redirect_stdout(output),
        ):
            with self.assertRaises(StateException):
                switch_shard('globex')

        self.assertEqual(output.getvalue(), '')
        self.assertEqual(get_active_connection(), self.connection_before)

    def test_switching_inside_another_use_shard_leaves_the_shell_where_it_is(self):
        """
        Case: Call switch_shard('acme'), then switch_shard('globex') inside `with use_shard(beta)`.
        Expected: RuntimeError. After the block, the shell is in alpha and holds the two shared locks of alpha.
        """
        switch_shard('acme')

        with use_shard(self.beta):
            with self.assertRaisesMessage(RuntimeError, 'another use_shard() or use_shard_for() is entered'):
                switch_shard('globex')

        self.assertEqual(self.active_shard_id(), self.alpha.id)
        self.assertEqual(self.count_shared_advisory_locks(), 2)

    def test_switching_inside_another_use_shard_from_no_shard(self):
        """
        Case: Call switch_shard('acme') inside `with use_shard(beta)`, while the shell is in no shard.
        Expected: RuntimeError. After the block, the active connection is the one from before, and the session holds
                  no shared locks.
        """
        with use_shard(self.beta):
            with self.assertRaisesMessage(RuntimeError, 'another use_shard() or use_shard_for() is entered'):
                switch_shard('acme')

        self.assertEqual(get_active_connection(), self.connection_before)
        self.assertEqual(self.count_shared_advisory_locks(), 0)

    def test_ignore_maintenance_enters_a_shard_in_maintenance_once_the_risks_are_acknowledged(self):
        """
        Case: Call switch_shard('initech', ignore_maintenance=True), and type YES.
        Expected: The warning is written, and the shell is in gamma.
        """
        output = io.StringIO()

        with mock.patch('builtins.input', return_value='YES'), redirect_stdout(output):
            switch_shard('initech', ignore_maintenance=True)

        self.assertIn('WARNING', output.getvalue())
        self.assertEqual(self.active_shard_id(), self.gamma.id)

    def test_ignore_maintenance_needs_yes_in_capital_letters(self):
        """
        Case: Call switch_shard('acme'), then switch_shard('initech', ignore_maintenance=True), and type yes.
        Expected: The shell stays in alpha.
        """
        switch_shard('acme')

        with mock.patch('builtins.input', return_value='yes'), redirect_stdout(io.StringIO()):
            switch_shard('initech', ignore_maintenance=True)

        self.assertEqual(self.active_shard_id(), self.alpha.id)

    def test_more_than_one_target(self):
        """
        Case: Call switch_shard('acme', shard='beta').
        Expected: ValueError, and the shell is in no shard.
        """
        with self.assertRaisesMessage(ValueError, 'not more than one'):
            switch_shard('acme', shard='beta')

        self.assertEqual(get_active_connection(), self.connection_before)
