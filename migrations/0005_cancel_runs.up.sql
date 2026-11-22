-- A run can be cancelled. Cancelling ends every task that has not finished, so
-- terminal is now ('completed','dead','cancelled'). 'cancelled' is kept apart
-- from 'dead' because the two mean different things to the rest of the system:
-- a dead task failed and can be replayed by hand, and a dispatch for it is a
-- duplicate worth dead-lettering; a cancelled task was stopped on purpose, and
-- a dispatch still in the queue for it is expected and simply dropped.
--
-- ADD VALUE may run inside the migration's transaction, but the new value
-- cannot be used until that transaction commits, so nothing here uses it.
ALTER TYPE task_status ADD VALUE IF NOT EXISTS 'cancelled';
ALTER TYPE run_status  ADD VALUE IF NOT EXISTS 'cancelled';
