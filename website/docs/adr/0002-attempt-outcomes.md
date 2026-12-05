# ADR 0002: Ownership of an attempt's outcome

Status: Accepted

Date: 2026-12-05

A worker can finish at the same time as its watchdog fires, a user cancels the
job, or shutdown resets the claim. The worker can also lose confirmation of a
write that committed. Each claim must end with one durable outcome and consume
at most one charge against the retry budget. Letting independent callers race
to write the outcome leaves them free to charge twice or record different
reasons for the same failure.

## Local ownership

One `Attempts` per node opens an `Attempt` for each claim. The executor,
watchdog and cancel relay reach the same registry through the node's
`JobTimeoutHandler`. Registration follows successful scheduling of the
watchdog timers. Completing the future removes only its own attempt. A hard
timer survives completion when the cooperative worker has handed the timeout
back to the watchdog.

A committed user cancel requests a cooperative stop from every local attempt
with the job UUID. The relay also polls for cancellations from other nodes. It
takes a snapshot of eligible IDs, reads their statuses, then delivers each
cancel to the attempts currently registered for that ID. Each attempt has its
own in-memory cancellation identity and a claim sequence that fences its store
writes. A missed fence supersedes that claim. Shutdown or a watchdog takeover
also revokes the worker's authority to finish its outstanding writes.

The attempt monitor protects timeout ownership and cancellation completion.
The worker can claim an unclaimed timeout, then hand it back if the watchdog
has yet to pass. A watchdog that finds the worker already handling the timeout
records that it passed and leaves the worker responsible. A watchdog that
claims the timeout revokes that worker before marking the UUID and canceling
the future. The mark lets workers attribute an interrupt. It lasts through the
checkpoint flush and the first transition attempt, or until the release
executor refuses the task during shutdown. Overlapping claims share the mark,
so either watchdog can clear it. Deferred retries retain their claim ownership.

A watchdog that discovers a durable cancel leaves a running worker to record
it and release the business-key hold. If the worker has ended, the caller
that claims cancellation completion records the history and releases the
hold. With no worker yet, the watchdog may release the hold once body entry is
closed. The release still runs if recording history fails.

## Locks and runner lifetime

Store reads, fenced writes, checkpoint flushes, cancellation callbacks and
release calls run outside the attempt monitor. A current-claim check rechecks
local supersession after the store read. Holding the monitor during a store
call would make revocation wait on the database. A write already in flight
uses its store fence. Revocation suppresses the worker's next owed write.

A separate interrupt gate serializes body entry and exit with
`Future.cancel(mayInterruptIfRunning)`. This keeps an interrupt from reaching
the worker after it has left the body and started persisting its outcome.
Shutdown can hold the submission lock while entering the gate.
`Future.cancel` can call `done` synchronously inside it. The attempt monitor
is free across that call, and registry updates never acquire the submission
lock. A future canceled before the runner starts can release its slot in
`done`. Once a runner starts, the executor counts it as active until it
physically exits, even if cancellation has already completed its future.

## Subsequent steps

Step 5a of [issue 489](https://github.com/ratchet-run/ratchet/issues/489)
establishes local ownership. Step 5b moves outcome decisions and missed-write
classification, including confirmation of a success whose commit result is
unknown. The resource-limit check and the write that parks a job stay together
under the store lock. Step 5c moves retries of owed writes. The existing
claim fences, retry rules, release drains and completion transactions apply
throughout those moves.

Step 6 puts the charge and reschedule for every retry in one completion
transaction, locking the batch parent first. It follows the SQL store's
Terminal move in [issue 499](https://github.com/ratchet-run/ratchet/issues/499)
and requires verification on all five supported servers.
