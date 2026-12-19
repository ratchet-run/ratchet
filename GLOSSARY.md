# Ratchet

Ratchet is a job scheduler that keeps its queue in the application's own database. This glossary covers running a job (claims, attempts and how an attempt ends), resource limits, the keys the scheduler stores and matches, and the stores that hold the queue.

## Running a job

**Claim**:
A node's exclusive right to run one job, numbered by a claim sequence that grows each time the job is claimed again.
_Avoid_: lease, lock

**Attempt**:
One run of a job's body under one claim, from the moment the node takes the claim until the attempt's outcome is durable.
_Avoid_: try, run

**Outcome**:
How an attempt ended: succeeded, continued, retry scheduled, failed, canceled, released without a charge, or superseded. An attempt that keeps ownership through completion has exactly one durable outcome. A superseded attempt cannot persist an outcome of its own.
_Avoid_: result (the job's return value), status (the job's stored state)

**Charge**:
Counting an attempt against the job's retry budget. An attempt is charged at most once, and an attempt released without a charge leaves the budget untouched.
_Avoid_: increment, bump

**Fenced write**:
A store write that names the claim it belongs to and is refused once the job has moved on to a newer claim.
_Avoid_: guarded write, CAS write

**Missed write**:
A fenced write that did not land as written, because a cancel or a newer claim got there first or because its commit result is unknown.
_Avoid_: failed write (a store error is not a miss)

**Superseded**:
The outcome of an attempt whose claim was taken over or revoked before it could commit an outcome of its own.
_Avoid_: stale, orphaned (an orphan is an attempt on a node that died)

**Owed write**:
A write an attempt must still land after its outcome is decided, such as the outcome write after a store failure or the release of its claim. The worker retries until the write lands, the claim is gone, the node stops, or the watchdog revokes the attempt. The job timeout does not end the wait for a success write. After revocation the timeout owner can finish the write, and orphan recovery or restart handles an outcome left outstanding.
_Avoid_: pending write, deferred write

**Watchdog**:
The node's timer that ends an attempt which runs past its hard timeout.
_Avoid_: reaper

## Resource limits

**Resource limit**:
The most attempts that may run at once under one resource name.
_Avoid_: semaphore, concurrency cap, quota

**Permit**:
A claim's place under a resource limit. It belongs to that one claim and is held until the claim's body has exited, even if the job has already ended.
_Avoid_: slot, lock, lease

**Parked**:
Released without a charge because the job's resource limit was full. The job waits in line for a permit and is woken when one frees up.
_Avoid_: at capacity, throttled

## Keys

**Key**:
A string supplied by a caller or a node that the scheduler stores and later matches, such as a business key, tag, node id, lock name or signal key. Each kind of key has one rule that decides whether a supplied string is valid and what its normal form is.
_Avoid_: string key, identifier

**Normal form**:
The one spelling of a key that the scheduler stores and compares. Two keys are the same key exactly when their normal forms are equal, so different Unicode spellings of the same text are different keys.
_Avoid_: canonical form, normalized key (when Unicode normalization is meant)

**Node id**:
The stable name of one scheduler node, unique among the live nodes of a cluster.
_Avoid_: node identity (that is its wire form), worker id

**Node identity**:
The form of a node id that travels in cluster wake-ups: the node id itself when it is already safe to send, and an encoding of it otherwise.
_Avoid_: wire id, node id (on the wire)

**Node tag filter**:
The tags a node requires or excludes when it claims jobs. Its tags follow the same rule as a job's tags.
_Avoid_: worker tags, affinity tags

## Storing jobs

**Store**:
The database that holds a deployment's job queue, together with the Ratchet adapter that reads and writes it. A deployment has exactly one store.
_Avoid_: backend, repository, persistence layer

**SQL store**:
The store for a relational database, specialised for each supported database by a dialect. MongoDB has a store of its own.
_Avoid_: JPA store, relational backend

**Dialect**:
The part of the SQL store that belongs to one database: how it encodes values, the SQL it writes differently, and the operations it runs its own way. Ratchet has four: MySQL, PostgreSQL, Oracle and SQL Server.
_Avoid_: vendor, flavour, driver
