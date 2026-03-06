# BullMQ Job States & Transitions — Complete Research

## Table of Contents

1. [Job States](#job-states)
2. [Redis Data Structures](#redis-data-structures)
3. [State Diagram](#state-diagram)
4. [Adding Jobs — Routing Logic](#adding-jobs--routing-logic)
5. [State Transitions In Detail](#state-transitions-in-detail)
6. [Pause / Resume](#pause--resume)
7. [Delayed Jobs](#delayed-jobs)
8. [Prioritized Jobs](#prioritized-jobs)
9. [Rate Limiting](#rate-limiting)
10. [Parent-Child (Flows)](#parent-child-flows)
11. [Stalled Jobs](#stalled-jobs)
12. [Deduplication](#deduplication)
13. [Repeatable / Job Schedulers](#repeatable--job-schedulers)
14. [Job Removal & Retention](#job-removal--retention)
15. [FAQ — Common Questions Answered](#faq--common-questions-answered)
16. [Lua Script Reference](#lua-script-reference)

---

## Job States

Defined in `src/types/job-type.ts`:

| State | Redis Structure | Description |
|---|---|---|
| `waiting` | LIST (`wait` or `paused`) | Ready to be picked up by a worker |
| `delayed` | ZSET (`delayed`) | Scheduled for future processing |
| `prioritized` | ZSET (`prioritized`) | Waiting with priority ordering |
| `active` | LIST (`active`) | Currently being processed by a worker |
| `waiting-children` | ZSET (`waiting-children`) | Waiting for child jobs to complete |
| `completed` | ZSET (`completed`) | Finished successfully |
| `failed` | ZSET (`failed`) | Processing failed |

There is no separate "paused" state for individual jobs. Paused is a **queue-level** property. When a queue is paused, the `wait` list is renamed to `paused`. Jobs in the `paused` list still report their state as `waiting` conceptually, but `getState()` checks both lists.

---

## Redis Data Structures

All keys are prefixed with `bull:<queueName>:` (configurable).

### State Containers

| Key | Type | Score/Order | Purpose |
|---|---|---|---|
| `wait` | LIST | FIFO (LPUSH) or LIFO (RPUSH) | Jobs ready for processing |
| `paused` | LIST | same as wait | Jobs ready but queue is paused |
| `active` | LIST | RPOPLPUSH from wait | Jobs currently being processed |
| `delayed` | ZSET | `(timestamp_ms + delay) * 0x1000 + offset` | Future-scheduled jobs |
| `prioritized` | ZSET | `priority * 0x100000000 + counter` | Priority-ordered jobs |
| `waiting-children` | ZSET | timestamp | Jobs waiting on child completion |
| `completed` | ZSET | finish timestamp | Successfully completed jobs |
| `failed` | ZSET | failure timestamp | Failed jobs |

### Per-Job Keys

| Key | Type | Purpose |
|---|---|---|
| `<prefix><jobId>` | HASH | Job data (name, data, opts, timestamps, etc.) |
| `<prefix><jobId>:lock` | STRING | Lock token held by processing worker (with PX TTL) |
| `<prefix><jobId>:dependencies` | SET | Keys of child jobs that must complete |
| `<prefix><jobId>:processed` | HASH | Results of completed child jobs |
| `<prefix><jobId>:failed` | HASH | Failure reasons of failed children (cpof/idof) |
| `<prefix><jobId>:unsuccessful` | ZSET | Failed children (fpof mode) |

### Job Hash Fields

| Field | Description |
|---|---|
| `name` | Job name |
| `data` | JSON job payload |
| `opts` | JSON job options |
| `timestamp` | Creation timestamp |
| `delay` | Delay in ms (0 after promotion) |
| `priority` | Priority value (0 = no priority) |
| `processedOn` | When worker started processing |
| `finishedOn` | When job finished |
| `atm` | Attempts made (incremented on finish/retry) |
| `ats` | Attempt starts count (incremented when moved to active) |
| `stc` | Stall count |
| `pb` | Processed by (worker name) |
| `parentKey` | Full key of parent job |
| `parent` | JSON `{id, queueKey}` |
| `rjk` | Repeatable job key |
| `deid` | Deduplication ID |
| `defa` | Deferred failure reason (set before moving to wait, checked on next activation) |
| `returnvalue` | Result value (on completion) |
| `failedReason` | Error message (on failure) |

### Queue Metadata

| Key | Type | Purpose |
|---|---|---|
| `meta` | HASH | Queue config: `paused`, `concurrency`, `max` (rate limit), `duration` (rate limit) |
| `id` | STRING (counter) | Auto-increment job ID counter |
| `pc` | STRING (counter) | Priority counter (for FIFO within same priority) |
| `marker` | ZSET | Worker notification signals (score 0 = immediate, score N = delayed timestamp) |
| `events` | STREAM | Event log for job lifecycle |
| `stalled` | SET | Job IDs suspected of being stalled |
| `stalled-check` | STRING | Timestamp of last stall check (with PX TTL) |
| `limiter` | STRING (counter) | Rate limit counter (with PX TTL) |
| `repeat` | ZSET | Repeatable job schedulers (score = next execution) |
| `dedup:<id>` | STRING | Deduplication tracking (with PX TTL) |

---

## State Diagram

```
                        ┌─────────────────────────────────────────┐
                        │              queue.add()                │
                        └──────┬──────┬───────┬──────┬────────────┘
                               │      │       │      │
              has children ────┘      │       │      └──── delay > 0
              being added             │       │
                    │           priority > 0   │              │
                    ▼                 │    (standard)         ▼
           ┌────────────────┐        ▼        ▼       ┌────────────┐
           │    waiting-    │  ┌──────────┐ ┌──────┐  │  delayed   │
           │    children    │  │prioritized│ │ wait │  │  (ZSET)    │
           │    (ZSET)      │  │  (ZSET)  │ │(LIST)│  └──────┬─────┘
           └───────┬────────┘  └─────┬────┘ └──┬───┘         │
                   │                 │         │      time arrives /
    all children   │                 └────┬────┘      promote()
    complete       │                      │              │
                   │              moveToActive           │
                   ▼              (worker fetch)         │
           ┌────────────────┐         │       ┌──────────┘
           │                │         ▼       ▼
           │     active     │◄────────────────────
           │     (LIST)     │
           └──┬──┬──┬──┬────┘
              │  │  │  │
    ┌─────────┘  │  │  └──────────────┐
    │            │  │                  │
    ▼            │  ▼                  ▼
┌─────────┐     │  ┌─────────────┐  ┌───────────────┐
│completed│     │  │   delayed   │  │   waiting-    │
│ (ZSET)  │     │  │  (retry w/  │  │   children    │
└─────────┘     │  │   backoff)  │  │ (step job)    │
                │  └─────────────┘  └───────────────┘
                ▼
           ┌─────────┐
           │ failed   │
           │ (ZSET)   │
           └─────────┘

    ── Retry paths ──
    failed ──(retry w/o delay)──► wait/prioritized
    failed ──(retry w/ delay)──► delayed
    completed/failed ──(reprocessJob)──► wait/prioritized

    ── Stalled recovery ──
    active ──(lock expired, stall detected)──► wait
    active ──(stalled too many times)──► wait (with defa set → will fail on next process)
```

---

## Adding Jobs — Routing Logic

When `queue.add()` is called, the TypeScript code in `scripts.ts:addJob()` determines which Lua script to invoke based on job options, evaluated **in this exact order**:

```typescript
// src/classes/scripts.ts, addJob()
if (parentKeyOpts.addToWaitingChildren) {
  result = await this.addParentJob(client, job, encodedOpts, args);
} else if (typeof opts.delay == 'number' && opts.delay > 0) {
  result = await this.addDelayedJob(client, job, encodedOpts, args);
} else if (opts.priority) {
  result = await this.addPrioritizedJob(client, job, encodedOpts, args);
} else {
  result = await this.addStandardJob(client, job, encodedOpts, args);
}
```

### Routing Summary

| Condition | Lua Script | Initial State |
|---|---|---|
| Parent job with children to add | `addParentJob-6.lua` | `waiting-children` |
| `opts.delay > 0` | `addDelayedJob-6.lua` | `delayed` |
| `opts.priority` is set (and no delay) | `addPrioritizedJob-9.lua` | `prioritized` |
| Standard (no delay, no priority) | `addStandardJob-9.lua` | `waiting` (in `wait` or `paused` list) |

### What Each Script Does

**addStandardJob-9.lua** (`src/commands/addStandardJob-9.lua`):
1. `INCR {id}` — allocate job ID
2. `storeJob()` — `HMSET` job hash with all fields
3. `getTargetQueueList()` — checks `meta.paused` flag to choose `wait` or `paused` list
4. `LPUSH`/`RPUSH` target list (FIFO by default, LIFO if `opts.lifo`)
5. `ZADD {marker} 0 "0"` — notify workers (unless paused/maxed)
6. `XADD {events}` — emit `waiting` event
7. If has parent: `SADD {parentKey}:dependencies {jobIdKey}`

**addDelayedJob-6.lua** (`src/commands/addDelayedJob-6.lua`):
1. `INCR {id}` — allocate job ID
2. `storeJob()` — store job hash
3. Compute score via `getDelayedScore()`: `(timestamp + delay) * 0x1000 + offset`
4. `ZADD {delayed} {score} {jobId}`
5. `XADD {events}` — emit `delayed` event (NOT `waiting`)
6. `addDelayMarkerIfNeeded()` — `ZADD {marker} {nextTimestamp} "1"` to wake workers at the right time
7. **Does NOT touch `wait` or `paused` lists at all**

**addPrioritizedJob-9.lua** (`src/commands/addPrioritizedJob-9.lua`):
1. `INCR {id}` — allocate job ID
2. `storeJob()` — store job hash
3. Compute score: `priority * 0x100000000 + INCR({pc})`
4. `ZADD {prioritized} {score} {jobId}`
5. `ZADD {marker} 0 "0"` — notify workers (unless paused/maxed)
6. `XADD {events}` — emit `waiting` event

**addParentJob-6.lua** (`src/commands/addParentJob-6.lua`):
1. `INCR {id}` — allocate job ID
2. `storeJob()` — store job hash
3. `ZADD {waiting-children} {timestamp} {jobId}`
4. `XADD {events}` — emit `waiting-children` event
5. If has grandparent: `SADD {parentKey}:dependencies {jobIdKey}`

---

## State Transitions In Detail

### WAITING → ACTIVE (`moveToActive-11.lua`)

Triggered when a worker calls `getNextJob()`.

1. `getTargetQueueList()` — determine target list (wait or paused)
2. `promoteDelayedJobs()` — move any delayed jobs whose time has arrived to wait/prioritized
3. Check rate limit: `GET {limiter}`, if >= max → return throttle delay
4. Check paused/maxed: if `meta.paused` or `LLEN {active} >= meta.concurrency` → return empty
5. `RPOPLPUSH {wait} {active}` — atomically move job from wait to active
6. If wait was empty: `ZPOPMIN {prioritized}` → `LPUSH {active}`
7. `SET {jobId}:lock {token} PX {lockDuration}` — acquire lock
8. `HMSET {jobId} processedOn {ts} pb {workerName}` — mark as processing
9. `HINCRBY {jobId} ats 1` — increment attempt starts
10. Emit `active` event via prepareJobForProcessing
11. Return full job data via `HGETALL`

### ACTIVE → COMPLETED (`moveToFinished-14.lua` with target=completed)

1. Verify job exists, check no pending dependencies (`SCARD {jobId}:dependencies == 0`)
2. Verify no failed children (`ZCARD {jobId}:unsuccessful == 0`)
3. `removeLock()` — verify token match, `DEL {jobId}:lock`, `SREM {stalled} {jobId}`
4. `LREM {active} -1 {jobId}` — remove from active
5. If has parent: `SREM {parentKey}:dependencies`, `HSET {parentKey}:processed`, potentially move parent
6. `HINCRBY {jobId} atm 1` — increment attempts made
7. `ZADD {completed} {timestamp} {jobId}` — add to completed set
8. `HSET {jobId} returnvalue {val} finishedOn {ts}`
9. Apply retention (removeOnComplete): clean old jobs by count/age
10. Emit `completed` event
11. Optionally fetch next job inline (avoids extra roundtrip)
12. If queue fully drained: emit `drained` event

### ACTIVE → FAILED (`moveToFinished-14.lua` with target=failed)

Same flow as completed except:
- No dependency/unsuccessful check
- `ZADD {failed} {timestamp} {jobId}`
- `HSET {jobId} failedReason {reason} finishedOn {ts}`
- `HDEL {jobId} defa` — clear deferred failure if any
- If `attemptsMade >= attempts`: emit `retries-exhausted` event
- If has parent with `fpof`: move child to parent's `:unsuccessful` set, trigger parent failure

**Note**: The retry logic happens in the TypeScript layer (`job.ts:moveToFailed()`). If the job should be retried, it calls `moveToDelayed` (retry with backoff) or `retryJob` (retry immediately) **instead of** `moveToFinished`.

### ACTIVE → DELAYED (`moveToDelayed-8.lua`)

Used for retry with backoff delay:

1. `removeLock()` — verify token, delete lock, remove from stalled
2. `LREM {active} -1 {jobId}`
3. `getDelayedScore()` — compute score `(timestamp + delay) * 0x1000 + offset`
4. If `skipAttempt == false`: `HINCRBY {jobId} atm 1`
5. `HSET {jobId} delay {newDelay}`
6. `ZADD {delayed} {score} {jobId}`
7. Emit `delayed` event
8. `addDelayMarkerIfNeeded()` — signal workers for next delayed job

### ACTIVE → WAITING (retry without delay) (`retryJob-11.lua`)

1. `promoteDelayedJobs()` — promote any ready delayed jobs first
2. Verify job exists
3. `removeLock()` — verify token, delete lock
4. `LREM {active} -1 {jobId}`
5. Re-evaluate `getTargetQueueList()` (paused/maxed check)
6. If `priority == 0`: `LPUSH/RPUSH {target} {jobId}`
7. If `priority > 0`: `ZADD {prioritized} {score} {jobId}`
8. `HINCRBY {jobId} atm 1`
9. Emit `waiting` event (prev=active)

### ACTIVE → WAITING-CHILDREN (`moveToWaitingChildren-7.lua`)

Used when a job creates child jobs during processing (step jobs / flows):

1. Verify job exists
2. Check no failed children: `ZCARD {jobId}:unsuccessful == 0` (return -9 if any)
3. Verify dependencies exist (child key in dependencies set, or dependencies set non-empty)
4. `removeLock()` — verify token, delete lock, remove from stalled
5. `LREM {active} -1 {jobId}`
6. `ZADD {waiting-children} {timestamp} {jobId}`
7. Emit `waiting-children` event (prev=active)

### WAITING-CHILDREN → WAITING/PRIORITIZED/DELAYED

Triggered automatically when the **last child completes** (inside `moveToFinished-14.lua`):

1. `SREM {parentKey}:dependencies {childKey}` — remove child from parent's deps
2. `HSET {parentKey}:processed {childKey} {returnvalue}` — store child result
3. `SCARD {parentKey}:dependencies == 0` → all children done
4. `ZSCORE {waiting-children} {parentId}` → confirm parent is in waiting-children
5. `ZREM {waiting-children} {parentId}`
6. `moveParentToWait()`:
   - If parent has `delay > 0`: `ZADD {parentQueue}:delayed {score} {parentId}`, emit `delayed`
   - If parent has `priority == 0`: `RPUSH {target} {parentId}`, emit `waiting` (prev=waiting-children)
   - If parent has `priority > 0`: `ZADD {prioritized} {score} {parentId}`, emit `waiting` (prev=waiting-children)

### DELAYED → WAITING/PRIORITIZED (automatic promotion)

Happens inside `promoteDelayedJobs()`, called at the start of `moveToActive` and `moveToFinished` (when fetching next):

1. `ZRANGEBYSCORE {delayed} 0 {(timestamp+1)*0x1000 - 1} LIMIT 0 1000` — up to 1000 ready jobs
2. `ZREM {delayed} {jobId1} {jobId2} ...` — bulk remove
3. For each job:
   - `HGET {jobId} priority`
   - If priority == 0: `LPUSH {targetKey} {jobId}` (target = wait or paused)
   - If priority > 0: `ZADD {prioritized} {score} {jobId}`
   - `HSET {jobId} delay 0` — clear delay
   - Emit `waiting` event (prev=delayed)
4. `addBaseMarkerIfNeeded()` — signal workers if queue not paused/maxed

### DELAYED → WAITING/PRIORITIZED (manual promotion) (`promote-9.lua`)

Triggered by `job.promote()`:

1. `ZREM {delayed} {jobId}` — remove from delayed (error -3 if not found)
2. `HGET {jobId} priority`
3. `getTargetQueueList()` — check paused/maxed
4. If priority == 0: `LPUSH {target} {jobId}`
5. If priority > 0: `ZADD {prioritized} {score} {jobId}`
6. Emit `waiting` event (prev=delayed)
7. `HSET {jobId} delay 0`

### COMPLETED/FAILED → WAITING (reprocess) (`reprocessJob-8.lua`)

Triggered by `job.retry()` from a terminal state:

1. `ZREM {completed/failed} {jobId}` — remove from terminal set (error -3 if not found)
2. `HDEL {jobId} finishedOn processedOn returnvalue/failedReason`
3. Optionally reset `atm` (attempts made) and `ats` (attempts started)
4. `getTargetQueueList()` — check paused/maxed
5. `addJobInTargetList()` — push to wait/paused list
6. If has parent: restore to parent's `:dependencies` set (re-link dependency)
7. Emit `waiting` event (prev=completed/failed)

### ACTIVE → WAITING (move back) (`moveJobFromActiveToWait-9.lua`)

Used when a worker wants to release a job back (e.g., on rate limit or graceful shutdown):

1. Verify lock token
2. `LREM {active} 1 {jobId}`
3. `getTargetQueueList()` — check paused/maxed
4. If priority > 0: `ZADD {prioritized} {score} {jobId}` via `pushBackJobWithPriority()`
5. If priority == 0: push to target list (wait or paused)
6. Emit `waiting` event (prev=active)

---

## Pause / Resume

**Script**: `pause-7.lua`

### How Pause Works

Pausing is a **queue-level** operation that affects where new jobs land and whether workers can pick up jobs.

**Pausing** (`ARGV[1] == "paused"`):
1. `RENAME {wait} {paused}` — atomically moves ALL waiting jobs to the paused list (if any exist)
2. `HSET {meta} paused 1` — set the paused flag
3. `DEL {marker}` — remove worker notification markers
4. Emit `paused` event

**Resuming** (`ARGV[1] == "resumed"`):
1. `RENAME {paused} {wait}` — atomically moves ALL paused jobs back to wait list (if any exist)
2. `HDEL {meta} paused` — remove the paused flag
3. If there are jobs in wait or prioritized: `ZADD {marker} 0 "0"` — wake workers
4. If only delayed jobs: `addDelayMarkerIfNeeded()` — set delayed marker
5. Emit `resumed` event

### Key Observations

- **Jobs in `delayed`, `prioritized`, `active`, `waiting-children`, `completed`, `failed` are NOT affected by pause.** Only the `wait` list is renamed to `paused`.
- **New jobs added while paused**: `getTargetQueueList()` checks `meta.paused` and returns `pausedKey` instead of `waitKey`. So new standard jobs go directly into the `paused` list.
- **New delayed jobs added while paused**: Go into `delayed` ZSET regardless. When their time arrives, `promoteDelayedJobs()` promotes them to the `target` list. The target is determined by `getTargetQueueList()`, which during pause returns `pausedKey`. So promoted delayed jobs go to the `paused` list.
- **Prioritized jobs**: These live in the `prioritized` ZSET regardless of pause state. However, `moveToActive` checks `isPausedOrMaxed` and will not fetch from prioritized if paused.
- **Active jobs continue processing.** Pause does not interrupt in-flight work.
- **Workers check `isPausedOrMaxed` in `moveToActive`** — if true, they return without fetching a new job.

---

## Delayed Jobs

### Score Calculation (`getDelayedScore.lua`)

The delayed ZSET score encodes both the timestamp and a sub-ordering:

```
score = delayedTimestamp * 0x1000 + offset
```

Where:
- `delayedTimestamp = timestamp + delay` (in milliseconds)
- `0x1000 = 4096` — reserves 12 bits for sub-ordering
- `offset` starts at 0 (`minScore`) and increments to avoid collisions within the same timestamp
- Maximum 4096 jobs per millisecond timestamp before wrapping

The script checks for existing scores in the range `[delayedTimestamp * 0x1000, (delayedTimestamp + 1) * 0x1000 - 1]` using `ZREVRANGEBYSCORE` and picks the next available score.

### Promotion Check

Promotion happens at the start of `moveToActive` and at the end of `moveToFinished` (when fetching next job):

```lua
ZRANGEBYSCORE {delayed} 0 (timestamp + 1) * 0x1000 - 1 LIMIT 0 1000
```

This finds up to 1000 delayed jobs whose scheduled time has arrived.

### Marker System

The `marker` ZSET signals workers about when to check for work:
- `ZADD {marker} 0 "0"` — "check immediately, there are waiting jobs"
- `ZADD {marker} {nextTimestamp} "1"` — "check at this timestamp for delayed jobs"
- Workers use `BZPOPMIN` or similar blocking on the marker to wake up at the right time

---

## Prioritized Jobs

### Score Calculation (`getPriorityScore.lua`)

```
score = priority * 0x100000000 + (INCR {pc} % 0x100000000)
```

- Lower priority value = lower score = processed first (ZPOPMIN)
- The counter portion ensures FIFO ordering within the same priority level
- Counter wraps at `0x100000000` (4,294,967,296)

### Fetch Order in moveToActive

1. First try `RPOPLPUSH {wait} {active}` — standard waiting jobs
2. If wait is empty: `ZPOPMIN {prioritized}` → `LPUSH {active}` — prioritized jobs

This means **standard (priority=0) jobs in the wait list are processed before prioritized jobs**. Prioritized jobs compete among themselves via their scores.

---

## Rate Limiting

Configured via `meta.max` and `meta.duration` (or worker opts).

### How It Works

1. Before fetching a job in `moveToActive`: `GET {limiter}`
2. If value >= `maxJobs`: return `PTTL {limiter}` as throttle delay
3. When processing a job: `INCR {limiter}`
4. On first increment: `PEXPIRE {limiter} {duration}` — set TTL window
5. When TTL expires: counter auto-resets to 0

### Rate-Limited Worker Behavior

- Worker receives throttle delay from `moveToActive`
- Worker waits for the throttle duration before retrying
- `moveJobFromActiveToWait` can move an active job back to wait if rate-limited mid-process

---

## Parent-Child (Flows)

### Adding a Flow

When `FlowProducer.add()` is used:
1. Children are added first (each as a normal job)
2. Parent is added with `addToWaitingChildren: true` → goes to `waiting-children` state
3. Each child's key is added to parent's `:dependencies` SET

### Child Completion Path

When a child job completes (`moveToFinished`):
1. `SREM {parentKey}:dependencies {childKey}` — remove from parent's deps
2. `HSET {parentKey}:processed {childKey} {returnvalue}` — store result
3. If `SCARD {parentKey}:dependencies == 0` (all done):
   - Check parent is in `waiting-children`: `ZSCORE {waiting-children} {parentId}`
   - `ZREM {waiting-children} {parentId}`
   - `moveParentToWait()` — move to wait/prioritized/delayed based on parent's own options

### Child Failure Handling

Depends on parent's configuration (`fpof`, `cpof`, `idof`, `rdof`):

| Option | Meaning | Behavior |
|---|---|---|
| `fpof` (failParentOnFailure) | Parent fails if any child fails | Child moved to `:unsuccessful` ZSET, parent gets `defa` set, moved to wait → will fail on next process |
| `cpof` (continueParentOnFailure) | Parent continues even if child fails | Child failure stored in `:failed` HASH, parent moves to wait when no more pending deps |
| `idof` (ignoreDependencyOnFailure) | Ignore failed dep, keep result | Similar to cpof, failure stored in `:failed` HASH |
| `rdof` (removeDependencyOnFailure) | Remove failed dep entirely | Dependency removed, parent may proceed if no remaining deps |

---

## Stalled Jobs

**Script**: `moveStalledJobsToWait-8.lua`

### Detection Mechanism (Two-Phase)

**Phase 1 — Mark active jobs as candidates:**
1. `LRANGE {active} 0 -1` — get all active job IDs
2. `SADD {stalled} {id1} {id2} ...` — mark them all as potentially stalled (batches of 7000)

**Phase 2 — On next check, process previously marked jobs:**
1. `SMEMBERS {stalled}` — get previously marked jobs
2. `DEL {stalled}` — clear the set
3. For each job: check `EXISTS {jobId}:lock == 0` (lock expired = truly stalled)
4. If stalled: `LREM {active} 1 {jobId}`, then `moveJobToWait()` (respects pause)
5. `HINCRBY {jobId} stc 1` — increment stall count
6. If `stalledCount > maxStalledJobCount` AND not a repeatable job: set `defa` (deferred failure)
7. Emit `stalled` event

### Timing

- Check interval controlled by `SET {stalled-check} {timestamp} PX {maxCheckTime}`
- If `{stalled-check}` exists (not expired), skip the check
- Workers periodically call this (default: every 30 seconds)

### What "defa" (Deferred Failure) Means

When a job has `defa` set, it will be moved to wait but will fail immediately when next processed. The `defa` field is read and used as the failure reason, then cleared. This prevents infinite stall→retry loops.

---

## Deduplication

### Modes

**Wait mode** (coalesce — don't create if duplicate exists):
```lua
SET {dedup:{id}} {jobId} PX {ttl} NX  -- only set if not exists
```
If key already exists → return existing job ID, don't create new job.

**Replace mode** (replace old with new):
1. `GET {dedup:{id}}` — find existing job
2. Remove existing job from its current state
3. `SET {dedup:{id}} {newJobId} PX {ttl}` — store new mapping

Both modes emit `deduplicated` event when a duplicate is detected.

---

## Repeatable / Job Schedulers

### addJobScheduler-11.lua

1. Store scheduler config: `ZADD {repeat} {nextMillis} {schedulerId}`
2. Store metadata: `HMSET {repeat}:{schedulerId} name {n} ...`
3. Create initial delayed job via `addJobFromScheduler()`
4. Job added to delayed set with calculated delay
5. When job completes, next iteration is automatically scheduled by the worker

### Score in repeat ZSET

Score = next execution timestamp in milliseconds. Workers check for schedulers whose next execution is due.

---

## Job Removal & Retention

### Manual Removal (`removeJob-2.lua`)

1. Check job is not a scheduler-created job (return -8)
2. Check job is not locked (return 0 if locked — can't remove active)
3. Try removing from every state container:
   - `ZREM {completed}`, `ZREM {failed}`, `ZREM {delayed}`, `ZREM {prioritized}`, `ZREM {waiting-children}`
   - `LREM {wait}`, `LREM {paused}`, `LREM {active}`
4. `removeJobKeys()` — delete job hash and all associated keys
5. If has deduplication ID: `DEL {dedup:{id}}`
6. If has parent: clean up from parent's dependencies/processed/failed sets
7. Emit `removed` event

### Automatic Retention (removeOnComplete / removeOnFail)

Applied inside `moveToFinished-14.lua`:

| Config | Behavior |
|---|---|
| `false` / omitted | Keep forever |
| `true` / `count: 0` | Remove immediately (`removeJobKeys()`, don't add to completed/failed set) |
| `{ count: N }` | Keep last N jobs, remove oldest via `removeJobsByMaxCount()` |
| `{ age: N }` | Remove jobs older than N seconds via `removeJobsByMaxAge()` |
| `{ count: N, age: M }` | Both constraints applied |

### Queue Obliteration (`obliterate-2.lua`)

1. Queue **must** be paused (`HEXISTS {meta} paused`)
2. If active jobs exist and not `force`: return error
3. Remove all jobs from every state (active, delayed, repeat, completed, paused, prioritized, failed)
4. Delete all metadata keys (events, stalled, id, pc, marker, meta, metrics)

---

## FAQ — Common Questions Answered

### If a job has a scheduled delay, is it first added to waiting or directly to delayed?

**Directly to delayed.** The TypeScript routing checks `opts.delay > 0` before checking priority or standard, and calls `addDelayedJob-6.lua`. This script adds the job to the `delayed` ZSET only. It never touches the `wait` or `paused` lists. The job will be promoted to `wait`/`prioritized` when its scheduled time arrives (via `promoteDelayedJobs()`).

### If a queue is paused, will all jobs transition to paused, or only waiting ones?

**Only the `wait` list is renamed to `paused`.** The `pause-7.lua` script does `RENAME {wait} {paused}`. Jobs in other states (`delayed`, `prioritized`, `active`, `waiting-children`, `completed`, `failed`) are not moved. However:
- New standard jobs added while paused go to the `paused` list (via `getTargetQueueList()`)
- Delayed jobs that get promoted while paused go to the `paused` list (target in `promoteDelayedJobs` is the paused list)
- Prioritized jobs stay in the `prioritized` ZSET but workers won't fetch them while paused
- Active jobs keep running to completion

### What happens when a delayed job's time arrives but the queue is paused?

The promoted job goes to the `paused` list. `promoteDelayedJobs()` receives the `target` from `getTargetQueueList()`, which returns `pausedKey` when the queue is paused. However, `addBaseMarkerIfNeeded()` is a no-op when `isPaused` is true, so workers won't be notified.

### Can a job be in both prioritized and waiting states?

No. A job is in exactly one state container at any time. Priority=0 jobs go to the `wait` list. Priority>0 jobs go to the `prioritized` ZSET. When `moveToActive` runs, it first tries `RPOPLPUSH {wait}`, then falls back to `ZPOPMIN {prioritized}`.

### How does concurrency control work?

The `meta.concurrency` value is checked in `getTargetQueueList()`:
```lua
local activeCount = rcall("LLEN", activeKey)
if activeCount >= tonumber(concurrency) then
  return waitKey, true  -- isPausedOrMaxed = true
end
```
When `isPausedOrMaxed` is true, workers don't fetch new jobs and markers are not added.

### What's the order of processing: wait list first or prioritized first?

**Wait list first.** In `moveToActive`, `RPOPLPUSH {wait} {active}` is tried first. Only if the wait list is empty does it fall back to `ZPOPMIN {prioritized}`. This means standard (priority=0) jobs are dequeued before any prioritized jobs.

### How does retry with backoff work?

In `job.ts:moveToFailed()`, the TypeScript code decides:
1. If `shouldRetryJob()` returns true (attempts remaining):
   - If backoff delay > 0: call `scripts.moveToDelayed()` → job goes to `delayed` ZSET
   - If no delay: call `scripts.retryJob()` → job goes back to `wait`/`prioritized`
2. If no retries left: call `scripts.moveToFinished()` with target=`failed`

### What happens to a parent when a child fails?

Depends on the parent's configuration:
- **fpof** (fail parent on failure): Parent gets a deferred failure (`defa`), is moved to wait, and will fail when processed
- **cpof** (continue parent on failure): Parent continues, moves to wait when all deps done (including failed ones)
- **idof** (ignore dependency on failure): Like cpof, failed dep ignored
- **rdof** (remove dependency on failure): Failed dep removed, parent may proceed
- **None set**: Child failure has no effect on parent; parent stays in waiting-children until all deps resolve

---

## Lua Script Reference

| Script | Keys | Transition |
|---|---|---|
| `addStandardJob-9.lua` | wait, paused, meta, id, completed, delayed, active, events, marker | → waiting |
| `addDelayedJob-6.lua` | marker, meta, id, delayed, completed, events | → delayed |
| `addPrioritizedJob-9.lua` | marker, meta, id, prioritized, delayed, completed, active, events, pc | → prioritized |
| `addParentJob-6.lua` | meta, id, delayed, waiting-children, completed, events | → waiting-children |
| `moveToActive-11.lua` | wait, active, prioritized, events, stalled, limiter, delayed, paused, meta, pc, marker | waiting/prioritized → active |
| `moveToFinished-14.lua` | wait, active, prioritized, events, stalled, limiter, delayed, paused, meta, pc, completed/failed, jobKey, metrics, marker | active → completed/failed |
| `moveToDelayed-8.lua` | marker, active, prioritized, delayed, jobKey, events, meta, stalled | active → delayed |
| `moveToWaitingChildren-7.lua` | active, waiting-children, jobKey, deps, unsuccessful, stalled, events | active → waiting-children |
| `retryJob-11.lua` | active, wait, paused, jobKey, meta, events, delayed, prioritized, pc, marker, stalled | active → waiting/prioritized |
| `moveJobFromActiveToWait-9.lua` | active, wait, paused, ..., meta, marker, ... | active → waiting/prioritized |
| `moveStalledJobsToWait-8.lua` | stalled, wait, active, stalled-check, meta, paused, marker, events | active → waiting |
| `pause-7.lua` | wait/paused, paused/wait, meta, prioritized, events, delayed, marker | wait ↔ paused (queue-level) |
| `promote-9.lua` | delayed, wait, paused, meta, prioritized, active, pc, events, marker | delayed → waiting/prioritized |
| `reprocessJob-8.lua` | jobKey, events, state, wait, meta, paused, active, marker | completed/failed → waiting |
| `removeJob-2.lua` | jobKey, ... | any → removed |
| `obliterate-2.lua` | meta, ... | all → removed |
