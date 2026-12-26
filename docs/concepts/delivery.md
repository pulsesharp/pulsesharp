# Delivery guarantees

Messaging libraries often promise more than they can keep. Here is exactly what PulseSharp guarantees.

## Events

| Guarantee | Meaning |
|---|---|
| **Stored before `Emit` returns** | If `Emit` completed, the event is in the store. |
| **At-least-once delivery** | Every handler of the event type receives it. In normal running exactly once; after a crash at the wrong moment, possibly twice. A retry, skip or rewind at the wrong moment can repeat the last few events of that handler too. |
| **Order per stream, per handler** | Within one stream, a handler receives events in stream order, one at a time. |
| **No order between streams** | Different streams are handled in parallel (`Advanced.MaxParallelStreams`). |
| **No order between handlers** | Handlers of the same event are independent. Never rely on one running before another. |
| **Isolated failures** | A failing event stops only its stream, only for that handler, after `MaxAttempts`. |

### Why "at least once"?

A handler finishes its work, then PulseSharp moves the handler's cursor. If the process dies **between** those two steps, the event is delivered again after the restart. No library can avoid this without the handler's own data and the cursor sharing one transaction.

**What you do:** make handlers idempotent. Store `context.EventId` with the data you write, or use naturally repeatable writes (`UPDATE … SET status = 'shipped'`).

To keep a backlog fast, PulseSharp saves a handler's progress in groups, one commit for all the streams the handler is working on: after at most 100 handled events or 200 milliseconds, when an event fails, when nothing is left to do, and when the app stops normally. So after a crash, the events handled in the last moments (never more than 100 per handler) can arrive again. In our measurement on PostgreSQL, a handler that does nothing worked through a backlog at about 24,000 events per second when 5,000 events were in one stream, and 33,000 when they were spread over 5,000 streams. A new handler on a history of 10 million events needed about 4.5 minutes and never more than 80 MB of memory for the whole app, and a restart on that history took less than half a second.

## Jobs

| Guarantee | Meaning |
|---|---|
| **Stored before `Enqueue` returns** | If `Enqueue` completed, the job is in the store. |
| **One handler** | Each job type has exactly one handler. |
| **At-least-once execution** | A job runs to success, failure, or cancellation. A job whose worker disappeared runs again after its lease expires. |
| **Not before `RunAt`** | A job never starts before `RunAt`. It starts right at that time with PostgreSQL, and within about one `Advanced.PollInterval` after it with SQLite. |

**What you do:** make job handlers safe to run again from the beginning.

## In-memory store (tests only)

The in-memory store from `PulseSharp.Testing` keeps everything in the process. When the app stops, events, cursors and jobs are gone, so it is only for tests. With the [SQLite and PostgreSQL stores](/guide/stores) everything survives a restart.

## Several app instances

With a shared database store (PostgreSQL), every guarantee above holds across instances: one instance at a time delivers a handler (it holds a lease), and each job is claimed by one instance. If an instance crashes in the middle of an event, another takes over after 10 to 13 seconds, and that event may be delivered again - the at-least-once rule.

## Graceful shutdown

When the app stops normally, a handler that has finished an event always saves its cursor, and a running job is handed back without counting the attempt. So a normal stop never causes duplicates.

See [How PulseSharp is tested](/concepts/tested) for what was done to check all of this.
