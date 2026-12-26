# How PulseSharp is tested

A library that keeps your events must not lose one. This page shows what is done to check that, and what is not checked yet.

## The long run

A test program ran PulseSharp on PostgreSQL for three hours, with two app instances and three databases. Again and again, 200,000 events were saved at once. Meanwhile, things went wrong on purpose:

- an app instance was killed, or restarted;
- one database went away for 40 seconds, or all of them for 20 seconds;
- a transaction with events in it stayed open for 40 seconds;
- 1 in 100 calls of a handler failed.

At the end, the program compared what was saved with what the handlers did:

| | Result |
|---|---|
| Events | 4,172,259 saved, none lost, none skipped |
| Jobs | 108,018 enqueued, all ran |
| Handled a second time | 799 events, after a crash, an outage or a retry |
| Memory | under 90 MB for each instance, and not growing |

An event that is handled a second time is allowed: that is the [at-least-once rule](/concepts/delivery#why-at-least-once). An event that is lost or skipped is not.

To see whether the program finds mistakes at all, PulseSharp was broken on purpose in six ways, for example with a handler that saves its place too early. The program noticed every one of them.

All of it ran on one PC with PostgreSQL in Docker. The program is in the repository, so you can [run it yourself](https://github.com/pulsesharp/pulsesharp/tree/main/tests/PulseSharp.LongRun).

The run was on 26 December 2026, during the work on 0.9. The code changed after it: an app with nothing to do waits in a new way, the inner structure is different, a feature for several customers in one app is gone again, and metadata is new. All of it went through the tests below and a run of four minutes with the same troubles, but not through another run of three hours.

## How much it handles

Measured on one PC with PostgreSQL 17 in Docker. A real server gives other numbers, so measure your own app too.

| | Result |
|---|---|
| Events in one database | 10 million, in 10,000 streams |
| Restart with those 10 million events | a new event is handled within half a second |
| A new handler that handles all 10 million | about 4.5 minutes, with 79 MB of memory |
| Saving events one by one, 16 callers at once | about 6,000 per second |
| Saving events in groups of 100 with `EmitAll` | about 33,000 per second |
| Working through a backlog | about 38,000 events per second for one handler |

A handler that calls another service, such as a printer or a payment provider, is as fast as that service.

Old events are not removed by themselves. A small event needs about half a kilobyte, so one million events a day is about 185 GB a year.

## The tests of every change

About 800 tests run for every change, on Windows and Linux. Among them:

- **One set of tests for every store.** The in-memory, SQLite and PostgreSQL stores must all give the same answers. PostgreSQL runs them twice: as the owner of the tables, and as a user that owns nothing.
- **Crashes.** A real app is killed in the middle of its work and started again.
- **Upgrades.** A database made by an older version is opened by the new one.
- **Sync with a bad network.** Requests and answers get lost on the way.

## Not tested yet

- The finished 0.9 in a run of several hours.
- More than 10 million events in one database.
- Sync between real devices over a real network for a long time.
- A large app in production. PulseSharp is still an alpha version.
