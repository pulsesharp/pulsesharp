# Long run

Runs PulseSharp for hours, while everything around it breaks. At the end it compares what was saved with what the handlers did, and says `PASSED` or `FAILED`.

It needs a PostgreSQL server where it may create and drop databases. It only touches the database `pulsesharp_longrun`.

```powershell
dotnet run -c Release --project tests/PulseSharp.LongRun -- --minutes 180
```

The server comes from `--server "<connection string>"` or from `PULSESHARP_TEST_POSTGRES`. The computer must not go to sleep. Three hours need a few GB of disk space.

## What happens

- One app writes 30 documents per second, with 3 events each, and jobs.
- Two other instances deliver the events, each in its own process. The handlers write in the database, and 1 in 100 calls fails on purpose.
- Every 2 minutes the next thing goes wrong, and then it starts again from the top:

| Trouble | What it does |
|---|---|
| calm | Nothing, to compare with |
| a big import | 200,000 events are saved as fast as possible |
| an app is killed | The busy instance is killed and starts again 5 seconds later |
| an app is stopped and started again | A normal restart, as with an update |
| a transaction stays open | For 40 seconds, with events in it |
| the database is gone | For 20 seconds |

Instances are killed and restarted only in the first half. In the second half they stay up, to see whether their memory grows.

## The result

`artifacts/long-run/result.md` has the checks and the waiting times. `artifacts/long-run/minutes.csv` has one line per minute. If a check fails, the database is kept so you can look into it.

An event that is handled again after a crash or an outage is normal: PulseSharp promises at least once. An event that is lost or skipped never is.

## Options

| Option | Default | |
|---|---|---|
| `--minutes` | 180 | How long the app writes |
| `--documents` | 30 | Documents per second |
| `--trouble-every` | 120 | Seconds between two troubles |
| `--flood` | 200000 | Events of a big import, each time |
| `--server` | | PostgreSQL connection string |
| `--folder` | `artifacts/long-run` | Where the result goes |

A quick trial with all troubles takes 5 minutes: `--minutes 5 --trouble-every 20 --flood 30000`.
