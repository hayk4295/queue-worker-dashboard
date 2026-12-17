# Queue Worker Dashboard

An offline CLI that turns a local event export into a point-in-time queue snapshot.
Use it to see whether work is waiting, intentionally delayed, stuck in an attempt,
or already dead-lettered. It does not connect to a broker, start workers, or modify
the export.

## Run it

Python 3.10+, standard library only:

```sh
python dashboard.py events.example.jsonl --as-of 2026-04-03T09:06:00Z
python dashboard.py events.example.jsonl --as-of 2026-04-03T09:06:00Z --format json
python -m unittest -v
```

At 09:06 UTC, `exports` has one ready job (waiting 30 seconds), one delayed
job, one running job (running 40 seconds), and one successful job. Three
attempts have started, including a retry; p95 wait to start is 35 seconds.
`reports` has one dead-lettered job.

## Event format

Each nonblank line contains one JSON object. Use these fields:

| Field | Meaning |
| --- | --- |
| `at` | ISO timestamp with seconds and explicit offset, e.g. `2026-04-03T09:00:00Z` |
| `queue`, `job` | Stable names, unique as a pair across job lifetimes |
| `action` | `enqueue`, `start`, `retry`, `succeed`, or `dead_letter` |
| `available_at` | Optional on enqueue or retry; earliest next start, defaulting to `at` |

A job must be enqueued before it starts. A running attempt can succeed, become
dead-lettered, or schedule a retry. A retry puts the job back in the queue and
may reserve a delay. Start events count attempts, not unique jobs. Events are
ordered by time, then file order for ties. Invalid records or an impossible
transition at or before the cutoff exit with code 2 and no partial report. Blank
lines are ignored. Every row is checked for syntax/schema, including rows after
the cutoff; only transitions through the cutoff are replayed.

Wait is measured from when the job became eligible to run until its attempt
started, excluding scheduled backoff. p95 is the nearest-rank percentile across
attempts started in the export at or before the cutoff, not a rolling metric.
Terminal counts describe only the supplied history. This lab expects complete
events starting at enqueue; a partial or missing export is not proof of healthy
workers, real backlog size, or why an attempt failed.

## Practice

Compare the snapshot at 09:06 UTC with the same export at 09:10 UTC. Check that
`monthly` is now counted as succeeded and `quarterly` moves from delayed to
ready even though no new event arrives at 09:10. Then copy the fixture, add an
`exports/delta` start and success, and verify that ready drops by one while
succeeded rises by one. Never use a live broker or real client data in this lab.
