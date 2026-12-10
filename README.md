# Durable Job Queue

A SQLite-backed queue for local background work. Jobs survive restarts. Workers claim jobs with expiring leases, failed jobs retry with exponential backoff, and exhausted jobs move to a dead-letter state for inspection.

## Try it

Requires Python 3.10+. The sample worker hashes text to make results easy to verify.

```sh
python3 job_queue.py enqueue '{"text":"hello"}'
python3 job_queue.py run-once
python3 job_queue.py list
python3 -m unittest -v
```

For a failure example, enqueue `{}` and run the worker. Its first retry becomes eligible after one second. Use `--db` before the subcommand to choose a database.

## Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> Queued: enqueue
    Queued --> Leased: worker claims job
    Leased --> Done: successful result
    Leased --> Queued: retry or expired lease
    Leased --> Dead: attempts exhausted
```

An immediate SQLite transaction serializes claims. Each claim gets a new token, so an expired worker cannot overwrite a newer worker's result. Workers can claim again after a lease expires. Delivery is at least once, so handlers that perform external side effects must make those effects idempotent.
