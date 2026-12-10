"""Run a lightweight, persistent background job queue."""

import argparse
import hashlib
import json
import sqlite3
import time
import uuid
from contextlib import closing
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY,
    payload TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'queued' CHECK (state IN ('queued','leased','done','dead')),
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    ready_at REAL NOT NULL,
    lease_until REAL,
    token TEXT,
    result TEXT,
    last_error TEXT
);
CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(state, ready_at, id);
CREATE INDEX IF NOT EXISTS jobs_lease ON jobs(state, lease_until);
"""


class JobQueue:
    def __init__(self, path, clock=time.time):
        self.path, self.clock = path, clock
        with closing(self.connect()) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        return db

    def enqueue(self, payload, max_attempts=3):
        if not 1 <= max_attempts <= 10:
            raise ValueError("max_attempts must be between 1 and 10")
        data = json.dumps(payload, allow_nan=False)
        with closing(self.connect()) as db, db:
            return db.execute(
                "INSERT INTO jobs(payload, max_attempts, ready_at) VALUES (?, ?, ?)",
                (data, max_attempts, self.clock()),
            ).lastrowid

    def claim(self, lease_seconds=30):
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            db.execute(
                """UPDATE jobs SET state=CASE WHEN attempts < max_attempts THEN 'queued' ELSE 'dead' END,
                       last_error='lease expired', ready_at=?, token=NULL, lease_until=NULL
                   WHERE state='leased' AND lease_until <= ?""",
                (now, now),
            )
            row = db.execute(
                "SELECT * FROM jobs WHERE state='queued' AND ready_at <= ? ORDER BY ready_at, id LIMIT 1",
                (now,),
            ).fetchone()
            if row is None:
                return None
            token = uuid.uuid4().hex
            db.execute(
                """UPDATE jobs SET state='leased', attempts=attempts+1, token=?, lease_until=?
                   WHERE id=?""",
                (token, now + lease_seconds, row["id"]),
            )
            return row["id"], token, json.loads(row["payload"])

    def finish(self, job_id, token, *, result=None, error=None):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            row = db.execute(
                """SELECT attempts, max_attempts FROM jobs
                   WHERE id=? AND state='leased' AND token=? AND lease_until>?""",
                (job_id, token, now),
            ).fetchone()
            if row is None:
                return False
            if error is None:
                state, ready = "done", now
            elif row["attempts"] == row["max_attempts"]:
                state, ready = "dead", now
            else:
                state, ready = "queued", now + 2 ** (row["attempts"] - 1)
            db.execute(
                """UPDATE jobs SET state=?, ready_at=?, lease_until=NULL, token=NULL, result=?,
                       last_error=? WHERE id=?""",
                (state, ready, json.dumps(result, allow_nan=False) if error is None else None, error, job_id),
            )
            return True

    def jobs(self):
        with closing(self.connect()) as db:
            rows = db.execute(
                "SELECT id, state, attempts, max_attempts, result, last_error FROM jobs ORDER BY id"
            )
            return [
                {**dict(row), "result": json.loads(row["result"]) if row["result"] is not None else None}
                for row in rows
            ]


def hash_payload(payload):
    if not isinstance(payload, dict) or not isinstance(payload.get("text"), str):
        raise ValueError("job requires an object containing a string field called text")
    return {"sha256": hashlib.sha256(payload["text"].encode()).hexdigest()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("jobs.sqlite3"))
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser("enqueue", help="Add a JSON payload")
    add.add_argument("payload")
    add.add_argument("--attempts", type=int, choices=range(1, 11), default=3)
    commands.add_parser("run-once", help="Process one ready job")
    commands.add_parser("list", help="Show job states")
    args = parser.parse_args()
    queue = JobQueue(args.db)
    if args.command == "enqueue":
        try:
            print(queue.enqueue(json.loads(args.payload), args.attempts))
        except ValueError as error:
            parser.error(str(error))
    elif args.command == "list":
        print(json.dumps(queue.jobs(), indent=2))
    else:
        job = queue.claim()
        if job is None:
            print("No jobs ready")
            return
        job_id, token, payload = job
        try:
            result = hash_payload(payload)
        except ValueError as error:
            queue.finish(job_id, token, error=str(error))
        else:
            queue.finish(job_id, token, result=result)
        print(f"Processed job {job_id}")


if __name__ == "__main__":
    main()
