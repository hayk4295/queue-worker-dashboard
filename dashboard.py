"""Summarize a local queue event export at a fixed point in time."""
import argparse
import json
import math
import re
import sys
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

ACTIONS = {"enqueue", "start", "retry", "succeed", "dead_letter"}
TOKEN = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}\Z")
TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})\Z"
)


def instant(value):
    if not isinstance(value, str) or not TIMESTAMP.fullmatch(value):
        raise ValueError("expected ISO timestamp with explicit UTC offset")
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def nonduplicate_object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate JSON key: {key}")
        obj[key] = value
    return obj


@dataclass(frozen=True)
class Event:
    at: datetime
    queue: str
    job: str
    action: str
    available: datetime
    line: int


def read_events(path):
    events = []
    with path.open(encoding="utf-8") as stream:
        for line, raw in enumerate(stream, 1):
            if not raw.strip():
                continue
            try:
                row = json.loads(raw, object_pairs_hook=nonduplicate_object)
                fields = {"at", "queue", "job", "action"}
                if not isinstance(row, dict) or not fields <= row.keys() <= fields | {"available_at"}:
                    raise ValueError("fields must be at, queue, job, action and optional available_at")
                for key in ("queue", "job"):
                    if not isinstance(row[key], str) or not TOKEN.fullmatch(row[key]):
                        raise ValueError(f"invalid {key} token")
                if not isinstance(row["action"], str) or row["action"] not in ACTIONS:
                    raise ValueError("unknown action")
                at = instant(row["at"])
                if "available_at" in row and row["action"] not in {"enqueue", "retry"}:
                    raise ValueError("available_at only applies to enqueue or retry")
                available = instant(row["available_at"]) if "available_at" in row else at
                if available < at:
                    raise ValueError("available_at precedes its event")
            except ValueError as exc:
                raise ValueError(f"line {line}: {exc}") from exc
            events.append(Event(at, row["queue"], row["job"], row["action"], available, line))
    return sorted(events, key=lambda event: (event.at, event.line))


@dataclass
class Job:
    state: str
    since: datetime
    available: datetime


def p95(values):
    if not values:
        return None
    return sorted(values)[math.ceil(0.95 * len(values)) - 1]


def seconds(later, earlier):
    return (later - earlier).total_seconds()


def summarize(events, as_of):
    jobs = {}
    waits = defaultdict(list)
    attempts = defaultdict(int)
    retries = defaultdict(int)
    for event in events:
        if event.at > as_of:
            break
        key = (event.queue, event.job)
        job = jobs.get(key)
        action = event.action

        def invalid(reason):
            raise ValueError(f"line {event.line}: {event.queue}/{event.job}: {reason}")

        if action == "enqueue":
            if job is not None:
                invalid("duplicate enqueue")
            jobs[key] = Job("queued", event.at, event.available)
        elif job is None:
            invalid("event has no preceding enqueue")
        elif action == "start":
            if job.state != "queued":
                invalid(f"cannot start from {job.state}")
            if event.at < job.available:
                invalid("attempt starts before available_at")
            waits[event.queue].append(seconds(event.at, job.available))
            attempts[event.queue] += 1
            jobs[key] = Job("running", event.at, event.available)
        elif job.state != "running":
            invalid(f"cannot {action} from {job.state}")
        elif action == "retry":
            retries[event.queue] += 1
            jobs[key] = Job("queued", event.at, event.available)
        else:
            jobs[key] = Job(action, event.at, event.at)

    report = {}
    for (queue, _), job in sorted(jobs.items()):
        if queue not in report:
            report[queue] = {
                "ready": 0, "delayed": 0, "running": 0, "succeeded": 0,
                "dead_letter": 0, "attempts_started": attempts[queue],
                "retries_scheduled": retries[queue], "start_wait_p95_seconds": p95(waits[queue]),
                "oldest_ready_seconds": None, "oldest_running_seconds": None,
            }
        data = report[queue]
        if job.state == "queued":
            if job.available <= as_of:
                data["ready"] += 1
                age = seconds(as_of, job.available)
                prior = data["oldest_ready_seconds"]
                data["oldest_ready_seconds"] = age if prior is None else max(prior, age)
            else:
                data["delayed"] += 1
        elif job.state == "running":
            data["running"] += 1
            age = seconds(as_of, job.since)
            prior = data["oldest_running_seconds"]
            data["oldest_running_seconds"] = age if prior is None else max(prior, age)
        else:
            data["succeeded" if job.state == "succeed" else "dead_letter"] += 1
    return report


def display(report):
    if not report:
        return "No queue activity at this cutoff."
    lines = []
    for queue, data in report.items():
        states = " ".join(f"{label}={data[label]}" for label in (
            "ready", "delayed", "running", "succeeded", "dead_letter"
        ))
        lines.append(f"{queue}: {states}")
        lines.append(
            f"  attempts={data['attempts_started']} retries={data['retries_scheduled']} "
            + " ".join(
                f"{key.removesuffix('_seconds')}="
                + ("n/a" if data[key] is None else f"{data[key]:g}s")
                for key in ("start_wait_p95_seconds", "oldest_ready_seconds", "oldest_running_seconds")
            )
        )
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("events", type=Path, help="local JSON Lines export")
    parser.add_argument("--as-of", required=True, help="timestamp with offset, e.g. 2026-01-01T12:00:00Z")
    parser.add_argument("--format", choices=("text", "json"), default="text")
    args = parser.parse_args(argv)
    try:
        cutoff = instant(args.as_of)
        report = summarize(read_events(args.events), cutoff)
    except (OSError, ValueError, OverflowError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    if args.format == "json":
        print(json.dumps({"as_of": cutoff.isoformat(), "queues": report}, indent=2, sort_keys=True))
    else:
        print(f"Snapshot at {cutoff.isoformat()}")
        print(display(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
