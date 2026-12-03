"""Diagnostic din log-urile JSON (increment 4): urmărește un flux după correlationId sau rezumă erorile.

    docker compose logs --no-log-prefix | python scripts/trace.py corr-42          # un flux, în ordine
    python scripts/trace.py corr-42 data/logs/*.log                                # log-urile run_local_stack
    docker compose logs --no-log-prefix | python scripts/trace.py --summary        # erori pe componentă/cod

Liniile care nu sunt JSON (de ex. mesajele uvicorn) sunt ignorate. Prefixul `serviciu-1  | ` din
`docker compose logs` (fără --no-log-prefix) este eliminat automat.
"""

from __future__ import annotations

import argparse
import glob
import json
import sys
from collections import Counter
from typing import Iterable, Iterator, Optional, TextIO

EXTRA_FIELDS = ("method", "path", "httpStatus", "backend", "attempt", "cache", "attempts", "replayed")


def parse_lines(lines: Iterable[str]) -> Iterator[dict]:
    for line in lines:
        start = line.find("{")
        if start < 0:
            continue
        try:
            record = json.loads(line[start:])
        except json.JSONDecodeError:
            continue
        if isinstance(record, dict) and "event" in record and "timestamp" in record:
            yield record


def trace(records: Iterable[dict], correlation_id: str) -> list[dict]:
    return sorted((r for r in records if r.get("correlationId") == correlation_id), key=lambda r: r["timestamp"])


def summarize(records: Iterable[dict]) -> dict:
    by_level: Counter = Counter()
    errors: Counter = Counter()
    for r in records:
        by_level[(r.get("component"), r.get("level"))] += 1
        if r.get("errorCode"):
            errors[(r.get("component"), r.get("event"), r.get("errorCode"))] += 1
    return {"levels": by_level, "errors": errors}


def format_record(r: dict) -> str:
    extra = " ".join(f"{k}={r[k]}" for k in EXTRA_FIELDS if r.get(k) not in (None, False, ""))
    duration = f"{r['durationMs']:.1f}ms" if isinstance(r.get("durationMs"), (int, float)) else ""
    error = f" ERR={r['errorCode']}" if r.get("errorCode") else ""
    ident = r.get("messageId") or r.get("requestId") or ""
    return (f"{r['timestamp'][11:23]}  {r.get('level', ''):<7} {r.get('component', ''):<16} {r['event']:<26} "
            f"{str(r.get('result') or ''):<22} {duration:>9}{error}  {ident} {extra}").rstrip()


def read_inputs(paths: list[str], stdin: TextIO) -> Iterator[str]:
    if not paths:
        yield from stdin
        return
    for pattern in paths:
        # PowerShell nu expandează `*`: expandăm aici, ca aceeași comandă să meargă pe Windows și pe Linux.
        matches = sorted(glob.glob(pattern)) or [pattern]
        for path in matches:
            try:
                with open(path, encoding="utf-8", errors="replace") as handle:
                    yield from handle
            except OSError as exc:
                print(f"nu pot citi {path}: {exc.strerror}", file=sys.stderr)


def main(argv: Optional[list[str]] = None, stdin: TextIO = sys.stdin, out: TextIO = sys.stdout) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("correlation_id", nargs="?")
    parser.add_argument("files", nargs="*")
    parser.add_argument("--summary", action="store_true")
    args = parser.parse_args(argv)
    if args.summary and args.correlation_id:
        args.files.insert(0, args.correlation_id)
        args.correlation_id = None
    records = list(parse_lines(read_inputs(args.files, stdin)))
    if args.summary or not args.correlation_id:
        result = summarize(records)
        print(f"{len(records)} evenimente JSON", file=out)
        print("\nNiveluri pe componentă:", file=out)
        for (component, level), n in sorted(result["levels"].items(), key=lambda x: (str(x[0][0]), str(x[0][1]))):
            print(f"  {component:<18} {level:<8} {n}", file=out)
        print("\nErori (componentă, eveniment, cod):", file=out)
        for (component, event, code), n in result["errors"].most_common(20):
            print(f"  {n:>6}  {component} / {event} / {code}", file=out)
        if not result["errors"]:
            print("  niciuna", file=out)
        return 0
    flow = trace(records, args.correlation_id)
    if not flow:
        print(f"Niciun eveniment cu correlationId={args.correlation_id}", file=out)
        return 1
    components = sorted({r.get("component") for r in flow})
    print(f"{len(flow)} evenimente, componente: {', '.join(components)}\n", file=out)
    for r in flow:
        print(format_record(r), file=out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
