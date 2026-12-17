"""Checks for the load test (Stage 7). Used by load-tests.ps1 and its offline dry run.
Every input is a file the PowerShell script wrote from data read inside the cluster
(the k6 job's log, Prometheus answers, psql output). Nothing private is printed.

Commands:
  pairs   Zero loss for one load step. k6 numbers its pings 0..N-1 (its iteration
          number); with V vehicles, ping i is vehicle i % V, sequence i // V + 1.
          --k6-log   the k6 job's log: the RESULT line and one "FAILED <i> <status>"
                     line per ping the API refused or did not answer in time
          --stored   one "<vehicle number> <sequence>" line (or "n|seq", psql's default)
                     per row Citus holds for the step's run ID (duplicates would appear
                     as repeated lines)
          Lost = accepted by the API but not in Citus. Unexpected = in Citus but never
          sent. Stored after a failure = k6 gave up on it (timeout) but it was stored:
          not an error, the client simply did not see the answer. PASS needs a complete
          failure log, 0 lost, 0 unexpected and 0 duplicates.
  step    Decides whether a ladder step passed, from the k6 RESULT and the Kafka lag
          samples (--lag "epoch:value,..."). Prints one JSON line; exit code 0 always.
  table   Prints the ladder table from the step JSON lines (--steps file).
"""
import argparse
import json
import re
import sys

RESULT = re.compile(r"RESULT (\{.*\})")
FAILED = re.compile(r"FAILED (\d+) (\d+)")


def read_k6_log(path):
    result, failed, truncated = None, {}, False
    with open(path, encoding="utf-8", errors="replace") as handle:
        for line in handle:
            match = RESULT.search(line)
            if match:
                result = json.loads(match.group(1))
                continue
            if "FAILED_LOG_TRUNCATED" in line:
                truncated = True
                continue
            match = FAILED.search(line)
            if match:
                failed[int(match.group(1))] = int(match.group(2))
    if result is None:
        raise SystemExit(f"No RESULT line in {path}")
    return result, failed, truncated


def read_stored(path):
    rows = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            parts = line.replace("|", " ").split()
            if len(parts) == 2:
                rows.append((int(parts[0]), int(parts[1])))
    return rows


def check_pairs(result, failed, truncated, stored_rows):
    vehicles = int(result["vehicles"])
    sent = int(result["iterations"])
    if vehicles <= 0:
        raise SystemExit("The run did not use numbered vehicles (VEHICLES=0).")
    stored = set()
    outside = 0
    for vehicle, sequence in stored_rows:
        if not 0 <= vehicle < vehicles or sequence < 1:
            outside += 1
            continue
        stored.add((sequence - 1) * vehicles + vehicle)
    failed_set = set(failed)
    accepted = set(range(sent)) - failed_set
    lost = sorted(accepted - stored)
    unexpected = sorted(i for i in stored if i >= sent) + ([-1] * outside)
    log_complete = not truncated and len(failed_set) == int(result["failed"])
    report = {
        "sent": sent,
        "accepted_k6": int(result["accepted"]),
        "accepted_by_pairs": len(accepted),
        "failed_k6": int(result["failed"]),
        "failed_logged": len(failed_set),
        "failure_log_complete": log_complete,
        "stored_rows": len(stored_rows),
        "duplicates": len(stored_rows) - len(stored) - outside,
        "lost": len(lost),
        "unexpected": len(unexpected),
        "stored_after_failure": len(stored & failed_set),
        "lost_examples": lost[:5],
    }
    report["pass"] = (
        log_complete
        and report["accepted_by_pairs"] == report["accepted_k6"]
        and report["lost"] == 0
        and report["unexpected"] == 0
        and report["duplicates"] == 0
    )
    return report


def print_pairs(report, vehicles):
    def pair(i):
        return f"vehicle {i % vehicles} #{i // vehicles + 1}"

    print(f"Pings sent (k6)                          {report['sent']:>9,}")
    print(f"Accepted by the API (k6)                 {report['accepted_k6']:>9,}")
    print(f"Refused or unanswered (k6, all logged: {'yes' if report['failure_log_complete'] else 'NO'}) {report['failed_k6']:>6,}")
    print(f"Rows in Citus for this run               {report['stored_rows']:>9,}")
    print(f"Lost (accepted, not in Citus)            {report['lost']:>9,}")
    print(f"Unexpected (in Citus, never sent)        {report['unexpected']:>9,}")
    print(f"Duplicates (same ping twice in Citus)    {report['duplicates']:>9,}")
    print(f"Stored although k6 saw no answer         {report['stored_after_failure']:>9,}  (not an error)")
    for i in report["lost_examples"]:
        print(f"  lost: {pair(i)}")
    verdict = "PASS" if report["pass"] else "FAIL"
    print(
        f"RESULT: {verdict} sent={report['sent']} accepted={report['accepted_k6']} "
        f"stored={report['stored_rows']} lost={report['lost']} "
        f"unexpected={report['unexpected']} duplicates={report['duplicates']}"
    )


# ------------------------------------------------------------------ ladder steps

def parse_lag(text):
    samples = []
    for item in filter(None, (text or "").split(",")):
        epoch, value = item.split(":")
        samples.append((float(epoch), float(value)))
    return sorted(samples)


def lag_growth(samples, window):
    """Lag at the last sample minus the lag about `window` seconds before it."""
    if len(samples) < 2:
        return None, None
    end_time, end_lag = samples[-1]
    earlier = [lag for time, lag in samples if time <= end_time - window]
    start_lag = earlier[-1] if earlier else samples[0][1]
    return end_lag, end_lag - start_lag


def evaluate_step(result, lag_samples, p95_limit_ms, error_limit_pct,
                  lag_floor, lag_growth_limit, window=60):
    attempted = result["requests"] + result["dropped"]
    not_accepted = result["failed"] + result["dropped"]
    error_pct = 100.0 * not_accepted / attempted if attempted else 100.0
    end_lag, growth = lag_growth(lag_samples, window)
    reasons = []
    if error_pct > error_limit_pct:
        reasons.append(f"errors {error_pct:.2f}% > {error_limit_pct}%")
    if result["p95_ms"] > p95_limit_ms:
        reasons.append(f"p95 {result['p95_ms']} ms > {p95_limit_ms} ms")
    if end_lag is None:
        reasons.append("no Kafka lag samples")
    elif end_lag >= lag_floor and growth >= lag_growth_limit:
        reasons.append(
            f"Kafka lag still growing: {end_lag:,.0f} at the end, "
            f"+{growth:,.0f} in the last {window} s"
        )
    return {
        "passed": not reasons,
        "error_pct": round(error_pct, 3),
        "end_lag": end_lag,
        "lag_growth": growth,
        "reasons": reasons,
    }


def format_table(steps):
    header = (
        "WRITERS STORE", "API PODS", "TARGET/S", "SENT/S", "ACCEPTED", "ERRORS", "P50 MS", "P95 MS", "P99 MS",
        "LAG END", "WRITERS", "STORED/S", "API CPU", "WRITER CPU", "K6 CPU", "RESULT",
    )
    rows = [header]
    for step in steps:
        batch = int(step.get("writer_batch") or 1)
        rows.append((
            "1 at a time" if batch == 1 else f"batches of {batch}",
            f"{step.get('api_replicas') or '-'}",
            f"{step['target_rate']:,}",
            f"{step['achieved_per_s']:,.0f}",
            f"{step['accepted']:,}",
            f"{step['error_pct']:.2f}%",
            f"{step['p50_ms']}",
            f"{step['p95_ms']}",
            f"{step['p99_ms']}",
            "-" if step.get("end_lag") is None else f"{step['end_lag']:,.0f}",
            f"{step.get('writers', '-')}",
            f"{step.get('stored_per_s', 0):,.0f}",
            f"{step.get('api_cores', 0):.2f}",
            f"{step.get('writer_cores', 0):.2f}",
            f"{step.get('k6_cores', 0):.2f}",
            "pass" if step["passed"] else "STOP",
        ))
    widths = [max(len(row[i]) for row in rows) for i in range(len(header))]
    return "\n".join(
        "  ".join(cell.rjust(widths[i]) if i < len(header) - 1 else cell
                  for i, cell in enumerate(row))
        for row in rows
    )


def main(argv=None):
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("pairs")
    p.add_argument("--k6-log", required=True)
    p.add_argument("--stored", required=True)
    s = sub.add_parser("step")
    s.add_argument("--k6-log", required=True)
    s.add_argument("--lag", default="")
    s.add_argument("--p95-limit-ms", type=float, default=250)
    s.add_argument("--error-limit-pct", type=float, default=1.0)
    s.add_argument("--lag-floor", type=float, default=2000)
    s.add_argument("--lag-growth-limit", type=float, default=1000)
    t = sub.add_parser("table")
    t.add_argument("--steps", required=True)
    args = parser.parse_args(argv)

    if args.command == "pairs":
        result, failed, truncated = read_k6_log(args.k6_log)
        report = check_pairs(result, failed, truncated, read_stored(args.stored))
        print_pairs(report, int(result["vehicles"]))
        return 0 if report["pass"] else 1
    if args.command == "step":
        result, _, _ = read_k6_log(args.k6_log)
        verdict = evaluate_step(
            result, parse_lag(args.lag), args.p95_limit_ms, args.error_limit_pct,
            args.lag_floor, args.lag_growth_limit,
        )
        print(json.dumps({**result, **verdict}))
        return 0
    with open(args.steps, encoding="utf-8") as handle:
        steps = [json.loads(line) for line in handle if line.strip()]
    print(format_table(steps))
    return 0


if __name__ == "__main__":
    sys.exit(main())
