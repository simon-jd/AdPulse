"""Render the replicated collector tables from complete matrix rows."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median

from adpulse.common import read_jsonl
from scripts.ingest_faults import MODES, require
from scripts.ingest_matrix import RATES, REPEATS, cell, plan, validate_unit


def table(headings, rows):
    print("| " + " | ".join(headings) + " |")
    print("| --- |" + " ---: |" * (len(headings) - 1))
    for row in rows:
        print("| " + " | ".join(map(str, row)) + " |")
    print()


def checked_rows(files, kinds):
    """Accept concatenated JSONL or individual unit files, keeping unit order intact."""
    units = defaultdict(list)
    for path in files:
        for row in read_jsonl(path):
            if "case" in row:
                kind = "drain" if row["case"] <= 2 else "fault"
                key = f'{kind}-{row["mode"]}'
            else:
                key = f'rate-{row["rate"]}-{row["repetition"]}'
            units[key].append(row)
    expected = [key for key, _ in plan() if key.split("-")[0] in kinds]
    require(set(units) == set(expected), f"missing or unexpected units: {set(expected) ^ set(units)}")
    for key in expected:
        validate_unit(key, units[key])
    return [row for key in expected for row in units[key]]


def faults(rows):
    print("## Fault checks\n")
    print("Cases 1 and 2 show seconds from broker kill return to the last of four ACKs,")
    print("including retries on the surviving quorum. Cases 3–5 have no timer.")
    print("HTTP counts include all attempts. Each row passed reconciliation.\n")
    data = []
    for row in sorted(rows, key=lambda r: (MODES.index(r["mode"]), r["case"])):
        counts = Counter(a["status"] for a in row["attempts"])
        drain = f'{row["drain_ns"] / 1e9:.6f}' if row["case"] <= 2 else "—"
        data.append([row["mode"], row["case"], row.get("killed_node", "—"), drain, counts[202],
                     counts[503], counts["timeout"], counts["connection_lost"], row["missing_ack_events"],
                     row["differences"], row["duplicate_business_keys"]])
    table(["Mode", "Case", "Broker", "Drain s", "202", "503", "Timeout", "Disconnect",
           "Missing ACK events", "Differences", "Duplicate keys"], data)


def stat(values, aggregate=median, fmt=".2f"):
    present = [v for v in values if v is not None]
    suffix = "" if len(present) == len(REPEATS) else f" (n={len(present)})"
    return (format(aggregate(present), fmt) if present else "—") + suffix


def latency(row, quantile):
    if row["ack_latency_ns"]:
        return row["ack_latency_ns"][quantile] / 1e6


def traced(row):
    tx = row["transactions"]
    return tx["count"] and not (row["trace_file_missing"] or tx["missing_acks"] or tx["repeated_ids"])


def capacity(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[row["mode"], row["rate"]].append(row)
    scores = {key: cell(group) for key, group in groups.items()}
    summaries, grid, pairs, stages = [], [], [], []
    for mode in MODES:
        best = None
        for rate in RATES:
            group = groups[mode, rate]
            score = scores[mode, rate]
            tx = [r["transactions"] for r in group if traced(r)]
            p99 = stat([latency(r, "p99") for r in group], max, ".3f")
            failed = stat([r["failure_fraction"] for r in group], max, ".4%")
            cpu = stat([r["cpu_ms_per_1000_events"] for r in group])
            eps = f'{score["events_per_second"]:.2f}'
            grid.append([mode, rate, score["passing_rounds"], eps,
                         stat([latency(r, "p50") for r in group], fmt=".3f"), p99,
                         stat([r["rejected_fraction"] for r in group], max, ".4%"), failed,
                         stat([t["requests"]["mean"] for t in tx]),
                         stat([t["events"]["mean"] for t in tx]), cpu])
            if score["sustainable"]:
                best = [mode, rate, eps, p99, failed, cpu]
            if mode == "A0":
                stages.append([rate] + [stat([t["stages"][s + "_ns"]["share"] for t in tx], fmt=".2%")
                                        for s in ("begin", "raw_flush", "manifest", "commit")])
                continue
            baseline = groups["A0", rate]
            deltas, tails = [], []
            for a, b in zip(baseline, group, strict=True):
                require(a["repetition"] == b["repetition"], "unpaired rounds")
                deltas.append(b["ack_events_per_second"] - a["ack_events_per_second"])
                if a["ack_latency_ns"] and b["ack_latency_ns"]:
                    tails.append(latency(b, "p99") - latency(a, "p99"))
            pairs.append([mode, rate, stat(deltas, fmt="+.2f"), stat(tails, fmt="+.3f"),
                          stat([a["failure_fraction"] for a in baseline], max, ".4%"), failed])
        summaries.append(best or [mode, "None", "—", "—", "—", "—"])

    print("## Highest qualifying offered rate\n")
    print("All five rounds must qualify. The top grid point gives a lower bound.\n")
    table(["Mode", "Req/s", "ACK events/s", "Worst p99 ms", "Worst failure", "CPU ms/1k"], summaries)
    print("## All loads\n")
    print("Medians across five rounds except for the passing count and worst p99, 503 and failure rates.")
    print("Transaction sizes use round means from complete traces. CPU is collector time per 1,000")
    print("acknowledged events. Parentheses give the available round count for incomplete metrics.")
    print("All scheduled failures, including timeouts and unsent requests, count against the budget.\n")
    table(["Mode", "Req/s", "Pass/5", "ACK events/s", "p50 ms", "p99 ms", "503", "Failure",
           "Req/txn", "Events/txn", "CPU ms/1k"], grid)
    print("## Paired differences from A0\n")
    print("Median of mode minus A0 within the same load and repetition. Failure rates are worst rounds.\n")
    table(["Mode", "Req/s", "Δ ACK events/s", "Δ p99 ms", "A0 failure", "Mode failure"], pairs)
    print("## A0 transaction time\n")
    print("Median of each stage’s round shares. Separate medians need not sum to 100%.\n")
    table(["Req/s", "Begin", "Raw through flush", "Manifest", "Commit"], stages)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("faults", "capacity"))
    parser.add_argument("files", type=Path, nargs="+", help="Complete units, in original within-unit order")
    args = parser.parse_args()
    if args.phase == "faults":
        faults(checked_rows(args.files, {"fault", "drain"}))
    else:
        capacity(checked_rows(args.files, {"rate"}))


if __name__ == "__main__":
    main()
