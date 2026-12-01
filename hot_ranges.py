#!/usr/bin/env python3
"""
hot_ranges.py - Identify hot shard key ranges from oplog data

Analyzes insert patterns in an oplog collection to find which shard key ranges
are receiving the most write traffic on a given shard.

Usage:
    python hot_ranges.py --db DB --ns NAMESPACE --sk1 FIELD --sk2 FIELD [--uri URI] [--top N]
"""

import argparse
from datetime import datetime, timezone

from pymongo import MongoClient


def micros_to_dt(value):
    """Convert microseconds-since-epoch Int64 to a UTC datetime string."""
    try:
        v = int(value)
    except (TypeError, ValueError):
        return str(value)
    if v < 1_000_000_000_000:  # below ~Sep 2001 in micros = not a real timestamp
        return f"(raw: {v})"
    return datetime.fromtimestamp(v / 1_000_000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def fmt_ts_range(min_ts, max_ts, is_micros):
    if min_ts is None and max_ts is None:
        return "n/a"
    if is_micros:
        return f"{micros_to_dt(min_ts)}  →  {micros_to_dt(max_ts)}"
    return f"{min_ts}  →  {max_ts}"


def analyze(uri, database, ns, sk1, sk2, top_n):
    client = MongoClient(uri)
    oplog = client[database]["oplog"]

    total_inserts = oplog.count_documents({"ns": ns, "op": "i"})
    total_deletes = oplog.count_documents({"ns": ns, "op": "d"})
    migration_deletes = oplog.count_documents({"ns": ns, "op": "d", "fromMigrate": True})
    app_deletes = total_deletes - migration_deletes

    print(f"\nNamespace : {ns}")
    print(f"Shard key : {{ {sk1}: 1, {sk2}: 1 }}")
    print(f"Inserts   : {total_inserts:,}")
    print(f"Deletes   : {total_deletes:,}  ({migration_deletes:,} chunk-migration, {app_deletes:,} application)")
    print()

    if total_inserts == 0:
        print("No inserts found — nothing to analyze.")
        client.close()
        return

    # Group inserts by first shard key field, collect second shard key stats
    pipeline = [
        {"$match": {"ns": ns, "op": "i"}},
        {"$group": {
            "_id": f"$o.{sk1}",
            "count": {"$sum": 1},
            "minSk2": {"$min": f"$o.{sk2}"},
            "maxSk2": {"$max": f"$o.{sk2}"},
        }},
        {"$sort": {"count": -1}},
    ]
    rows = list(oplog.aggregate(pipeline))
    client.close()

    if not rows:
        print("Aggregation returned no results.")
        return

    counts = [r["count"] for r in rows]
    total = sum(counts)
    n = len(counts)
    sorted_desc = sorted(counts, reverse=True)

    def pct_at(frac):
        return sorted_desc[min(int(n * frac), n - 1)]

    print(f"Unique '{sk1}' values : {n:,}")
    print(f"Insert distribution  : max={max(counts)}, avg={total/n:.1f}, min={min(counts)}")
    print(f"Percentiles          : p50={pct_at(0.50)}, top-10%={pct_at(0.10)}, top-1%={pct_at(0.01)}")
    print()

    # Detect whether sk2 looks like microsecond timestamps (check multiple samples)
    sk2_samples = [int(r["minSk2"]) for r in rows if r.get("minSk2") is not None]
    is_micros = sum(1 for v in sk2_samples if v > 1_000_000_000_000) > len(sk2_samples) // 2

    sk2_label = f"{sk2} range (UTC)" if is_micros else f"{sk2} range"
    col1_w = max(len(sk1), max(len(str(r["_id"] or "")) for r in rows[:top_n]))
    col1_w = min(col1_w, 55)

    header = f"{'#':>3}  {'inserts':>7}  {'%':>6}  {sk1:<{col1_w}}  {sk2_label}"
    sep = "-" * len(header)
    print(f"Top {top_n} hot ranges by insert count:")
    print(sep)
    print(header)
    print(sep)

    for i, row in enumerate(rows[:top_n], 1):
        sk1_val = str(row["_id"] or "(null)")
        if len(sk1_val) > col1_w:
            sk1_val = sk1_val[:col1_w - 1] + "…"
        count = row["count"]
        pct = count / total * 100
        ts_range = fmt_ts_range(row.get("minSk2"), row.get("maxSk2"), is_micros)
        print(f"{i:>3}  {count:>7,}  {pct:>5.1f}%  {sk1_val:<{col1_w}}  {ts_range}")

    top_n_sum = sum(r["count"] for r in rows[:top_n])
    print(sep)
    print(f"Top {top_n}: {top_n_sum:,} inserts ({top_n_sum/total*100:.1f}% of total {total:,})")


def main():
    parser = argparse.ArgumentParser(
        description="Identify hot shard key ranges from oplog data",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--uri", default="mongodb://localhost:27017", help="MongoDB URI")
    parser.add_argument("--db", required=True, help="Database containing the oplog collection")
    parser.add_argument("--ns", required=True, help="Namespace to analyze (db.collection)")
    parser.add_argument("--sk1", required=True, help="First (leading) shard key field")
    parser.add_argument("--sk2", required=True, help="Second shard key field")
    parser.add_argument("--top", type=int, default=20, help="Number of top hot ranges to display")
    args = parser.parse_args()

    analyze(
        uri=args.uri,
        database=args.db,
        ns=args.ns,
        sk1=args.sk1,
        sk2=args.sk2,
        top_n=args.top,
    )


if __name__ == "__main__":
    main()
