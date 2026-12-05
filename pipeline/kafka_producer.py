"""
kafka_producer.py — SPEED LAYER INGESTION (Apache Kafka)
========================================================
Synopsis Phase 3: "Setting up Apache Kafka Broker & Developing Python Attack
Simulator/Producer".

Replays the live transaction window onto the Kafka topic `aml-transactions`,
and can splice a mule-ring attack burst into the stream while it runs. This is
the real producer: it speaks to an actual broker over the Kafka protocol.

Start a broker first (from the pipeline/ directory):

    docker compose up -d

Then:

    python pipeline/kafka_producer.py                     # replay at 60x
    python pipeline/kafka_producer.py --speed 10          # slower, watchable
    python pipeline/kafka_producer.py --inject-at 30      # attack 30s in
    python pipeline/kafka_producer.py --attack-only       # just the burst

The consumer is pipeline/spark_stream.py.

If you have no broker and just want to see detection work, the Flask console at
/console runs the same engine in-process and needs neither Kafka nor Spark.
"""

from __future__ import annotations

import argparse
import csv
import importlib
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DERIVED = os.path.join(BASE_DIR, "data", "derived")
LIVE_CSV = os.path.join(BASE_DIR, "data", "live_stream.csv")

TOPIC = "aml-transactions"


def need_kafka():
    try:
        return importlib.import_module("kafka").KafkaProducer
    except ImportError:
        sys.exit(
            "kafka-python is not installed.\n"
            "    pip install kafka-python\n"
            "and start a broker with:  cd pipeline && docker compose up -d"
        )


def load_live_rows() -> list[dict]:
    if not os.path.exists(LIVE_CSV):
        sys.exit(f"Missing {LIVE_CSV}. Run pipeline/spark_batch.py first.")
    rows = []
    with open(LIVE_CSV, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            r["amount"] = float(r["amount"])
            r["is_laundering"] = int(r.get("is_laundering") or 0)
            rows.append(r)
    rows.sort(key=lambda t: t["timestamp"])
    return rows


def load_dormant_accounts() -> list[dict]:
    """Dormant accounts from the Spark baseline, for the attack simulator."""
    path = os.path.join(DERIVED, "account_baseline.csv")
    if not os.path.exists(path):
        return []
    out = []
    with open(path, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if r.get("is_dormant") == "True" and r.get("account_namespace") == "BANK":
                out.append({
                    "account": r["account_key"].split(":")[-1],
                    "median_balance": float(r["median_balance"] or 0),
                    "dormancy_days": int(r["dormancy_days"] or 0),
                })
    return out


def build_attack(rng: random.Random, start: datetime, dormant: list[dict],
                 targets: int, leg_gap: int, inflow_multiple: float,
                 post_freeze: int, ring_id: str) -> list[dict]:
    """
    One smurfing burst: a large inflow into a dormant account, rapid fan-out to
    several beneficiaries, a cycle-closing leg, then further attempts that
    should meet a frozen account.
    """
    if not dormant:
        sys.exit("No dormant BANK accounts in the baseline — run spark_batch.py first.")

    hub = rng.choice(dormant)
    median = max(hub["median_balance"], 1.0)
    inflow = round(median * inflow_multiple, 2)
    origin = f"ACC-{rng.randint(10000, 12999)}"
    beneficiaries = [f"ACC-{rng.randint(10000, 12999)}" for _ in range(targets)]

    events: list[dict] = []

    def emit(ts: datetime, src: str, dst: str, amount: float, note: str):
        events.append({
            "transaction_id": f"{ring_id}-{len(events) + 1:03d}",
            "timestamp": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "source_account": src,
            "target_account": dst,
            "amount": round(float(amount), 2),
            "channel": "IMPS",
            "is_laundering": 1,
            "ring_id": ring_id,
            "injected": True,
            "note": note,
        })

    emit(start, origin, hub["account"], inflow, "dormancy breach inflow")

    remaining = inflow * 0.9
    splits = []
    for _ in range(targets - 1):
        part = round(remaining * rng.uniform(0.12, 0.30), 2)
        splits.append(part)
        remaining -= part
    splits.append(round(remaining, 2))

    leg_ts = start
    for i, (tgt, amt) in enumerate(zip(beneficiaries, splits), 1):
        leg_ts = start + timedelta(seconds=leg_gap * i)
        emit(leg_ts, hub["account"], tgt, amt, f"fan-out leg {i}")

    # The first beneficiary closes the loop: it was paid before the freeze, so
    # the edge exists and the cycle can still complete.
    cycle_ts = leg_ts + timedelta(seconds=leg_gap)
    emit(cycle_ts, beneficiaries[0], origin, round(splits[0] * 0.7, 2), "cycle close")

    for i in range(1, post_freeze + 1):
        emit(cycle_ts + timedelta(seconds=leg_gap * i), hub["account"],
             f"ACC-{rng.randint(10000, 12999)}",
             round(median * rng.uniform(3, 12), 2), f"post-freeze attempt {i}")

    print(f"[producer] attack {ring_id}: hub {hub['account']} "
          f"(idle {hub['dormancy_days']}d, median {median:,.0f}) "
          f"inflow {inflow:,.0f} = {inflow_multiple:.0f}x, "
          f"{targets} legs + {post_freeze} post-freeze attempts")
    return events


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--speed", type=float, default=60.0,
                    help="simulated seconds per real second")
    ap.add_argument("--limit", type=int, default=0, help="stop after N messages")
    ap.add_argument("--inject-at", type=float, default=-1,
                    help="real seconds into the replay to splice an attack burst")
    ap.add_argument("--attack-only", action="store_true",
                    help="send only an attack burst and exit")
    ap.add_argument("--targets", type=int, default=7)
    ap.add_argument("--leg-gap", type=int, default=25)
    ap.add_argument("--inflow-multiple", type=float, default=60.0)
    ap.add_argument("--post-freeze", type=int, default=4)
    ap.add_argument("--seed", type=int, default=1337)
    args = ap.parse_args()

    KafkaProducer = need_kafka()
    rng = random.Random(args.seed)

    try:
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            value_serializer=lambda v: json.dumps(v).encode(),
            key_serializer=lambda k: (k or "").encode(),
            acks="all",
            linger_ms=5,
        )
    except Exception as exc:                                   # noqa: BLE001
        sys.exit(f"Cannot reach a Kafka broker at {args.bootstrap}: {exc}\n"
                 "Start one with:  cd pipeline && docker compose up -d")

    print(f"[producer] connected to {args.bootstrap}, topic '{args.topic}'")

    if args.attack_only:
        events = build_attack(rng, datetime.now(), load_dormant_accounts(),
                              args.targets, args.leg_gap, args.inflow_multiple,
                              args.post_freeze, "INJ-1")
        for e in events:
            producer.send(args.topic, key=e["source_account"], value=e)
        producer.flush()
        print(f"[producer] sent {len(events)} attack messages")
        return

    rows = load_live_rows()
    print(f"[producer] replaying {len(rows):,} transactions at {args.speed}x")

    t0 = time.time()
    first = datetime.strptime(rows[0]["timestamp"], "%Y-%m-%d %H:%M:%S")
    injected = False
    sent = 0

    for row in rows:
        ts = datetime.strptime(row["timestamp"], "%Y-%m-%d %H:%M:%S")
        due = (ts - first).total_seconds() / args.speed
        wait = due - (time.time() - t0)
        if wait > 0:
            time.sleep(min(wait, 5.0))

        if (not injected and args.inject_at >= 0
                and (time.time() - t0) >= args.inject_at):
            injected = True
            for e in build_attack(rng, ts, load_dormant_accounts(), args.targets,
                                  args.leg_gap, args.inflow_multiple,
                                  args.post_freeze, "INJ-1"):
                producer.send(args.topic, key=e["source_account"], value=e)
                sent += 1

        producer.send(args.topic, key=row["source_account"], value={
            "transaction_id": row["transaction_id"],
            "timestamp": row["timestamp"],
            "source_account": row["source_account"],
            "target_account": row["target_account"],
            "amount": row["amount"],
            "channel": row.get("channel", ""),
            "is_laundering": row["is_laundering"],
            "ring_id": row.get("ring_id", ""),
            "injected": False,
        })
        sent += 1
        if sent % 500 == 0:
            print(f"[producer] {sent:,} messages sent")
        if args.limit and sent >= args.limit:
            break

    producer.flush()
    print(f"[producer] done — {sent:,} messages in {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
