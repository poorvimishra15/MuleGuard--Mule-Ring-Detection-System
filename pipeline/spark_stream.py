"""
spark_stream.py — PROCESSING ENGINE (Apache Spark Structured Streaming)
========================================================================
Synopsis Phase 4: "PySpark Structured Streaming Engine Development (Stream-Batch
Join & Windowing)".

Consumes `aml-transactions` from Kafka, joins each arriving event against the
HDFS/Parquet account baseline written by spark_batch.py, applies the composite
Mule Risk Index over a sliding window, and emits freeze tokens to the output
topic `aml-containment-actions`.

This is the stream-batch join the synopsis specifies: a streaming DataFrame
joined to a static DataFrame read from the Parquet warehouse. Spark broadcasts
the baseline to the executors, so no history is re-read per event.

Run (after `docker compose up -d` and with the producer running):

    python pipeline/spark_stream.py
    python pipeline/spark_stream.py --console        # print to terminal too

Requires the Kafka connector JAR, which Spark fetches on first run:
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
It is wired in below via spark.jars.packages, so plain `python` works provided
the machine can reach Maven Central once.

Note on scope
-------------
Condition 3 (4-hop cycle traversal) needs graph state across micro-batches.
That is done in foreachBatch against a rolling edge window rather than in pure
SQL, because Structured Streaming has no native cycle operator. The Flask
console runs the same three conditions in-process for the interactive demo.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from collections import defaultdict, deque
from datetime import timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WAREHOUSE = os.path.join(BASE_DIR, "warehouse")
CHECKPOINT = os.path.join(BASE_DIR, "warehouse", "_checkpoints", "aml_stream")

IN_TOPIC = "aml-transactions"
OUT_TOPIC = "aml-containment-actions"

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

EVENT_SCHEMA = T.StructType([
    T.StructField("transaction_id", T.StringType()),
    T.StructField("timestamp", T.StringType()),
    T.StructField("source_account", T.StringType()),
    T.StructField("target_account", T.StringType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("channel", T.StringType()),
    T.StructField("is_laundering", T.IntegerType()),
    T.StructField("ring_id", T.StringType()),
    T.StructField("injected", T.BooleanType()),
])

# Streaming thresholds. These match detection_engine.py so the Kafka path and
# the in-process console reach the same verdicts.
DORMANCY_MULTIPLE = 20.0
WINDOW_SECONDS = 600
MIN_TARGETS = 4
MIN_DISPERSED = 0.35
CYCLE_MAX_HOPS = 4


class RingState:
    """
    Rolling per-account state carried across micro-batches.

    Structured Streaming's built-in aggregations cannot express "has this
    account fanned out to N distinct targets since its suspicious inflow", so
    the state is held here and updated inside foreachBatch.
    """

    def __init__(self) -> None:
        self.breach: dict[str, tuple] = {}        # account -> (ts, inflow_total)
        self.outflow: dict[str, list] = defaultdict(list)
        self.frozen: dict[str, dict] = {}
        self.edges: deque = deque()               # (ts, src, dst)
        self.blocked = 0
        self.processed = 0

    def prune(self, now) -> None:
        cutoff = now - timedelta(seconds=WINDOW_SECONDS)
        while self.edges and self.edges[0][0] < cutoff:
            self.edges.popleft()
        for acc, legs in list(self.outflow.items()):
            self.outflow[acc] = [o for o in legs if o[0] >= cutoff]
            if not self.outflow[acc]:
                del self.outflow[acc]

    def find_cycle(self, start: str) -> list[str] | None:
        adj: dict[str, set] = defaultdict(set)
        for _ts, s, d in self.edges:
            adj[s].add(d)
        stack = [(start, [start])]
        while stack:
            node, path = stack.pop()
            if len(path) > CYCLE_MAX_HOPS:
                continue
            for nxt in adj.get(node, ()):
                if nxt == start and len(path) >= 2:
                    return path + [start]
                if nxt not in path and len(path) < CYCLE_MAX_HOPS:
                    stack.append((nxt, path + [nxt]))
        return None


def process_batch(batch_df, batch_id: int, baseline: dict, state: RingState,
                  producer, out_topic: str, to_console: bool):
    rows = batch_df.collect()
    if not rows:
        return

    actions = []
    for r in sorted(rows, key=lambda x: x["event_time"]):
        ts = r["event_time"]
        src, dst, amt = r["source_account"], r["target_account"], float(r["amount"] or 0)
        state.processed += 1
        state.prune(ts)

        # --- enforcement -------------------------------------------------- #
        if src in state.frozen:
            state.blocked += 1
            if to_console:
                print(f"  {ts:%H:%M:%S}  REJECT  {src} -> {dst}  {amt:>10,.0f}  (sender frozen)")
            continue

        state.edges.append((ts, src, dst))
        state.outflow[src].append((ts, amt, dst))

        # --- condition 1: dormancy breach on the receiving account --------- #
        b = baseline.get(dst)
        if b and b["is_dormant"] and dst not in state.breach and dst not in state.frozen:
            if amt > DORMANCY_MULTIPLE * max(b["median_balance"], 1.0):
                state.breach[dst] = (ts, amt)
                ratio = amt / max(b["median_balance"], 1.0)
                if to_console:
                    print(f"  {ts:%H:%M:%S}  WATCH   {dst}  inflow {amt:,.0f} = {ratio:.1f}x median")

        # --- condition 2: rapid fan-out from a watched account ------------- #
        if src in state.breach:
            breach_ts, inflow = state.breach[src]
            legs = [o for o in state.outflow[src] if o[0] >= breach_ts]
            targets = {o[2] for o in legs}
            dispersed = sum(o[1] for o in legs) / max(inflow, 1.0)
            span = (legs[-1][0] - legs[0][0]).total_seconds() if legs else 0

            if len(targets) >= MIN_TARGETS and dispersed >= MIN_DISPERSED:
                cycle = state.find_cycle(src)
                state.frozen[src] = {"at": ts, "inflow": inflow}
                del state.breach[src]
                state.blocked += 1

                action = {
                    "action": "FREEZE",
                    "account": src,
                    "detected_at": ts.strftime("%Y-%m-%d %H:%M:%S"),
                    "batch_id": batch_id,
                    "inflow": round(inflow, 2),
                    "inflow_ratio": round(inflow / max(baseline.get(src, {}).get("median_balance", 1.0), 1.0), 1),
                    "distinct_targets": len(targets),
                    "dispersed_pct": round(dispersed * 100, 1),
                    "span_seconds": int(span),
                    "cycle": " -> ".join(cycle) if cycle else None,
                    "conditions_met": 2 + (1 if cycle else 0),
                    "ring_id": r["ring_id"] or "",
                }
                actions.append(action)
                print(f"  {ts:%H:%M:%S}  FREEZE  {src}  "
                      f"{len(targets)} targets / {dispersed*100:.0f}% dispersed / {int(span)}s"
                      + (f"  cycle: {action['cycle']}" if cycle else ""))

    if actions and producer is not None:
        for a in actions:
            producer.send(out_topic, key=a["account"].encode(), value=json.dumps(a).encode())
        producer.flush()
        print(f"[stream] batch {batch_id}: emitted {len(actions)} freeze token(s) "
              f"to '{out_topic}'")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--in-topic", default=IN_TOPIC)
    ap.add_argument("--out-topic", default=OUT_TOPIC)
    ap.add_argument("--master", default="local[2]")
    ap.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    ap.add_argument("--console", action="store_true", help="print every decision")
    ap.add_argument("--warehouse", default=WAREHOUSE,
                    help="local dir (default) or hdfs://host:port/path -- must "
                         "match whatever spark_batch.py --warehouse wrote")
    args = ap.parse_args()

    # A URI cannot be checked with os.path; let Spark raise if it is missing.
    is_uri = "://" in args.warehouse
    baseline_path = ("/".join([args.warehouse.rstrip("/"), "account_baseline"])
                     if is_uri else os.path.join(args.warehouse, "account_baseline"))
    if not is_uri and not os.path.exists(baseline_path):
        raise SystemExit(
            f"No baseline at {baseline_path}.\nRun: python pipeline/spark_batch.py"
        )

    spark = (
        SparkSession.builder
        .appName("MuleGuard-SpeedLayer")
        .master(args.master)
        .config("spark.jars.packages", KAFKA_PKG)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    print(f"[stream] Spark {spark.version}, reading '{args.in_topic}' from {args.bootstrap}")

    # ---- the batch side of the stream-batch join -------------------------- #
    base_df = spark.read.parquet(baseline_path)
    bank = (base_df
            .filter(F.col("account_namespace") == "BANK")
            .select(
                F.regexp_replace("account_key", "^BANK:", "").alias("account"),
                "median_balance", "is_dormant", "dormancy_days"))
    baseline = {
        r["account"]: {"median_balance": float(r["median_balance"] or 0),
                       "is_dormant": bool(r["is_dormant"]),
                       "dormancy_days": int(r["dormancy_days"] or 0)}
        for r in bank.collect()
    }
    dormant = sum(1 for v in baseline.values() if v["is_dormant"])
    print(f"[stream] baseline loaded: {len(baseline):,} bank accounts, {dormant:,} dormant")

    try:
        from kafka import KafkaProducer
        producer = KafkaProducer(bootstrap_servers=args.bootstrap)
    except Exception as exc:                                   # noqa: BLE001
        producer = None
        print(f"[stream] no output producer ({exc}); freeze tokens will print only")

    # ---- the streaming side ----------------------------------------------- #
    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.in_topic)
           .option("startingOffsets", args.starting_offsets)
           .option("failOnDataLoss", "false")
           .load())

    events = (raw
              .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
              .select("e.*")
              .withColumn("event_time", F.to_timestamp("timestamp"))
              .withWatermark("event_time", f"{WINDOW_SECONDS} seconds"))

    # Stream-batch join: every event is enriched with its target's baseline
    # before the risk rules run. Spark broadcasts the static side.
    base_for_join = bank.withColumnRenamed("account", "target_account")
    enriched = events.join(F.broadcast(base_for_join), on="target_account", how="left")

    state = RingState()
    os.makedirs(CHECKPOINT, exist_ok=True)

    query = (enriched.writeStream
             .foreachBatch(lambda df, bid: process_batch(
                 df, bid, baseline, state, producer, args.out_topic, args.console))
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime="2 seconds")
             .start())

    print("[stream] running — CTRL+C to stop\n")
    try:
        while query.isActive:
            time.sleep(10)
            print(f"[stream] processed {state.processed:,} events · "
                  f"{len(state.frozen)} frozen · {state.blocked} blocked")
    except KeyboardInterrupt:
        print("\n[stream] stopping…")
        query.stop()
        print(f"[stream] final: {state.processed:,} events, {len(state.frozen)} accounts frozen, "
              f"{state.blocked} transfers blocked")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
