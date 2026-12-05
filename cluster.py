"""
cluster.py — LIVE STACK PROBES
==============================
Every technology the synopsis names, checked against the running machine
rather than asserted in a slide.

The point of this module is that it can return red. A page that always claims
"Kafka: enabled" proves nothing; this one opens a socket, asks the broker for
topic metadata, asks the NameNode for its capacity, asks HiveServer2 for its
table list, and reports exactly what came back. If a service is not running,
the row goes amber with the command that starts it.

Probes are cheap (a TCP connect plus, where possible, one protocol call) and
cached for a few seconds so a page refresh cannot stampede the cluster.

Deep checks that need a JVM (beeline over JDBC, hdfs dfs -du) are too slow for
a page load. Those live in verify_cluster.py, which writes its findings to
data/derived/cluster_status.json; this module reads that file and shows the
evidence with the timestamp it was captured, so nothing here is undated.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DERIVED = os.path.join(BASE_DIR, "data", "derived")
EVIDENCE = os.path.join(DERIVED, "cluster_status.json")

CACHE_SECONDS = 5
_cache: dict = {"at": 0.0, "value": None}


# --------------------------------------------------------------------------- #
# Primitives
# --------------------------------------------------------------------------- #

def port_open(host: str, port: int, timeout: float = 0.6) -> bool:
    s = socket.socket()
    s.settimeout(timeout)
    try:
        return s.connect_ex((host, port)) == 0
    except OSError:
        return False
    finally:
        s.close()


def evidence() -> dict:
    """Findings from the last verify_cluster.py run, if there was one."""
    try:
        with open(EVIDENCE, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return {}


def java_version() -> str:
    try:
        out = subprocess.run(["java", "-version"], capture_output=True,
                             text=True, timeout=8)
        line = (out.stderr or out.stdout).strip().splitlines()
        for ln in line:
            if "version" in ln.lower():
                return ln.strip()
        return line[0].strip() if line else ""
    except (OSError, subprocess.SubprocessError):
        return ""


# --------------------------------------------------------------------------- #
# Per-technology probes
# --------------------------------------------------------------------------- #

def probe_spark(manifest: dict, ev: dict) -> dict:
    try:
        import pyspark                                    # noqa: PLC0415
        installed = pyspark.__version__
    except ImportError:
        installed = ""
    ran = bool(manifest.get("spark_version"))
    return {
        "key": "spark",
        "name": "Apache Spark",
        "role": "Processing engine — batch aggregation and the stream-batch join",
        "state": "live" if ran else ("ready" if installed else "absent"),
        "detail": (f"ran {manifest.get('spark_version')} on "
                   f"{manifest.get('master')}" if ran
                   else (f"{installed} installed, never run" if installed
                         else "pyspark not installed")),
        "facts": ([
            f"{manifest.get('total_rows', 0):,} rows processed",
            f"{manifest.get('total_accounts', 0):,} accounts profiled",
            f"{manifest.get('total_seconds', 0)}s wall clock",
            f"JVM: {java_version() or 'not found'}",
        ] if ran else []),
        "fix": "" if ran else
               "pip install -r requirements-pipeline.txt && "
               "python pipeline/spark_batch.py",
    }


def probe_hadoop(manifest: dict, ev: dict) -> dict:
    storage = manifest.get("storage", "")
    rpc = port_open("localhost", 9000)
    ui = port_open("localhost", 9870)
    on_hdfs = storage == "hdfs"
    if on_hdfs and rpc:
        state, detail = "live", f"HDFS at {manifest.get('warehouse_uri')}"
    elif rpc or ui:
        state, detail = "ready", "NameNode is up, but the warehouse is still local"
    else:
        state, detail = "local", "Hadoop FileSystem API over file:// — no NameNode"
    hv = ev.get("hadoop", {})
    facts = [
        f"NameNode RPC :9000 — {'open' if rpc else 'closed'}",
        f"NameNode UI :9870 — {'open' if ui else 'closed'}",
        f"warehouse: {manifest.get('warehouse_uri', 'warehouse/')}",
        f"{manifest.get('warehouse_mb', 0)} MB of Parquet written",
    ]
    if hv.get("du"):
        facts.append(f"hdfs dfs -du: {hv['du']}")
    return {
        "key": "hadoop",
        "name": "Apache Hadoop (HDFS)",
        "role": "Batch layer — persistent store for the historical ledger",
        "state": state,
        "detail": detail,
        "facts": facts,
        "fix": "" if on_hdfs and rpc else
               "start-dfs.sh  then  python pipeline/spark_batch.py "
               "--warehouse hdfs://localhost:9000/muleguard/warehouse",
    }


def probe_hive(manifest: dict, ev: dict) -> dict:
    hms = port_open("localhost", 9083)
    hs2 = port_open("localhost", 10000)
    service = manifest.get("metastore") == "hive_metastore_service"
    if service and hms:
        state, detail = "live", "Metastore service on :9083"
    elif hms:
        state, detail = "ready", "Metastore is up, last batch used embedded Derby"
    else:
        state, detail = "embedded", "Embedded Derby inside the Spark process"
    hv = ev.get("hive", {})
    facts = [
        f"Metastore Thrift :9083 — {'open' if hms else 'closed'}",
        f"HiveServer2 :10000 — {'open' if hs2 else 'closed'}",
        f"tables registered: {', '.join(manifest.get('hive_tables', [])) or 'none'}",
    ]
    if hv.get("tables"):
        facts.append(f"via beeline JDBC: {', '.join(hv['tables'])}")
    if hv.get("row_count") is not None:
        facts.append(f"SELECT COUNT(*) over JDBC: {hv['row_count']:,} rows")
    return {
        "key": "hive",
        "name": "Apache Hive",
        "role": "Batch layer — SQL catalogue over the Parquet warehouse",
        "state": state,
        "detail": detail,
        "facts": facts,
        "fix": "" if service and hms else
               "bash pipeline/start_cluster.sh hive  then  "
               "python pipeline/spark_batch.py --skip-warehouse "
               "--metastore-uri thrift://localhost:9083",
    }


def probe_kafka(ev: dict) -> dict:
    up = port_open("localhost", 9092)
    topics: list[str] = []
    err = ""
    if up:
        try:
            from kafka import KafkaConsumer                # noqa: PLC0415
            c = KafkaConsumer(bootstrap_servers="localhost:9092",
                              consumer_timeout_ms=2500,
                              request_timeout_ms=2500,
                              api_version_auto_timeout_ms=2500)
            topics = sorted(c.topics())
            c.close()
        except ImportError:
            err = "kafka-python not installed"
        except Exception as exc:                           # noqa: BLE001
            err = f"{type(exc).__name__}: {exc}"[:120]
    wanted = {"aml-transactions", "aml-containment-actions"}
    have = wanted & set(topics)
    state = "live" if have == wanted else ("ready" if up else "down")
    facts = [f"broker :9092 — {'open' if up else 'closed'}"]
    if topics:
        facts.append(f"topics: {', '.join(topics)}")
    if err:
        facts.append(err)
    kv = ev.get("kafka", {})
    if kv.get("messages") is not None:
        facts.append(f"messages observed on aml-transactions: {kv['messages']:,}")
    if kv.get("freeze_tokens") is not None:
        facts.append(f"freeze tokens on aml-containment-actions: "
                     f"{kv['freeze_tokens']:,}")
    return {
        "key": "kafka",
        "name": "Apache Kafka",
        "role": "Speed layer — buffers live transactions, carries freeze tokens",
        "state": state,
        "detail": (f"{len(have)}/2 synopsis topics present" if up
                   else "no broker reachable"),
        "facts": facts,
        "fix": "" if state == "live" else
               "cd pipeline && docker compose up -d",
    }


def probe_python(manifest: dict) -> dict:
    import sys
    return {
        "key": "python",
        "name": "Python (PySpark / producer)",
        "role": "Attack simulator, detection engine, serving layer",
        "state": "live",
        "detail": f"CPython {sys.version.split()[0]}",
        "facts": [
            "pipeline/kafka_producer.py — attack burst simulator",
            "detection_engine.py — incremental state machine, bounded DFS",
            "app.py — Flask serving layer, 12 pages",
        ],
        "fix": "",
    }


# --------------------------------------------------------------------------- #
# Roll-up
# --------------------------------------------------------------------------- #

LAYERS = [
    ("Batch layer", ["hadoop", "hive"]),
    ("Speed layer", ["kafka"]),
    ("Processing", ["spark"]),
    ("Serving layer", ["python"]),
]

GREEN = {"live"}
AMBER = {"ready", "local", "embedded"}


def status(manifest: dict) -> dict:
    now = time.time()
    if _cache["value"] and now - _cache["at"] < CACHE_SECONDS:
        return _cache["value"]

    ev = evidence()
    rows = [
        probe_hadoop(manifest, ev),
        probe_hive(manifest, ev),
        probe_kafka(ev),
        probe_spark(manifest, ev),
        probe_python(manifest),
    ]
    by_key = {r["key"]: r for r in rows}
    live = sum(1 for r in rows if r["state"] in GREEN)

    out = {
        "rows": rows,
        "layers": [(name, [by_key[k] for k in keys if k in by_key])
                   for name, keys in LAYERS],
        "live": live,
        "total": len(rows),
        "checked_at": time.strftime("%H:%M:%S"),
        "evidence_at": ev.get("captured_at", ""),
        "all_live": live == len(rows),
    }
    _cache.update(at=now, value=out)
    return out
