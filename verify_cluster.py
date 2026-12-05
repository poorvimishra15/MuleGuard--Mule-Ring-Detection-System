"""
verify_cluster.py — DEEP VERIFICATION
=====================================
The page probes are shallow on purpose: a socket connect has to finish inside
a page load. This script does the slow, conclusive checks and writes what it
found to data/derived/cluster_status.json, which the Cluster page then shows
with the timestamp of capture.

    python verify_cluster.py

Each check is independent. A service that is down produces a recorded miss,
not a crash, so the output is always a complete picture of the machine at that
moment -- which is the only thing worth putting in front of an examiner.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(BASE_DIR, "data", "derived", "cluster_status.json")


def run(cmd: list[str], timeout: int = 300) -> tuple[int, str]:
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout or "") + (p.stderr or "")
    except FileNotFoundError:
        return 127, "command not found"
    except subprocess.SubprocessError as exc:
        return 1, str(exc)


def spark_home() -> str:
    try:
        import pyspark
        return os.path.dirname(pyspark.__file__)
    except ImportError:
        return ""


# --------------------------------------------------------------------------- #

def check_hive() -> dict:
    """Query HiveServer2 over JDBC with beeline -- a separate process, which is
    the whole point: it proves the catalogue is not private to our Spark job."""
    sh = spark_home()
    beeline = os.path.join(sh, "bin", "beeline") if sh else ""
    if not beeline or not os.path.exists(beeline):
        return {"ok": False, "note": "beeline not found"}

    code, out = run([
        beeline, "-u", "jdbc:hive2://localhost:10000", "--silent=true", "-e",
        "SHOW TABLES IN muleguard; SELECT COUNT(*) AS n FROM muleguard.transactions;"
    ])
    if code != 0 and "muleguard" not in out:
        return {"ok": False, "note": "HiveServer2 not reachable on :10000"}

    tables = sorted({m for m in re.findall(
        r"\|\s*(account_baseline|ring_catalogue|transactions)\s*\|", out)})
    nums = [int(n.replace(",", "")) for n in
            re.findall(r"\|\s*(\d{4,})\s*\|", out)]
    return {
        "ok": bool(tables),
        "tables": tables,
        "row_count": max(nums) if nums else None,
        "via": "beeline -u jdbc:hive2://localhost:10000",
    }


def check_kafka() -> dict:
    try:
        from kafka import KafkaConsumer
        from kafka import TopicPartition
    except ImportError:
        return {"ok": False, "note": "kafka-python not installed"}
    try:
        c = KafkaConsumer(bootstrap_servers="localhost:9092",
                          request_timeout_ms=4000,
                          api_version_auto_timeout_ms=4000,
                          consumer_timeout_ms=4000)
    except Exception as exc:                               # noqa: BLE001
        return {"ok": False, "note": f"no broker: {type(exc).__name__}"}

    counts = {}
    for topic in ("aml-transactions", "aml-containment-actions"):
        total = 0
        for part in (c.partitions_for_topic(topic) or set()):
            tp = TopicPartition(topic, part)
            ends = c.end_offsets([tp])
            begins = c.beginning_offsets([tp])
            total += ends.get(tp, 0) - begins.get(tp, 0)
        counts[topic] = total
    topics = sorted(c.topics())
    c.close()
    return {
        "ok": True,
        "topics": topics,
        "messages": counts.get("aml-transactions"),
        "freeze_tokens": counts.get("aml-containment-actions"),
        "via": "kafka-python end_offsets() against localhost:9092",
    }


def check_hadoop() -> dict:
    code, out = run(["hdfs", "dfs", "-du", "-h", "-s",
                     "/muleguard/warehouse"], timeout=120)
    if code != 0:
        return {"ok": False, "note": "hdfs CLI unavailable or path missing"}
    line = next((l for l in out.splitlines() if "/muleguard" in l), "").strip()
    jcode, jout = run(["jps"], timeout=60)
    daemons = [d for d in ("NameNode", "DataNode", "SecondaryNameNode")
               if d in jout] if jcode == 0 else []
    return {"ok": bool(line), "du": line, "daemons": daemons,
            "via": "hdfs dfs -du -s + jps"}


# --------------------------------------------------------------------------- #

def main() -> None:
    print("[verify] Hive over JDBC ...", flush=True)
    hive = check_hive()
    print("[verify] Kafka broker ...", flush=True)
    kafka = check_kafka()
    print("[verify] HDFS ...", flush=True)
    hadoop = check_hadoop()

    payload = {
        "captured_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "python": sys.version.split()[0],
        "hive": hive,
        "kafka": kafka,
        "hadoop": hadoop,
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2)

    for name, res in (("hive", hive), ("kafka", kafka), ("hadoop", hadoop)):
        mark = "OK  " if res.get("ok") else "MISS"
        print(f"  [{mark}] {name}: "
              f"{res.get('via') or res.get('note', '')}")
    print(f"[verify] written to {OUT}")


if __name__ == "__main__":
    main()
