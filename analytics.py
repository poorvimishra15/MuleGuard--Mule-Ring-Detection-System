"""
analytics.py
============
Serving layer. Reads what the Spark batch job produced and shapes it for the
pages — it does not recompute anything.

    data/derived/analytics.json      aggregates from pipeline/spark_batch.py
    data/derived/run_manifest.json   evidence of that Spark run
    data/derived/account_baseline.csv  27k account profiles
    data/live_stream.csv             the replay window

That split is the point of a batch layer: 1.88M rows are aggregated once by
Spark, and Flask serves the result in milliseconds. If a figure here looks
stale, re-run the batch job.
"""

from __future__ import annotations

import csv
import json
import os
from collections import Counter, defaultdict
from functools import lru_cache
from typing import Any

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
DERIVED = os.path.join(DATA_DIR, "derived")
WAREHOUSE = os.path.join(BASE_DIR, "warehouse")

ANALYTICS_JSON = os.path.join(DERIVED, "analytics.json")
MANIFEST_JSON = os.path.join(DERIVED, "run_manifest.json")
ACCOUNTS_CSV = os.path.join(DERIVED, "account_baseline.csv")
LIVE_CSV = os.path.join(DATA_DIR, "live_stream.csv")

DORMANCY_DAYS = 90

SOURCE_LABELS = {
    "mobile_money": "Mobile money (PaySim)",
    "bank_historical_ledger": "Bank ledger (historical)",
    "bank_live_stream": "Bank live stream",
}


class BatchOutputMissing(RuntimeError):
    pass


def _require(path: str) -> None:
    if not os.path.exists(path):
        raise BatchOutputMissing(
            f"Missing {path}\n\n"
            "This is produced by the Spark batch layer. Run:\n"
            "    python pipeline/spark_batch.py --input data/raw/unified_banking_transactions.csv.gz"
        )


# --------------------------------------------------------------------------- #
# Raw loads
# --------------------------------------------------------------------------- #

@lru_cache(maxsize=1)
def derived() -> dict[str, Any]:
    _require(ANALYTICS_JSON)
    with open(ANALYTICS_JSON, encoding="utf-8") as fh:
        return json.load(fh)


@lru_cache(maxsize=1)
def manifest() -> dict[str, Any]:
    _require(MANIFEST_JSON)
    with open(MANIFEST_JSON, encoding="utf-8") as fh:
        m = json.load(fh)
    m["warehouse_present"] = os.path.isdir(os.path.join(WAREHOUSE, "transactions"))
    if m["warehouse_present"]:
        total = 0
        files = 0
        for root, _d, fs in os.walk(WAREHOUSE):
            for f in fs:
                total += os.path.getsize(os.path.join(root, f))
                files += 1
        m["warehouse_actual_mb"] = round(total / 1048576, 2)
        m["warehouse_files"] = files
    else:
        m["warehouse_actual_mb"] = 0
        m["warehouse_files"] = 0
    return m


@lru_cache(maxsize=1)
def accounts() -> list[dict[str, Any]]:
    _require(ACCOUNTS_CSV)
    out = []
    with open(ACCOUNTS_CSV, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            out.append({
                "account_key": r["account_key"],
                "account_id": r["account_key"].split(":")[-1],
                "namespace": r["account_namespace"],
                "entity_type": r["entity_type"],
                "txn_count": int(float(r["txn_count"] or 0)),
                "n_sent": int(float(r["n_sent"] or 0)),
                "n_received": int(float(r["n_received"] or 0)),
                "median_balance": float(r["median_balance"] or 0),
                "balance_basis": r["balance_basis"],
                "dormancy_days": int(float(r["dormancy_days"] or 0)),
                "is_dormant": str(r["is_dormant"]).strip().lower() == "true",
                "fraud_count": int(float(r["fraud_count"] or 0)),
                "last_activity": r["last_activity"],
                "total_sent": float(r["total_sent"] or 0),
                "total_received": float(r["total_received"] or 0),
            })
    return out


@lru_cache(maxsize=1)
def account_index() -> dict[str, dict[str, Any]]:
    idx: dict[str, dict[str, Any]] = {}
    for a in accounts():
        idx[a["account_key"]] = a
        idx.setdefault(a["account_id"], a)
    return idx


@lru_cache(maxsize=1)
def live_rows() -> list[dict[str, Any]]:
    _require(LIVE_CSV)
    out = []
    with open(LIVE_CSV, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            out.append({
                "txn_id": r["transaction_id"],
                "timestamp": r["timestamp"],
                "source_account": r["source_account"],
                "target_account": r["target_account"],
                "amount": float(r["amount"]),
                "channel": r["channel"],
                "is_laundering": int(float(r["is_laundering"] or 0)),
                "ring_id": (r.get("ring_id") or "").strip(),
            })
    out.sort(key=lambda t: t["timestamp"])
    return out


# --------------------------------------------------------------------------- #
# Page payloads
# --------------------------------------------------------------------------- #

@lru_cache(maxsize=1)
def overview() -> dict[str, Any]:
    d = derived()
    m = manifest()
    srcs = d["sources"]
    by = {s["data_source"]: s for s in srcs}

    total_rows = sum(s["rows"] for s in srcs)
    total_fraud = sum(s["fraud_rows"] for s in srcs)
    total_value = sum(s["total_value"] for s in srcs)

    return {
        "total_rows": total_rows,
        "total_value": total_value,
        "total_fraud": total_fraud,
        "fraud_pct": round(total_fraud / total_rows * 100, 2) if total_rows else 0,
        "total_accounts": m["total_accounts"],
        "sources": [
            {**s, "label": SOURCE_LABELS.get(s["data_source"], s["data_source"]),
             "pct": round(s["rows"] / total_rows * 100, 2)}
            for s in srcs
        ],
        "by_source": by,
        "account_summary": d["account_summary"],
        "balance_by_namespace": d["balance_by_namespace"],
        "accounts_by_namespace": d["accounts_by_namespace"],
        "rings": d["rings"],
        "quality": d["quality_summary"],
        "as_of": d["as_of"],
        "manifest": m,
    }


@lru_cache(maxsize=1)
def charts() -> dict[str, Any]:
    """Everything the chart code needs, pre-shaped into label/series arrays."""
    d = derived()

    # ---- monthly, split by source ------------------------------------------
    months = sorted({r["month"] for r in d["monthly"]})
    by_src: dict[str, dict[str, float]] = defaultdict(dict)
    for r in d["monthly"]:
        by_src[r["data_source"]][r["month"]] = r["n"]
    monthly = {
        "labels": months,
        "series": [
            {"source": s, "label": SOURCE_LABELS.get(s, s),
             "data": [by_src[s].get(mth, 0) for mth in months]}
            for s in by_src
        ],
    }

    # ---- daily, mobile money only (6 dense days) ---------------------------
    mm_daily = sorted((r for r in d["daily"] if r["data_source"] == "mobile_money"),
                      key=lambda r: r["day"])
    daily_mm = {
        "labels": [r["day"] for r in mm_daily],
        "total": [r["n"] for r in mm_daily],
        "fraud": [r["fraud"] for r in mm_daily],
    }

    bank_daily = sorted((r for r in d["daily"] if r["data_source"] != "mobile_money"),
                        key=lambda r: r["day"])

    # ---- amount histogram, clean vs fraud ----------------------------------
    bins = sorted({r["log_bin"] for r in d["amount_hist"] if r["log_bin"] is not None})
    clean = {r["log_bin"]: r["n"] for r in d["amount_hist"] if r["fraud_label"] == 0}
    fraud = {r["log_bin"]: r["n"] for r in d["amount_hist"] if r["fraud_label"] == 1}
    amount_hist = {
        "labels": [f"{b:g}" for b in bins],
        "clean": [clean.get(b, 0) for b in bins],
        "fraud": [fraud.get(b, 0) for b in bins],
    }

    # ---- rails -------------------------------------------------------------
    bank_rails = [r for r in d["rails"] if r["data_source"] != "mobile_money"]
    mm_rails = [r for r in d["rails"] if r["data_source"] == "mobile_money"]
    bank_agg: Counter = Counter()
    for r in bank_rails:
        bank_agg[r["rail"]] += r["n"]

    return {
        "monthly": monthly,
        "daily_mm": daily_mm,
        "daily_bank": {"labels": [r["day"] for r in bank_daily],
                       "total": [r["n"] for r in bank_daily]},
        "amount_hist": amount_hist,
        "bank_rails": {"labels": [k for k, _ in bank_agg.most_common()],
                       "counts": [v for _, v in bank_agg.most_common()]},
        "mm_rails": {"labels": [r["rail"] for r in mm_rails],
                     "counts": [r["n"] for r in mm_rails],
                     "fraud": [r["fraud"] for r in mm_rails],
                     "fraud_rate": [r["fraud_rate"] for r in mm_rails]},
        "fraud_by_type": d["fraud_by_type"],
        "fraud_by_entity": d["fraud_by_entity"],
        "hourly": {"labels": [f"{r['hour']:02d}" for r in d["hourly"]],
                   "total": [r["n"] for r in d["hourly"]],
                   "fraud": [r["fraud"] for r in d["hourly"]]},
        "weekday": {"labels": [r["day"] for r in d["weekday"]],
                    "total": [r["n"] for r in d["weekday"]],
                    "fraud": [r["fraud"] for r in d["weekday"]]},
        "dormancy_hist": {"labels": [str(r["bucket"]) for r in d["dormancy_hist"]],
                          "counts": [r["n"] for r in d["dormancy_hist"]]},
        "balance_scatter": {
            "dormant": [{"x": r["dormancy_days"], "y": r["median_balance"]}
                        for r in d["balance_scatter"] if r["is_dormant"]],
            "active": [{"x": r["dormancy_days"], "y": r["median_balance"]}
                       for r in d["balance_scatter"] if not r["is_dormant"]],
        },
        "balance_status": d["balance_status"],
        "quality_vs_fraud": d["quality_vs_fraud"],
        "quality_headline": d["quality_headline"],
        "balance_by_namespace": d["balance_by_namespace"],
        "top_fraud_accounts": d["top_fraud_accounts"],
    }


# --------------------------------------------------------------------------- #
# Accounts
# --------------------------------------------------------------------------- #

def search_accounts(query: str = "", namespace: str = "all", status: str = "all",
                    country: str = "", page: int = 1, page_size: int = 25,
                    sort_by: str = "account_key", sort_dir: str = "asc",
                    live_status: dict[str, str] | None = None) -> dict[str, Any]:
    from enrich_geography import load as load_regions
    reg = load_regions()
    rows = accounts()
    live_status = live_status or {}

    if namespace != "all":
        rows = [a for a in rows if a["namespace"] == namespace]
    if status == "dormant":
        rows = [a for a in rows if a["is_dormant"]]
    elif status == "active":
        rows = [a for a in rows if not a["is_dormant"]]
    elif status == "fraud":
        rows = [a for a in rows if a["fraud_count"] > 0]
    elif status == "frozen":
        rows = [a for a in rows if live_status.get(a["account_id"]) == "FROZEN"]
    elif status == "watch":
        rows = [a for a in rows if live_status.get(a["account_id"]) == "WATCH"]

    if country:
        rows = [a for a in rows if reg.get(a["account_key"], ("", ""))[0] == country]

    if query:
        q = query.strip().lower()
        rows = [a for a in rows
                if q in a["account_id"].lower()
                or q in a["entity_type"].lower()
                or q in a["namespace"].lower()
                or q in reg.get(a["account_key"], ("", ""))[0].lower()]

    keys = {
        "account_key": lambda a: a["account_key"],
        "txn_count": lambda a: a["txn_count"],
        "median_balance": lambda a: a["median_balance"],
        "dormancy_days": lambda a: a["dormancy_days"],
        "fraud_count": lambda a: a["fraud_count"],
        "entity_type": lambda a: a["entity_type"],
        "country": lambda a: reg.get(a["account_key"], ("", ""))[0],
    }
    rows = sorted(rows, key=keys.get(sort_by, keys["account_key"]),
                  reverse=(sort_dir == "desc"))

    total = len(rows)
    page_size = max(10, min(page_size, 100))
    pages = max(1, (total + page_size - 1) // page_size)
    page = max(1, min(page, pages))
    start = (page - 1) * page_size

    out = []
    for a in rows[start:start + page_size]:
        c, iso = reg.get(a["account_key"], ("Unassigned", "??"))
        out.append({**a, "country": c, "iso2": iso,
                    "live_status": live_status.get(a["account_id"], "ACTIVE")})

    return {"rows": out, "total": total, "page": page, "pages": pages,
            "page_size": page_size, "sort_by": sort_by, "sort_dir": sort_dir}


def account_profile(account_id: str) -> dict[str, Any] | None:
    from enrich_geography import load as load_regions
    a = account_index().get(account_id)
    if not a:
        return None
    reg = load_regions()
    country, iso = reg.get(a["account_key"], ("Unassigned", "??"))

    sent = [t for t in live_rows() if t["source_account"] == a["account_id"]]
    recv = [t for t in live_rows() if t["target_account"] == a["account_id"]]
    cp: Counter = Counter()
    for t in sent:
        cp[t["target_account"]] += 1
    for t in recv:
        cp[t["source_account"]] += 1

    return {
        **a,
        "country": country,
        "iso2": iso,
        "live_sent": len(sent),
        "live_received": len(recv),
        "live_sent_value": round(sum(t["amount"] for t in sent), 2),
        "live_received_value": round(sum(t["amount"] for t in recv), 2),
        "in_ring": sorted({t["ring_id"] for t in sent + recv if t["ring_id"]}),
        "top_counterparties": [{"account": k, "count": v} for k, v in cp.most_common(8)],
        "feed_transactions": [
            {**t, "direction": "out" if t["source_account"] == a["account_id"] else "in",
             "time": t["timestamp"][11:]}
            for t in sorted(sent + recv, key=lambda x: x["timestamp"])
        ],
    }


# --------------------------------------------------------------------------- #
# Rings
# --------------------------------------------------------------------------- #

@lru_cache(maxsize=1)
def ring_catalogue() -> list[dict[str, Any]]:
    by_ring: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for t in live_rows():
        if t["ring_id"]:
            by_ring[t["ring_id"]].append(t)

    from enrich_geography import load as load_regions
    reg = load_regions()
    idx = account_index()
    out = []
    for ring, txns in by_ring.items():
        txns.sort(key=lambda t: t["timestamp"])
        inflow = txns[0]
        hub = inflow["target_account"]
        base = idx.get(hub, {})
        legs = [t for t in txns if t["source_account"] == hub]
        targets = {t["target_account"] for t in legs}
        span = 0
        if legs:
            from datetime import datetime as _dt
            fmt = "%Y-%m-%d %H:%M:%S"
            span = (_dt.strptime(legs[-1]["timestamp"], fmt)
                    - _dt.strptime(legs[0]["timestamp"], fmt)).total_seconds()
        country, iso = reg.get(f"BANK:{hub}", ("Unassigned", "??"))
        median = max(base.get("median_balance", 1.0), 1.0)

        out.append({
            "ring_id": ring,
            "hub": hub,
            "origin": inflow["source_account"],
            "country": country,
            "iso2": iso,
            "hub_dormancy_days": base.get("dormancy_days", 0),
            "hub_median_balance": round(base.get("median_balance", 0), 2),
            "inflow": round(inflow["amount"], 2),
            "inflow_ratio": round(inflow["amount"] / median, 1),
            "legs": len(txns),
            "fanout_legs": len(legs),
            "distinct_targets": len(targets),
            "span_seconds": int(span),
            "total_value": round(sum(t["amount"] for t in txns), 2),
            "started": inflow["timestamp"][11:],
            "transactions": [
                {"txn_id": t["txn_id"], "timestamp": t["timestamp"][11:],
                 "source_account": t["source_account"], "target_account": t["target_account"],
                 "amount": round(t["amount"], 2), "channel": t["channel"],
                 "leg": ("inflow" if t["target_account"] == hub
                         else "fan-out" if t["source_account"] == hub
                         else "cycle close")}
                for t in txns
            ],
        })

    out.sort(key=lambda r: r["started"])
    return out


def ring_detail(ring_id: str) -> dict[str, Any] | None:
    for r in ring_catalogue():
        if r["ring_id"].upper() == ring_id.upper():
            return r
    return None


# --------------------------------------------------------------------------- #
# Live window
# --------------------------------------------------------------------------- #

@lru_cache(maxsize=1)
def live_summary() -> dict[str, Any]:
    rows = live_rows()
    fraud = [t for t in rows if t["is_laundering"]]
    per_min: Counter = Counter()
    per_min_f: Counter = Counter()
    for t in rows:
        k = t["timestamp"][11:16]
        per_min[k] += 1
        if t["is_laundering"]:
            per_min_f[k] += 1
    minutes = sorted(per_min)
    normal = [t for t in rows if not t["is_laundering"]]

    from datetime import datetime as _dt
    fmt = "%Y-%m-%d %H:%M:%S"
    span = ((_dt.strptime(rows[-1]["timestamp"], fmt)
             - _dt.strptime(rows[0]["timestamp"], fmt)).total_seconds() / 60) if rows else 0

    return {
        "txn_count": len(rows),
        "fraud_count": len(fraud),
        "fraud_pct": round(len(fraud) / len(rows) * 100, 3) if rows else 0,
        "total_value": round(sum(t["amount"] for t in rows), 2),
        "fraud_value": round(sum(t["amount"] for t in fraud), 2),
        "ring_count": len({t["ring_id"] for t in rows if t["ring_id"]}),
        "start": rows[0]["timestamp"][:16] if rows else "",
        "end": rows[-1]["timestamp"][11:16] if rows else "",
        "window_minutes": round(span, 1),
        "normal_mean": round(sum(t["amount"] for t in normal) / max(len(normal), 1), 2),
        "fraud_mean": round(sum(t["amount"] for t in fraud) / max(len(fraud), 1), 2),
        "per_minute": {"labels": minutes,
                       "total": [per_min[m] for m in minutes],
                       "fraud": [per_min_f[m] for m in minutes]},
        "scatter_normal": [{"x": t["timestamp"][11:], "y": round(t["amount"], 2)}
                           for t in normal[::3]],
        "scatter_fraud": [{"x": t["timestamp"][11:], "y": round(t["amount"], 2),
                           "ring": t["ring_id"]} for t in fraud],
    }


# --------------------------------------------------------------------------- #
# Geography
# --------------------------------------------------------------------------- #

@lru_cache(maxsize=1)
def geography() -> dict[str, Any]:
    from enrich_geography import DISCLAIMER, load as load_regions
    reg = load_regions()

    acc_per: Counter = Counter()
    dorm_per: Counter = Counter()
    fraud_per: Counter = Counter()
    txn_per: Counter = Counter()
    iso_by: dict[str, str] = {}
    ns_per: dict[str, Counter] = defaultdict(Counter)

    for a in accounts():
        country, iso = reg.get(a["account_key"], ("Unassigned", "??"))
        iso_by.setdefault(country, iso)
        acc_per[country] += 1
        txn_per[country] += a["txn_count"]
        fraud_per[country] += a["fraud_count"]
        ns_per[country][a["namespace"]] += 1
        if a["is_dormant"]:
            dorm_per[country] += 1

    hub_per: Counter = Counter()
    for r in ring_catalogue():
        hub_per[r["country"]] += 1

    rows = []
    for country in sorted(acc_per, key=lambda c: -txn_per[c]):
        n = acc_per[country]
        t = txn_per[country]
        rows.append({
            "country": country,
            "iso2": iso_by.get(country, "??"),
            "accounts": n,
            "dormant": dorm_per[country],
            "dormant_pct": round(dorm_per[country] / n * 100, 1) if n else 0,
            "txns": t,
            "fraud_txns": fraud_per[country],
            "fraud_rate": round(fraud_per[country] / t * 100, 2) if t else 0,
            "ring_hubs": hub_per[country],
            "bank": ns_per[country].get("BANK", 0),
            "mobile": ns_per[country].get("MOBILE_MONEY", 0),
        })

    return {
        "synthetic": True,
        "disclaimer": DISCLAIMER,
        "rows": rows,
        "totals": {
            "countries": len(rows),
            "accounts": sum(r["accounts"] for r in rows),
            "txns": sum(r["txns"] for r in rows),
            "fraud_txns": sum(r["fraud_txns"] for r in rows),
            "ring_hubs": sum(r["ring_hubs"] for r in rows),
        },
    }


def warm_cache() -> None:
    overview(); charts(); ring_catalogue(); live_summary(); geography()
