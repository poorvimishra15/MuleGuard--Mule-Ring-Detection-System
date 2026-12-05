"""
stream_simulator.py
===================
Replays the bank live-stream window against the detection engine on a simulated
clock, and lets new fraud be injected while it runs.

This is the in-process path. It stands in for Kafka so the console works on a
machine with no broker and no Spark, and it consumes exactly the artefacts the
Spark batch layer produced:

    data/bank_baseline.csv   <- warehouse/account_baseline (Spark)
    data/live_stream.csv     <- warehouse/transactions where data_source=bank_live_stream

The real Kafka path is pipeline/kafka_producer.py + pipeline/spark_stream.py and
applies the same thresholds, so both routes reach the same verdicts.

Threading
---------
A single daemon thread advances the clock and feeds the engine. Shared state is
guarded by one re-entrant lock; API handlers take it only long enough to copy
what they need.
"""

from __future__ import annotations

import csv
import os
import random
import threading
import time
from datetime import datetime, timedelta
from typing import Any

from detection_engine import (
    STATUS_ACTIVE,
    STATUS_FROZEN,
    DetectionEngine,
    EngineConfig,
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")

BASELINE_FILE = os.path.join(DATA_DIR, "bank_baseline.csv")
LIVE_FILE = os.path.join(DATA_DIR, "live_stream.csv")

TICK_SECONDS = 0.1
FEED_MAX = 25_000
MAX_SPEED = 600


def _parse_ts(value: str) -> datetime:
    return datetime.strptime(value.strip(), "%Y-%m-%d %H:%M:%S")


def normalise_account(value: str | None) -> str:
    """
    Accept the ways a person actually types an account id.

    'ACC - 12004', 'acc 12004', 'ACC12004' and '12004' all mean ACC-12004.
    Trimming only the outer whitespace is not enough: people space around the
    hyphen, and rejecting that as an unknown account is a bug in the form.
    """
    if not value:
        return ""
    cleaned = "".join(str(value).split()).upper().replace("–", "-").replace("—", "-")
    if cleaned.isdigit():
        return f"ACC-{cleaned}"
    if cleaned.startswith("ACC") and not cleaned.startswith("ACC-"):
        return f"ACC-{cleaned[3:].lstrip('-')}"
    return cleaned


def _missing(path: str) -> str:
    return (f"Missing {path}\n"
            "This file is produced by the Spark batch layer. Run:\n"
            "    python pipeline/spark_batch.py --input data/raw/unified_banking_transactions.csv.gz")


def load_baseline() -> dict[str, dict[str, Any]]:
    """Bank account profiles as computed by Spark, keyed for O(1) lookup."""
    if not os.path.exists(BASELINE_FILE):
        raise FileNotFoundError(_missing(BASELINE_FILE))
    out: dict[str, dict[str, Any]] = {}
    with open(BASELINE_FILE, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            out[r["account_id"]] = {
                "historical_median_balance": float(r["median_balance"] or 0),
                "dormancy_days": int(float(r["dormancy_days"] or 0)),
                "is_dormant": str(r["is_dormant"]).strip().lower() == "true",
                "account_type": r.get("entity_type", "BANK_ACCOUNT"),
                "historical_txn_count": int(float(r["txn_count"] or 0)),
                "balance_basis": r.get("balance_basis", ""),
                "last_activity": r.get("last_activity", ""),
            }
    return out


def load_live_feed() -> list[dict[str, Any]]:
    if not os.path.exists(LIVE_FILE):
        raise FileNotFoundError(_missing(LIVE_FILE))
    rows: list[dict[str, Any]] = []
    with open(LIVE_FILE, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            rows.append({
                "txn_id": r["transaction_id"],
                "timestamp": _parse_ts(r["timestamp"]),
                "source_account": r["source_account"],
                "target_account": r["target_account"],
                "amount": float(r["amount"]),
                "channel": r["channel"],
                "is_laundering": int(float(r["is_laundering"] or 0)),
                "ring_id": (r.get("ring_id") or "").strip(),
                "injected": False,
            })
    rows.sort(key=lambda t: t["timestamp"])
    return rows


class StreamSimulator:
    """Owns the clock, the pending queue, the engine and everything the UI reads."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

        self.baseline = load_baseline()
        self.source_feed = load_live_feed()

        scripted_hubs = {t["target_account"] for t in self.source_feed if t["ring_id"]}
        self.injectable_accounts = sorted(
            acc for acc, b in self.baseline.items()
            if b["is_dormant"] and acc not in scripted_hubs
        )
        self.active_accounts = sorted(
            acc for acc, b in self.baseline.items() if not b["is_dormant"]
        )

        self.engine = DetectionEngine(self.baseline, EngineConfig())
        self._rng = random.Random(1337)
        self._injection_seq = 0
        self.reset()

    # -- state -------------------------------------------------------------- #

    def reset(self, keep_config: bool = True) -> None:
        with self._lock:
            self._pause()
            cfg = self.engine.config if keep_config else EngineConfig()
            self.engine = DetectionEngine(self.baseline, cfg)

            self.pending = list(self.source_feed)
            self.window_start = self.pending[0]["timestamp"] if self.pending else datetime.now()
            self.window_end = self.pending[-1]["timestamp"] if self.pending else self.window_start
            self.sim_clock = self.window_start

            self.feed: list[dict[str, Any]] = []
            self.cursor = 0
            self.injections: list[dict[str, Any]] = []
            self.running = False
            self.speed = 60.0
            self.finished = False
            self._injection_seq = 0
            self._rng = random.Random(1337)

    # -- clock -------------------------------------------------------------- #

    def _ensure_thread(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True, name="replay-clock")
        self._thread.start()

    def _run(self) -> None:
        last = time.monotonic()
        while not self._stop.is_set():
            time.sleep(TICK_SECONDS)
            now = time.monotonic()
            elapsed = now - last
            last = now
            with self._lock:
                if not self.running:
                    continue
                self.sim_clock += timedelta(seconds=elapsed * self.speed)
                self._drain()
                if not self.pending and self.sim_clock >= self.window_end:
                    self.running = False
                    self.finished = True

    def _drain(self, limit: int = 1500) -> int:
        released = 0
        while self.pending and self.pending[0]["timestamp"] <= self.sim_clock and released < limit:
            txn = self.pending.pop(0)
            record = self.engine.process(txn)
            self.cursor += 1
            record["seq"] = self.cursor
            self.feed.append(record)
            released += 1
        if len(self.feed) > FEED_MAX:
            self.feed = self.feed[-FEED_MAX:]
        return released

    # -- controls ----------------------------------------------------------- #

    def play(self) -> None:
        with self._lock:
            if self.finished:
                return
            self.running = True
        self._ensure_thread()

    def _pause(self) -> None:
        self.running = False

    def pause(self) -> None:
        with self._lock:
            self._pause()

    def set_speed(self, speed: float) -> None:
        with self._lock:
            self.speed = max(1.0, min(float(speed), MAX_SPEED))

    def step(self, count: int = 1) -> int:
        with self._lock:
            self._pause()
            released = 0
            for _ in range(max(1, min(int(count), 500))):
                if not self.pending:
                    self.finished = True
                    break
                txn = self.pending[0]
                self.sim_clock = max(self.sim_clock, txn["timestamp"])
                released += self._drain(limit=1)
            return released

    def skip_to_next_ring(self) -> dict[str, Any]:
        with self._lock:
            nxt = next((t for t in self.pending if t["ring_id"]), None)
            if nxt is None:
                return {"skipped": False, "reason": "No further rings in the feed."}
            target = nxt["timestamp"] - timedelta(seconds=5)
            if target > self.sim_clock:
                self.sim_clock = target
                self._drain()
            return {"skipped": True, "ring_id": nxt["ring_id"],
                    "at": nxt["timestamp"].strftime("%H:%M:%S")}

    # -- fraud injection ---------------------------------------------------- #

    def inject_ring(
        self,
        account: str | None = None,
        inflow_multiple: float | None = None,
        targets: int = 7,
        leg_gap_seconds: int = 25,
        post_freeze_attempts: int = 4,
        channel: str = "IMPS",
    ) -> dict[str, Any]:
        """
        Splice a fresh mule ring into the live feed, starting a few simulated
        seconds from now.

        The ring deliberately continues past the point where the engine should
        freeze the hub: `post_freeze_attempts` extra transfers are queued so the
        rejection of in-flight money is visible rather than theoretical.
        """
        with self._lock:
            targets = max(2, min(int(targets), 15))
            leg_gap_seconds = max(2, min(int(leg_gap_seconds), 240))
            post_freeze_attempts = max(0, min(int(post_freeze_attempts), 10))

            account = self._pick_injection_account(account)
            if account is None:
                return {"ok": False, "error": "No unused dormant account is available to inject into."}

            base = self.baseline[account]
            median = max(float(base["historical_median_balance"]), 1.0)
            if inflow_multiple is None:
                inflow_multiple = self._rng.uniform(40, 80)
            inflow_multiple = max(1.0, min(float(inflow_multiple), 500.0))
            inflow = round(median * inflow_multiple, 2)

            self._injection_seq += 1
            ring_id = f"INJ-{self._injection_seq}"
            start = self.sim_clock + timedelta(seconds=4)

            origin = self._rng.choice(self.active_accounts)
            queued: list[dict[str, Any]] = []

            def add(ts, src, dst, amount, note):
                queued.append({
                    "txn_id": f"{ring_id}-{len(queued) + 1:03d}",
                    "timestamp": ts,
                    "source_account": src,
                    "target_account": dst,
                    "amount": round(float(amount), 2),
                    "channel": channel,
                    "is_laundering": 1,
                    "ring_id": ring_id,
                    "injected": True,
                    "note": note,
                })

            add(start, origin, account, inflow, "inflow")

            remaining = inflow * 0.9
            beneficiaries = self._rng.sample(
                [a for a in self.active_accounts if a != origin], targets
            )
            splits = []
            for _ in range(targets - 1):
                part = round(remaining * self._rng.uniform(0.12, 0.3), 2)
                splits.append(part)
                remaining -= part
            splits.append(round(remaining, 2))

            leg_time = start
            for i, (tgt, amt) in enumerate(zip(beneficiaries, splits), 1):
                leg_time = start + timedelta(seconds=leg_gap_seconds * i)
                add(leg_time, account, tgt, amt, f"fan-out leg {i}")

            # The FIRST beneficiary closes the loop, not the last: it was paid on
            # leg 1, before the engine freezes the hub, so the edge hub ->
            # beneficiary exists and the cycle can still complete. Routing the
            # loop through the last beneficiary would mean the freeze blocks the
            # leg that feeds it, and condition 3 could never be corroborated.
            cycle_time = leg_time + timedelta(seconds=leg_gap_seconds)
            add(cycle_time, beneficiaries[0], origin,
                round(splits[0] * 0.7, 2), "cycle close")

            for i in range(1, post_freeze_attempts + 1):
                add(cycle_time + timedelta(seconds=leg_gap_seconds * i),
                    account,
                    self._rng.choice(self.active_accounts),
                    round(median * self._rng.uniform(3, 12), 2),
                    f"post-freeze attempt {i}")

            self.pending.extend(queued)
            self.pending.sort(key=lambda t: t["timestamp"])
            if queued[-1]["timestamp"] > self.window_end:
                self.window_end = queued[-1]["timestamp"]
            self.finished = False

            summary = {
                "ok": True,
                "ring_id": ring_id,
                "account": account,
                "origin": origin,
                "dormancy_days": base["dormancy_days"],
                "median_balance": round(median, 2),
                "inflow": inflow,
                "inflow_multiple": round(inflow_multiple, 1),
                "targets": targets,
                "legs": len(queued),
                "post_freeze_attempts": post_freeze_attempts,
                "starts_at": start.strftime("%H:%M:%S"),
                "ends_at": queued[-1]["timestamp"].strftime("%H:%M:%S"),
                "expected": (
                    f"Engine should freeze {account} around leg "
                    f"{self.engine.config.min_targets}-{self.engine.config.min_targets + 1}, "
                    f"then reject the rest."
                ),
            }
            self.injections.insert(0, summary)
            return summary

    def inject_single(self, source: str, target: str, amount: float,
                      channel: str = "UPI") -> dict[str, Any]:
        with self._lock:
            source = normalise_account(source)
            target = normalise_account(target)
            hint = f"Bank accounts run ACC-10000 to ACC-{10000 + len(self.baseline) - 1}."
            if source not in self.baseline:
                return {"ok": False, "error": f"No account {source}. {hint}"}
            if target not in self.baseline:
                return {"ok": False, "error": f"No account {target}. {hint}"}
            if source == target:
                return {"ok": False, "error": "Source and target must differ."}
            try:
                amount = float(amount)
            except (TypeError, ValueError):
                return {"ok": False, "error": "Amount must be a number."}
            if amount <= 0:
                return {"ok": False, "error": "Amount must be greater than zero."}

            self._injection_seq += 1
            ts = self.sim_clock + timedelta(seconds=2)
            self.pending.append({
                "txn_id": f"MAN-{self._injection_seq:03d}",
                "timestamp": ts,
                "source_account": source,
                "target_account": target,
                "amount": round(amount, 2),
                "channel": channel,
                "is_laundering": 0,
                "ring_id": "",
                "injected": True,
            })
            self.pending.sort(key=lambda t: t["timestamp"])
            self.finished = False

            st = self.engine.accounts.get(source)
            frozen = st is not None and st.status == STATUS_FROZEN
            return {
                "ok": True,
                "txn_id": f"MAN-{self._injection_seq:03d}",
                "at": ts.strftime("%H:%M:%S"),
                "source_frozen": frozen,
                "expected": "Will be rejected - source is frozen." if frozen
                            else "Should pass - source is not frozen.",
            }

    def _pick_injection_account(self, requested: str | None) -> str | None:
        if requested:
            requested = normalise_account(requested)
            return requested if requested in self.baseline else None
        for acc in self.injectable_accounts:
            st = self.engine.accounts.get(acc)
            if st is None or st.status == STATUS_ACTIVE:
                return acc
        return None

    def unfreeze(self, account: str) -> dict[str, Any]:
        with self._lock:
            account = normalise_account(account)
            st = self.engine.accounts.get(account)
            if st is None or st.status != STATUS_FROZEN:
                return {"ok": False, "error": f"{account} is not frozen."}
            st.status = STATUS_ACTIVE
            st.breach_at = None
            st.frozen_at = None
            st.freeze_evidence = None
            if account in self.engine.frozen_order:
                self.engine.frozen_order.remove(account)
            return {"ok": True, "account": account}

    # -- reads -------------------------------------------------------------- #

    def poll(self, since: int = 0, limit: int = 120) -> dict[str, Any]:
        with self._lock:
            new = [r for r in self.feed if r["seq"] > since][-limit:]
            elapsed = (self.sim_clock - self.window_start).total_seconds()
            total = max((self.window_end - self.window_start).total_seconds(), 1)
            return {
                "cursor": self.cursor,
                "transactions": new,
                "summary": self.engine.summary(),
                "frozen": self.engine.frozen_accounts(),
                "watchlist": self.engine.watchlist(),
                "alerts": self.engine.alerts[-40:][::-1],
                "injections": self.injections[:10],
                "clock": self.sim_clock.strftime("%H:%M:%S"),
                "clock_date": self.sim_clock.strftime("%Y-%m-%d"),
                "running": self.running,
                "finished": self.finished,
                "speed": self.speed,
                "pending": len(self.pending),
                "progress_pct": round(min(elapsed / total, 1.0) * 100, 1),
                "config": self.engine.config.as_dict(),
            }

    def account_detail(self, account: str) -> dict[str, Any]:
        with self._lock:
            account = normalise_account(account)
            base = self.baseline.get(account)
            if base is None:
                return {"error": f"Unknown account '{account}'."}
            st = self.engine.accounts.get(account)
            recent = [
                r for r in self.feed
                if r["source_account"] == account or r["target_account"] == account
            ][-25:][::-1]
            return {
                "account": account,
                "baseline": {
                    "account_type": base["account_type"],
                    "median_balance": round(base["historical_median_balance"], 2),
                    "dormancy_days": base["dormancy_days"],
                    "is_dormant": base["is_dormant"],
                    "historical_txn_count": base["historical_txn_count"],
                    "balance_basis": base.get("balance_basis", ""),
                },
                "status": st.status if st else STATUS_ACTIVE,
                "frozen_at": st.frozen_at.strftime("%H:%M:%S") if st and st.frozen_at else None,
                "blocked_attempts": st.blocked_attempts if st else 0,
                "blocked_value": round(st.blocked_value, 2) if st else 0.0,
                "evidence": st.freeze_evidence if st else None,
                "recent": recent,
            }
