"""
detection_engine.py
===================
Incremental, per-transaction mule-ring detection with enforcement.

This is not a batch scorer. Every transaction is evaluated the moment it
arrives, against rolling per-account windows, and the engine can freeze an
account mid-attack so that its *next* transactions are rejected rather than
merely reported afterwards.

Account lifecycle
-----------------
    ACTIVE  --- large inflow into a dormant account ------->  WATCH
    WATCH   --- rapid fan-out to several targets ---------->  FROZEN
    FROZEN  --- all further transfers rejected

Why the thresholds differ from the batch notebook
-------------------------------------------------
The batch rule required 85% of the inflow to be dispersed. Measured against the
injected rings, that condition is only satisfied by the *final* fan-out leg of
every ring - by which point there is nothing left to block. Detection that
fires on the last leg is a report, not a control.

The streaming defaults (4 distinct targets, 35% dispersed) fire on leg 4-5 of
6-9, leaving two or more legs to reject. `PRESETS["batch_equivalent"]`
reproduces the batch behaviour so the difference can be demonstrated rather
than asserted.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Iterable


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #

@dataclass
class EngineConfig:
    """Tunable detection thresholds. Every field is adjustable from the UI."""

    # Condition 1 - dormancy breach
    dormancy_days: int = 90            # idle days before an account counts as dormant
    dormancy_multiple: float = 20.0    # inflow must exceed this multiple of median balance

    # Condition 2 - rapid fan-out
    window_seconds: int = 600          # rolling window for both inflow and fan-out
    min_targets: int = 4               # distinct beneficiaries required
    min_dispersed: float = 0.35        # share of the suspicious inflow sent back out

    # Condition 3 - cyclic settlement (corroborating, not required to freeze)
    cycle_max_hops: int = 4

    # Enforcement
    freeze_enabled: bool = True        # off = detect-only, so the cost of not blocking is visible
    block_inbound: bool = True         # also reject transfers *into* a frozen account

    def as_dict(self) -> dict[str, Any]:
        return {
            "dormancy_days": self.dormancy_days,
            "dormancy_multiple": self.dormancy_multiple,
            "window_seconds": self.window_seconds,
            "min_targets": self.min_targets,
            "min_dispersed": self.min_dispersed,
            "cycle_max_hops": self.cycle_max_hops,
            "freeze_enabled": self.freeze_enabled,
            "block_inbound": self.block_inbound,
        }


PRESETS: dict[str, dict[str, Any]] = {
    "streaming_default": {
        "label": "Streaming (default)",
        "note": "Fires on fan-out leg 4-5 of 6-9. Leaves legs to reject.",
        "min_targets": 4, "min_dispersed": 0.35, "window_seconds": 600,
        "dormancy_multiple": 20.0, "freeze_enabled": True,
    },
    "aggressive": {
        "label": "Aggressive",
        "note": "Fires on leg 3. Catches more of the money, risks false positives.",
        "min_targets": 3, "min_dispersed": 0.25, "window_seconds": 900,
        "dormancy_multiple": 15.0, "freeze_enabled": True,
    },
    "batch_equivalent": {
        "label": "Batch rule (85%)",
        "note": "The notebook's threshold. Fires on the LAST leg of every ring - nothing left to block.",
        "min_targets": 5, "min_dispersed": 0.85, "window_seconds": 600,
        "dormancy_multiple": 20.0, "freeze_enabled": True,
    },
    "detect_only": {
        "label": "Detect, do not freeze",
        "note": "Same detection, enforcement off. Shows what the ring moves when nothing stops it.",
        "min_targets": 4, "min_dispersed": 0.35, "window_seconds": 600,
        "dormancy_multiple": 20.0, "freeze_enabled": False,
    },
}


# --------------------------------------------------------------------------- #
# Verdicts and state
# --------------------------------------------------------------------------- #

PASS = "PASS"
REJECT_SOURCE_FROZEN = "REJECT_SOURCE_FROZEN"
REJECT_TARGET_FROZEN = "REJECT_TARGET_FROZEN"
BLOCK_ON_DETECTION = "BLOCK_ON_DETECTION"

STATUS_ACTIVE = "ACTIVE"
STATUS_WATCH = "WATCH"
STATUS_FROZEN = "FROZEN"


@dataclass
class AccountState:
    account_id: str
    status: str = STATUS_ACTIVE

    inflows: deque = field(default_factory=deque)    # (ts, amount, counterparty, txn_id)
    outflows: deque = field(default_factory=deque)   # (ts, amount, counterparty, txn_id)

    # Set when condition 1 trips; the fan-out share is measured against this.
    breach_at: datetime | None = None
    breach_inflow: float = 0.0
    breach_ratio: float = 0.0

    frozen_at: datetime | None = None
    freeze_evidence: dict[str, Any] | None = None

    blocked_attempts: int = 0
    blocked_value: float = 0.0

    def prune(self, now: datetime, window: timedelta) -> None:
        cutoff = now - window
        while self.inflows and self.inflows[0][0] < cutoff:
            self.inflows.popleft()
        while self.outflows and self.outflows[0][0] < cutoff:
            self.outflows.popleft()


# --------------------------------------------------------------------------- #
# Engine
# --------------------------------------------------------------------------- #

class DetectionEngine:
    """
    Stateful streaming detector.

    `process(txn)` is the only entry point. It returns a decision record that is
    safe to serialise straight to the UI. The engine never looks ahead: each
    call sees one transaction and whatever state earlier calls accumulated.
    """

    def __init__(self, baseline: dict[str, dict[str, Any]], config: EngineConfig | None = None):
        self.baseline = baseline
        self.config = config or EngineConfig()
        self.reset()

    # -- lifecycle ---------------------------------------------------------- #

    def reset(self) -> None:
        self.accounts: dict[str, AccountState] = {}
        self.recent_edges: deque = deque()      # (ts, src, dst)
        self.alerts: list[dict[str, Any]] = []
        self.frozen_order: list[str] = []
        # Accounts alerted on but whose cycle has not closed yet. A ring's
        # settlement leg lands after the fan-out that triggers the freeze, so
        # the third condition has to keep being re-tested as later edges arrive.
        self._cycle_pending: dict[str, datetime] = {}
        self.stats = {
            "processed": 0,
            "passed": 0,
            "rejected": 0,
            "blocked_on_detection": 0,
            "value_passed": 0.0,
            "value_blocked": 0.0,
            "laundering_seen": 0,
            "laundering_stopped": 0,
            "laundering_value_seen": 0.0,
            "laundering_value_stopped": 0.0,
            "watch_raised": 0,
            "freezes": 0,
            "false_freezes": 0,
        }

    def apply_config(self, **kwargs: Any) -> None:
        for key, value in kwargs.items():
            if hasattr(self.config, key) and value is not None:
                setattr(self.config, key, value)

    # -- helpers ------------------------------------------------------------ #

    def _state(self, account_id: str) -> AccountState:
        st = self.accounts.get(account_id)
        if st is None:
            st = AccountState(account_id=account_id)
            self.accounts[account_id] = st
        return st

    def _base(self, account_id: str) -> dict[str, Any]:
        return self.baseline.get(account_id, {
            "historical_median_balance": 0.0,
            "dormancy_days": 0,
            "is_dormant": False,
            "account_type": "unknown",
            "historical_txn_count": 0,
        })

    def _is_dormant(self, account_id: str) -> bool:
        return self._base(account_id)["dormancy_days"] >= self.config.dormancy_days

    def _prune_edges(self, now: datetime) -> None:
        cutoff = now - timedelta(seconds=self.config.window_seconds)
        while self.recent_edges and self.recent_edges[0][0] < cutoff:
            self.recent_edges.popleft()

    def _adjacency(self) -> dict[str, set[str]]:
        adj: dict[str, set[str]] = {}
        for _ts, src, dst in self.recent_edges:
            adj.setdefault(src, set()).add(dst)
        return adj

    def _find_cycle(self, start: str, adj: dict[str, set[str]] | None = None) -> list[str] | None:
        """
        Bounded depth-first search for a directed path from `start` back to
        itself over the recent-edge window. Targeted DFS rather than full cycle
        enumeration: only a handful of accounts are ever asked about.
        """
        if adj is None:
            adj = self._adjacency()

        max_hops = self.config.cycle_max_hops
        stack: list[tuple[str, list[str]]] = [(start, [start])]
        while stack:
            node, path = stack.pop()
            if len(path) > max_hops:
                continue
            for nxt in adj.get(node, ()):
                if nxt == start and len(path) >= 2:
                    return path + [start]
                if nxt not in path and len(path) < max_hops:
                    stack.append((nxt, path + [nxt]))
        return None

    # -- the hot path ------------------------------------------------------- #

    def process(self, txn: dict[str, Any]) -> dict[str, Any]:
        """Evaluate one transaction and return its decision record."""
        cfg = self.config
        ts: datetime = txn["timestamp"]
        src: str = txn["source_account"]
        dst: str = txn["target_account"]
        amount = float(txn["amount"])
        is_laundering = int(txn.get("is_laundering", 0))

        self.stats["processed"] += 1
        if is_laundering:
            self.stats["laundering_seen"] += 1
            self.stats["laundering_value_seen"] += amount

        src_state = self._state(src)
        dst_state = self._state(dst)

        # --- enforcement, before anything else ----------------------------- #
        if src_state.status == STATUS_FROZEN:
            return self._reject(txn, src_state, REJECT_SOURCE_FROZEN,
                                f"{src} is frozen - outbound transfers are refused")

        if cfg.block_inbound and dst_state.status == STATUS_FROZEN:
            return self._reject(txn, dst_state, REJECT_TARGET_FROZEN,
                                f"{dst} is frozen - inbound transfers are refused")

        # --- the transfer is allowed to settle, so record it --------------- #
        window = timedelta(seconds=cfg.window_seconds)
        src_state.outflows.append((ts, amount, dst, txn["txn_id"]))
        dst_state.inflows.append((ts, amount, src, txn["txn_id"]))
        src_state.prune(ts, window)
        dst_state.prune(ts, window)
        self.recent_edges.append((ts, src, dst))
        self._prune_edges(ts)

        self.stats["passed"] += 1
        self.stats["value_passed"] += amount

        record = {
            "txn_id": txn["txn_id"],
            "timestamp": ts.strftime("%H:%M:%S"),
            "iso": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "source_account": src,
            "target_account": dst,
            "amount": round(amount, 2),
            "channel": txn.get("channel", ""),
            "verdict": PASS,
            "reason": "",
            "is_laundering": is_laundering,
            "ring_id": txn.get("ring_id", ""),
            "injected": bool(txn.get("injected", False)),
            "events": [],
        }

        # --- condition 1: dormancy breach on the receiving account --------- #
        self._check_dormancy_breach(dst, dst_state, ts, record)

        # --- condition 2 (+3): fan-out from an account already under watch -- #
        froze = self._check_fanout(src, src_state, ts, record)

        # --- condition 3, revisited: has a pending cycle closed? ----------- #
        self._confirm_cycles(ts, record)

        # The detecting transaction is itself refused: the engine decides
        # before the money leaves, not after.
        if froze and self.config.freeze_enabled:
            self.stats["passed"] -= 1
            self.stats["value_passed"] -= amount
            src_state.outflows.pop()
            if dst_state.inflows and dst_state.inflows[-1][3] == txn["txn_id"]:
                dst_state.inflows.pop()
            if self.recent_edges and self.recent_edges[-1][1] == src:
                self.recent_edges.pop()

            self.stats["blocked_on_detection"] += 1
            self.stats["value_blocked"] += amount
            src_state.blocked_attempts += 1
            src_state.blocked_value += amount
            if is_laundering:
                self.stats["laundering_stopped"] += 1
                self.stats["laundering_value_stopped"] += amount

            record["verdict"] = BLOCK_ON_DETECTION
            record["reason"] = f"{src} frozen on this transaction - mule ring pattern confirmed"

        return record

    # -- condition helpers -------------------------------------------------- #

    def _check_dormancy_breach(self, account: str, st: AccountState,
                               ts: datetime, record: dict[str, Any]) -> None:
        if st.status != STATUS_ACTIVE or not self._is_dormant(account):
            return

        base = self._base(account)
        median = max(float(base["historical_median_balance"]), 1.0)
        inflow_total = sum(a for _t, a, _c, _i in st.inflows)
        ratio = inflow_total / median

        if ratio <= self.config.dormancy_multiple:
            return

        st.status = STATUS_WATCH
        st.breach_at = ts
        st.breach_inflow = inflow_total
        st.breach_ratio = ratio
        self.stats["watch_raised"] += 1

        alert = {
            "kind": "WATCH",
            "account": account,
            "timestamp": ts.strftime("%H:%M:%S"),
            "iso": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "headline": f"Dormancy breach on {account}",
            "detail": (
                f"Idle {base['dormancy_days']} days, then received Rs {inflow_total:,.0f} "
                f"- {ratio:.1f}x its historical median balance of Rs {median:,.0f}."
            ),
            "conditions": {"dormancy_breach": True, "rapid_fanout": False, "cyclic_path": False},
            "ring_id": record.get("ring_id", ""),
        }
        self.alerts.append(alert)
        record["events"].append(alert)

    def _check_fanout(self, account: str, st: AccountState,
                      ts: datetime, record: dict[str, Any]) -> bool:
        if st.status != STATUS_WATCH:
            return False

        cfg = self.config
        out_since_breach = [o for o in st.outflows if st.breach_at and o[0] >= st.breach_at]
        if not out_since_breach:
            return False

        targets = {o[2] for o in out_since_breach}
        dispersed_value = sum(o[1] for o in out_since_breach)
        dispersed = dispersed_value / max(st.breach_inflow, 1.0)
        span = (out_since_breach[-1][0] - out_since_breach[0][0]).total_seconds()

        if len(targets) < cfg.min_targets or dispersed < cfg.min_dispersed:
            return False

        cycle = self._find_cycle(account)
        if cycle is None:
            self._cycle_pending[account] = ts
        base = self._base(account)

        evidence = {
            "dormancy_days": base["dormancy_days"],
            "median_balance": round(float(base["historical_median_balance"]), 2),
            "inflow": round(st.breach_inflow, 2),
            "inflow_ratio": round(st.breach_ratio, 1),
            "distinct_targets": len(targets),
            "dispersed_pct": round(dispersed * 100, 1),
            "dispersed_value": round(dispersed_value, 2),
            "legs": len(out_since_breach),
            "span_seconds": int(span),
            "cycle": " -> ".join(cycle) if cycle else None,
            "thresholds": {
                "min_targets": cfg.min_targets,
                "min_dispersed_pct": round(cfg.min_dispersed * 100, 1),
                "dormancy_multiple": cfg.dormancy_multiple,
                "window_seconds": cfg.window_seconds,
            },
        }

        conditions_met = 2 + (1 if cycle else 0)

        if cfg.freeze_enabled:
            st.status = STATUS_FROZEN
            st.frozen_at = ts
            st.freeze_evidence = evidence
            self.frozen_order.append(account)
            self.stats["freezes"] += 1
            if not record.get("is_laundering") and not record.get("ring_id"):
                self.stats["false_freezes"] += 1
            kind, headline = "FREEZE", f"{account} frozen - mule ring confirmed"
        else:
            kind, headline = "DETECT", f"{account} flagged - enforcement disabled"

        alert = {
            "kind": kind,
            "account": account,
            "timestamp": ts.strftime("%H:%M:%S"),
            "iso": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "headline": headline,
            "detail": (
                f"Dispersed Rs {dispersed_value:,.0f} ({dispersed * 100:.0f}% of the inflow) "
                f"to {len(targets)} accounts in {int(span)}s."
                + (f" Funds looped back via {cycle[1]}." if cycle else "")
            ),
            "conditions": {
                "dormancy_breach": True,
                "rapid_fanout": True,
                "cyclic_path": bool(cycle),
            },
            "conditions_met": conditions_met,
            "evidence": evidence,
            "ring_id": record.get("ring_id", ""),
        }
        self.alerts.append(alert)
        record["events"].append(alert)
        return cfg.freeze_enabled

    def _confirm_cycles(self, ts: datetime, record: dict[str, Any]) -> None:
        """
        Re-test the cyclic-settlement condition for accounts already alerted on.

        Freezing early is the right call, but it means the decision is made
        before the ring's settlement leg lands - so at freeze time there is
        usually no cycle to point at. Confirming it afterwards turns the third
        condition into corroborating evidence for the case file rather than
        something that silently never fires.
        """
        if not self._cycle_pending:
            return

        window = timedelta(seconds=self.config.window_seconds)
        stale = [a for a, since in self._cycle_pending.items() if ts - since > window]
        for acc in stale:
            del self._cycle_pending[acc]
        if not self._cycle_pending:
            return

        adj = self._adjacency()
        for account in list(self._cycle_pending):
            cycle = self._find_cycle(account, adj)
            if not cycle:
                continue
            del self._cycle_pending[account]

            st = self.accounts.get(account)
            if st and st.freeze_evidence is not None:
                st.freeze_evidence["cycle"] = " -> ".join(cycle)
                st.freeze_evidence["cycle_confirmed_at"] = ts.strftime("%H:%M:%S")

            alert = {
                "kind": "CYCLE",
                "account": account,
                "timestamp": ts.strftime("%H:%M:%S"),
                "iso": ts.strftime("%Y-%m-%d %H:%M:%S"),
                "headline": f"Cycle confirmed for {account}",
                "detail": (
                    f"Funds returned to the origin: {' -> '.join(cycle)}. "
                    "Third condition corroborated after the freeze."
                ),
                "conditions": {"dormancy_breach": True, "rapid_fanout": True, "cyclic_path": True},
                "conditions_met": 3,
                "ring_id": record.get("ring_id", ""),
            }
            self.alerts.append(alert)
            record["events"].append(alert)

    def _reject(self, txn: dict[str, Any], st: AccountState,
                verdict: str, reason: str) -> dict[str, Any]:
        amount = float(txn["amount"])
        is_laundering = int(txn.get("is_laundering", 0))

        self.stats["rejected"] += 1
        self.stats["value_blocked"] += amount
        st.blocked_attempts += 1
        st.blocked_value += amount
        if is_laundering:
            self.stats["laundering_stopped"] += 1
            self.stats["laundering_value_stopped"] += amount

        ts: datetime = txn["timestamp"]
        return {
            "txn_id": txn["txn_id"],
            "timestamp": ts.strftime("%H:%M:%S"),
            "iso": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "source_account": txn["source_account"],
            "target_account": txn["target_account"],
            "amount": round(amount, 2),
            "channel": txn.get("channel", ""),
            "verdict": verdict,
            "reason": reason,
            "is_laundering": is_laundering,
            "ring_id": txn.get("ring_id", ""),
            "injected": bool(txn.get("injected", False)),
            "events": [],
        }

    # -- reporting ---------------------------------------------------------- #

    def frozen_accounts(self) -> list[dict[str, Any]]:
        out = []
        for acc in reversed(self.frozen_order):
            st = self.accounts[acc]
            ev = st.freeze_evidence or {}
            out.append({
                "account": acc,
                "frozen_at": st.frozen_at.strftime("%H:%M:%S") if st.frozen_at else "",
                "blocked_attempts": st.blocked_attempts,
                "blocked_value": round(st.blocked_value, 2),
                "inflow": ev.get("inflow", 0),
                "inflow_ratio": ev.get("inflow_ratio", 0),
                "dormancy_days": ev.get("dormancy_days", 0),
                "distinct_targets": ev.get("distinct_targets", 0),
                "dispersed_pct": ev.get("dispersed_pct", 0),
                "span_seconds": ev.get("span_seconds", 0),
                "cycle": ev.get("cycle"),
            })
        return out

    def watchlist(self) -> list[dict[str, Any]]:
        out = []
        for acc, st in self.accounts.items():
            if st.status != STATUS_WATCH:
                continue
            legs = [o for o in st.outflows if st.breach_at and o[0] >= st.breach_at]
            targets = {o[2] for o in legs}
            dispersed = sum(o[1] for o in legs) / max(st.breach_inflow, 1.0)
            out.append({
                "account": acc,
                "since": st.breach_at.strftime("%H:%M:%S") if st.breach_at else "",
                "inflow": round(st.breach_inflow, 2),
                "inflow_ratio": round(st.breach_ratio, 1),
                "targets_so_far": len(targets),
                "targets_needed": self.config.min_targets,
                "dispersed_pct": round(dispersed * 100, 1),
                "dispersed_needed": round(self.config.min_dispersed * 100, 1),
            })
        out.sort(key=lambda r: (-r["targets_so_far"], -r["dispersed_pct"]))
        return out

    def summary(self) -> dict[str, Any]:
        s = dict(self.stats)
        s["frozen_count"] = len(self.frozen_order)
        s["watch_count"] = sum(1 for st in self.accounts.values() if st.status == STATUS_WATCH)
        s["laundering_missed"] = s["laundering_seen"] - s["laundering_stopped"]
        s["laundering_value_missed"] = round(
            s["laundering_value_seen"] - s["laundering_value_stopped"], 2
        )
        s["stop_rate_pct"] = round(
            s["laundering_stopped"] / s["laundering_seen"] * 100, 1
        ) if s["laundering_seen"] else 0.0
        s["value_stop_rate_pct"] = round(
            s["laundering_value_stopped"] / s["laundering_value_seen"] * 100, 1
        ) if s["laundering_value_seen"] else 0.0
        for k in ("value_passed", "value_blocked", "laundering_value_seen", "laundering_value_stopped"):
            s[k] = round(s[k], 2)
        return s


def build_baseline(rows: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Index accounts_baseline.csv rows by account_id for O(1) lookups."""
    baseline: dict[str, dict[str, Any]] = {}
    for r in rows:
        baseline[r["account_id"]] = {
            "historical_median_balance": float(r["historical_median_balance"]),
            "dormancy_days": int(r["dormancy_days_as_of_hist_end"]),
            "is_dormant": str(r["is_dormant"]).strip().lower() == "true",
            "account_type": r["account_type"],
            "historical_txn_count": int(r["historical_txn_count"]),
        }
    return baseline
