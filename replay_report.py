"""
replay_report.py
================
Replays the whole feed through the detection engine with no server and no
clock, and prints what happened. Use it to get figures for a write-up, or to
compare threshold settings without clicking through the console.

    python replay_report.py                 # default streaming thresholds
    python replay_report.py --all-presets   # compare every preset
    python replay_report.py --min-targets 3 --min-dispersed 0.25
"""

from __future__ import annotations

import argparse
from collections import defaultdict

from detection_engine import DetectionEngine, EngineConfig, PRESETS
from stream_simulator import load_baseline, load_live_feed


def replay(config: EngineConfig):
    baseline = load_baseline()
    engine = DetectionEngine(baseline, config)
    records = [engine.process(t) for t in load_live_feed()]
    return engine, records


def report(config: EngineConfig, title: str) -> None:
    engine, records = replay(config)
    s = engine.summary()

    print("=" * 76)
    print(f"  {title}")
    print("=" * 76)
    c = config
    print(f"  rules: dormant >= {c.dormancy_days}d and inflow > {c.dormancy_multiple}x median,"
          f" then >= {c.min_targets} targets and >= {c.min_dispersed:.0%} dispersed"
          f" within {c.window_seconds}s")
    print(f"  enforcement: {'freeze on detection' if c.freeze_enabled else 'DETECT ONLY (no freeze)'}")
    print()
    print(f"  screened            {s['processed']:>8,}")
    print(f"  passed              {s['passed']:>8,}")
    print(f"  blocked on freeze   {s['blocked_on_detection']:>8,}")
    print(f"  rejected afterwards {s['rejected']:>8,}")
    print(f"  accounts frozen     {s['frozen_count']:>8,}   (false freezes: {s['false_freezes']})")
    print()
    print(f"  labelled fraud seen    {s['laundering_seen']:>5}")
    print(f"  stopped                {s['laundering_stopped']:>5}   ({s['stop_rate_pct']}%)")
    print(f"  settled anyway         {s['laundering_missed']:>5}")
    print(f"  value stopped       Rs {s['laundering_value_stopped']:>12,.0f}   ({s['value_stop_rate_pct']}% of fraud value)")
    print(f"  value lost          Rs {s['laundering_value_missed']:>12,.0f}")
    print()

    by_ring: dict[str, list] = defaultdict(list)
    for r in records:
        if r["ring_id"]:
            by_ring[r["ring_id"]].append(r)

    if by_ring:
        print("  per ring:")
        for ring in sorted(by_ring, key=lambda x: (len(x), x)):
            rs = by_ring[ring]
            stopped = sum(1 for r in rs if r["verdict"] != "PASS")
            value_stopped = sum(r["amount"] for r in rs if r["verdict"] != "PASS")
            print(f"    {ring:<8} {len(rs):>2} legs  {stopped:>2} stopped  "
                  f"Rs {value_stopped:>9,.0f} prevented")
        print()

    frozen = engine.frozen_accounts()
    if frozen:
        print("  frozen accounts:")
        for f in frozen:
            print(f"    {f['account']}  at {f['frozen_at']}  "
                  f"idle {f['dormancy_days']}d  inflow {f['inflow_ratio']}x  "
                  f"{f['distinct_targets']} targets  {f['dispersed_pct']}% dispersed")
            print(f"      -> blocked {f['blocked_attempts']} further transfers "
                  f"worth Rs {f['blocked_value']:,.0f}"
                  f"   cycle: {f['cycle'] or 'never formed (the freeze blocked the leg that would close it)'}")
        print()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--all-presets", action="store_true", help="run every preset and compare")
    ap.add_argument("--min-targets", type=int)
    ap.add_argument("--min-dispersed", type=float)
    ap.add_argument("--window-seconds", type=int)
    ap.add_argument("--dormancy-multiple", type=float)
    ap.add_argument("--no-freeze", action="store_true", help="detect without enforcing")
    args = ap.parse_args()

    if args.all_presets:
        rows = []
        for key, p in PRESETS.items():
            cfg = EngineConfig(**{k: v for k, v in p.items() if k not in ("label", "note")})
            engine, _ = replay(cfg)
            s = engine.summary()
            rows.append((p["label"], s, p["note"]))

        print("=" * 100)
        print(f"  {'preset':<24} {'frozen':>6} {'false':>6} {'stopped':>9} {'value stopped':>15} {'value lost':>14}")
        print("=" * 100)
        for label, s, note in rows:
            print(f"  {label:<24} {s['frozen_count']:>6} {s['false_freezes']:>6} "
                  f"{s['laundering_stopped']:>4}/{s['laundering_seen']:<4} "
                  f"Rs {s['laundering_value_stopped']:>12,.0f} Rs {s['laundering_value_missed']:>11,.0f}")
            print(f"  {'':<24} {note}")
        print("=" * 100)
        return

    cfg = EngineConfig()
    if args.min_targets is not None:
        cfg.min_targets = args.min_targets
    if args.min_dispersed is not None:
        cfg.min_dispersed = args.min_dispersed
    if args.window_seconds is not None:
        cfg.window_seconds = args.window_seconds
    if args.dormancy_multiple is not None:
        cfg.dormancy_multiple = args.dormancy_multiple
    if args.no_freeze:
        cfg.freeze_enabled = False

    report(cfg, "Full-feed replay")


if __name__ == "__main__":
    main()
