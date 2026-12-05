"""
app.py
======
MuleGuard — Flask serving layer.

Reads what the Spark batch job wrote and serves it; runs the detection engine
in-process for the interactive console. It does not start Spark or Kafka. That
is the point of a Lambda architecture: the batch layer aggregates 1.88M rows
once, and the serving layer answers in milliseconds.

    python app.py              # http://127.0.0.1:5000
    PORT=8000 python app.py
"""

from __future__ import annotations

import os
import traceback

from flask import Flask, abort, jsonify, render_template, request
from werkzeug.exceptions import HTTPException

import analytics as A
import cluster as C
from analytics import BatchOutputMissing
from detection_engine import PRESETS
from stream_simulator import StreamSimulator, normalise_account

app = Flask(__name__)
app.config["JSON_SORT_KEYS"] = False

SIM = StreamSimulator()


# --------------------------------------------------------------------------- #
# Shared context + errors
# --------------------------------------------------------------------------- #

@app.context_processor
def inject_globals():
    try:
        m = A.manifest()
    except BatchOutputMissing:
        m = {}
    return {
        "account_count": len(SIM.baseline),
        "feed_count": len(SIM.source_feed),
        "stream_running": SIM.running,
        "batch_manifest": m,
    }


@app.errorhandler(BatchOutputMissing)
def _handle_missing(exc: BatchOutputMissing):
    if request.path.startswith("/api/"):
        return jsonify({"error": str(exc)}), 503
    return render_template("needs_batch.html", message=str(exc), active=""), 503


@app.errorhandler(Exception)
def _handle_error(exc: Exception):
    if isinstance(exc, HTTPException):
        if request.path.startswith("/api/"):
            return jsonify({"error": exc.description, "type": exc.name}), exc.code
        return exc
    app.logger.error("Unhandled error on %s: %s", request.path, exc)
    app.logger.error(traceback.format_exc())
    if request.path.startswith("/api/"):
        return jsonify({"error": str(exc), "type": type(exc).__name__}), 500
    raise exc


def _body() -> dict:
    return request.get_json(silent=True) or {}


def _num(data: dict, key: str, default=None, cast=float):
    raw = data.get(key, default)
    if raw is None or raw == "":
        return default
    try:
        return cast(raw)
    except (TypeError, ValueError):
        return default


def _arg_int(name: str, default: int) -> int:
    try:
        return int(request.args.get(name, default))
    except (TypeError, ValueError):
        return default


def live_status_map() -> dict[str, str]:
    return {acc: st.status for acc, st in SIM.engine.accounts.items()
            if st.status != "ACTIVE"}


# --------------------------------------------------------------------------- #
# Pages
# --------------------------------------------------------------------------- #

@app.route("/")
def page_dashboard():
    return render_template("dashboard.html", active="dashboard",
                           ov=A.overview(), ch=A.charts(),
                           rings=A.ring_catalogue(), live=A.live_summary(),
                           geo=A.geography())


@app.route("/console")
def page_console():
    return render_template("console.html", active="console", presets=PRESETS,
                           config=SIM.engine.config.as_dict(),
                           window_start=SIM.window_start.strftime("%Y-%m-%d %H:%M"),
                           window_end=SIM.window_end.strftime("%H:%M"))


@app.route("/analytics")
def page_analytics():
    return render_template("analytics.html", active="analytics",
                           ov=A.overview(), ch=A.charts(), live=A.live_summary())


@app.route("/geography")
def page_geography():
    return render_template("geography.html", active="geography", geo=A.geography())


@app.route("/rings")
def page_rings():
    return render_template("rings.html", active="rings",
                           rings=A.ring_catalogue(), live=A.live_summary())


@app.route("/rings/<ring_id>")
def page_ring_detail(ring_id: str):
    ring = A.ring_detail(ring_id)
    if ring is None:
        abort(404, description=f"No ring called {ring_id}.")
    st = SIM.engine.accounts.get(ring["hub"])
    return render_template("ring_detail.html", active="rings", ring=ring,
                           hub_status=st.status if st else "ACTIVE",
                           hub_evidence=st.freeze_evidence if st else None,
                           config=SIM.engine.config.as_dict())


@app.route("/accounts")
def page_accounts():
    result = A.search_accounts(
        query=request.args.get("q", ""),
        namespace=request.args.get("namespace", "all"),
        status=request.args.get("status", "all"),
        country=request.args.get("country", ""),
        page=_arg_int("page", 1),
        page_size=_arg_int("page_size", 25),
        sort_by=request.args.get("sort_by", "account_key"),
        sort_dir=request.args.get("sort_dir", "asc"),
        live_status=live_status_map(),
    )
    return render_template("accounts.html", active="accounts", result=result,
                           countries=[r["country"] for r in A.geography()["rows"]],
                           q=request.args.get("q", ""),
                           namespace=request.args.get("namespace", "all"),
                           status=request.args.get("status", "all"),
                           country=request.args.get("country", ""))


@app.route("/accounts/<path:account_id>")
def page_account_detail(account_id: str):
    profile = A.account_profile(account_id) or A.account_profile(normalise_account(account_id))
    if profile is None:
        abort(404, description=f"No account {account_id}.")
    live = (SIM.account_detail(profile["account_id"])
            if profile["namespace"] == "BANK" else {"status": "ACTIVE", "recent": []})
    return render_template("account_detail.html", active="accounts",
                           acc=profile, live=live)


@app.route("/alerts")
def page_alerts():
    return render_template("alerts.html", active="alerts")


@app.route("/rules")
def page_rules():
    return render_template("rules.html", active="rules", presets=PRESETS,
                           config=SIM.engine.config.as_dict())


@app.route("/pipeline")
def page_pipeline():
    return render_template("pipeline.html", active="pipeline",
                           m=A.manifest(), ov=A.overview())


@app.route("/cluster")
def page_cluster():
    """Live stack probes. Deliberately uncached beyond a few seconds: the whole
    value of this page is that it can disagree with the slide deck."""
    return render_template("cluster.html", active="cluster",
                           c=C.status(A.manifest()), m=A.manifest())


@app.route("/api/cluster")
def api_cluster():
    return jsonify(C.status(A.manifest()))


@app.route("/data")
def page_data():
    return render_template("data.html", active="data", ov=A.overview(),
                           ch=A.charts(), m=A.manifest())


@app.route("/method")
def page_method():
    ov = A.overview()
    return render_template("method.html", active="method",
                           config=SIM.engine.config.as_dict(), presets=PRESETS,
                           geo=A.geography(), m=A.manifest(),
                           ch_qh=A.charts()["quality_headline"],
                           ov_dormant=ov["account_summary"]["dormant"])


@app.route("/favicon.ico")
def favicon():
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32">'
        '<rect width="32" height="32" rx="7" fill="#6D4AFF"/>'
        '<path d="M16 5 8 9v6c0 5 3.4 8.6 8 10 4.6-1.4 8-5 8-10V9z" fill="none" '
        'stroke="#fff" stroke-width="2.2" stroke-linejoin="round"/>'
        '<circle cx="16" cy="14.5" r="3" fill="#fff"/></svg>'
    )
    return svg, 200, {"Content-Type": "image/svg+xml", "Cache-Control": "public, max-age=86400"}


# --------------------------------------------------------------------------- #
# API — batch-layer analytics
# --------------------------------------------------------------------------- #

@app.route("/api/status")
def api_status():
    return jsonify({
        "clock": SIM.sim_clock.strftime("%H:%M:%S"),
        "running": SIM.running,
        "frozen": len(SIM.engine.frozen_order),
        "alerts": len(SIM.engine.alerts),
        "processed": SIM.engine.stats["processed"],
    })


@app.route("/api/overview")
def api_overview():
    return jsonify(A.overview())


@app.route("/api/charts")
def api_charts():
    return jsonify(A.charts())


@app.route("/api/geography")
def api_geography():
    return jsonify(A.geography())


@app.route("/api/rings")
def api_rings():
    return jsonify({"rings": A.ring_catalogue()})


@app.route("/api/manifest")
def api_manifest():
    return jsonify(A.manifest())


# --------------------------------------------------------------------------- #
# API — live stream
# --------------------------------------------------------------------------- #

@app.route("/api/poll")
def api_poll():
    return jsonify(SIM.poll(since=_arg_int("since", 0)))


@app.route("/api/control", methods=["POST"])
def api_control():
    data = _body()
    action = str(data.get("action", "")).lower()
    if action == "play":
        SIM.play()
    elif action == "pause":
        SIM.pause()
    elif action == "reset":
        SIM.reset()
    elif action == "step":
        SIM.step(int(_num(data, "count", 1, int) or 1))
    elif action == "speed":
        SIM.set_speed(_num(data, "speed", 60.0) or 60.0)
    elif action == "skip":
        return jsonify({"ok": True, **SIM.skip_to_next_ring(), **SIM.poll(since=SIM.cursor)})
    else:
        return jsonify({"error": f"Unknown action '{action}'."}), 400
    return jsonify({"ok": True, **SIM.poll(since=SIM.cursor)})


@app.route("/api/presets")
def api_presets():
    return jsonify(PRESETS)


@app.route("/api/config", methods=["POST"])
def api_config():
    data = _body()
    key = data.get("preset")
    if key:
        preset = PRESETS.get(key)
        if not preset:
            return jsonify({"error": f"Unknown preset '{key}'."}), 400
        SIM.engine.apply_config(**{k: v for k, v in preset.items() if k not in ("label", "note")})
        return jsonify({"ok": True, "applied": key, **SIM.poll(since=SIM.cursor)})

    SIM.engine.apply_config(
        min_targets=_num(data, "min_targets", None, int),
        min_dispersed=_num(data, "min_dispersed", None, float),
        window_seconds=_num(data, "window_seconds", None, int),
        dormancy_multiple=_num(data, "dormancy_multiple", None, float),
        dormancy_days=_num(data, "dormancy_days", None, int),
        cycle_max_hops=_num(data, "cycle_max_hops", None, int),
        freeze_enabled=data.get("freeze_enabled"),
        block_inbound=data.get("block_inbound"),
    )
    return jsonify({"ok": True, **SIM.poll(since=SIM.cursor)})


@app.route("/api/inject/ring", methods=["POST"])
def api_inject_ring():
    data = _body()
    result = SIM.inject_ring(
        account=data.get("account") or None,
        inflow_multiple=_num(data, "inflow_multiple", None, float),
        targets=int(_num(data, "targets", 7, int) or 7),
        leg_gap_seconds=int(_num(data, "leg_gap_seconds", 25, int) or 25),
        post_freeze_attempts=int(_num(data, "post_freeze_attempts", 4, int) or 4),
        channel=str(data.get("channel") or "IMPS").upper(),
    )
    return jsonify(result), (200 if result.get("ok") else 400)


@app.route("/api/inject/single", methods=["POST"])
def api_inject_single():
    data = _body()
    result = SIM.inject_single(
        source=str(data.get("source") or ""),
        target=str(data.get("target") or ""),
        amount=_num(data, "amount", 0.0) or 0.0,
        channel=str(data.get("channel") or "UPI").upper(),
    )
    return jsonify(result), (200 if result.get("ok") else 400)


@app.route("/api/unfreeze", methods=["POST"])
def api_unfreeze():
    result = SIM.unfreeze(str(_body().get("account") or ""))
    return jsonify(result), (200 if result.get("ok") else 400)


@app.route("/api/account/<path:account_id>")
def api_account(account_id: str):
    detail = SIM.account_detail(account_id)
    if "error" in detail:
        return jsonify(detail), 404
    profile = A.account_profile(normalise_account(account_id))
    if profile:
        detail["country"] = profile["country"]
        detail["in_ring"] = profile["in_ring"]
    return jsonify(detail)


@app.route("/api/alerts")
def api_alerts():
    kind = request.args.get("kind", "").upper()
    alerts = SIM.engine.alerts[::-1]
    if kind and kind != "ALL":
        alerts = [a for a in alerts if a["kind"] == kind]
    return jsonify({
        "alerts": alerts[:200],
        "counts": {
            "ALL": len(SIM.engine.alerts),
            "WATCH": sum(1 for a in SIM.engine.alerts if a["kind"] == "WATCH"),
            "FREEZE": sum(1 for a in SIM.engine.alerts if a["kind"] == "FREEZE"),
            "CYCLE": sum(1 for a in SIM.engine.alerts if a["kind"] == "CYCLE"),
            "DETECT": sum(1 for a in SIM.engine.alerts if a["kind"] == "DETECT"),
        },
        "frozen": SIM.engine.frozen_accounts(),
        "summary": SIM.engine.summary(),
    })


# --------------------------------------------------------------------------- #
# Entry point
# --------------------------------------------------------------------------- #

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))

    print("=" * 72)
    print("  MULEGUARD — real-time AML & dormant mule account detection")
    print("=" * 72)
    try:
        A.warm_cache()
        m = A.manifest()
        ov = A.overview()
        print(f"  Batch layer    : Spark {m['spark_version']} on {m['master']}, "
              f"run {m['generated_at']}")
        print(f"  Source rows    : {ov['total_rows']:,} across {len(ov['sources'])} sources")
        for s in ov["sources"]:
            print(f"      {s['label']:<28} {s['rows']:>9,} rows")
        print(f"  Accounts       : {ov['total_accounts']:,} "
              f"({ov['account_summary']['dormant']} dormant)")
        print(f"  Warehouse      : {'present, ' + str(m['warehouse_actual_mb']) + ' MB'
                                   if m['warehouse_present'] else 'not built locally'}")
        print(f"  Replay window  : {len(SIM.source_feed):,} transactions, "
              f"{len([t for t in SIM.source_feed if t['ring_id']])} ring legs")
    except BatchOutputMissing as exc:
        print("  BATCH OUTPUT MISSING")
        print(f"  {exc}")
    print()
    print(f"  Open http://127.0.0.1:{port}")
    print("  CTRL+C to stop.")
    print("=" * 72)

    app.run(host="127.0.0.1", port=port, debug=False, threaded=True, use_reloader=False)
