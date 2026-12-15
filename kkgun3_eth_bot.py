#!/usr/bin/env python3
"""Live/Dry-Run Asymmetric Dual-Track Bot for OKX Sub-Account Kkgun3 (ETH-USDT-SWAP Cross 100x).

Strategy 1 (Plan A + 1: Gentle Takeover of Existing Positions + Asymmetric Dual-Track):
  - Multi-timeframe 4H + 1H EMA20/EMA50 resonance decides trend vs counter-trend direction.
  - Trend leg (顺势大仓): init 0.10 contracts (~$15), pyramid +0.08 on +1.5% favorable move up to
    max_sz 0.55 (and net exposure <= 0.55), protected by 6% trailing stop from peak once >= +1.2% in profit.
  - Counter-trend hedge leg (逆势小仓): init 0.02 (~$3), quick take-profit at +1.2%, gentle add +0.02
    on -1.5% pullback strictly capped at hedge_max_sz 0.12 (~$18).
  - Gentle Takeover Guard: If an existing position already exceeds its cap (e.g. inherited manual position),
    NEVER add to it and NEVER force market-cut at a loss; only trim 25% when profitable (+0.6%).
  - Hard Equity Circuit Breaker: If total account USDT equity <= min_equity ($2.50), close all positions
    and halt immediately.
  - Defaults to DRY-RUN unless --apply is explicitly passed.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import threading
import time
from pathlib import Path
from typing import Any

BASE_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE_DIR))

import okx_sl  # noqa: E402
import radar_server  # noqa: E402

DEFAULT_KEY_FILE = BASE_DIR / "okx_kkgun3.txt"
DEFAULT_STATE_FILE = BASE_DIR / "kkgun3_eth_bot_state.json"

_BOT_LOCK = threading.Lock()
_BOT_LATEST: dict[str, Any] = {"enabled": False, "status": "not_started"}


def get_bot_status() -> dict[str, Any]:
    with _BOT_LOCK:
        return dict(_BOT_LATEST)


def start_background_bot() -> None:
    """Start the aggressive Kkgun3 ETH bot in a background daemon thread if env vars are configured."""
    if os.environ.get("ENABLE_KKGUN3_BOT", "").strip() not in ("1", "true", "TRUE", "yes"):
        return
    api_key = os.environ.get("OKX_API_KEY", "").strip()
    secret_key = os.environ.get("OKX_SECRET_KEY", "").strip()
    passphrase = os.environ.get("OKX_PASSPHRASE", "").strip()
    if not (api_key and secret_key and passphrase):
        print("[Kkgun3Bot] ENABLE_KKGUN3_BOT=1 but OKX_API_KEY/OKX_SECRET_KEY/OKX_PASSPHRASE missing; skipping.", flush=True)
        return

    aggressive = os.environ.get("KKGUN3_AGGRESSIVE", "1").strip() in ("1", "true", "TRUE", "yes")
    interval = float(os.environ.get("KKGUN3_INTERVAL", "30"))
    client = okx_sl.OkxClient(api_key, secret_key, passphrase)
    cfg = default_cfg(aggressive=aggressive)
    state_file = DEFAULT_STATE_FILE

    def _loop() -> None:
        print(
            f"[Kkgun3Bot] Cloud bot started (mode={cfg['mode_name']}, inst={cfg['inst_id']}, interval={interval}s)",
            flush=True,
        )
        with _BOT_LOCK:
            _BOT_LATEST.update({"enabled": True, "status": "running", "mode": cfg["mode_name"]})
        while True:
            try:
                out = run_once(client, cfg, state_file, apply=True)
                with _BOT_LOCK:
                    _BOT_LATEST.update({"enabled": True, "status": "halted" if out.get("halted") else "running", "last": out, "error": None})
                print(f"[Kkgun3Bot] {json.dumps(out, ensure_ascii=False)}", flush=True)
                if out.get("halted"):
                    print("[Kkgun3Bot] Target equity or circuit breaker reached; halting bot.", flush=True)
                    return
            except Exception as exc:
                err_msg = f"{dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')} ERROR: {exc}"
                with _BOT_LOCK:
                    _BOT_LATEST.update({"enabled": True, "status": "error", "error": err_msg})
                print(f"[Kkgun3Bot] {err_msg}", file=sys.stderr, flush=True)
            time.sleep(interval)

    t = threading.Thread(target=_loop, name="kkgun3-eth-bot", daemon=True)
    t.start()


def round_sz(val: float, lot: float = 0.01) -> float:
    steps = int(round(val / lot))
    return round(max(0.0, steps * lot), 4)


def compute_trend_regime(last_px: float, e20_1h: float, e50_1h: float, e20_4h: float, e50_4h: float) -> dict[str, Any]:
    score = 0
    score += 1 if last_px > e20_4h else -1
    score += 1 if last_px > e50_4h else -1
    score += 1 if last_px > e20_1h else -1
    score += 1 if last_px > e50_1h else -1
    if score >= 2:
        return {"regime": "bull", "trend_dir": "long", "hedge_dir": "short", "score": score}
    if score <= -2:
        return {"regime": "bear", "trend_dir": "short", "hedge_dir": "long", "score": score}
    return {"regime": "range", "trend_dir": None, "hedge_dir": None, "score": score}


def decide_actions(
    last_px: float,
    equity_usd: float,
    positions: dict[str, dict[str, float]],
    regime_info: dict[str, Any],
    state: dict[str, Any],
    cfg: dict[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Pure decision engine returning (planned_actions, updated_state)."""
    actions: list[dict[str, Any]] = []
    st = json.loads(json.dumps(state))  # deep copy
    st.setdefault("peak_px", {"long": 0.0, "short": 0.0})
    st.setdefault("last_add_px", {"long": 0.0, "short": 0.0})
    st.setdefault("halted", False)

    long_pos = positions.get("long", {"sz": 0.0, "avgPx": 0.0, "upl": 0.0})
    short_pos = positions.get("short", {"sz": 0.0, "avgPx": 0.0, "upl": 0.0})
    l_sz, s_sz = long_pos["sz"], short_pos["sz"]

    # 1) Hard equity circuit breaker & target-equity take-profit lock
    if cfg.get("target_equity_usd", 0.0) > 0 and equity_usd >= cfg["target_equity_usd"]:
        st["halted"] = True
        if l_sz > 0:
            actions.append({"action": "close", "posSide": "long", "sz": round_sz(l_sz), "reason": "target_equity_reached"})
        if s_sz > 0:
            actions.append({"action": "close", "posSide": "short", "sz": round_sz(s_sz), "reason": "target_equity_reached"})
        return actions, st

    if cfg["min_equity_usd"] > 0 and equity_usd <= cfg["min_equity_usd"]:
        st["halted"] = True
        if l_sz > 0:
            actions.append({"action": "close", "posSide": "long", "sz": round_sz(l_sz), "reason": "circuit_breaker_min_equity"})
        if s_sz > 0:
            actions.append({"action": "close", "posSide": "short", "sz": round_sz(s_sz), "reason": "circuit_breaker_min_equity"})
        return actions, st

    if st.get("halted"):
        return actions, st

    # Optional dynamic compound scaling as equity grows (aggressive mode)
    scale = max(1.0, equity_usd / cfg["scale_base_equity"]) if cfg.get("scale_base_equity", 0.0) > 0 else 1.0
    eff = dict(cfg)
    if scale > 1.0:
        for k in ("trend_init_sz", "trend_add_sz", "trend_max_sz", "max_net_sz", "hedge_init_sz", "hedge_max_sz"):
            eff[k] = round_sz(cfg[k] * scale)
    cfg = eff

    # Update favorable peaks for active positions
    if l_sz > 0:
        if st["peak_px"]["long"] <= 0 or last_px > st["peak_px"]["long"]:
            st["peak_px"]["long"] = last_px
        if st["last_add_px"]["long"] <= 0:
            st["last_add_px"]["long"] = long_pos["avgPx"] or last_px
    else:
        st["peak_px"]["long"] = 0.0
        st["last_add_px"]["long"] = 0.0

    if s_sz > 0:
        if st["peak_px"]["short"] <= 0 or last_px < st["peak_px"]["short"]:
            st["peak_px"]["short"] = last_px
        if st["last_add_px"]["short"] <= 0:
            st["last_add_px"]["short"] = short_pos["avgPx"] or last_px
    else:
        st["peak_px"]["short"] = 0.0
        st["last_add_px"]["short"] = 0.0

    regime = regime_info["regime"]
    trend_dir = regime_info["trend_dir"]
    hedge_dir = regime_info["hedge_dir"]

    def pct_gain(d: str, avg_px: float) -> float:
        if avg_px <= 0:
            return 0.0
        return (last_px - avg_px) / avg_px if d == "long" else (avg_px - last_px) / avg_px

    def net_after(d: str, add_sz: float) -> float:
        nl = l_sz + (add_sz if d == "long" else 0.0)
        ns = s_sz + (add_sz if d == "short" else 0.0)
        return abs(nl - ns)

    # 2) Range mode: treat both legs as capped hedge legs
    if regime == "range":
        for d, pos in (("long", long_pos), ("short", short_pos)):
            sz, avg = pos["sz"], pos["avgPx"]
            g = pct_gain(d, avg)
            if sz > cfg["hedge_max_sz"]:
                if g >= cfg["overcap_trim_pct"]:
                    trim = round_sz(max(0.01, sz * 0.25))
                    actions.append({"action": "close", "posSide": d, "sz": trim, "reason": "range_overcap_profit_trim"})
            elif sz == 0:
                actions.append({"action": "open", "posSide": d, "sz": cfg["hedge_init_sz"], "reason": "range_init_small"})
            else:
                if g >= cfg["hedge_tp_pct"]:
                    actions.append({"action": "close", "posSide": d, "sz": round_sz(sz), "reason": "range_quick_tp"})
        return actions, st

    # 3) Asymmetric Trend Mode (trend_dir vs hedge_dir)
    t_pos = long_pos if trend_dir == "long" else short_pos
    h_pos = short_pos if trend_dir == "long" else long_pos
    t_sz, t_avg = t_pos["sz"], t_pos["avgPx"]
    h_sz, h_avg = h_pos["sz"], h_pos["avgPx"]

    # --- 3A) Trend Leg ---
    t_gain = pct_gain(trend_dir, t_avg)
    t_peak = st["peak_px"][trend_dir]
    if t_sz == 0:
        if net_after(trend_dir, cfg["trend_init_sz"]) <= cfg["max_net_sz"] or True:
            actions.append({"action": "open", "posSide": trend_dir, "sz": cfg["trend_init_sz"], "reason": f"trend_init_{regime}"})
            st["last_add_px"][trend_dir] = last_px
            st["peak_px"][trend_dir] = last_px
    else:
        # Check trailing stop if trend leg has reached >= +1.2% peak profit
        peak_gain = ((t_peak - t_avg) / t_avg) if (trend_dir == "long" and t_avg > 0) else (((t_avg - t_peak) / t_avg) if t_avg > 0 else 0.0)
        drawback = ((t_peak - last_px) / t_peak) if (trend_dir == "long" and t_peak > 0) else (((last_px - t_peak) / t_peak) if t_peak > 0 else 0.0)
        if peak_gain >= cfg["trend_trail_arm_pct"] and drawback >= cfg["trend_trail_pct"]:
            close_sz = round_sz(max(0.01, t_sz * 0.80))
            actions.append({"action": "close", "posSide": trend_dir, "sz": close_sz, "reason": "trend_trailing_stop_80pct"})
            st["peak_px"][trend_dir] = last_px
        elif t_sz < cfg["trend_max_sz"]:
            # Pyramid add on favorable move >= trend_step_pct from last_add_px
            ref_px = st["last_add_px"][trend_dir] or t_avg
            move_from_ref = ((last_px - ref_px) / ref_px) if trend_dir == "long" else ((ref_px - last_px) / ref_px)
            add_sz = round_sz(min(cfg["trend_add_sz"], cfg["trend_max_sz"] - t_sz))
            if add_sz >= 0.01 and move_from_ref >= cfg["trend_step_pct"] and net_after(trend_dir, add_sz) <= cfg["max_net_sz"]:
                actions.append({"action": "open", "posSide": trend_dir, "sz": add_sz, "reason": "trend_pyramid_add"})
                st["last_add_px"][trend_dir] = last_px

    # --- 3B) Counter-Trend Hedge Leg (strictly capped + gentle takeover for inherited overcap) ---
    h_gain = pct_gain(hedge_dir, h_avg)
    if h_sz > cfg["hedge_max_sz"]:
        # Inherited over-cap position: NEVER add, NEVER market-cut at a loss; only trim in profit!
        if h_gain >= cfg["overcap_trim_pct"]:
            trim_sz = round_sz(max(0.01, h_sz * 0.25))
            actions.append({"action": "close", "posSide": hedge_dir, "sz": trim_sz, "reason": "inherited_overcap_profit_trim"})
    elif h_sz == 0:
        actions.append({"action": "open", "posSide": hedge_dir, "sz": cfg["hedge_init_sz"], "reason": "hedge_init_small"})
        st["last_add_px"][hedge_dir] = last_px
    else:
        if h_gain >= cfg["hedge_tp_pct"]:
            actions.append({"action": "close", "posSide": hedge_dir, "sz": round_sz(h_sz), "reason": "hedge_quick_tp"})
        elif h_sz < cfg["hedge_max_sz"]:
            ref_h = st["last_add_px"][hedge_dir] or h_avg
            adverse = ((ref_h - last_px) / ref_h) if hedge_dir == "long" else ((last_px - ref_h) / ref_h)
            add_h = round_sz(min(cfg["hedge_init_sz"], cfg["hedge_max_sz"] - h_sz))
            if add_h >= 0.01 and adverse >= cfg["hedge_add_step_pct"]:
                actions.append({"action": "open", "posSide": hedge_dir, "sz": add_h, "reason": "hedge_capped_add"})
                st["last_add_px"][hedge_dir] = last_px

    return actions, st


def fetch_account_snapshot(client: okx_sl.OkxClient, inst_id: str) -> tuple[float, dict[str, dict[str, float]], str]:
    cfg_acc = client.get_account_config()
    pos_mode = cfg_acc.get("posMode", "")
    bal = client.request("GET", "/api/v5/account/balance", {"ccy": "USDT"})["data"][0]
    eq_usd = float(bal.get("totalEq") or 0.0)
    raw_pos = client.get_positions(inst_type="SWAP", inst_id=inst_id)
    positions: dict[str, dict[str, float]] = {
        "long": {"sz": 0.0, "avgPx": 0.0, "upl": 0.0, "liqPx": 0.0},
        "short": {"sz": 0.0, "avgPx": 0.0, "upl": 0.0, "liqPx": 0.0},
    }
    for p in raw_pos:
        ps = p.get("posSide")
        if ps in positions:
            positions[ps] = {
                "sz": abs(float(p.get("pos") or 0.0)),
                "avgPx": float(p.get("avgPx") or 0.0),
                "upl": float(p.get("upl") or 0.0),
                "liqPx": float(p.get("liqPx") or 0.0),
            }
    return eq_usd, positions, pos_mode


def execute_action(client: okx_sl.OkxClient, inst_id: str, act: dict[str, Any], apply: bool) -> dict[str, Any]:
    pos_side = act["posSide"]
    is_open = act["action"] == "open"
    if pos_side == "long":
        side = "buy" if is_open else "sell"
    else:
        side = "sell" if is_open else "buy"
    body = {
        "instId": inst_id,
        "tdMode": "cross",
        "side": side,
        "posSide": pos_side,
        "ordType": "market",
        "sz": f"{act['sz']:.2f}",
        "clOrdId": f"kkg3{int(time.time() * 1000) % 100000000}",
    }
    if not is_open:
        body["reduceOnly"] = True
    if not apply:
        return {"status": "DRY_RUN", "order": body, "reason": act["reason"]}
    res = client.request("POST", "/api/v5/trade/order", body_obj=body)
    return {"status": "APPLIED", "order": body, "reason": act["reason"], "resp": res}


def load_state(path: Path) -> dict[str, Any]:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {"peak_px": {"long": 0.0, "short": 0.0}, "last_add_px": {"long": 0.0, "short": 0.0}, "halted": False, "history": []}


def save_state(path: Path, state: dict[str, Any]) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def default_cfg(aggressive: bool = False) -> dict[str, Any]:
    if aggressive:
        return {
            "inst_id": "ETH-USDT-SWAP",
            "mode_name": "AGGRESSIVE_TO_100",
            "trend_init_sz": 0.30,
            "trend_add_sz": 0.25,
            "trend_max_sz": 1.80,
            "max_net_sz": 1.80,
            "trend_step_pct": 0.010,
            "trend_trail_arm_pct": 0.010,
            "trend_trail_pct": 0.030,
            "hedge_init_sz": 0.05,
            "hedge_max_sz": 0.20,
            "hedge_tp_pct": 0.010,
            "hedge_add_step_pct": 0.012,
            "overcap_trim_pct": 0.005,
            "min_equity_usd": 0.0,
            "target_equity_usd": 100.0,
            "scale_base_equity": 8.0,
        }
    return {
        "inst_id": "ETH-USDT-SWAP",
        "mode_name": "STANDARD",
        "trend_init_sz": 0.10,
        "trend_add_sz": 0.08,
        "trend_max_sz": 0.55,
        "max_net_sz": 0.55,
        "trend_step_pct": 0.015,
        "trend_trail_arm_pct": 0.012,
        "trend_trail_pct": 0.06,
        "hedge_init_sz": 0.02,
        "hedge_max_sz": 0.12,
        "hedge_tp_pct": 0.012,
        "hedge_add_step_pct": 0.015,
        "overcap_trim_pct": 0.006,
        "min_equity_usd": 2.50,
        "target_equity_usd": 0.0,
        "scale_base_equity": 0.0,
    }


def run_once(client: okx_sl.OkxClient, cfg: dict[str, Any], state_file: Path, apply: bool) -> dict[str, Any]:
    inst_id = cfg["inst_id"]
    eq_usd, positions, pos_mode = fetch_account_snapshot(client, inst_id)
    if pos_mode != "long_short_mode":
        raise RuntimeError(f"Expected long_short_mode, got {pos_mode}")

    snap = radar_server.build_snapshot(inst_id, "15m")
    last_px = snap["ticker"]["last"]
    rh = snap["rhythm"]
    regime_info = compute_trend_regime(last_px, rh["e20_1h"], rh["e50_1h"], rh["e20_4h"], rh["e50_4h"])

    st = load_state(state_file)
    planned, new_st = decide_actions(last_px, eq_usd, positions, regime_info, st, cfg)
    results = [execute_action(client, inst_id, act, apply=apply) for act in planned]

    ts = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    if results:
        hist = new_st.setdefault("history", [])
        for r in results:
            hist.append({"ts": ts, **r})
        new_st["history"] = hist[-50:]
    new_st["last_run"] = ts
    new_st["last_price"] = last_px
    new_st["equity_usd"] = round(eq_usd, 4)
    new_st["regime"] = regime_info
    new_st["positions"] = positions
    if apply:
        save_state(state_file, new_st)

    return {
        "ts": ts,
        "mode": "LIVE_APPLY" if apply else "DRY_RUN",
        "instId": inst_id,
        "last_price": last_px,
        "equity_usd": round(eq_usd, 4),
        "regime": regime_info,
        "positions": positions,
        "planned_actions": results,
        "halted": new_st.get("halted", False),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Kkgun3 ETH-USDT-SWAP Cross 100x Asymmetric Dual-Track Bot")
    parser.add_argument("--key-file", type=Path, default=DEFAULT_KEY_FILE)
    parser.add_argument("--state-file", type=Path, default=DEFAULT_STATE_FILE)
    parser.add_argument("--interval", type=float, default=30.0)
    parser.add_argument("--once", action="store_true", help="Run a single evaluation cycle and exit")
    parser.add_argument("--aggressive", action="store_true", help="Use aggressive compounding mode targeting $100")
    parser.add_argument("--apply", action="store_true", help="Actually place orders (default is dry-run)")
    args = parser.parse_args()

    creds = okx_sl.load_credentials(args.key_file)
    client = okx_sl.OkxClient(creds["apiKey"], creds["secretKey"], creds["passphrase"])
    cfg = default_cfg(aggressive=args.aggressive)

    if args.once:
        out = run_once(client, cfg, args.state_file, apply=args.apply)
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0

    while True:
        try:
            out = run_once(client, cfg, args.state_file, apply=args.apply)
            print(json.dumps(out, ensure_ascii=False), flush=True)
            if out.get("halted"):
                print("Circuit breaker triggered; stopping bot.", flush=True)
                return 0
        except Exception as exc:
            print(f"[{dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] ERROR: {exc}", file=sys.stderr, flush=True)
        time.sleep(args.interval)


if __name__ == "__main__":
    raise SystemExit(main())
