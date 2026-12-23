#!/usr/bin/env python3
"""Kkgun3 V2 Cloud Trading Bot (ETH-USDT-SWAP Cross 50x).

Strictly implements the backtest-verified V2 dual-engine strategy:
  - Engine A (Major S/R 40-Order Dense 1-2-3-6 Grid):
      * Monitors closed-bar major S/R levels (weight >= 3.5: 4H EMA20/50, 60H, 3D, 7D, 14D, 30D).
      * When price approaches within 0.45%, deploys 40 real limit orders spread evenly across
        [0.00% .. 1.17%] outside the level (4 bands x 10 orders in 1:2:3:6 size ratio).
      * Uniform Hard Stop-Loss strictly at level +/- 1.5% (cancels remaining orders & closes all).
      * Take-Profit at avgPx +/- 1.0%:
          - With 4H trend: close 75%, keep 25% runner with breakeven SL + 2.0% trailing stop.
          - Counter 4H trend: start at 50% size, close 100% at +1.0%.
      * Vino touch decay (100% -> 50% -> 25%, skip 4th touch within 48h).
      * 1-Step Martingale (1 -> 2 ONLY) on a NEW major level after a stop-loss; resets to 1x on
        either win or 2nd stop-loss (never 4x).
  - Engine B (Major S/R 3x5min Confirmed Breakout Chase):
      * When idle and a major level (weight >= 3.5) completes 3 consecutive closed 5m bars
        cleanly separated AND clear air to the next major level >= 2.0%:
      * Opens directional chase position with touch-level SL and 3.0% trailing stop (armed at +1.5%).
  - Safety Guards:
      * Single active directional thesis at a time (never holds unhedged legacy losing legs).
      * Equity circuit breaker <= $2.00; Target lock >= $100.00.
      * Sends Bark notifications (group: Kkgun3实盘) on every deploy/TP/SL/chase event.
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
DEFAULT_STATE_FILE = BASE_DIR / "kkgun3_v2_state.json"

_BOT_LOCK = threading.Lock()
_BOT_LATEST: dict[str, Any] = {"enabled": False, "status": "not_started"}


def get_bot_status() -> dict[str, Any]:
    with _BOT_LOCK:
        return dict(_BOT_LATEST)


def round_sz(val: float, lot: float = 0.01) -> float:
    steps = int(round(val / lot))
    return round(max(0.0, steps * lot), 4)


def round_px(val: float, tick: float = 0.01) -> float:
    return round(round(val / tick) * tick, 2)


def notify_bark(title: str, body: str) -> None:
    key = (os.environ.get("BARK_KEY") or "").strip()
    if not key:
        return
    radar_server.send_bark(key, title, body, group="Kkgun3实盘", ttl=600)


def build_40_grid_orders(
    level_px: float,
    pos_side: str,
    total_mult: float = 1.0,
    base_unit_sz: float = 0.01,
    max_penetration_pct: float = 0.012,
) -> list[dict[str, Any]]:
    """Build 40 dense limit orders (4 bands x 10 orders, 1:2:3:6 weights) across [0%, 1.17%] outside level_px.

    pos_side='short' (resistance): sell limit orders ABOVE level_px (level_px * (1 + offset))
    pos_side='long'  (support):    buy  limit orders BELOW level_px (level_px * (1 - offset))
    """
    bands = (1, 2, 3, 6)
    n_per_band = 10
    total_slices = len(bands) * n_per_band  # 40
    step_pct = max_penetration_pct / total_slices  # 0.0003 = 0.03% per slice
    order_side = "sell" if pos_side == "short" else "buy"

    orders: list[dict[str, Any]] = []
    idx = 0
    for w in bands:
        sz = max(0.01, round_sz(base_unit_sz * w * total_mult))
        for _ in range(n_per_band):
            off = idx * step_pct
            px = round_px(level_px * (1.0 + off) if pos_side == "short" else level_px * (1.0 - off))
            orders.append({
                "side": order_side,
                "posSide": pos_side,
                "px": px,
                "sz": sz,
                "band_w": w,
                "offset_pct": round(off * 100.0, 3),
            })
            idx += 1
    return orders


def compute_clear_air_pct(
    snap: dict[str, Any],
    direction: str,
    level_px: float,
    min_weight: float = 3.5,
) -> float:
    """Return % distance from broken level_px to the next major S/R level in `direction` ('up'|'down')."""
    if direction == "up":
        ahead = [
            float(lv["price"]) for lv in snap.get("resistances", [])
            if float(lv.get("weight", 0)) >= min_weight and float(lv["price"]) > level_px * 1.003
        ]
        if not ahead:
            return 10.0  # Open sky
        return (min(ahead) - level_px) / level_px * 100.0
    else:
        ahead = [
            float(lv["price"]) for lv in snap.get("supports", [])
            if float(lv.get("weight", 0)) >= min_weight and float(lv["price"]) < level_px * 0.997
        ]
        if not ahead:
            return 10.0
        return (level_px - max(ahead)) / level_px * 100.0


def load_state(path: Path) -> dict[str, Any]:
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {
        "version": "v2_40grid",
        "halted": False,
        "active": None,
        "zone_touches": {},
        "martingale_armed": False,
        "last_sl_zone": None,
        "last_chase_bar_ts": 0,
        "cooldown_until": 0.0,
        "history": [],
    }


def save_state(path: Path, state: dict[str, Any]) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def fetch_account_snapshot(client: okx_sl.OkxClient, inst_id: str) -> tuple[float, dict[str, dict[str, float]]]:
    bal = client.request("GET", "/api/v5/account/balance")
    eq_usd = 0.0
    for d in bal.get("data", []):
        eq_usd = float(d.get("totalEq") or 0.0)
        break

    pos_resp = client.request("GET", f"/api/v5/account/positions?instType=SWAP&instId={inst_id}")
    positions: dict[str, dict[str, float]] = {
        "long": {"sz": 0.0, "avgPx": 0.0, "upl": 0.0, "liqPx": 0.0},
        "short": {"sz": 0.0, "avgPx": 0.0, "upl": 0.0, "liqPx": 0.0},
    }
    for p in pos_resp.get("data", []):
        ps = p.get("posSide", "")
        if ps in positions:
            positions[ps] = {
                "sz": abs(float(p.get("pos") or 0.0)),
                "avgPx": float(p.get("avgPx") or 0.0),
                "upl": float(p.get("upl") or 0.0),
                "liqPx": float(p.get("liqPx") or 0.0),
            }
    return eq_usd, positions


def cancel_all_open_orders(client: okx_sl.OkxClient, inst_id: str, apply: bool = True) -> int:
    resp = client.request("GET", f"/api/v5/trade/orders-pending?instType=SWAP&instId={inst_id}")
    pending = resp.get("data") or []
    if not pending or not apply:
        return len(pending)
    cancelled = 0
    for i in range(0, len(pending), 20):
        batch = [{"instId": inst_id, "ordId": o["ordId"]} for o in pending[i : i + 20]]
        client.request("POST", "/api/v5/trade/cancel-batch-orders", body_obj=batch)
        cancelled += len(batch)
    return cancelled


def place_batch_limit_orders(
    client: okx_sl.OkxClient,
    inst_id: str,
    orders: list[dict[str, Any]],
    apply: bool = True,
) -> list[str]:
    if not apply:
        return [f"dry_{i}" for i in range(len(orders))]
    ord_ids: list[str] = []
    for i in range(0, len(orders), 20):
        chunk = orders[i : i + 20]
        payload = [
            {
                "instId": inst_id,
                "tdMode": "cross",
                "side": o["side"],
                "posSide": o["posSide"],
                "ordType": "limit",
                "px": f"{o['px']:.2f}",
                "sz": f"{o['sz']:.2f}",
            }
            for o in chunk
        ]
        res = client.request("POST", "/api/v5/trade/batch-orders", body_obj=payload)
        for row in res.get("data") or []:
            if row.get("sCode") == "0" and row.get("ordId"):
                ord_ids.append(row["ordId"])
    return ord_ids


def cancel_single_order(client: okx_sl.OkxClient, inst_id: str, ord_id: str, apply: bool = True) -> None:
    if not ord_id or not apply:
        return
    try:
        client.request("POST", "/api/v5/trade/cancel-order", body_obj={"instId": inst_id, "ordId": ord_id})
    except Exception:
        pass


def get_order_state(client: okx_sl.OkxClient, inst_id: str, ord_id: str) -> str:
    if not ord_id:
        return ""
    try:
        res = client.request("GET", "/api/v5/trade/order", params={"instId": inst_id, "ordId": ord_id})
        rows = res.get("data") or []
        return rows[0].get("state", "") if rows else ""
    except Exception:
        return ""


def place_limit_tp_order(
    client: okx_sl.OkxClient,
    inst_id: str,
    pos_side: str,
    sz: float,
    px: float,
    apply: bool = True,
) -> str:
    """Place a Reduce-Only Limit Take-Profit order (Maker fee 0.02% + instant wick fill)."""
    sz = round_sz(sz)
    px = round_px(px)
    if sz <= 0 or px <= 0:
        return ""
    if not apply:
        return f"dry_tp_{px}_{sz}"
    close_side = "sell" if pos_side == "long" else "buy"
    body = {
        "instId": inst_id,
        "tdMode": "cross",
        "side": close_side,
        "posSide": pos_side,
        "ordType": "limit",
        "px": f"{px:.2f}",
        "sz": f"{sz:.2f}",
        "reduceOnly": True,
    }
    res = client.request("POST", "/api/v5/trade/order", body_obj=body)
    rows = res.get("data") or []
    if rows and rows[0].get("sCode") == "0":
        return rows[0].get("ordId", "")
    return ""


def place_market_order(
    client: okx_sl.OkxClient,
    inst_id: str,
    side: str,
    pos_side: str,
    sz: float,
    reduce_only: bool = False,
    apply: bool = True,
) -> dict[str, Any]:
    sz = round_sz(sz)
    if sz <= 0:
        return {"skipped": True}
    if not apply:
        return {"dry_run": True, "side": side, "posSide": pos_side, "sz": sz, "reduceOnly": reduce_only}
    body: dict[str, Any] = {
        "instId": inst_id,
        "tdMode": "cross",
        "side": side,
        "posSide": pos_side,
        "ordType": "market",
        "sz": f"{sz:.2f}",
    }
    if reduce_only:
        body["reduceOnly"] = True
    return client.request("POST", "/api/v5/trade/order", body_obj=body)


def close_position_market(
    client: okx_sl.OkxClient,
    inst_id: str,
    pos_side: str,
    sz: float,
    apply: bool = True,
) -> dict[str, Any]:
    close_side = "sell" if pos_side == "long" else "buy"
    return place_market_order(client, inst_id, close_side, pos_side, sz, reduce_only=True, apply=apply)


def ensure_leverage(client: okx_sl.OkxClient, inst_id: str, lever: int = 50, apply: bool = True) -> None:
    if not apply:
        return
    try:
        client.request("POST", "/api/v5/account/set-leverage", body_obj={"instId": inst_id, "lever": str(lever), "mgnMode": "cross"})
    except Exception as exc:
        print(f"[Kkgun3V2] set-leverage warning: {exc}", flush=True)


def default_cfg() -> dict[str, Any]:
    return {
        "inst_id": "ETH-USDT-SWAP",
        "mode_name": "V2_AGGRESSIVE_40GRID_TO_100",
        "lever": 50,
        "major_min_weight": 4.0,
        "approach_pct": 0.0045,       # Deploy 40-order grid when within 0.45% of major level
        "cancel_away_pct": 0.0065,    # Cancel unfilled 0-fill grid if price retreats > 0.65% inside
        "max_unfilled_seconds": 3600.0,  # Cancel unfilled 0-fill grid after 1 hour
        "grid_sl_pct": 0.015,         # Uniform hard SL 1.5% outside major level
        "grid_tp_pct": 0.010,         # TP +1.0% from avgPx
        "runner_frac": 0.25,          # Keep 25% runner on with-trend bounce
        "runner_trail_pct": 0.020,    # 2.0% trailing stop on 25% runner
        "base_unit_sz": 0.01,         # 40 slices (1:2:3:6 x 10) = 1.20 contracts (~$168) at 1x
        "chase_base_sz": 0.60,        # ~$84 notional on normal 3x5m breakout chase
        "chase_post_sl_sz": 1.00,     # ~$150 notional (~1.67x chase) when reversing right after Engine A SL
        "chase_clear_air_pct": 2.0,   # Require >= 2.0% clear air to next major level
        "chase_trail_arm_pct": 0.015,
        "chase_trail_pct": 0.030,
        "scale_base_equity": 10.0,
        "min_equity_usd": 2.0,
        "target_equity_usd": 100.0,
        "cooldown_seconds": 900.0,    # 15m cooldown after closing a trade
    }


def _record_event(st: dict[str, Any], ts_str: str, event: str, detail: dict[str, Any]) -> None:
    hist = st.setdefault("history", [])
    hist.append({"ts": ts_str, "event": event, **detail})
    st["history"] = hist[-50:]


def run_once(
    client: okx_sl.OkxClient,
    cfg: dict[str, Any],
    state_file: Path,
    apply: bool = False,
) -> dict[str, Any]:
    inst_id = cfg["inst_id"]
    now = time.time()
    ts_str = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    eq_usd, positions = fetch_account_snapshot(client, inst_id)
    snap = radar_server.build_snapshot(inst_id, "15m")
    raw_5m = radar_server.fetch_okx(f"/api/v5/market/candles?instId={inst_id}&bar=5m&limit=15", ttl=6.0)["data"]
    bars_5m = radar_server.parse_candles(raw_5m)
    last_px = float(snap["ticker"]["last"])
    bias_code = snap["rhythm"]["bias_code"]  # 'bull' | 'bear' | 'range'
    adx_1h = float(snap["rhythm"].get("adx_1h", 20.0))

    st = load_state(state_file)
    events_this_tick: list[str] = []

    # 1) Hard equity target / circuit breaker
    if cfg["target_equity_usd"] > 0 and eq_usd >= cfg["target_equity_usd"]:
        cancel_all_open_orders(client, inst_id, apply=apply)
        for ps in ("long", "short"):
            if positions[ps]["sz"] > 0:
                close_position_market(client, inst_id, ps, positions[ps]["sz"], apply=apply)
        st["halted"] = True
        st["active"] = None
        events_this_tick.append("target_100_reached")
        notify_bark("🎉 Kkgun3 达成 $100 目标！", f"权益已达 ${eq_usd:.2f}，已自动全平停机落袋！")
    elif cfg["min_equity_usd"] > 0 and eq_usd <= cfg["min_equity_usd"] and eq_usd > 0:
        cancel_all_open_orders(client, inst_id, apply=apply)
        for ps in ("long", "short"):
            if positions[ps]["sz"] > 0:
                close_position_market(client, inst_id, ps, positions[ps]["sz"], apply=apply)
        st["halted"] = True
        st["active"] = None
        events_this_tick.append("circuit_breaker_min_equity")
        notify_bark("🛑 Kkgun3 触发 $2 熔断停机", f"当前权益 ${eq_usd:.2f}，已全平撤单保护剩余本金")

    if st.get("halted"):
        if apply:
            save_state(state_file, st)
        return {
            "ts": ts_str, "mode": "LIVE" if apply else "DRY", "instId": inst_id,
            "last_price": last_px, "equity_usd": round(eq_usd, 4), "halted": True,
            "events": events_this_tick, "positions": positions, "active": st.get("active"),
        }

    eq_scale = max(1.0, eq_usd / cfg["scale_base_equity"]) if eq_usd > 0 else 1.0
    active = st.get("active")

    # 1.5) Auto-adopt any live exchange position if `active` was lost (e.g. Render container restart)
    if active is None:
        for ps in ("short", "long"):
            if positions[ps]["sz"] > 0:
                pos = positions[ps]
                avg_px = pos["avgPx"] or last_px
                cancel_all_open_orders(client, inst_id, apply=apply)
                sl_px = round_px(avg_px * (1.0 + cfg["grid_sl_pct"]) if ps == "short" else avg_px * (1.0 - cfg["grid_sl_pct"]))
                fav_pct = ((avg_px - last_px) / avg_px) if ps == "short" else ((last_px - avg_px) / avg_px)
                is_existing_runner = (pos["sz"] <= 0.03 and fav_pct >= 0.015)
                active = {
                    "type": "grid",
                    "side": ps,
                    "lv": avg_px,
                    "sl_px": sl_px,
                    "labels": "重启自动接管尾仓" if is_existing_runner else "重启自动接管持仓",
                    "with_trend": True,
                    "zone_bucket": f"{ps}:adopted",
                    "touch_num": 1,
                    "mart_used": False,
                    "ord_count": 0,
                    "tot_sz": pos["sz"],
                    "tp1_done": is_existing_runner,
                    "be_sl": round_px(avg_px * (0.999 if ps == "short" else 1.001)),
                    "peak": last_px,
                    "tp1_ts": now,
                    "created_ts": now,
                }
                st["active"] = active
                events_this_tick.append(f"adopted_{'runner' if is_existing_runner else 'orphan'}_{ps}({pos['sz']}@{avg_px:.2f})")
                _record_event(st, ts_str, "adopted_position", {"side": ps, "sz": pos["sz"], "avgPx": avg_px, "runner": is_existing_runner})
                break

    # 2) Manage existing active trade/grid
    if active is not None:
        atype = active["type"]
        ps = active["side"]
        pos = positions[ps]
        pos_sz = pos["sz"]
        avg_px = pos["avgPx"] or last_px

        if atype == "grid":
            lv = float(active["lv"])
            sl_px = float(active["sl_px"])
            zb = str(active["zone_bucket"])
            labels = active.get("labels", "大位置")

            if pos_sz <= 0:
                # Unfilled grid: cancel if price retreated > cancel_away_pct inside or timed out (> 6h)
                retreated = (ps == "short" and last_px < lv * (1.0 - cfg["cancel_away_pct"])) or (
                    ps == "long" and last_px > lv * (1.0 + cfg["cancel_away_pct"])
                )
                blown_past = (ps == "short" and last_px >= sl_px) or (ps == "long" and last_px <= sl_px)
                timed_out = (now - float(active.get("created_ts", now))) > float(cfg.get("max_unfilled_seconds", 3600.0))
                if retreated or blown_past or timed_out:
                    c_cnt = cancel_all_open_orders(client, inst_id, apply=apply)
                    st["active"] = None
                    events_this_tick.append(f"grid_cancelled_unfilled({c_cnt})")
                    _record_event(st, ts_str, "grid_cancelled_unfilled", {"lv": lv, "cancelled": c_cnt})
                    notify_bark(
                        "🧹 Kkgun3 已清理未成交挂单",
                        f"ETH {last_px:.2f} 已远离大位 {lv:.2f}({labels}) 或超时，自动撤单 {c_cnt} 笔，释放槽位等待下次逼近",
                    )
            elif not active.get("tp1_done"):
                # Active filled grid: check if our Reduce-Only Limit TP order already filled on the exchange!
                tp_ord_id = active.get("tp_ord_id", "")
                tp_ord_filled = bool(tp_ord_id and apply and get_order_state(client, inst_id, tp_ord_id) == "filled")

                hit_sl = (ps == "short" and last_px >= sl_px) or (ps == "long" and last_px <= sl_px)
                tp_px = round_px(avg_px * (1.0 - cfg["grid_tp_pct"]) if ps == "short" else avg_px * (1.0 + cfg["grid_tp_pct"]))
                hit_tp = (ps == "short" and last_px <= tp_px) or (ps == "long" and last_px >= tp_px)

                if tp_ord_filled:
                    # Exchange already filled our Limit Maker TP order! Clean remaining entry grid orders.
                    cancel_all_open_orders(client, inst_id, apply=apply)
                    st["martingale_armed"] = False
                    st["last_sl_zone"] = None
                    zt = st.setdefault("zone_touches", {})
                    prev = zt.get(zb, {"count": 0, "ts": 0.0})
                    cnt = 1 if (now - prev["ts"] > 48 * 3600) else prev["count"] + 1
                    zt[zb] = {"count": cnt, "ts": now}
                    closed_sz = float(active.get("tp_ord_sz", 0.0))
                    if pos_sz > 0:
                        active["tp1_done"] = True
                        active["tp_ord_id"] = ""
                        active["be_sl"] = round_px(avg_px * (0.999 if ps == "short" else 1.001))
                        active["peak"] = last_px
                        active["tp1_ts"] = now
                        events_this_tick.append(f"limit_tp75_filled({closed_sz})")
                        _record_event(st, ts_str, "limit_tp75_filled", {"side": ps, "closed": closed_sz, "rem": pos_sz, "px": active.get("tp_ord_px", last_px)})
                        notify_bark(
                            f"✅ Kkgun3 限价止盈75%成交 + 留25%尾仓 ({ps.upper()})",
                            f"ETH 限价 {active.get('tp_ord_px', last_px)} 成交 {closed_sz} 张（Maker省费），留 {pos_sz} 张推保本+2%追踪 | 权益 ${eq_usd:.2f}",
                        )
                    else:
                        st["active"] = None
                        st["cooldown_until"] = now + cfg["cooldown_seconds"]
                        events_this_tick.append(f"limit_tp100_filled({closed_sz})")
                        _record_event(st, ts_str, "limit_tp100_filled", {"side": ps, "closed": closed_sz, "px": active.get("tp_ord_px", last_px), "eq": eq_usd})
                        notify_bark(
                            f"✅ Kkgun3 限价止盈100%成交 ({ps.upper()})",
                            f"ETH 限价 {active.get('tp_ord_px', last_px)} 全平 {closed_sz} 张（Maker省费）| 权益 ${eq_usd:.2f}",
                        )
                elif hit_sl:
                    cancel_all_open_orders(client, inst_id, apply=apply)
                    close_position_market(client, inst_id, ps, pos_sz, apply=apply)
                    # Record touch
                    zt = st.setdefault("zone_touches", {})
                    prev = zt.get(zb, {"count": 0, "ts": 0.0})
                    cnt = 1 if (now - prev["ts"] > 48 * 3600) else prev["count"] + 1
                    zt[zb] = {"count": cnt, "ts": now}
                    # 1-Step Martingale state transition (1 -> 2, never 4)
                    if active.get("mart_used"):
                        st["martingale_armed"] = False
                        st["last_sl_zone"] = None
                        mart_msg = "第2次马丁亦损，已重置回1x"
                    else:
                        st["martingale_armed"] = True
                        st["last_sl_zone"] = zb
                        mart_msg = "已激活下一全新大位 2x 轻马丁"
                    st["active"] = None
                    st["cooldown_until"] = now + cfg["cooldown_seconds"]
                    events_this_tick.append("grid_hard_sl")
                    _record_event(st, ts_str, "grid_hard_sl", {"side": ps, "lv": lv, "sl_px": sl_px, "sz": pos_sz, "eq": eq_usd})
                    notify_bark(
                        f"🛑 Kkgun3 1.5%硬止损 ({ps.upper()})",
                        f"ETH {last_px:.2f} 触及大位 {lv:.2f}({labels}) 止损线 {sl_px:.2f}，已平 {pos_sz} 张 | 权益 ${eq_usd:.2f} | {mart_msg}",
                    )
                elif hit_tp:
                    # Fallback if price jumped past tp_px before limit TP was placed/filled
                    cancel_all_open_orders(client, inst_id, apply=apply)
                    st["martingale_armed"] = False
                    st["last_sl_zone"] = None
                    zt = st.setdefault("zone_touches", {})
                    prev = zt.get(zb, {"count": 0, "ts": 0.0})
                    cnt = 1 if (now - prev["ts"] > 48 * 3600) else prev["count"] + 1
                    zt[zb] = {"count": cnt, "ts": now}

                    if active.get("with_trend") and pos_sz >= 0.04:
                        close_sz = round_sz(pos_sz * (1.0 - cfg["runner_frac"]))
                        close_position_market(client, inst_id, ps, close_sz, apply=apply)
                        active["tp1_done"] = True
                        active["tp_ord_id"] = ""
                        active["be_sl"] = round_px(avg_px * (0.999 if ps == "short" else 1.001))
                        active["peak"] = last_px
                        active["tp1_ts"] = now
                        events_this_tick.append(f"grid_tp75_runner25({close_sz})")
                        _record_event(st, ts_str, "grid_tp75_runner25", {"side": ps, "closed": close_sz, "rem": round_sz(pos_sz - close_sz), "px": last_px})
                        notify_bark(
                            f"✅ Kkgun3 止盈75% + 留25%尾仓 ({ps.upper()})",
                            f"ETH {last_px:.2f} (均价 {avg_px:.2f}) 已平 {close_sz} 张，留 {round_sz(pos_sz - close_sz)} 张推保本+2%追踪 | 权益 ${eq_usd:.2f}",
                        )
                    else:
                        close_position_market(client, inst_id, ps, pos_sz, apply=apply)
                        st["active"] = None
                        st["cooldown_until"] = now + cfg["cooldown_seconds"]
                        events_this_tick.append(f"grid_tp100({pos_sz})")
                        _record_event(st, ts_str, "grid_tp100", {"side": ps, "closed": pos_sz, "px": last_px, "eq": eq_usd})
                        notify_bark(
                            f"✅ Kkgun3 反弹1%全平落袋 ({ps.upper()})",
                            f"ETH {last_px:.2f} (均价 {avg_px:.2f}) 全平 {pos_sz} 张 | 权益 ${eq_usd:.2f}",
                        )
                else:
                    # Maintain a live Reduce-Only Limit TP order synced with current pos_sz & avg_px!
                    target_tp_sz = round_sz(pos_sz * (1.0 - cfg["runner_frac"])) if (active.get("with_trend") and pos_sz >= 0.04) else round_sz(pos_sz)
                    prev_tp_sz = float(active.get("tp_ord_sz", 0.0))
                    prev_tp_px = float(active.get("tp_ord_px", 0.0))
                    need_sync = (not tp_ord_id) or (abs(target_tp_sz - prev_tp_sz) >= 0.01) or (abs(tp_px - prev_tp_px) >= 0.25)
                    if need_sync and target_tp_sz > 0:
                        if tp_ord_id:
                            cancel_single_order(client, inst_id, tp_ord_id, apply=apply)
                        new_tp_id = place_limit_tp_order(client, inst_id, ps, target_tp_sz, tp_px, apply=apply)
                        if new_tp_id:
                            active["tp_ord_id"] = new_tp_id
                            active["tp_ord_sz"] = target_tp_sz
                            active["tp_ord_px"] = tp_px
                            events_this_tick.append(f"limit_tp_synced({target_tp_sz}@{tp_px})")
            else:
                # 25% Runner management (breakeven + 2.0% trailing stop, max 48h)
                be_sl = float(active["be_sl"])
                if ps == "short":
                    active["peak"] = min(float(active["peak"]), last_px)
                    eff_sl = min(be_sl, active["peak"] * (1.0 + cfg["runner_trail_pct"]))
                    exit_hit = last_px >= eff_sl
                else:
                    active["peak"] = max(float(active["peak"]), last_px)
                    eff_sl = max(be_sl, active["peak"] * (1.0 - cfg["runner_trail_pct"]))
                    exit_hit = last_px <= eff_sl

                if exit_hit or (now - float(active.get("tp1_ts", now))) > 48 * 3600:
                    close_position_market(client, inst_id, ps, pos_sz, apply=apply)
                    st["active"] = None
                    st["cooldown_until"] = now + cfg["cooldown_seconds"]
                    events_this_tick.append(f"runner_closed({pos_sz})")
                    _record_event(st, ts_str, "runner_closed", {"side": ps, "sz": pos_sz, "px": last_px, "eq": eq_usd})
                    notify_bark(
                        f"🏁 Kkgun3 25%尾仓平仓 ({ps.upper()})",
                        f"ETH {last_px:.2f} (均价 {avg_px:.2f}) 尾仓 {pos_sz} 张平仓 | 权益 ${eq_usd:.2f}",
                    )

        elif atype == "chase":
            lv = float(active["lv"])
            if pos_sz <= 0:
                st["active"] = None
            else:
                if ps == "long":
                    active["peak"] = max(float(active.get("peak", last_px)), last_px)
                    fav = (active["peak"] - avg_px) / avg_px
                    hit_trail = fav >= cfg["chase_trail_arm_pct"] and last_px <= active["peak"] * (1.0 - cfg["chase_trail_pct"])
                    hit_sl = last_px <= lv
                else:
                    active["peak"] = min(float(active.get("peak", last_px)), last_px)
                    fav = (avg_px - active["peak"]) / avg_px
                    hit_trail = fav >= cfg["chase_trail_arm_pct"] and last_px >= active["peak"] * (1.0 + cfg["chase_trail_pct"])
                    hit_sl = last_px >= lv

                if hit_trail or hit_sl:
                    close_position_market(client, inst_id, ps, pos_sz, apply=apply)
                    reason = "chase_trail_tp" if hit_trail else "chase_touch_sl"
                    if active.get("mart_used"):
                        st["martingale_armed"] = False
                        st["last_sl_zone"] = None
                    st["active"] = None
                    st["cooldown_until"] = now + cfg["cooldown_seconds"]
                    events_this_tick.append(reason)
                    _record_event(st, ts_str, reason, {"side": ps, "sz": pos_sz, "px": last_px, "eq": eq_usd, "mart_used": bool(active.get("mart_used"))})
                    mart_note = " | 已重置马丁回1x" if active.get("mart_used") else ""
                    notify_bark(
                        f"{'🎯 Kkgun3 追单3%追踪止盈' if hit_trail else '🛑 Kkgun3 追单触线止损'} ({ps.upper()})",
                        f"ETH {last_px:.2f} (均价 {avg_px:.2f}) 平 {pos_sz} 张 | 权益 ${eq_usd:.2f}{mart_note}",
                    )

    # 3) If idle & not in cooldown, scan Engine B (3x5m breakout chase) then Engine A (40-order major S/R grid)
    if st.get("active") is None and now >= float(st.get("cooldown_until", 0.0)) and positions["long"]["sz"] == 0 and positions["short"]["sz"] == 0:
        # Engine B: Fresh 3x5m breakout with >= 2.0% clear air
        chased = False
        b_sigs = radar_server.detect_fresh_3x5m_signals(snap, bars_5m, min_weight=cfg["major_min_weight"])
        for sig in b_sigs:
            bar_ts = int(sig["bar_ts"])
            if bar_ts <= int(st.get("last_chase_bar_ts", 0)):
                continue
            # Never chase 3x5m breakouts on dynamic EMA/Vegas lines (only horizontal structural levels!)
            sig_labels = sig["level"].get("labels", [])
            if sig_labels and all(("EMA" in lb or "维加斯" in lb) for lb in sig_labels):
                continue
            d = sig["direction"]
            lv_px = float(sig["level"]["price"])
            clear_air = compute_clear_air_pct(snap, d, lv_px, min_weight=cfg["major_min_weight"])
            if clear_air < cfg["chase_clear_air_pct"]:
                continue
            ps = "long" if d == "up" else "short"
            order_side = "buy" if ps == "long" else "sell"
            use_chase_mart = bool(st.get("martingale_armed"))
            base_chase = cfg["chase_post_sl_sz"] if use_chase_mart else cfg["chase_base_sz"]
            sz = round_sz(base_chase * eq_scale)
            place_market_order(client, inst_id, order_side, ps, sz, reduce_only=False, apply=apply)
            st["last_chase_bar_ts"] = bar_ts
            st["active"] = {
                "type": "chase", "side": ps, "lv": lv_px, "peak": last_px,
                "labels": "/".join(sig["level"].get("labels", [])[:2]),
                "mart_used": use_chase_mart,
                "created_ts": now,
            }
            events_this_tick.append(f"chase_open_{ps}({sz}{',mart' if use_chase_mart else ''})")
            _record_event(st, ts_str, "chase_open", {"side": ps, "lv": lv_px, "sz": sz, "clear_air": round(clear_air, 2), "mart_used": use_chase_mart})
            mart_tag = " [止损反手加强追]" if use_chase_mart else ""
            notify_bark(
                f"🚀 Kkgun3 3x5m破位追单 ({ps.upper()}){mart_tag}",
                f"ETH {last_px:.2f} 确认突破 {lv_px:.2f}（前方净空 {clear_air:.1f}%），追 {sz} 张 | 触线止损 {lv_px:.2f}",
            )
            chased = True
            break

        # Engine A: Approach major S/R -> deploy 40-order dense 1-2-3-6 grid
        if not chased:
            major_lvs = [
                lv for lv in (snap.get("resistances", []) + snap.get("supports", []))
                if float(lv.get("weight", 0)) >= cfg["major_min_weight"]
            ]
            major_lvs.sort(key=lambda lv: abs(float(lv["price"]) - last_px))
            zt = st.setdefault("zone_touches", {})

            for lv in major_lvs:
                lv_px = float(lv["price"])
                rel_dist = abs(lv_px - last_px) / lv_px if lv_px > 0 else 9.9
                if rel_dist > cfg["approach_pct"]:
                    continue
                kind = lv.get("kind", "resistance" if lv_px >= last_px else "support")
                ps = "short" if kind == "resistance" else "long"
                zb = f"{ps}:{int(round(lv_px / max(1.0, lv_px * 0.006)))}"
                prev = zt.get(zb, {"count": 0, "ts": 0.0})
                touch_cnt = 0 if (now - prev["ts"] > 48 * 3600) else prev["count"]
                if touch_cnt >= 3:
                    continue  # Skip 4th+ touch within 48h

                decay = {0: 1.0, 1: 0.5, 2: 0.25}[touch_cnt]
                with_trend = (ps == "short" and bias_code == "bear") or (ps == "long" and bias_code == "bull") or (bias_code == "range")
                # ADX >= 25 filter: skip counter-trend bounce grids during strong directional trends!
                if adx_1h >= 25.0 and not with_trend:
                    continue
                trend_mult = 1.0 if with_trend else 0.5
                mart_used = bool(st.get("martingale_armed") and st.get("last_sl_zone") != zb)
                mart_mult = 2.0 if mart_used else 1.0

                total_mult = decay * trend_mult * mart_mult * eq_scale
                orders = build_40_grid_orders(
                    lv_px, ps, total_mult=total_mult, base_unit_sz=cfg["base_unit_sz"], max_penetration_pct=0.012
                )
                ord_ids = place_batch_limit_orders(client, inst_id, orders, apply=apply)
                sl_px = round_px(lv_px * (1.0 + cfg["grid_sl_pct"]) if ps == "short" else lv_px * (1.0 - cfg["grid_sl_pct"]))
                tot_sz = round_sz(sum(o["sz"] for o in orders))
                labels = "/".join(lv.get("labels", [])[:2]) or ("强压" if ps == "short" else "强撑")

                st["active"] = {
                    "type": "grid", "side": ps, "lv": lv_px, "sl_px": sl_px,
                    "labels": labels, "with_trend": with_trend, "zone_bucket": zb,
                    "touch_num": touch_cnt + 1, "mart_used": mart_used,
                    "ord_count": len(ord_ids), "tot_sz": tot_sz,
                    "tp1_done": False, "created_ts": now,
                }
                events_this_tick.append(f"grid_40_deployed_{ps}({len(ord_ids)}ords,{tot_sz}sz)")
                _record_event(st, ts_str, "grid_40_deployed", {
                    "side": ps, "lv": lv_px, "sl_px": sl_px, "ords": len(ord_ids),
                    "tot_sz": tot_sz, "mart": mart_used, "touch": touch_cnt + 1,
                })
                notify_bark(
                    f"🕸️ Kkgun3 铺设40单1236接针网 ({ps.upper()})",
                    f"ETH {last_px:.2f} 逼近 {lv_px:.2f}({labels}·第{touch_cnt+1}次{'·2x马丁' if mart_used else ''}) | "
                    f"已挂 {len(ord_ids)} 单共 {tot_sz} 张 (0~1.2%) | 统一止损 {sl_px:.2f}",
                )
                break

    st["last_run"] = ts_str
    st["last_price"] = last_px
    st["equity_usd"] = round(eq_usd, 4)
    st["bias"] = bias_code
    st["positions"] = positions
    if apply:
        save_state(state_file, st)

    return {
        "ts": ts_str,
        "mode": "LIVE_APPLY" if apply else "DRY_RUN",
        "version": "v2_40grid",
        "instId": inst_id,
        "last_price": last_px,
        "equity_usd": round(eq_usd, 4),
        "bias": bias_code,
        "positions": positions,
        "active": st.get("active"),
        "martingale_armed": st.get("martingale_armed", False),
        "events": events_this_tick,
        "halted": st.get("halted", False),
    }


def start_background_bot() -> None:
    """Start Kkgun3 V2 bot in a background daemon thread when env vars are set."""
    if os.environ.get("ENABLE_KKGUN3_BOT", "").strip() not in ("1", "true", "TRUE", "yes"):
        return
    api_key = os.environ.get("OKX_API_KEY", "").strip()
    secret_key = os.environ.get("OKX_SECRET_KEY", "").strip()
    passphrase = os.environ.get("OKX_PASSPHRASE", "").strip()
    if not (api_key and secret_key and passphrase):
        print("[Kkgun3V2] ENABLE_KKGUN3_BOT=1 but OKX env vars missing; skipping.", flush=True)
        return

    interval = float(os.environ.get("KKGUN3_INTERVAL", "15"))
    client = okx_sl.OkxClient(api_key, secret_key, passphrase)
    cfg = default_cfg()
    state_file = DEFAULT_STATE_FILE

    def _loop() -> None:
        ensure_leverage(client, cfg["inst_id"], lever=cfg["lever"], apply=True)
        # On startup, clear any orphaned unfilled orders if account has 0 open positions
        try:
            _, init_pos = fetch_account_snapshot(client, cfg["inst_id"])
            if init_pos["long"]["sz"] == 0 and init_pos["short"]["sz"] == 0:
                cleared = cancel_all_open_orders(client, cfg["inst_id"], apply=True)
                if cleared > 0:
                    print(f"[Kkgun3V2] Startup cleared {cleared} orphaned pending orders.", flush=True)
        except Exception as exc:
            print(f"[Kkgun3V2] Startup order cleanup warning: {exc}", flush=True)
        print(
            f"[Kkgun3V2] Started ({cfg['mode_name']}, inst={cfg['inst_id']}, lever={cfg['lever']}x, interval={interval}s)",
            flush=True,
        )
        with _BOT_LOCK:
            _BOT_LATEST.update({"enabled": True, "status": "running", "mode": cfg["mode_name"]})
        while True:
            try:
                out = run_once(client, cfg, state_file, apply=True)
                with _BOT_LOCK:
                    _BOT_LATEST.update({
                        "enabled": True,
                        "status": "halted" if out.get("halted") else "running",
                        "last": out,
                        "error": None,
                    })
                if out.get("events"):
                    print(f"[Kkgun3V2] {json.dumps(out, ensure_ascii=False)}", flush=True)
                if out.get("halted"):
                    print("[Kkgun3V2] Halted cleanly.", flush=True)
                    return
            except Exception as exc:
                err_msg = f"{dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')} ERROR: {exc}"
                with _BOT_LOCK:
                    _BOT_LATEST.update({"enabled": True, "status": "error", "error": err_msg})
                print(f"[Kkgun3V2] {err_msg}", file=sys.stderr, flush=True)
            time.sleep(interval)

    t = threading.Thread(target=_loop, name="kkgun3-v2-bot", daemon=True)
    t.start()


def main() -> int:
    parser = argparse.ArgumentParser(description="Kkgun3 V2 ETH-USDT-SWAP 40-Order 1-2-3-6 + 3x5m Bot")
    parser.add_argument("--key-file", type=Path, default=DEFAULT_KEY_FILE)
    parser.add_argument("--state-file", type=Path, default=DEFAULT_STATE_FILE)
    parser.add_argument("--interval", type=float, default=15.0)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    creds = okx_sl.load_credentials(args.key_file)
    client = okx_sl.OkxClient(creds["apiKey"], creds["secretKey"], creds["passphrase"])
    cfg = default_cfg()
    if args.apply:
        ensure_leverage(client, cfg["inst_id"], lever=cfg["lever"], apply=True)

    if args.once:
        out = run_once(client, cfg, args.state_file, apply=args.apply)
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0

    while True:
        try:
            out = run_once(client, cfg, args.state_file, apply=args.apply)
            print(json.dumps(out, ensure_ascii=False), flush=True)
            if out.get("halted"):
                return 0
        except Exception as exc:
            print(f"[{dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] ERROR: {exc}", file=sys.stderr, flush=True)
        time.sleep(args.interval)


if __name__ == "__main__":
    raise SystemExit(main())
