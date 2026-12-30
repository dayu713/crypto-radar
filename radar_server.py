#!/usr/bin/env python3
"""Real-time OKX S/R & Liquidation Radar Dashboard Server (100% read-only public API)."""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import gzip
import json
import os
import threading
import time
import urllib.parse
import urllib.request
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import multi_liq
import us_stock_monitor

BASE_DIR = Path(__file__).resolve().parent
CRYPTO_INSTS = ("BTC-USDT-SWAP", "BTC-USD-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP")
TRADFI_INSTS = ("XAU-USDT-SWAP", "SOXL-USDT-SWAP", "QQQ-USDT-SWAP", "TSLA-USDT-SWAP")
ALLOWED_INSTS = CRYPTO_INSTS + TRADFI_INSTS
ALLOWED_BARS = ("5m", "15m", "1H", "4H")

TRADFI_PROFILES: dict[str, dict[str, Any]] = {
    "XAU-USDT-SWAP": {
        "name": "黄金 Gold",
        "short": "XAU",
        "tag": "贵金属 · 稳健趋势",
        "decimals": 1,
        "merge_pct": 0.0020,
        "bounce_tp_pct": 1.0,
        "bounce_sl_pct": 0.9,
        "grid_step_pct": 0.25,
        "grid_sl_pct": 1.2,
        "trail_pct": 1.5,
        "note": "黄金波动稳、趋势连贯；强位反弹吃 0.8%~1.2%，1-2-3-6 间距 0.25%，美盘开盘(20:30/21:30)与 CPI/非农时段防假插针。",
    },
    "SOXL-USDT-SWAP": {
        "name": "SOXL 3x半导体",
        "short": "SOXL",
        "tag": "3x 杠杆ETF · 高波动",
        "decimals": 2,
        "merge_pct": 0.0060,
        "bounce_tp_pct": 3.0,
        "bounce_sl_pct": 3.0,
        "grid_step_pct": 1.0,
        "grid_sl_pct": 4.5,
        "trail_pct": 5.0,
        "note": "自带 3 倍杠杆，1H 振幅是 BTC 的 2.5 倍！止损必须放宽到 3%，1-2-3-6 间距 1.0%，仓位降为常规 1/3；财报/数据前绝不隔夜挂接针单。",
    },
    "QQQ-USDT-SWAP": {
        "name": "QQQ 纳指100",
        "short": "QQQ",
        "tag": "美股指数 · 稳健",
        "decimals": 2,
        "merge_pct": 0.0020,
        "bounce_tp_pct": 1.0,
        "bounce_sl_pct": 1.0,
        "grid_step_pct": 0.30,
        "grid_sl_pct": 1.4,
        "trail_pct": 1.8,
        "note": "纳指大盘流动性最厚，强位支撑阻力极规整；适合美股开盘 15 分钟后盯 3×5m 破位或强位 1% 快反，1-2-3-6 间距 0.30%。",
    },
    "TSLA-USDT-SWAP": {
        "name": "Tesla 特斯拉",
        "short": "TSLA",
        "tag": "科技股 · 高弹性",
        "decimals": 2,
        "merge_pct": 0.0045,
        "bounce_tp_pct": 2.2,
        "bounce_sl_pct": 2.0,
        "grid_step_pct": 0.65,
        "grid_sl_pct": 3.0,
        "trail_pct": 3.5,
        "note": "特斯拉日内情绪弹性大、常走单边波段；强位反弹吃 1.8%~2.5%，1-2-3-6 间距 0.65%，破位 3×5m 后爆发力强，忌逆势扛单。",
    },
}

# Simple in-memory TTL cache + gentle rate limiter + stale-cache fallback on 429
_CACHE_LOCK = threading.Lock()
_CACHE: dict[str, tuple[float, Any]] = {}
_OKX_REQ_LOCK = threading.Lock()
_OKX_LAST_REQ = 0.0


def fetch_okx(path: str, ttl: float = 5.0) -> dict[str, Any]:
    global _OKX_LAST_REQ
    now = time.time()
    with _CACHE_LOCK:
        hit = _CACHE.get(path)
        if hit and (now - hit[0]) < ttl:
            return hit[1]

    url = f"https://www.okx.com{path}"
    req = urllib.request.Request(url, headers={"User-Agent": "okx-radar/1.0"})
    last_exc: Exception | None = None
    attempts = 1 if hit else 3  # If we have stale cache, fail fast to stale; on cold start, retry with backoff
    for attempt in range(attempts):
        with _OKX_REQ_LOCK:
            gap = time.time() - _OKX_LAST_REQ
            if gap < 0.14:
                time.sleep(0.14 - gap)
            _OKX_LAST_REQ = time.time()
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            if data.get("code") != "0":
                raise RuntimeError(f"OKX API error on {path}: {data}")
            with _CACHE_LOCK:
                _CACHE[path] = (time.time(), data)
            return data
        except Exception as exc:
            last_exc = exc
            if hit:
                # Serve stale cached data and back off for 20s so we don't keep hammering OKX on 429
                with _CACHE_LOCK:
                    _CACHE[path] = (time.time() - max(0.0, ttl - 20.0), hit[1])
                return hit[1]
            if attempt < attempts - 1:
                time.sleep(0.8 * (attempt + 1))

    raise last_exc if last_exc is not None else RuntimeError(f"OKX fetch failed: {path}")


def inst_to_uly(inst_id: str) -> str:
    parts = inst_id.split("-")
    return f"{parts[0]}-{parts[1]}" if len(parts) >= 2 else "BTC-USDT"


def calc_ema(vals: list[float], n: int) -> list[float]:
    if not vals:
        return []
    k = 2.0 / (n + 1.0)
    out = [vals[0]]
    for v in vals[1:]:
        out.append(v * k + out[-1] * (1.0 - k))
    return out


def calc_rsi(vals: list[float], n: int = 14) -> float:
    if len(vals) <= n:
        return 50.0
    gains = [max(vals[i] - vals[i - 1], 0.0) for i in range(1, len(vals))]
    losses = [max(vals[i - 1] - vals[i], 0.0) for i in range(1, len(vals))]
    ag = sum(gains[:n]) / n
    al = sum(losses[:n]) / n
    for i in range(n, len(gains)):
        ag = (ag * (n - 1) + gains[i]) / n
        al = (al * (n - 1) + losses[i]) / n
    return 100.0 if al == 0 else round(100.0 - 100.0 / (1.0 + ag / al), 1)


def calc_atr(bars: list[dict[str, float]], n: int = 14) -> float:
    if len(bars) <= n:
        return 0.0
    trs = []
    for i in range(1, len(bars)):
        h, l, pc = bars[i]["h"], bars[i]["l"], bars[i - 1]["c"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    a = sum(trs[:n]) / n
    for tr in trs[n:]:
        a = (a * (n - 1) + tr) / n
    return a


def calc_adx(bars: list[dict[str, float]], n: int = 14) -> float:
    if len(bars) < n * 2 + 2:
        return 20.0
    tr_l, pdm_l, mdm_l = [0.0], [0.0], [0.0]
    for i in range(1, len(bars)):
        h, l, pc = bars[i]["h"], bars[i]["l"], bars[i - 1]["c"]
        ph, pl = bars[i - 1]["h"], bars[i - 1]["l"]
        tr = max(h - l, abs(h - pc), abs(l - pc))
        up = h - ph
        dn = pl - l
        pdm = up if (up > dn and up > 0) else 0.0
        mdm = dn if (dn > up and dn > 0) else 0.0
        tr_l.append(tr)
        pdm_l.append(pdm)
        mdm_l.append(mdm)
    atr_s = sum(tr_l[1 : n + 1])
    pdm_s = sum(pdm_l[1 : n + 1])
    mdm_s = sum(mdm_l[1 : n + 1])
    dxs = []
    adx_val = 20.0
    for i in range(n + 1, len(bars)):
        atr_s = atr_s - atr_s / n + tr_l[i]
        pdm_s = pdm_s - pdm_s / n + pdm_l[i]
        mdm_s = mdm_s - mdm_s / n + mdm_l[i]
        pdi = 100.0 * pdm_s / atr_s if atr_s > 0 else 0.0
        mdi = 100.0 * mdm_s / atr_s if atr_s > 0 else 0.0
        dx = 100.0 * abs(pdi - mdi) / (pdi + mdi) if (pdi + mdi) > 0 else 0.0
        dxs.append(dx)
        if len(dxs) == n:
            adx_val = sum(dxs) / n
        elif len(dxs) > n:
            adx_val = (adx_val * (n - 1) + dx) / n
    return round(adx_val, 1)


def parse_candles(raw_rows: list[list[str]]) -> list[dict[str, float]]:
    # OKX returns newest first; reverse to ascending chronological order
    out = []
    for r in reversed(raw_rows):
        out.append(
            {
                "ts": int(r[0]),
                "o": float(r[1]),
                "h": float(r[2]),
                "l": float(r[3]),
                "c": float(r[4]),
                "v": float(r[5]),
            }
        )
    return out


def find_pivots(bars: list[dict[str, float]], left: int = 3, right: int = 3) -> tuple[list[float], list[float]]:
    highs, lows = [], []
    n = len(bars)
    for i in range(left, n - right):
        h = bars[i]["h"]
        l = bars[i]["l"]
        if all(h >= bars[j]["h"] for j in range(i - left, i + right + 1) if j != i):
            highs.append(h)
        if all(l <= bars[j]["l"] for j in range(i - left, i + right + 1) if j != i):
            lows.append(l)
    return highs, lows


def find_structure_pivots(bars: list[dict[str, float]], left: int = 3, right: int = 3) -> dict[str, Any]:
    """Identify confirmed swing highs/lows on visible bars and label them HH / LH / HL / LL."""
    n = len(bars)
    raw: list[dict[str, Any]] = []
    for i in range(left, n - right):
        h = bars[i]["h"]
        l = bars[i]["l"]
        is_hi = all(h >= bars[k]["h"] for k in range(i - left, i + right + 1)) and any(
            h > bars[k]["h"] for k in range(i - left, i + right + 1)
        )
        is_lo = all(l <= bars[k]["l"] for k in range(i - left, i + right + 1)) and any(
            l < bars[k]["l"] for k in range(i - left, i + right + 1)
        )
        if is_hi:
            raw.append({"idx": i, "kind": "H", "price": h})
        if is_lo:
            raw.append({"idx": i, "kind": "L", "price": l})

    cleaned: list[dict[str, Any]] = []
    for p in raw:
        if cleaned and cleaned[-1]["kind"] == p["kind"]:
            if (p["kind"] == "H" and p["price"] > cleaned[-1]["price"]) or (
                p["kind"] == "L" and p["price"] < cleaned[-1]["price"]
            ):
                cleaned[-1] = p
        else:
            cleaned.append(p)

    last_h: float | None = None
    last_l: float | None = None
    pivots: list[dict[str, Any]] = []
    last_h_tag = ""
    last_l_tag = ""
    for p in cleaned:
        if p["kind"] == "H":
            if last_h is not None:
                tag = "HH" if p["price"] > last_h else "LH"
                last_h_tag = tag
                pivots.append({"idx": p["idx"], "kind": "H", "price": p["price"], "tag": tag})
            last_h = p["price"]
        else:
            if last_l is not None:
                tag = "HL" if p["price"] > last_l else "LL"
                last_l_tag = tag
                pivots.append({"idx": p["idx"], "kind": "L", "price": p["price"], "tag": tag})
            last_l = p["price"]

    if last_h_tag == "HH" and last_l_tag == "HL":
        s_label, s_code = "多头结构 (HH+HL)", "bull"
    elif last_h_tag == "LH" and last_l_tag == "LL":
        s_label, s_code = "空头结构 (LH+LL)", "bear"
    elif last_h_tag == "LH" and last_l_tag == "HL":
        s_label, s_code = "三角收敛 (LH+HL · 变盘前夕)", "squeeze"
    elif last_h_tag == "HH" and last_l_tag == "LL":
        s_label, s_code = "喇叭震荡 (HH+LL)", "expand"
    else:
        s_label, s_code = "结构形成中", "range"

    # Detect confirmed closed-bar Market Structure Shift (MSS):
    # Bullish MSS: closed bar closes ABOVE the latest confirmed LH pivot.
    # Bearish MSS: closed bar closes BELOW the latest confirmed HL pivot.
    closed_end = n - 1  # exclude current forming bar (index n - 1)
    latest_mss: dict[str, Any] | None = None
    active_lh: dict[str, Any] | None = None
    active_hl: dict[str, Any] | None = None
    p_cursor = 0
    for j in range(closed_end):
        while p_cursor < len(pivots) and (pivots[p_cursor]["idx"] + right) <= j:
            pv = pivots[p_cursor]
            if pv["tag"] == "LH":
                active_lh = pv
            elif pv["tag"] == "HL":
                active_hl = pv
            p_cursor += 1
        c_px = bars[j]["c"]
        if active_lh is not None and c_px > active_lh["price"]:
            latest_mss = {
                "direction": "bull",
                "label": "⚡ 看涨MSS",
                "pivot_tag": "LH",
                "pivot_price": active_lh["price"],
                "pivot_idx": active_lh["idx"],
                "break_idx": j,
                "break_ts": int(bars[j]["ts"]),
                "break_price": c_px,
                "bars_ago": (closed_end - 1) - j,
            }
            active_lh = None
        if active_hl is not None and c_px < active_hl["price"]:
            latest_mss = {
                "direction": "bear",
                "label": "⚡ 看跌MSS",
                "pivot_tag": "HL",
                "pivot_price": active_hl["price"],
                "pivot_idx": active_hl["idx"],
                "break_idx": j,
                "break_ts": int(bars[j]["ts"]),
                "break_price": c_px,
                "bars_ago": (closed_end - 1) - j,
            }
            active_hl = None

    return {"pivots": pivots[-12:], "label": s_label, "code": s_code, "mss": latest_mss}


def cluster_levels(candidates: list[dict[str, Any]], last_px: float, merge_pct: float = 0.0025) -> list[dict[str, Any]]:
    """Merge nearby S/R levels within merge_pct and keep highest strength + combined labels."""
    if not candidates:
        return []
    candidates = sorted(candidates, key=lambda x: x["price"])
    clusters: list[list[dict[str, Any]]] = []
    for item in candidates:
        if not clusters:
            clusters.append([item])
            continue
        prev_px = sum(x["price"] * x["weight"] for x in clusters[-1]) / sum(x["weight"] for x in clusters[-1])
        if abs(item["price"] - prev_px) / max(last_px, 1e-9) <= merge_pct:
            clusters[-1].append(item)
        else:
            clusters.append([item])

    merged = []
    for grp in clusters:
        tot_w = sum(x["weight"] for x in grp)
        px = sum(x["price"] * x["weight"] for x in grp) / tot_w
        # Deduplicate labels preserving order
        seen: set[str] = set()
        labels: list[str] = []
        for x in sorted(grp, key=lambda k: -k["weight"]):
            if x["label"] not in seen:
                seen.add(x["label"])
                labels.append(x["label"])
        kind = "resistance" if px >= last_px else "support"
        dist_pts = px - last_px
        dist_pct = dist_pts / last_px * 100.0 if last_px > 0 else 0.0
        strength = "strong" if tot_w >= 4.0 else ("medium" if tot_w >= 2.0 else "minor")
        merged.append(
            {
                "price": round(px, 2 if last_px >= 100 else 4),
                "kind": kind,
                "strength": strength,
                "weight": round(tot_w, 1),
                "labels": labels[:3],
                "dist_pts": round(dist_pts, 2 if last_px >= 100 else 4),
                "dist_pct": round(dist_pct, 2),
            }
        )
    return merged


def eval_three_bar_break(bars: list[dict[str, float]], level_px: float, direction: str, last_px: float) -> dict[str, Any]:
    """Check how many consecutive recently-closed bars (up to 3) stay cleanly separated from level_px
    without even wicks touching it.
    direction='down': bar['h'] < level_px and last_px < level_px (confirmed breakdown below level)
    direction='up':   bar['l'] > level_px and last_px > level_px (confirmed breakout above level)
    """
    closed = bars[:-1] if len(bars) >= 4 else bars
    tail3 = closed[-3:]
    count = 0
    for b in reversed(tail3):
        clean = (b["h"] < level_px) if direction == "down" else (b["l"] > level_px)
        if clean:
            count += 1
        else:
            break
    still_beyond = (last_px < level_px) if direction == "down" else (last_px > level_px)
    if not still_beyond:
        count = 0
    return {
        "count": count,
        "confirmed": count >= 3 and still_beyond,
        "level": level_px,
    }


def build_snapshot(inst_id: str, bar: str) -> dict[str, Any]:
    if inst_id not in ALLOWED_INSTS:
        inst_id = "BTC-USDT-SWAP"
    if bar not in ALLOWED_BARS:
        bar = "15m"
    uly = inst_to_uly(inst_id)

    tk = fetch_okx(f"/api/v5/market/ticker?instId={inst_id}", ttl=5.0)["data"][0]
    last_px = float(tk["last"])
    open24 = float(tk["open24h"])
    chg24 = (last_px - open24) / open24 * 100.0 if open24 > 0 else 0.0

    fr_data = fetch_okx(f"/api/v5/public/funding-rate?instId={inst_id}", ttl=120.0)["data"][0]
    oi_data = fetch_okx(f"/api/v5/public/open-interest?instType=SWAP&uly={uly}", ttl=60.0)["data"][0]

    # Active chart candles + 1H and 4H for multi-timeframe S/R & trend
    raw_chart = fetch_okx(f"/api/v5/market/candles?instId={inst_id}&bar={bar}&limit=120", ttl=12.0)["data"]
    chart_bars = parse_candles(raw_chart)
    chart_closes = [b["c"] for b in chart_bars]
    chart_ema20 = calc_ema(chart_closes, 20)
    chart_ema50 = calc_ema(chart_closes, 50)
    for idx, b in enumerate(chart_bars):
        b["ema20"] = round(chart_ema20[idx], 2 if last_px >= 100 else 4)
        b["ema50"] = round(chart_ema50[idx], 2 if last_px >= 100 else 4)

    bars_1h = parse_candles(
        fetch_okx(f"/api/v5/market/candles?instId={inst_id}&bar=1H&limit=240", ttl=60.0)["data"]
    )
    bars_4h = chart_bars if bar == "4H" else parse_candles(
        fetch_okx(f"/api/v5/market/candles?instId={inst_id}&bar=4H&limit=100", ttl=180.0)["data"]
    )
    bars_1d = parse_candles(
        fetch_okx(f"/api/v5/market/candles?instId={inst_id}&bar=1D&limit=45", ttl=600.0)["data"]
    )

    c1h = [b["c"] for b in bars_1h]
    c4h = [b["c"] for b in bars_4h]
    e20_1h, e50_1h, e144_1h = calc_ema(c1h, 20)[-1], calc_ema(c1h, 50)[-1], calc_ema(c1h, 144)[-1]
    e20_4h, e50_4h = calc_ema(c4h, 20)[-1], calc_ema(c4h, 50)[-1]
    rsi_chart = calc_rsi(chart_closes, 14)
    rsi_1h = calc_rsi(c1h, 14)
    rsi_4h = calc_rsi(c4h, 14)
    atr_1h = calc_atr(bars_1h, 14)
    atr_chart = calc_atr(chart_bars, 14)
    adx_1h = calc_adx(bars_1h, 14)

    # Gather multi-timeframe S/R candidates using CLOSED bars only — strictly keeping
    # backtest-proven high-EV levels and filtering out noisy 1H/15m/5m swing pivots!
    c_1h = bars_1h[:-1] if len(bars_1h) > 2 else bars_1h
    c_4h = bars_4h[:-1] if len(bars_4h) > 2 else bars_4h
    c_1d = bars_1d[:-1] if len(bars_1d) > 2 else bars_1d

    candidates: list[dict[str, Any]] = [
        {"price": max(b["h"] for b in c_1h[-24:]), "weight": 2.8, "label": "24H前高"},
        {"price": min(b["l"] for b in c_1h[-24:]), "weight": 2.8, "label": "24H前低"},
        {"price": e20_1h, "weight": 1.8, "label": "1H EMA20"},
        {"price": e50_1h, "weight": 4.0, "label": "1H EMA50"},
        {"price": e144_1h, "weight": 4.0, "label": "1H 维加斯144"},
        {"price": e20_4h, "weight": 4.0, "label": "4H EMA20"},
        {"price": e50_4h, "weight": 3.0, "label": "4H EMA50"},
        {"price": max(b["h"] for b in c_1h[-60:]), "weight": 4.0, "label": "60H箱体上沿"},
        {"price": min(b["l"] for b in c_1h[-60:]), "weight": 4.0, "label": "60H箱体下沿"},
        {"price": max(b["h"] for b in c_4h[-20:]), "weight": 4.0, "label": "4H前高(3D)"},
        {"price": min(b["l"] for b in c_4h[-20:]), "weight": 4.0, "label": "4H前低(3D)"},
        {"price": max(b["h"] for b in c_4h[-42:]), "weight": 4.8, "label": "7D强阻力"},
        {"price": min(b["l"] for b in c_4h[-42:]), "weight": 4.8, "label": "7D强支撑"},
        {"price": max(b["h"] for b in c_4h[-84:]), "weight": 5.0, "label": "14D大阻力"},
        {"price": min(b["l"] for b in c_4h[-84:]), "weight": 5.0, "label": "14D大支撑"},
    ]
    if c_1d:
        candidates.append({"price": max(b["h"] for b in c_1d[-30:]), "weight": 5.5, "label": "30D日线高点"})
        candidates.append({"price": min(b["l"] for b in c_1d[-30:]), "weight": 5.5, "label": "30D日线低点"})
        # Daily swing pivots demoted to confluence booster only (weight 2.0, never solo strong)
        p_hi_1d, p_lo_1d = find_pivots(c_1d, 2, 2)
        for p in p_hi_1d[-3:]:
            candidates.append({"price": p, "weight": 2.0, "label": "日线波段高点"})
        for p in p_lo_1d[-3:]:
            candidates.append({"price": p, "weight": 2.0, "label": "日线波段低点"})

    profile = TRADFI_PROFILES.get(inst_id)
    is_tradfi = profile is not None
    merge_pct = float(profile["merge_pct"]) if profile else 0.0025

    # Major psychological round-number walls (BTC: 5000 pts [75.1% bounce!], ETH: 100 pts, SOL: 10 pts)
    coin = inst_id.split("-")[0].upper()
    if not is_tradfi and last_px > 0:
        round_step = 5000.0 if coin == "BTC" else (100.0 if coin == "ETH" else (10.0 if coin == "SOL" else 0.0))
        if round_step > 0:
            base_r = (int(last_px // round_step)) * round_step
            r_lbl = f"{int(round_step)}点大整关"
            for r_px in (base_r - round_step, base_r, base_r + round_step, base_r + 2 * round_step):
                if r_px > 0 and abs(r_px - last_px) / last_px <= 0.16:
                    candidates.append({"price": r_px, "weight": 4.8, "label": r_lbl})

    # Deribit Options Call Wall / Put Wall (confluences automatically with S/R levels!)
    options_summary = None if is_tradfi else multi_liq.fetch_options_wall(coin, last_px, ttl=120.0)
    if options_summary:
        cw = options_summary.get("call_wall")
        pw = options_summary.get("put_wall")
        if cw:
            candidates.append({"price": float(cw["strike"]), "weight": 4.5, "label": f"期权Call墙({options_summary['expiry']})"})
        if pw:
            candidates.append({"price": float(pw["strike"]), "weight": 4.5, "label": f"期权Put墙({options_summary['expiry']})"})

    all_levels = cluster_levels(candidates, last_px, merge_pct=merge_pct)
    resistances = sorted([x for x in all_levels if x["kind"] == "resistance"], key=lambda x: x["price"])[:12]
    supports = sorted([x for x in all_levels if x["kind"] == "support"], key=lambda x: -x["price"])[:12]

    # 3-bar clean separation confirmation (3x1m / 3x5m / 3x15m)
    bars_1m = parse_candles(fetch_okx(f"/api/v5/market/candles?instId={inst_id}&bar=1m&limit=10", ttl=4.0)["data"])
    bars_5m = chart_bars[-10:] if bar == "5m" else parse_candles(
        fetch_okx(f"/api/v5/market/candles?instId={inst_id}&bar=5m&limit=10", ttl=8.0)["data"]
    )
    bars_15m = chart_bars[-45:] if bar == "15m" else parse_candles(
        fetch_okx(f"/api/v5/market/candles?instId={inst_id}&bar=15m&limit=45", ttl=12.0)["data"]
    )
    near_res = resistances[0] if resistances else None
    near_sup = supports[0] if supports else None
    three_bar = {
        "ref_res": {"price": near_res["price"], "label": near_res["labels"][0]} if near_res else None,
        "ref_sup": {"price": near_sup["price"], "label": near_sup["labels"][0]} if near_sup else None,
        "frames": {},
    }
    for tf_name, tf_bars in (("1m", bars_1m), ("5m", bars_5m), ("15m", bars_15m)):
        down_res = eval_three_bar_break(tf_bars, near_res["price"], "down", last_px) if near_res else {"count": 0, "confirmed": False, "level": None}
        up_sup = eval_three_bar_break(tf_bars, near_sup["price"], "up", last_px) if near_sup else {"count": 0, "confirmed": False, "level": None}
        three_bar["frames"][tf_name] = {"below_res": down_res, "above_sup": up_sup}

    # Trend bias & rhythm card
    score = 0
    if last_px > e20_4h:
        score += 1
    else:
        score -= 1
    if last_px > e50_4h:
        score += 1
    else:
        score -= 1
    if last_px > e20_1h:
        score += 1
    else:
        score -= 1
    if last_px > e50_1h:
        score += 1
    else:
        score -= 1

    if score >= 3:
        bias = "偏多顺势"
        bias_code = "bull"
        action_hint = "主仓顺势等回踩支撑企稳做多；逆势小空仅在强压位快进快出"
        flip_px = round(min(e50_1h, e20_4h), 2 if last_px >= 100 else 4)
    elif score <= -3:
        bias = "偏空顺势"
        bias_code = "bear"
        action_hint = "主仓顺势等反弹遇阻做空；逆势小多仅在强支撑位摸底快平"
        flip_px = round(max(e50_1h, e20_4h), 2 if last_px >= 100 else 4)
    else:
        bias = "箱体震荡"
        bias_code = "range"
        action_hint = "1:1小仓双向高抛低吸，等放量突破强压或跌破强撑再切大仓"
        flip_px = round(e50_1h, 2 if last_px >= 100 else 4)

    # Liquidation stream & orderbook walls (5-exchange for crypto; OKX-only/lightweight for TradFi)
    if is_tradfi:
        liq_summary = {
            "status": "美股/贵金属标的 · 以关键位结构与开盘流动性主导",
            "code": "calm",
            "m5": {"long": 0, "short": 0},
            "m15": {"long": 0, "short": 0},
            "h1": {"long": 0, "short": 0},
            "whales_h1": 0,
            "max_single_h1": 0,
            "feeds": {},
            "ex_h1": {},
            "recent": [],
        }
        walls_summary = {"asks": [], "bids": [], "exchanges": []}
    else:
        liq_raw = fetch_okx(
            f"/api/v5/public/liquidation-orders?instType=SWAP&uly={uly}&state=filled&limit=100", ttl=8.0
        ).get("data", [])
        details = liq_raw[0].get("details", []) if liq_raw else []
        is_usd_swap = inst_id.endswith("-USD-SWAP")
        ct_mult = 100.0 if is_usd_swap else (0.01 if inst_id.startswith("BTC") else (0.1 if inst_id.startswith("ETH") else 1.0))
        coin = inst_id.split("-")[0].upper()

        okx_rows = []
        for d in details:
            ts_ms = int(d["ts"])
            px_l = float(d["bkPx"])
            sz_l = float(d["sz"])
            usd = sz_l * ct_mult if is_usd_swap else sz_l * ct_mult * px_l
            side = d.get("posSide", "")
            if side in ("long", "short"):
                okx_rows.append({"ts_ms": ts_ms, "side": side, "price": px_l, "usd": usd})
        multi_liq.AGGREGATOR.ingest_okx(coin, okx_rows)
        liq_summary = multi_liq.AGGREGATOR.get_summary(coin)
        walls_summary = multi_liq.fetch_orderbook_walls(coin, last_px, ttl=10.0)

    # Pre-compute 1-2-3-6 scale-in plans for the nearest strong resistance & support (TradFi)
    scale_plan = None
    if profile:
        dec = int(profile["decimals"])
        step = float(profile["grid_step_pct"]) / 100.0
        sl_off = float(profile["grid_sl_pct"]) / 100.0
        tp_off = float(profile["bounce_tp_pct"]) / 100.0
        strong_res = next((x for x in resistances if x["strength"] == "strong"), resistances[0] if resistances else None)
        strong_sup = next((x for x in supports if x["strength"] == "strong"), supports[0] if supports else None)

        def _make_grid(lv: dict[str, Any] | None, is_short: bool) -> dict[str, Any] | None:
            if not lv:
                return None
            base = float(lv["price"])
            sgn = 1.0 if is_short else -1.0
            entries = [round(base * (1.0 + sgn * step * k), dec) for k in range(4)]
            avg_full = round((entries[0] * 1 + entries[1] * 2 + entries[2] * 3 + entries[3] * 6) / 12.0, dec)
            sl_px = round(base * (1.0 + sgn * sl_off), dec)
            tp_px = round(avg_full * (1.0 - sgn * tp_off), dec)
            return {
                "anchor": round(base, dec),
                "label": "/".join(lv["labels"][:2]),
                "entries": entries,
                "weights": [1, 2, 3, 6],
                "avg_full": avg_full,
                "sl": sl_px,
                "tp": tp_px,
            }

        scale_plan = {
            "short_at_res": _make_grid(strong_res, True),
            "long_at_sup": _make_grid(strong_sup, False),
        }

    # Coin-M vs USDT-M funding rate divergence monitor (smart-money hedging signal)
    cur_fr_pct = round(float(fr_data["fundingRate"]) * 100.0, 4)
    coin_m_funding_pct: float | None = None
    usdt_funding_pct: float | None = None
    coin_m_signal: dict[str, str] = {"code": "normal", "label": "正常"}
    if not is_tradfi:
        try:
            coin_m_inst = f"{coin}-USD-SWAP"
            usdt_inst = f"{coin}-USDT-SWAP"
            if inst_id == coin_m_inst:
                coin_m_funding_pct = cur_fr_pct
                u_fr = fetch_okx(f"/api/v5/public/funding-rate?instId={usdt_inst}", ttl=120.0)["data"][0]
                usdt_funding_pct = round(float(u_fr["fundingRate"]) * 100.0, 4)
            else:
                usdt_funding_pct = cur_fr_pct
                c_fr = fetch_okx(f"/api/v5/public/funding-rate?instId={coin_m_inst}", ttl=120.0)["data"][0]
                coin_m_funding_pct = round(float(c_fr["fundingRate"]) * 100.0, 4)
            if coin_m_funding_pct is not None and usdt_funding_pct is not None:
                if coin_m_funding_pct < 0 and (usdt_funding_pct >= 0 or coin_m_funding_pct < usdt_funding_pct - 0.003):
                    coin_m_signal = {"code": "hedge_warn", "label": "⚠️ 币本位负费率·主力疑套保"}
                elif coin_m_funding_pct <= -0.005 and usdt_funding_pct <= -0.005:
                    coin_m_signal = {"code": "squeeze", "label": "🔥 双负费率·空头拥挤防轧空"}
                elif coin_m_funding_pct < 0:
                    coin_m_signal = {"code": "neg", "label": "⚠️ 币本位费率转负"}
        except Exception:
            pass

    # Quant 1.3 Live State Machine (only trade long grid above BOTH 1H EMA20 & 1H EMA50;
    # trigger 100% U-short full hedge on 15m bearish MSS or 3x5m close below 1H EMA20 or -1.2% hard SL)
    closed_5m = bars_5m[:-1] if len(bars_5m) >= 4 else bars_5m
    last3_5m = closed_5m[-3:] if len(closed_5m) >= 3 else closed_5m
    below_e20_cnt = 0
    for b5 in reversed(last3_5m):
        if b5["c"] < e20_1h:
            below_e20_cnt += 1
        else:
            break
    above_both_cnt = 0
    for b5 in reversed(last3_5m):
        if b5["c"] > e20_1h and b5["c"] > e50_1h:
            above_both_cnt += 1
        else:
            break
    below_e20_3x5m = len(last3_5m) >= 3 and below_e20_cnt >= 3
    above_both_3x5m = len(last3_5m) >= 3 and above_both_cnt >= 3
    hard_sl_hit = last_px <= e20_1h * 0.988
    struct_15m = find_structure_pivots(bars_15m, left=3, right=3) if len(bars_15m) >= 20 else {"mss": None}
    mss_15m = struct_15m.get("mss")
    bear_mss_15m = bool(mss_15m and mss_15m.get("direction") == "bear" and int(mss_15m.get("bars_ago", 99)) <= 3)

    hedge_reasons: list[str] = []
    if bear_mss_15m and mss_15m:
        hedge_reasons.append(f"15m看跌MSS({int(mss_15m['bars_ago'])}根前)")
    if below_e20_3x5m:
        hedge_reasons.append("跌破1H EMA20·5m×3确认")
    if hard_sl_hit:
        hedge_reasons.append("触发EMA20-1.2%硬熔断")

    if hedge_reasons:
        q13_code = "hedge"
        q13_label = "🔴 量化1.3: 触发全对冲"
        q13_reason = " + ".join(hedge_reasons)
        q13_action = "立刻停开多网并平掉网格加仓，U空拉满100%完全对冲躺平"
    elif last_px > e20_1h and last_px > e50_1h:
        q13_code = "active"
        over_ext = last_px > e20_1h * 1.015
        q13_label = "🟢 量化1.3: 开大仓多网" + ("(高位停追)" if over_ext else "")
        q13_reason = "5m×3站稳1H EMA20/50上方" if above_both_3x5m else f"位于1H EMA20/50上方(5m站稳{above_both_cnt}/3)"
        q13_action = (
            "高于EMA20+1.5%暂不追高，等回踩接货；U空75%"
            if over_ext
            else "开启每200点滚动多网(硬顶50~75%底仓)，U空75%"
        )
    else:
        q13_code = "wait"
        q13_label = f"🟡 量化1.3: 观望等待(破位{below_e20_cnt}/3)" if last_px < e20_1h else "🟡 量化1.3: 观望等待"
        q13_reason = (
            f"刚跌破1H EMA20(5m收破{below_e20_cnt}/3)，满3根触发全对冲"
            if last_px < e20_1h
            else "未同时站上1H EMA20/50，不开大仓多网"
        )
        q13_action = "不开大仓多网，维持100%对冲观望，等5m×3站稳双均线再开"

    quant_13 = {
        "code": q13_code,
        "label": q13_label,
        "reason": q13_reason,
        "action": q13_action,
        "e20_1h": round(e20_1h, 2 if last_px >= 100 else 4),
        "e50_1h": round(e50_1h, 2 if last_px >= 100 else 4),
        "below_e20_cnt": below_e20_cnt,
        "above_both_cnt": above_both_cnt,
        "above_both_3x5m": above_both_3x5m,
        "below_e20_3x5m": below_e20_3x5m,
        "bear_mss_15m": bear_mss_15m,
    }

    return {
        "updated_at": dt.datetime.now().strftime("%H:%M:%S"),
        "instId": inst_id,
        "bar": bar,
        "profile": profile,
        "scale_plan": scale_plan,
        "quant_13": quant_13,
        "ticker": {
            "last": last_px,
            "chg24_pct": round(chg24, 2),
            "high24h": float(tk["high24h"]),
            "low24h": float(tk["low24h"]),
            "volCcy24h": round(float(tk["volCcy24h"]), 0),
            "funding_pct": cur_fr_pct,
            "coin_m_funding_pct": coin_m_funding_pct,
            "usdt_funding_pct": usdt_funding_pct,
            "coin_m_signal": coin_m_signal,
            "oi_ccy": round(float(oi_data["oiCcy"]), 0),
        },
        "rhythm": {
            "bias": bias,
            "bias_code": bias_code,
            "action_hint": action_hint,
            "flip_px": flip_px,
            "rsi_chart": rsi_chart,
            "rsi_1h": rsi_1h,
            "rsi_4h": rsi_4h,
            "atr_1h": round(atr_1h, 2 if last_px >= 100 else 4),
            "atr_1h_pct": round(atr_1h / last_px * 100.0, 2) if last_px else 0.0,
            "atr_chart": round(atr_chart, 2 if last_px >= 100 else 4),
            "adx_1h": adx_1h,
            "adx_ok_bounce": adx_1h < 25.0,
            "e20_1h": round(e20_1h, 2 if last_px >= 100 else 4),
            "e50_1h": round(e50_1h, 2 if last_px >= 100 else 4),
            "e20_4h": round(e20_4h, 2 if last_px >= 100 else 4),
            "e50_4h": round(e50_4h, 2 if last_px >= 100 else 4),
        },
        "resistances": resistances,
        "supports": supports,
        "three_bar": three_bar,
        "candles": chart_bars[-90:],
        "structure": find_structure_pivots(chart_bars[-90:], left=3, right=3),
        "liquidations": liq_summary,
        "walls": walls_summary,
        "options": options_summary,
    }


def build_tradfi_overview() -> dict[str, Any]:
    """Fetch compact 4-card overview for Gold, SOXL, QQQ, TSLA in parallel."""
    def _one(iid: str) -> dict[str, Any]:
        snap = build_snapshot(iid, "15m")
        s_res = next((x for x in snap["resistances"] if x["strength"] == "strong"), snap["resistances"][0] if snap["resistances"] else None)
        s_sup = next((x for x in snap["supports"] if x["strength"] == "strong"), snap["supports"][0] if snap["supports"] else None)
        f5 = (snap.get("three_bar") or {}).get("frames", {}).get("5m", {})
        return {
            "instId": iid,
            "profile": snap.get("profile"),
            "last": snap["ticker"]["last"],
            "chg24_pct": snap["ticker"]["chg24_pct"],
            "bias": snap["rhythm"]["bias"],
            "bias_code": snap["rhythm"]["bias_code"],
            "atr_1h_pct": snap["rhythm"]["atr_1h_pct"],
            "rsi_1h": snap["rhythm"]["rsi_1h"],
            "near_res": {"price": s_res["price"], "dist_pct": s_res["dist_pct"], "label": s_res["labels"][0]} if s_res else None,
            "near_sup": {"price": s_sup["price"], "dist_pct": s_sup["dist_pct"], "label": s_sup["labels"][0]} if s_sup else None,
            "tb5m": f5,
        }

    items: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        futs = [ex.submit(_one, iid) for iid in TRADFI_INSTS]
        for f in futs:
            try:
                items.append(f.result(timeout=12))
            except Exception:
                pass
    return {"updated_at": dt.datetime.now().strftime("%H:%M:%S"), "items": items}


def create_server(host: str, port: int) -> ThreadingHTTPServer:
    html_path = BASE_DIR / "radar.html"
    tradfi_html_path = BASE_DIR / "tradfi.html"

    class Handler(BaseHTTPRequestHandler):
        def _send_bytes(
            self,
            payload: bytes,
            content_type: str,
            status: int = HTTPStatus.OK,
            cache_control: str = "no-store",
        ) -> None:
            accept_enc = self.headers.get("Accept-Encoding", "")
            use_gzip = ("gzip" in accept_enc) and (len(payload) >= 512)
            out = gzip.compress(payload, compresslevel=6) if use_gzip else payload
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Cache-Control", cache_control)
            if use_gzip:
                self.send_header("Content-Encoding", "gzip")
                self.send_header("Vary", "Accept-Encoding")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

        def _send_json(self, obj: dict[str, Any], status: int = HTTPStatus.OK) -> None:
            payload = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            self._send_bytes(payload, "application/json; charset=utf-8", status=status)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def do_GET(self) -> None:  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path == "/health":
                self._send_json({"ok": True})
                return
            if parsed.path == "/api/bot-status":
                qs = urllib.parse.parse_qs(parsed.query)
                token = (qs.get("token") or [""])[0]
                expected = (os.environ.get("BARK_KEY") or "").strip()
                if not expected or token != expected:
                    self._send_json({"error": "unauthorized"}, HTTPStatus.UNAUTHORIZED)
                    return
                try:
                    import kkgun3_eth_bot
                    self._send_json(kkgun3_eth_bot.get_bot_status())
                except Exception as exc:
                    self._send_json({"error": str(exc)}, HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            if parsed.path in ("/", "/radar.html"):
                self._send_bytes(html_path.read_bytes(), "text/html; charset=utf-8")
                return
            if parsed.path in ("/tradfi", "/tradfi.html"):
                self._send_bytes(tradfi_html_path.read_bytes(), "text/html; charset=utf-8")
                return
            if parsed.path == "/api/tradfi-overview":
                try:
                    self._send_json(build_tradfi_overview())
                except Exception as exc:
                    self._send_json({"error": str(exc)}, HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            if parsed.path == "/api/us-stock-alerts":
                try:
                    self._send_json(us_stock_monitor.MONITOR.get_snapshot())
                except Exception as exc:
                    self._send_json({"error": str(exc)}, HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            if parsed.path == "/api/radar":
                qs = urllib.parse.parse_qs(parsed.query)
                inst_id = (qs.get("instId") or ["BTC-USDT-SWAP"])[0]
                bar = (qs.get("bar") or ["15m"])[0]
                try:
                    self._send_json(build_snapshot(inst_id, bar))
                except Exception as exc:
                    self._send_json({"error": str(exc)}, HTTPStatus.INTERNAL_SERVER_ERROR)
                return
            self._send_json({"error": "not_found"}, HTTPStatus.NOT_FOUND)

    return ThreadingHTTPServer((host, port), Handler)


BARK_CONFIG_PATH = BASE_DIR / "bark_config.json"


def send_bark(bark_key: str, title: str, body: str, group: str = "BTC雷达", ttl: int = 600) -> bool:
    t_enc = urllib.parse.quote(title, safe="")
    b_enc = urllib.parse.quote(body, safe="")
    g_enc = urllib.parse.quote(group, safe="")
    url = f"https://api.day.app/{bark_key}/{t_enc}/{b_enc}?group={g_enc}&ttl={int(ttl)}"
    req = urllib.request.Request(url, headers={"User-Agent": "okx-radar/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status == 200
    except Exception as exc:
        print(f"[Bark] send failed: {exc}", flush=True)
        return False


def detect_fresh_3x5m_signals(
    snap: dict[str, Any],
    bars_5m: list[dict[str, float]],
    min_weight: float = 2.5,
) -> list[dict[str, Any]]:
    """Return fresh 3*5min clean-separation signals (bar -4 touched/crossed, bars -3..-1 cleanly separated)."""
    closed = bars_5m[:-1] if len(bars_5m) >= 5 else bars_5m
    if len(closed) < 4:
        return []
    prev4 = closed[-4]
    tail3 = closed[-3:]
    bar_ts = int(closed[-1]["ts"])
    last_px = float(snap["ticker"]["last"])

    found: list[dict[str, Any]] = []
    for lv in snap.get("resistances", []):
        if float(lv.get("weight", 0)) < min_weight:
            continue
        px = float(lv["price"])
        if prev4["h"] >= px and all(b["h"] < px for b in tail3) and last_px < px:
            found.append({"direction": "down", "level": lv, "bar_ts": bar_ts, "last_px": last_px})

    for lv in snap.get("supports", []):
        if float(lv.get("weight", 0)) < min_weight:
            continue
        px = float(lv["price"])
        if prev4["l"] <= px and all(b["l"] > px for b in tail3) and last_px > px:
            found.append({"direction": "up", "level": lv, "bar_ts": bar_ts, "last_px": last_px})

    # Keep only the strongest level per direction on this 5m bar to prevent duplicate spam
    best_by_dir: dict[str, dict[str, Any]] = {}
    for item in found:
        d = item["direction"]
        if d not in best_by_dir or item["level"]["weight"] > best_by_dir[d]["level"]["weight"]:
            best_by_dir[d] = item
    return list(best_by_dir.values())


def evaluate_major_level_alerts(
    snap: dict[str, Any],
    bars_5m: list[dict[str, float]],
    state: dict[str, Any],
    now: float,
    major_min_weight: float = 3.5,
    approach_pct: float = 0.0040,
    touch_pct: float = 0.0008,
    followup_seconds: float = 300.0,
    cooldown_seconds: float = 1800.0,
) -> list[tuple[str, str]]:
    """Evaluate 3-stage major S/R alerts (approaching -> touched -> 5m follow-up).

    Mutates `state` in place and returns list of (title, body) notifications to send.
    """
    alerts: list[tuple[str, str]] = []
    last_px = float(snap["ticker"]["last"])
    cur_5m = bars_5m[-1] if bars_5m else None

    zone_cd: dict[tuple[str, int], float] = state.setdefault("zone_cd", {})
    pending_5m: list[dict[str, Any]] = state.setdefault("pending_5m", [])

    # 1) Fire any due 5-minute post-touch follow-ups
    still_pending: list[dict[str, Any]] = []
    for item in pending_5m:
        if now >= item["due_ts"]:
            lv_px = item["price"]
            labels = item["labels"]
            kind = item["kind"]
            diff_pts = last_px - lv_px
            diff_pct = (diff_pts / lv_px) * 100.0 if lv_px > 0 else 0.0
            if kind == "resistance":
                if diff_pct <= -0.10:
                    verdict = f"已遇阻回落 {abs(diff_pts):.0f}点 ({diff_pct:.2f}%)"
                elif diff_pct >= 0.10:
                    verdict = f"仍在阻力上方 +{diff_pts:.0f}点 (+{diff_pct:.2f}%)，留意真突破"
                else:
                    verdict = f"仍贴线震荡 ({diff_pts:+.0f}点)"
            else:
                if diff_pct >= 0.10:
                    verdict = f"已企稳反弹 +{diff_pts:.0f}点 (+{diff_pct:.2f}%)"
                elif diff_pct <= -0.10:
                    verdict = f"仍在支撑下方 {diff_pts:.0f}点 ({diff_pct:.2f}%)，留意真跌破"
                else:
                    verdict = f"仍贴线震荡 ({diff_pts:+.0f}点)"
            alerts.append((
                "⏱️ BTC 触位5分钟复核",
                f"现价 {last_px:.1f} | 相对 {lv_px:.1f}（{labels}）：{verdict}",
            ))
        else:
            still_pending.append(item)
    state["pending_5m"] = still_pending

    # 2) Check major S/R levels for touch and approach
    major_levels = [
        lv for lv in (snap.get("resistances", []) + snap.get("supports", []))
        if float(lv.get("weight", 0)) >= major_min_weight
    ]
    # Sort by closest to current price first
    major_levels.sort(key=lambda lv: abs(float(lv["price"]) - last_px))

    for lv in major_levels:
        lv_px = float(lv["price"])
        if lv_px <= 0:
            continue
        kind = lv.get("kind", "resistance" if lv_px >= last_px else "support")
        kind_cn = "大阻力" if kind == "resistance" else "大支撑"
        labels = "/".join(lv.get("labels", [])[:2]) or kind_cn
        rel_dist = abs(last_px - lv_px) / lv_px
        zone_bucket = int(round(lv_px / max(1.0, last_px * 0.0025)))

        bar_touched = bool(cur_5m and cur_5m["l"] <= lv_px <= cur_5m["h"])
        is_touched = (rel_dist <= touch_pct) or bar_touched

        if is_touched:
            last_touch = zone_cd.get(("touch", zone_bucket))
            if last_touch is None or (now - last_touch) >= cooldown_seconds:
                zone_cd[("touch", zone_bucket)] = now
                # Suppress approach alert for the same zone right after touch
                zone_cd[("approach", zone_bucket)] = now
                alerts.append((
                    f"⚡ BTC 已打到{kind_cn}",
                    f"现价 {last_px:.1f} | 已触及 {lv_px:.1f}（{labels}），留意反弹/破位，5分钟后将自动复核",
                ))
                state["pending_5m"].append({
                    "due_ts": now + followup_seconds,
                    "price": lv_px,
                    "kind": kind,
                    "labels": labels,
                    "zone_bucket": zone_bucket,
                })
        elif rel_dist <= approach_pct:
            last_app = zone_cd.get(("approach", zone_bucket))
            if last_app is None or (now - last_app) >= cooldown_seconds:
                zone_cd[("approach", zone_bucket)] = now
                pts = abs(lv_px - last_px)
                alerts.append((
                    f"🔔 BTC 逼近{kind_cn}",
                    f"现价 {last_px:.1f} | 距 {lv_px:.1f}（{labels}）仅 {pts:.0f}点 ({rel_dist*100:.2f}%)，可提前准备挂单",
                ))

    return alerts


def evaluate_mss_alerts(
    snap: dict[str, Any],
    bars_5m: list[dict[str, float]],
    sent_mss_keys: set[tuple[str, str, int]],
    major_min_weight: float = 4.0,
    near_major_pct: float = 0.008,
) -> list[tuple[str, str]]:
    """Option A BTC MSS alerts:
    1) All fresh 15m closed-bar MSS (bullish/bearish).
    2) Fresh 5m closed-bar MSS ONLY when within 0.8% of a major S/R (weight >= major_min_weight).
    """
    alerts: list[tuple[str, str]] = []
    last_px = float(snap["ticker"]["last"])
    major_levels = [
        lv for lv in (snap.get("resistances", []) + snap.get("supports", []))
        if float(lv.get("weight", 0)) >= major_min_weight
    ]

    def nearest_major(ref_px: float) -> tuple[dict[str, Any] | None, float]:
        best_lv = None
        best_dist = 9.9
        for lv in major_levels:
            px = float(lv["price"])
            if px <= 0:
                continue
            d = abs(ref_px - px) / px
            if d < best_dist:
                best_dist = d
                best_lv = lv
        return best_lv, best_dist

    # 1) 15m MSS (all-weather)
    mss15 = (snap.get("structure") or {}).get("mss")
    if mss15 and int(mss15.get("bars_ago", 99)) == 0:
        key15 = ("15m", mss15["direction"], int(mss15["break_ts"]))
        if key15 not in sent_mss_keys:
            sent_mss_keys.add(key15)
            is_bull = mss15["direction"] == "bull"
            title = "⚡ BTC 15m 看涨MSS (结构转多)" if is_bull else "⚡ BTC 15m 看跌MSS (结构转空)"
            extra = ""
            near_lv, near_d = nearest_major(last_px)
            if near_lv and near_d <= 0.010:
                lbl = "/".join(near_lv.get("labels", [])[:2]) or "大位置"
                extra = f" | 附近大位 {float(near_lv['price']):.1f}（{lbl}）"
            body = f"现价 {last_px:.1f} | 15m实体收破 {mss15['pivot_tag']} {float(mss15['pivot_price']):.1f}{extra}"
            alerts.append((title, body))

    # 2) 5m MSS near major S/R (<= 0.8%)
    if len(bars_5m) >= 20:
        struct5 = find_structure_pivots(bars_5m, left=3, right=3)
        mss5 = struct5.get("mss")
        if mss5 and int(mss5.get("bars_ago", 99)) == 0:
            key5 = ("5m", mss5["direction"], int(mss5["break_ts"]))
            if key5 not in sent_mss_keys:
                lv_now, d_now = nearest_major(last_px)
                lv_pv, d_pv = nearest_major(float(mss5["pivot_price"]))
                near_lv, near_d = (lv_now, d_now) if d_now <= d_pv else (lv_pv, d_pv)
                if near_lv and near_d <= near_major_pct:
                    sent_mss_keys.add(key5)
                    is_bull = mss5["direction"] == "bull"
                    lbl = "/".join(near_lv.get("labels", [])[:2]) or "大位置"
                    title = "⚡ BTC 大位确认! 5m 看涨MSS" if is_bull else "⚡ BTC 大位确认! 5m 看跌MSS"
                    body = (
                        f"大位置 {float(near_lv['price']):.1f}（{lbl}）附近走出5m结构转变，"
                        f"实体收破 {mss5['pivot_tag']} {float(mss5['pivot_price']):.1f}，现价 {last_px:.1f}"
                    )
                    alerts.append((title, body))

    return alerts


def start_btc_bark_monitor(config_path: Path = BARK_CONFIG_PATH) -> None:
    cfg: dict[str, Any] = {}
    if config_path.exists():
        cfg = json.loads(config_path.read_text(encoding="utf-8"))
    bark_key = (os.environ.get("BARK_KEY") or cfg.get("bark_key") or "").strip()
    if not bark_key:
        return
    inst_id = os.environ.get("BARK_INST_ID") or cfg.get("inst_id", "BTC-USDT-SWAP")
    if not inst_id.startswith("BTC-"):
        return
    group = os.environ.get("BARK_GROUP") or cfg.get("group", "BTC雷达")
    ttl = int(os.environ.get("BARK_TTL") or cfg.get("ttl", 600))
    min_weight = float(os.environ.get("BARK_MIN_WEIGHT") or cfg.get("min_weight", 4.0))
    major_min_weight = float(os.environ.get("BARK_MAJOR_WEIGHT") or max(4.0, min_weight))
    poll_seconds = float(cfg.get("poll_seconds", 30.0))
    cooldown_seconds = float(cfg.get("cooldown_seconds", 1800.0))

    sent_bar_keys: set[tuple[str, int]] = set()
    sent_mss_keys: set[tuple[str, str, int]] = set()
    zone_last_sent: dict[tuple[str, int], float] = {}
    level_state: dict[str, Any] = {}
    q13_state: dict[str, Any] = {"last_code": None, "last_sent": 0.0}

    def _loop() -> None:
        print(
            f"[Bark] BTC monitor active ({inst_id}, major_w={major_min_weight}, 3x5m_w={min_weight}, mss=15m+5m@major, poll={poll_seconds}s)",
            flush=True,
        )
        while True:
            try:
                snap = build_snapshot(inst_id, "15m")
                raw_5m = fetch_okx(f"/api/v5/market/candles?instId={inst_id}&bar=5m&limit=60", ttl=8.0)["data"]
                bars_5m = parse_candles(raw_5m)
                now = time.time()

                # A) Major S/R 3-stage alerts: approaching -> touched -> 5m follow-up
                for title, body in evaluate_major_level_alerts(
                    snap,
                    bars_5m,
                    level_state,
                    now,
                    major_min_weight=major_min_weight,
                    cooldown_seconds=cooldown_seconds,
                ):
                    if send_bark(bark_key, title, body, group=group, ttl=ttl):
                        print(f"[Bark] Sent: {title} | {body}", flush=True)

                # A2) Option A MSS alerts: 15m all-weather + 5m within 0.8% of major S/R
                for title, body in evaluate_mss_alerts(
                    snap,
                    bars_5m,
                    sent_mss_keys,
                    major_min_weight=major_min_weight,
                    near_major_pct=0.008,
                ):
                    if send_bark(bark_key, title, body, group=group, ttl=ttl):
                        print(f"[Bark] Sent: {title} | {body}", flush=True)

                # A3) Quant 1.3 state-transition Bark alerts (hedge trigger / unlock active)
                q13 = snap.get("quant_13") or {}
                q_code = q13.get("code")
                if q_code:
                    prev_code = q13_state["last_code"]
                    if prev_code is None:
                        q13_state["last_code"] = q_code
                    elif q_code != prev_code and (now - float(q13_state["last_sent"])) >= 600.0:
                        px_now = float((snap.get("ticker") or {}).get("last") or 0.0)
                        if q_code == "hedge":
                            q_title = "🔴 BTC 量化1.3 触发全对冲!"
                            q_body = (
                                f"现价 {px_now:.1f} | {q13.get('reason', '')} | "
                                f"{q13.get('action', '')} (1H EMA20={q13.get('e20_1h')}, EMA50={q13.get('e50_1h')})"
                            )
                            if send_bark(bark_key, q_title, q_body, group=group, ttl=ttl):
                                q13_state["last_code"] = q_code
                                q13_state["last_sent"] = now
                                print(f"[Bark] Sent: {q_title} | {q_body}", flush=True)
                        elif q_code == "active" and q13.get("above_both_3x5m"):
                            q_title = "🟢 BTC 量化1.3 解锁开大仓多网"
                            q_body = (
                                f"现价 {px_now:.1f} | {q13.get('reason', '')} | "
                                f"{q13.get('action', '')} (1H EMA20={q13.get('e20_1h')}, EMA50={q13.get('e50_1h')})"
                            )
                            if send_bark(bark_key, q_title, q_body, group=group, ttl=ttl):
                                q13_state["last_code"] = q_code
                                q13_state["last_sent"] = now
                                print(f"[Bark] Sent: {q_title} | {q_body}", flush=True)
                        else:
                            q13_state["last_code"] = q_code

                # B) Confirmed 3*5min clean separation alert
                signals = detect_fresh_3x5m_signals(snap, bars_5m, min_weight=min_weight)
                for sig in signals:
                    d = sig["direction"]
                    lv = sig["level"]
                    bar_ts = sig["bar_ts"]
                    last_px = sig["last_px"]
                    if (d, bar_ts) in sent_bar_keys:
                        continue
                    zone_bucket = int(round(lv["price"] / max(1.0, last_px * 0.0025)))
                    last_t = zone_last_sent.get((d, zone_bucket), 0.0)
                    if (now - last_t) < cooldown_seconds:
                        continue
                    labels = "/".join(lv.get("labels", [])[:2]) or "关键位"
                    strength_cn = "强位" if lv.get("strength") == "strong" else "中位"
                    if d == "down":
                        title = "📉 BTC 3x5m 向下确认"
                        body = (
                            f"现价 {last_px:.1f} | 连续3根5m完全脱离 {lv['price']:.1f}"
                            f"（{labels}·{strength_cn}）下方，注意空头趋势启动"
                        )
                    else:
                        title = "📈 BTC 3x5m 向上确认"
                        body = (
                            f"现价 {last_px:.1f} | 连续3根5m完全脱离 {lv['price']:.1f}"
                            f"（{labels}·{strength_cn}）上方，注意多头趋势启动"
                        )
                    if send_bark(bark_key, title, body, group=group, ttl=ttl):
                        sent_bar_keys.add((d, bar_ts))
                        zone_last_sent[(d, zone_bucket)] = now
                        print(f"[Bark] Sent: {title} | {body}", flush=True)
            except Exception as exc:
                print(f"[Bark] monitor error: {exc}", flush=True)
            time.sleep(poll_seconds)

    t = threading.Thread(target=_loop, name="btc-bark-monitor", daemon=True)
    t.start()


def main() -> int:
    parser = argparse.ArgumentParser(description="OKX Real-time S/R & Liquidation Radar")
    parser.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8766")))
    args = parser.parse_args()
    multi_liq.AGGREGATOR.start()
    start_btc_bark_monitor()
    us_stock_monitor.start_monitor()
    try:
        import kkgun3_eth_bot
        kkgun3_eth_bot.start_background_bot()
    except Exception as exc:
        print(f"[Kkgun3Bot] init error: {exc}", flush=True)
    server = create_server(args.host, args.port)
    print(f"OKX Live Radar running at http://{args.host}:{args.port}", flush=True)
    server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
