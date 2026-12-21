#!/usr/bin/env python3
"""24/7 OKX US Stock 1H EMA50 & 4H EMA20 ATR-Adaptive Bark Monitor.

Monitors the 26 backtest-passing high-liquidity US stocks/ETFs (15 A-tier + 11 core B-tier)
using OKX public market APIs (100% stdlib Python, zero external dependencies).

Strategy rules:
  - Closed-bar levels: 1H EMA50 and 4H EMA20 (recomputed every 10 minutes).
  - ATR-adaptive TP/SL from closed 1H ATR(14) %:
      tp_pct = clamp(1.2 * atr_1h_pct, 0.45%, 3.50%)
      sl_pct = clamp(1.8 * atr_1h_pct, 0.70%, 5.00%)
      grid_step_pct = (sl_pct * 0.80) / 3.0  (4 bands in 1:2:3:6 ratio across [0 .. 0.80*sl_pct])
  - Trigger (polled every 45s via single bulk SWAP tickers call):
      * Fresh approach from >= sep away (sep = max(0.25%, 0.35*atr_1h_pct)) into touch_band
        (max(0.20%, 0.35*atr_1h_pct)) or crossed level within 0.5*sl_pct.
      * ADX(14) >= 25 counter-trend filter: skip counter-trend alerts against 4H EMA50.
      * Per-(symbol, level_name) cooldown: 3600s.
  - Sends Bark push notifications (group="美股雷达") reading BARK_KEY from environment.
"""

from __future__ import annotations

import concurrent.futures
import datetime as dt
import json
import os
import threading
import time
import urllib.parse
import urllib.request
from typing import Any, Callable

# 26 backtest-passing high-liquidity US stocks/ETFs
US_STOCK_WATCHLIST: list[tuple[str, str]] = [
    # A-Tier (15): ATR 1-2-3-6 win rate >= 75% and net return >= +2%
    ("INTC", "A"),
    ("KORU", "A"),
    ("SOXS", "A"),
    ("MSTR", "A"),
    ("SNXX", "A"),
    ("TSLA", "A"),
    ("EWY", "A"),
    ("BMNR", "A"),
    ("LITE", "A"),
    ("MSTU", "A"),
    ("TSM", "A"),
    ("AXTI", "A"),
    ("AMZN", "A"),
    ("UVXY", "A"),
    ("ASML", "A"),
    # Core B-Tier (11): high-liquidity popular stocks/ETFs with positive ATR rebound expectancy
    ("SOXL", "B"),
    ("NVDA", "B"),
    ("QQQ", "B"),
    ("AMD", "B"),
    ("AAPL", "B"),
    ("AVGO", "B"),
    ("SQQQ", "B"),
    ("ORCL", "B"),
    ("COIN", "B"),
    ("HOOD", "B"),
    ("PLTR", "B"),
]

WATCHLIST_MAP: dict[str, str] = {f"{sym}-USDT-SWAP": tier for sym, tier in US_STOCK_WATCHLIST}


def _calc_ema(vals: list[float], n: int) -> list[float]:
    if not vals:
        return []
    k = 2.0 / (n + 1.0)
    out = [vals[0]]
    for v in vals[1:]:
        out.append(v * k + out[-1] * (1.0 - k))
    return out


def _calc_atr(bars: list[dict[str, float]], n: int = 14) -> float:
    if len(bars) < n + 1:
        return 0.0
    trs: list[float] = []
    for i in range(1, len(bars)):
        h, l, pc = bars[i]["h"], bars[i]["l"], bars[i - 1]["c"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    if len(trs) < n:
        return sum(trs) / len(trs) if trs else 0.0
    a = sum(trs[:n]) / n
    for tr in trs[n:]:
        a = (a * (n - 1) + tr) / n
    return a


def _calc_adx(bars: list[dict[str, float]], n: int = 14) -> float:
    if len(bars) < n * 2 + 2:
        return 20.0
    tr_l, pdm_l, mdm_l = [0.0], [0.0], [0.0]
    for i in range(1, len(bars)):
        h, l, pc = bars[i]["h"], bars[i]["l"], bars[i - 1]["c"]
        ph, pl = bars[i - 1]["h"], bars[i - 1]["l"]
        tr_l.append(max(h - l, abs(h - pc), abs(l - pc)))
        up, dn = h - ph, pl - l
        pdm_l.append(up if (up > dn and up > 0) else 0.0)
        mdm_l.append(dn if (dn > up and dn > 0) else 0.0)
    atr_s = sum(tr_l[1 : n + 1])
    pdm_s = sum(pdm_l[1 : n + 1])
    mdm_s = sum(mdm_l[1 : n + 1])
    dxs: list[float] = []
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


def _parse_candles(raw_rows: list[list[str]]) -> list[dict[str, float]]:
    out: list[dict[str, float]] = []
    for r in reversed(raw_rows):
        out.append({
            "ts": int(r[0]),
            "o": float(r[1]),
            "h": float(r[2]),
            "l": float(r[3]),
            "c": float(r[4]),
            "v": float(r[5]),
        })
    return out


def compute_atr_params(atr_1h_pct: float) -> tuple[float, float, float]:
    """Return (tp_pct, sl_pct, grid_step_pct) as decimal fractions."""
    tp_pct = max(0.0045, min(0.035, 1.2 * atr_1h_pct))
    sl_pct = max(0.0070, min(0.050, 1.8 * atr_1h_pct))
    grid_step_pct = (sl_pct * 0.80) / 3.0
    return tp_pct, sl_pct, grid_step_pct


def _fetch_okx_json(path: str, retries: int = 3) -> list[Any]:
    url = f"https://www.okx.com{path}"
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "okx-radar/1.0"})
            with urllib.request.urlopen(req, timeout=12) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            if data.get("code") == "0":
                return data.get("data") or []
            if data.get("code") == "50011":  # OKX rate limit
                time.sleep(0.6 * (attempt + 1))
                continue
            return []
        except Exception:
            time.sleep(0.4 * (attempt + 1))
    return []


def _default_send_bark(bark_key: str, title: str, body: str, group: str = "美股雷达", ttl: int = 600) -> bool:
    t_enc = urllib.parse.quote(title, safe="")
    b_enc = urllib.parse.quote(body, safe="")
    g_enc = urllib.parse.quote(group, safe="")
    url = f"https://api.day.app/{bark_key}/{t_enc}/{b_enc}?group={g_enc}&ttl={int(ttl)}"
    req = urllib.request.Request(url, headers={"User-Agent": "okx-radar/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status == 200
    except Exception as exc:
        print(f"[USStock] Bark send failed: {exc}", flush=True)
        return False


def _fmt_px(val: float) -> str:
    if val >= 100:
        return f"{val:.2f}"
    if val >= 10:
        return f"{val:.2f}"
    return f"{val:.3f}"


class UsStockMonitor:
    """Thread-safe 26-stock 1H EMA50 & 4H EMA20 ATR-adaptive monitor."""

    def __init__(
        self,
        level_refresh_seconds: float = 600.0,
        poll_seconds: float = 45.0,
        cooldown_seconds: float = 3600.0,
        send_bark_fn: Callable[..., bool] | None = None,
    ) -> None:
        self.level_refresh_seconds = level_refresh_seconds
        self.poll_seconds = poll_seconds
        self.cooldown_seconds = cooldown_seconds
        self._send_bark_fn = send_bark_fn or _default_send_bark

        self._lock = threading.Lock()
        self._levels: dict[str, dict[str, Any]] = {}
        self._tickers: dict[str, dict[str, float]] = {}
        self._cooldowns: dict[tuple[str, str], float] = {}
        self._recent_alerts: list[dict[str, Any]] = []
        self._updated_at: str = ""
        self._levels_updated_at: str = ""
        self._started = False

    def _fetch_one_level(self, sym: str, tier: str) -> tuple[str, dict[str, Any] | None]:
        inst_id = f"{sym}-USDT-SWAP"
        raw_1h = _fetch_okx_json(f"/api/v5/market/candles?instId={inst_id}&bar=1H&limit=120")
        raw_4h = _fetch_okx_json(f"/api/v5/market/candles?instId={inst_id}&bar=4H&limit=80")
        if len(raw_1h) < 55 or len(raw_4h) < 25:
            return sym, None

        bars_1h = _parse_candles(raw_1h)
        bars_4h = _parse_candles(raw_4h)
        # Use closed bars only
        c_1h = bars_1h[:-1] if len(bars_1h) > 52 else bars_1h
        c_4h = bars_4h[:-1] if len(bars_4h) > 22 else bars_4h
        closes_1h = [b["c"] for b in c_1h]
        closes_4h = [b["c"] for b in c_4h]

        prev_1h_close = closes_1h[-1]
        if prev_1h_close <= 0:
            return sym, None

        e50_1h = _calc_ema(closes_1h, 50)[-1]
        atr_1h = _calc_atr(c_1h, 14)
        atr_1h_pct = (atr_1h / prev_1h_close) if prev_1h_close > 0 else 0.005
        adx_1h = _calc_adx(c_1h, 14)
        e20_4h = _calc_ema(closes_4h, 20)[-1]
        e50_4h = _calc_ema(closes_4h, 50)[-1] if len(closes_4h) >= 50 else e20_4h
        tp_pct, sl_pct, grid_step_pct = compute_atr_params(atr_1h_pct)

        # Tiny pause per worker task to avoid OKX burst rate limits
        time.sleep(0.08)
        return sym, {
            "sym": sym,
            "instId": inst_id,
            "tier": tier,
            "prev_1h_close": prev_1h_close,
            "e50_1h": e50_1h,
            "e20_4h": e20_4h,
            "e50_4h": e50_4h,
            "atr_1h_pct": atr_1h_pct,
            "adx_1h": adx_1h,
            "tp_pct": tp_pct,
            "sl_pct": sl_pct,
            "grid_step_pct": grid_step_pct,
        }

    def refresh_levels_once(self) -> int:
        loaded: dict[str, dict[str, Any]] = {}
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            futs = [ex.submit(self._fetch_one_level, sym, tier) for sym, tier in US_STOCK_WATCHLIST]
            for f in concurrent.futures.as_completed(futs):
                try:
                    sym, info = f.result(timeout=25)
                    if info:
                        loaded[sym] = info
                except Exception:
                    pass
        now_str = dt.datetime.now().strftime("%H:%M:%S")
        with self._lock:
            for sym, info in loaded.items():
                self._levels[sym] = info
            if loaded:
                self._levels_updated_at = now_str
        return len(loaded)

    def evaluate_symbol(
        self,
        info: dict[str, Any],
        last_px: float,
        now: float,
        bark_key: str = "",
        group: str = "美股雷达",
        ttl: int = 600,
        send_alerts: bool = True,
    ) -> list[dict[str, Any]]:
        """Evaluate 1H EMA50 and 4H EMA20 alerts for one symbol. Pure enough for unit tests."""
        if last_px <= 0:
            return []
        sym = info["sym"]
        tier = info["tier"]
        prev_c = float(info["prev_1h_close"])
        e50_4h = float(info.get("e50_4h") or 0.0)
        atr_pct = float(info["atr_1h_pct"])
        adx = float(info["adx_1h"])
        tp_pct = float(info["tp_pct"])
        sl_pct = float(info["sl_pct"])
        grid_step_pct = float(info["grid_step_pct"])

        sep = max(0.0025, 0.35 * atr_pct)
        touch_band = max(0.0020, 0.35 * atr_pct)
        max_cross = 0.5 * sl_pct

        triggered: list[dict[str, Any]] = []
        for lv_name, lv_raw in (("1H EMA50", info.get("e50_1h")), ("4H EMA20", info.get("e20_4h"))):
            lv = float(lv_raw or 0.0)
            if lv <= 0:
                continue
            prev_dist_rel = abs(prev_c - lv) / lv
            if prev_dist_rel < sep:
                continue

            cur_dist_rel = abs(last_px - lv) / lv
            crossed = (prev_c < lv <= last_px) or (prev_c > lv >= last_px)
            hit = (cur_dist_rel <= touch_band) or (crossed and cur_dist_rel <= max_cross)
            if not hit:
                continue

            side = "short" if prev_c < lv else "long"
            with_trend = (
                (side == "short" and e50_4h > 0 and last_px < e50_4h)
                or (side == "long" and e50_4h > 0 and last_px > e50_4h)
            )
            # Strong directional trend guard: suppress counter-trend alerts when ADX >= 25
            if adx >= 25.0 and not with_trend:
                continue

            cd_key = (sym, lv_name)
            with self._lock:
                last_sent = self._cooldowns.get(cd_key)
                if last_sent is not None and (now - last_sent) < self.cooldown_seconds:
                    continue

            if side == "short":
                tp_px = lv * (1.0 - tp_pct)
                sl_px = lv * (1.0 + sl_pct)
                emoji = "📉"
                side_cn = "空"
            else:
                tp_px = lv * (1.0 + tp_pct)
                sl_px = lv * (1.0 - sl_pct)
                emoji = "📈"
                side_cn = "多"

            trend_tag = "顺势" if with_trend else "震荡"
            title = f"{emoji} 美股触及{lv_name} · {sym} ({side_cn})"
            body = (
                f"现价 {_fmt_px(last_px)} 触及 {_fmt_px(lv)} ({tier}级) | "
                f"ADX={adx:.0f}·{trend_tag} ATR={atr_pct*100:.2f}%\n"
                f"1236步长 {grid_step_pct*100:.2f}% | "
                f"止盈 {_fmt_px(tp_px)} ({tp_pct*100:.2f}%) | "
                f"硬止损 {_fmt_px(sl_px)} ({sl_pct*100:.2f}%)"
            )

            sent_ok = True
            if send_alerts and bark_key:
                sent_ok = self._send_bark_fn(bark_key, title, body, group=group, ttl=ttl)

            if sent_ok:
                rec = {
                    "ts": dt.datetime.fromtimestamp(now).strftime("%m-%d %H:%M:%S"),
                    "sym": sym,
                    "tier": tier,
                    "level_name": lv_name,
                    "level_px": round(lv, 4),
                    "side": side,
                    "last_px": round(last_px, 4),
                    "tp_px": round(tp_px, 4),
                    "sl_px": round(sl_px, 4),
                    "title": title,
                    "body": body,
                }
                with self._lock:
                    self._cooldowns[cd_key] = now
                    self._recent_alerts.insert(0, rec)
                    self._recent_alerts = self._recent_alerts[:30]
                triggered.append(rec)
        return triggered

    def poll_tickers_once(
        self,
        bark_key: str = "",
        group: str = "美股雷达",
        ttl: int = 600,
        send_alerts: bool = True,
    ) -> list[dict[str, Any]]:
        rows = _fetch_okx_json("/api/v5/market/tickers?instType=SWAP")
        if not rows:
            return []
        now = time.time()
        now_str = dt.datetime.now().strftime("%H:%M:%S")
        updates: dict[str, dict[str, float]] = {}
        for t in rows:
            iid = t.get("instId", "")
            if iid not in WATCHLIST_MAP:
                continue
            sym = iid.split("-")[0]
            last_px = float(t.get("last") or 0.0)
            open24 = float(t.get("open24h") or 0.0)
            chg24 = ((last_px - open24) / open24 * 100.0) if open24 > 0 else 0.0
            updates[sym] = {"last": last_px, "chg24_pct": round(chg24, 2)}

        with self._lock:
            self._tickers.update(updates)
            self._updated_at = now_str
            level_items = list(self._levels.items())

        all_triggered: list[dict[str, Any]] = []
        for sym, info in level_items:
            tk = updates.get(sym)
            if not tk or tk["last"] <= 0:
                continue
            all_triggered.extend(
                self.evaluate_symbol(
                    info,
                    tk["last"],
                    now,
                    bark_key=bark_key,
                    group=group,
                    ttl=ttl,
                    send_alerts=send_alerts,
                )
            )
        return all_triggered

    def get_snapshot(self) -> dict[str, Any]:
        with self._lock:
            items: list[dict[str, Any]] = []
            for sym, tier in US_STOCK_WATCHLIST:
                info = self._levels.get(sym)
                tk = self._tickers.get(sym)
                if not info:
                    continue
                last_px = tk["last"] if tk and tk["last"] > 0 else info["prev_1h_close"]
                chg24 = tk["chg24_pct"] if tk else 0.0
                e50 = info["e50_1h"]
                e20 = info["e20_4h"]
                d50 = ((last_px - e50) / e50 * 100.0) if e50 > 0 else 99.0
                d20 = ((last_px - e20) / e20 * 100.0) if e20 > 0 else 99.0
                if abs(d50) <= abs(d20):
                    near_lbl, near_dist = "1H EMA50", d50
                else:
                    near_lbl, near_dist = "4H EMA20", d20
                items.append({
                    "sym": sym,
                    "instId": info["instId"],
                    "tier": tier,
                    "last": round(last_px, 3 if last_px < 10 else 2),
                    "chg24_pct": chg24,
                    "e50_1h": round(e50, 3 if e50 < 10 else 2),
                    "e20_4h": round(e20, 3 if e20 < 10 else 2),
                    "d50_pct": round(d50, 2),
                    "d20_pct": round(d20, 2),
                    "atr_pct": round(info["atr_1h_pct"] * 100.0, 2),
                    "adx": round(info["adx_1h"], 1),
                    "adx_ok": info["adx_1h"] < 25.0,
                    "tp_pct": round(info["tp_pct"] * 100.0, 2),
                    "sl_pct": round(info["sl_pct"] * 100.0, 2),
                    "grid_step_pct": round(info["grid_step_pct"] * 100.0, 2),
                    "nearest_label": near_lbl,
                    "nearest_dist_pct": round(near_dist, 2),
                })
            items.sort(key=lambda x: abs(x["nearest_dist_pct"]))
            return {
                "updated_at": self._updated_at or self._levels_updated_at or "--",
                "levels_updated_at": self._levels_updated_at or "--",
                "watchlist_count": len(US_STOCK_WATCHLIST),
                "ready_count": len(items),
                "items": items,
                "recent_alerts": list(self._recent_alerts),
            }

    def start(self, bark_key: str = "", group: str = "美股雷达", ttl: int = 600, send_alerts: bool = True) -> None:
        if self._started:
            return
        self._started = True

        def _loop() -> None:
            print(
                f"[USStock] monitor started ({len(US_STOCK_WATCHLIST)} stocks, bark={'on' if (send_alerts and bark_key) else 'off'}, group={group})",
                flush=True,
            )
            last_refresh = 0.0
            while True:
                now = time.time()
                try:
                    if (now - last_refresh) >= self.level_refresh_seconds or not self._levels:
                        n = self.refresh_levels_once()
                        last_refresh = time.time()
                        print(f"[USStock] refreshed levels: {n}/{len(US_STOCK_WATCHLIST)}", flush=True)
                    alerts = self.poll_tickers_once(
                        bark_key=bark_key,
                        group=group,
                        ttl=ttl,
                        send_alerts=send_alerts,
                    )
                    for a in alerts:
                        print(f"[USStock] Alert: {a['title']} | {a['body']}", flush=True)
                except Exception as exc:
                    print(f"[USStock] loop error: {exc}", flush=True)
                time.sleep(self.poll_seconds)

        t = threading.Thread(target=_loop, name="us-stock-bark-monitor", daemon=True)
        t.start()


MONITOR = UsStockMonitor()


def start_monitor() -> None:
    enabled = os.environ.get("US_STOCK_BARK_ENABLED", "1").strip() in ("1", "true", "TRUE", "yes")
    bark_key = (os.environ.get("BARK_KEY") or "").strip()
    group = os.environ.get("US_STOCK_BARK_GROUP") or "美股雷达"
    ttl = int(os.environ.get("BARK_TTL") or 600)
    MONITOR.start(bark_key=bark_key, group=group, ttl=ttl, send_alerts=enabled)
