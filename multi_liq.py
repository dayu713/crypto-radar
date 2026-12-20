#!/usr/bin/env python3
"""Multi-exchange real-time liquidation aggregator (Binance, Bybit, Gate.io, HTX + OKX merge).

100% stdlib Python (no external websockets dependency). Respects macOS/system HTTP proxy
for WebSocket TLS tunnels (HTTP CONNECT) and REST polling.
"""

from __future__ import annotations

import base64
import concurrent.futures
import datetime as dt
import json
import os
import socket
import ssl
import struct
import threading
import time
import urllib.parse
import urllib.request
from typing import Any

TRACKED_COINS = ("BTC", "ETH", "SOL")
RETENTION_MS = 65 * 60 * 1000  # Keep 65 minutes of events in memory

GATE_MULTIPLIERS = {
    "BTC_USDT": 0.0001,
    "ETH_USDT": 0.01,
    "SOL_USDT": 1.0,
}

SYMBOL_TO_COIN = {
    "BTCUSDT": "BTC",
    "BTCUSDC": "BTC",
    "BTCUSD_PERP": "BTC",
    "ETHUSDT": "ETH",
    "ETHUSDC": "ETH",
    "ETHUSD_PERP": "ETH",
    "SOLUSDT": "SOL",
    "SOLUSDC": "SOL",
    "SOLUSD_PERP": "SOL",
}


class MinimalWS:
    """Minimal RFC-6455 TLS WebSocket client with system HTTP CONNECT proxy support."""

    def __init__(self, wss_url: str, timeout: float = 15.0) -> None:
        self.wss_url = wss_url
        self.timeout = timeout
        self.sock: ssl.SSLSocket | None = None
        self.buf = bytearray()

    def connect(self) -> None:
        u = urllib.parse.urlparse(self.wss_url)
        host = u.hostname or ""
        port = u.port or 443
        path = (u.path or "/") + (f"?{u.query}" if u.query else "")

        proxy = urllib.request.getproxies().get("https") or urllib.request.getproxies().get("http")
        if proxy:
            pu = urllib.parse.urlparse(proxy)
            raw = socket.create_connection((pu.hostname, pu.port), timeout=self.timeout)
            raw.sendall(f"CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n\r\n".encode())
            hdr = b""
            while b"\r\n\r\n" not in hdr:
                chunk = raw.recv(4096)
                if not chunk:
                    raw.close()
                    raise RuntimeError("Proxy closed during CONNECT")
                hdr += chunk
            if b"200" not in hdr.split(b"\r\n")[0]:
                raw.close()
                raise RuntimeError(f"Proxy CONNECT failed: {hdr[:120]!r}")
        else:
            raw = socket.create_connection((host, port), timeout=self.timeout)

        ctx = ssl.create_default_context()
        ssock = ctx.wrap_socket(raw, server_hostname=host)
        ssock.settimeout(self.timeout)
        key = base64.b64encode(os.urandom(16)).decode()
        hs = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n"
            f"User-Agent: okx-radar/1.0\r\n\r\n"
        )
        ssock.sendall(hs.encode())
        rbuf = b""
        while b"\r\n\r\n" not in rbuf:
            chunk = ssock.recv(4096)
            if not chunk:
                ssock.close()
                raise RuntimeError("WS closed during handshake")
            rbuf += chunk
        if b"101" not in rbuf.split(b"\r\n")[0]:
            ssock.close()
            raise RuntimeError(f"WS handshake failed: {rbuf[:120]!r}")
        self.sock = ssock
        self.buf = bytearray(rbuf.split(b"\r\n\r\n", 1)[1])

    def _send_frame(self, opcode: int, payload: bytes) -> None:
        if not self.sock:
            return
        mask = os.urandom(4)
        header = bytearray([0x80 | (opcode & 0x0F)])
        n = len(payload)
        if n < 126:
            header.append(0x80 | n)
        elif n < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", n))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", n))
        header.extend(mask)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(bytes(header) + masked)

    def send_text(self, text: str) -> None:
        self._send_frame(0x1, text.encode("utf-8"))

    def send_pong(self, payload: bytes = b"") -> None:
        self._send_frame(0xA, payload)

    def _read_exact(self, n: int) -> bytes:
        assert self.sock is not None
        while len(self.buf) < n:
            chunk = self.sock.recv(8192)
            if not chunk:
                raise EOFError("WS connection closed")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def recv_message(self) -> tuple[int, bytes]:
        """Receive one complete frame (automatically responds to PING)."""
        while True:
            b1, b2 = self._read_exact(2)
            opcode = b1 & 0x0F
            masked = b2 & 0x80
            length = b2 & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._read_exact(8))[0]
            mask_key = self._read_exact(4) if masked else None
            data = self._read_exact(length)
            if mask_key:
                data = bytes(b ^ mask_key[i % 4] for i, b in enumerate(data))
            if opcode == 0x9:  # PING
                self.send_pong(data)
                continue
            if opcode == 0xA:  # PONG
                continue
            return opcode, data

    def close(self) -> None:
        if self.sock:
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None


class MultiLiqAggregator:
    """Thread-safe 5-exchange liquidation aggregator."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._events: dict[str, dict[str, dict[str, Any]]] = {c: {} for c in TRACKED_COINS}
        self._status: dict[str, dict[str, Any]] = {
            "BN": {"ok": False, "last_ts": 0.0, "count": 0},
            "OKX": {"ok": True, "last_ts": 0.0, "count": 0},
            "BYB": {"ok": False, "last_ts": 0.0, "count": 0},
            "GATE": {"ok": False, "last_ts": 0.0, "count": 0},
            "HTX": {"ok": False, "last_ts": 0.0, "count": 0},
        }
        self._started = False

    def _add_event(self, ex: str, coin: str, side: str, price: float, usd: float, ts_ms: int, uid: str) -> None:
        if coin not in self._events or side not in ("long", "short") or usd <= 0:
            return
        now_ms = int(time.time() * 1000)
        if now_ms - ts_ms > RETENTION_MS:
            return
        with self._lock:
            bucket = self._events[coin]
            if uid not in bucket:
                bucket[uid] = {
                    "ex": ex,
                    "side": side,
                    "price": price,
                    "usd": usd,
                    "ts_ms": ts_ms,
                }
                self._status[ex]["count"] += 1
            self._status[ex]["ok"] = True
            self._status[ex]["last_ts"] = time.time()

    def _prune_locked(self, coin: str, now_ms: int) -> None:
        cutoff = now_ms - RETENTION_MS
        bucket = self._events[coin]
        stale = [k for k, v in bucket.items() if v["ts_ms"] < cutoff]
        for k in stale:
            del bucket[k]

    def ingest_okx(self, coin: str, okx_rows: list[dict[str, Any]]) -> None:
        for r in okx_rows:
            uid = f"OKX:{r['ts_ms']}:{r['side']}:{r['price']}:{round(r['usd'], 2)}"
            self._add_event("OKX", coin, r["side"], r["price"], r["usd"], r["ts_ms"], uid)
        with self._lock:
            self._status["OKX"]["ok"] = True
            self._status["OKX"]["last_ts"] = time.time()

    def get_summary(self, coin: str) -> dict[str, Any]:
        coin = coin.upper()
        if coin not in self._events:
            coin = "BTC"
        now_ms = int(time.time() * 1000)
        with self._lock:
            self._prune_locked(coin, now_ms)
            rows = list(self._events[coin].values())
            feeds = {k: {"ok": v["ok"], "count": v["count"]} for k, v in self._status.items()}

        rows.sort(key=lambda x: x["ts_ms"], reverse=True)
        stats = {
            "m5": {"long": 0.0, "short": 0.0},
            "m15": {"long": 0.0, "short": 0.0},
            "h1": {"long": 0.0, "short": 0.0},
        }
        ex_h1: dict[str, float] = {}
        recent = []
        whales_h1 = 0
        max_single = 0.0

        for r in rows:
            age_m = (now_ms - r["ts_ms"]) / 60_000.0
            side = r["side"]
            usd = r["usd"]
            if age_m <= 5.0:
                stats["m5"][side] += usd
            if age_m <= 15.0:
                stats["m15"][side] += usd
            if age_m <= 60.0:
                stats["h1"][side] += usd
                ex_h1[r["ex"]] = ex_h1.get(r["ex"], 0.0) + usd
                if usd >= 50_000:
                    whales_h1 += 1
                if usd > max_single:
                    max_single = usd
            if len(recent) < 60:
                recent.append(
                    {
                        "ex": r["ex"],
                        "time": dt.datetime.fromtimestamp(r["ts_ms"] / 1000.0).strftime("%H:%M:%S"),
                        "side": side,
                        "price": r["price"],
                        "usd": round(usd, 0),
                    }
                )

        m5_l, m5_s = stats["m5"]["long"], stats["m5"]["short"]
        m15_l, m15_s = stats["m15"]["long"], stats["m15"]["short"]
        h1_l, h1_s = stats["h1"]["long"], stats["h1"]["short"]

        # Aggregated 5-exchange thresholds
        if m5_l >= 1_500_000:
            liq_status, liq_code = "全网多头连环爆仓踩踏中 · 勿急接飞刀", "flush_long"
        elif m5_s >= 1_500_000:
            liq_status, liq_code = "全网空头连环爆仓逼空中 · 勿急摸顶", "flush_short"
        elif (h1_l >= 2_500_000 and m5_l < 200_000) or (m15_l >= 1_000_000 and m5_l < 120_000):
            liq_status, liq_code = "全网多单大爆仓刚出清 · 留意支撑位反抽", "exhaust_long"
        elif (h1_s >= 2_500_000 and m5_s < 200_000) or (m15_s >= 1_000_000 and m5_s < 120_000):
            liq_status, liq_code = "全网空单大爆仓刚出清 · 留意压力位回落", "exhaust_short"
        else:
            liq_status, liq_code = "全网爆仓流平稳 · 正常技术结构主导", "calm"

        return {
            "status": liq_status,
            "code": liq_code,
            "m5": {"long": round(m5_l), "short": round(m5_s)},
            "m15": {"long": round(m15_l), "short": round(m15_s)},
            "h1": {"long": round(h1_l), "short": round(h1_s)},
            "whales_h1": whales_h1,
            "max_single_h1": round(max_single),
            "feeds": feeds,
            "ex_h1": {k: round(v) for k, v in ex_h1.items()},
            "recent": recent,
        }

    def _run_binance_ws(self) -> None:
        url = "wss://fstream.binance.com/ws/!forceOrder@arr"
        while True:
            ws = MinimalWS(url, timeout=30.0)
            try:
                ws.connect()
                with self._lock:
                    self._status["BN"]["ok"] = True
                    self._status["BN"]["last_ts"] = time.time()
                while True:
                    try:
                        op, data = ws.recv_message()
                    except socket.timeout:
                        # Quiet market is normal; send unsolicited pong keepalive
                        ws.send_pong(b"")
                        continue
                    if op == 0x8:
                        break
                    if op != 0x1:
                        continue
                    msg = json.loads(data.decode("utf-8", "ignore"))
                    o = msg.get("o") if isinstance(msg, dict) else None
                    if not o:
                        continue
                    sym = o.get("s", "")
                    coin = SYMBOL_TO_COIN.get(sym)
                    if not coin:
                        continue
                    # Binance forceOrder: S="SELL" closes a LONG -> long liquidated
                    side = "long" if o.get("S") == "SELL" else "short"
                    px = float(o.get("ap") or o.get("p") or 0)
                    qty = float(o.get("l") or o.get("q") or 0)
                    usd = px * qty
                    ts_ms = int(o.get("T") or msg.get("E") or time.time() * 1000)
                    uid = f"BN:{sym}:{ts_ms}:{side}:{px}:{qty}"
                    self._add_event("BN", coin, side, px, usd, ts_ms, uid)
            except Exception:
                with self._lock:
                    self._status["BN"]["ok"] = False
            finally:
                ws.close()
            time.sleep(3.0)

    def _run_bybit_ws(self) -> None:
        url = "wss://stream.bybit.com/v5/public/linear"
        sub = json.dumps(
            {
                "op": "subscribe",
                "args": ["allLiquidation.BTCUSDT", "allLiquidation.ETHUSDT", "allLiquidation.SOLUSDT"],
            }
        )
        while True:
            ws = MinimalWS(url, timeout=20.0)
            try:
                ws.connect()
                ws.send_text(sub)
                with self._lock:
                    self._status["BYB"]["ok"] = True
                    self._status["BYB"]["last_ts"] = time.time()
                last_ping = time.time()
                while True:
                    if time.time() - last_ping >= 18.0:
                        ws.send_text('{"op":"ping"}')
                        last_ping = time.time()
                    try:
                        op, data = ws.recv_message()
                    except socket.timeout:
                        ws.send_text('{"op":"ping"}')
                        last_ping = time.time()
                        continue
                    if op == 0x8:
                        break
                    if op != 0x1:
                        continue
                    msg = json.loads(data.decode("utf-8", "ignore"))
                    items = msg.get("data")
                    if not isinstance(items, list):
                        continue
                    for it in items:
                        sym = it.get("s", "")
                        coin = SYMBOL_TO_COIN.get(sym)
                        if not coin:
                            continue
                        # Bybit V5 allLiquidation: S="Buy" = Long liquidated, S="Sell" = Short liquidated
                        side = "long" if it.get("S") == "Buy" else "short"
                        px = float(it.get("p") or 0)
                        qty = float(it.get("v") or 0)
                        usd = px * qty
                        ts_ms = int(it.get("T") or time.time() * 1000)
                        uid = f"BYB:{sym}:{ts_ms}:{side}:{px}:{qty}"
                        self._add_event("BYB", coin, side, px, usd, ts_ms, uid)
            except Exception:
                with self._lock:
                    self._status["BYB"]["ok"] = False
            finally:
                ws.close()
            time.sleep(3.0)

    def _poll_gate_htx(self) -> None:
        while True:
            # 1) Gate.io USDT futures liquidations
            gate_any = False
            for contract, mult in GATE_MULTIPLIERS.items():
                coin = contract.split("_")[0]
                try:
                    req = urllib.request.Request(
                        f"https://api.gateio.ws/api/v4/futures/usdt/liq_orders?contract={contract}&limit=100",
                        headers={"User-Agent": "okx-radar/1.0"},
                    )
                    with urllib.request.urlopen(req, timeout=8) as r:
                        rows = json.loads(r.read().decode("utf-8"))
                    gate_any = True
                    for d in rows:
                        sz = int(d.get("size", 0))
                        if sz == 0:
                            continue
                        # Gate.io: negative size = sell order closing a liquidated long
                        side = "long" if sz < 0 else "short"
                        px = float(d.get("fill_price") or d.get("order_price") or 0)
                        usd = abs(sz) * mult * px
                        ts_ms = int(float(d.get("time", 0)) * 1000)
                        uid = f"GATE:{contract}:{ts_ms}:{sz}:{px}"
                        self._add_event("GATE", coin, side, px, usd, ts_ms, uid)
                except Exception:
                    pass
            with self._lock:
                self._status["GATE"]["ok"] = gate_any
                if gate_any:
                    self._status["GATE"]["last_ts"] = time.time()

            # 2) HTX USDT linear swap liquidations
            htx_any = False
            for coin in TRACKED_COINS:
                try:
                    req = urllib.request.Request(
                        f"https://api.hbdm.com/linear-swap-api/v3/swap_liquidation_orders?contract={coin}-USDT&trade_type=0",
                        headers={"User-Agent": "okx-radar/1.0"},
                    )
                    with urllib.request.urlopen(req, timeout=8) as r:
                        body = json.loads(r.read().decode("utf-8"))
                    rows = body.get("data") or []
                    htx_any = True
                    for d in rows:
                        direction = d.get("direction", "")
                        if direction not in ("sell", "buy"):
                            continue
                        side = "long" if direction == "sell" else "short"
                        px = float(d.get("price") or 0)
                        usd = float(d.get("trade_turnover") or 0)
                        ts_ms = int(d.get("created_at") or 0)
                        qid = d.get("query_id") or f"{ts_ms}:{px}:{usd}"
                        uid = f"HTX:{coin}:{qid}"
                        self._add_event("HTX", coin, side, px, usd, ts_ms, uid)
                except Exception:
                    pass
            with self._lock:
                self._status["HTX"]["ok"] = htx_any
                if htx_any:
                    self._status["HTX"]["last_ts"] = time.time()

            time.sleep(15.0)

    def start(self) -> None:
        if self._started:
            return
        self._started = True
        for name, target in (
            ("liq-binance-ws", self._run_binance_ws),
            ("liq-bybit-ws", self._run_bybit_ws),
            ("liq-gate-htx-rest", self._poll_gate_htx),
        ):
            t = threading.Thread(target=target, name=name, daemon=True)
            t.start()


AGGREGATOR = MultiLiqAggregator()

_WALL_CACHE_LOCK = threading.Lock()
_WALL_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}

_WALL_SPEC = {
    "BTC": {"bn": "BTCUSDT", "okx": "BTC-USDT-SWAP", "okx_mult": 0.01, "byb": "BTCUSDT", "gate": "BTC_USDT", "gate_mult": 0.0001, "gate_iv": "10", "step": 25.0},
    "ETH": {"bn": "ETHUSDT", "okx": "ETH-USDT-SWAP", "okx_mult": 0.1,  "byb": "ETHUSDT", "gate": "ETH_USDT", "gate_mult": 0.01,   "gate_iv": "1",  "step": 2.0},
    "SOL": {"bn": "SOLUSDT", "okx": "SOL-USDT-SWAP", "okx_mult": 1.0,  "byb": "SOLUSDT", "gate": "SOL_USDT", "gate_mult": 1.0,    "gate_iv": "0.1","step": 0.2},
}


def _http_get_json(url: str, timeout: float = 6.0) -> Any:
    req = urllib.request.Request(url, headers={"User-Agent": "okx-radar/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def fetch_orderbook_walls(coin: str, last_px: float, ttl: float = 10.0) -> dict[str, Any]:
    """Fetch & aggregate large limit-order walls across BN, OKX, BYB, and GATE."""
    coin = coin.upper()
    if coin not in _WALL_SPEC:
        coin = "BTC"
    now = time.time()
    with _WALL_CACHE_LOCK:
        hit = _WALL_CACHE.get(coin)
        if hit and (now - hit[0]) < ttl:
            return hit[1]

    spec = _WALL_SPEC[coin]
    step = spec["step"]
    asks_b: dict[float, dict[str, Any]] = {}
    bids_b: dict[float, dict[str, Any]] = {}
    ex_ok = {"BN": False, "OKX": False, "BYB": False, "GATE": False}

    def _add(book: dict[float, dict[str, Any]], px: float, usd: float, ex: str) -> None:
        if usd <= 0 or px <= 0:
            return
        bk = round(px / step) * step
        bk = round(bk, 2 if step >= 1 else 4)
        entry = book.get(bk)
        if entry is None:
            entry = {"usd": 0.0, "ex": {}}
            book[bk] = entry
        entry["usd"] += usd
        entry["ex"][ex] = entry["ex"].get(ex, 0.0) + usd

    def _fetch_bn() -> tuple[str, list[tuple[float, float]], list[tuple[float, float]]]:
        d = _http_get_json(f"https://fapi.binance.com/fapi/v1/depth?symbol={spec['bn']}&limit=1000")
        a = [(float(p), float(p) * float(q)) for p, q in d.get("asks", [])]
        b = [(float(p), float(p) * float(q)) for p, q in d.get("bids", [])]
        return "BN", a, b

    def _fetch_okx() -> tuple[str, list[tuple[float, float]], list[tuple[float, float]]]:
        d = _http_get_json(f"https://www.okx.com/api/v5/market/books?instId={spec['okx']}&sz=400")
        ob = (d.get("data") or [{}])[0]
        m = spec["okx_mult"]
        a = [(float(r[0]), float(r[0]) * float(r[1]) * m) for r in ob.get("asks", [])]
        b = [(float(r[0]), float(r[0]) * float(r[1]) * m) for r in ob.get("bids", [])]
        return "OKX", a, b

    def _fetch_byb() -> tuple[str, list[tuple[float, float]], list[tuple[float, float]]]:
        d = _http_get_json(f"https://api.bybit.com/v5/market/orderbook?category=linear&symbol={spec['byb']}&limit=200")
        res = d.get("result") or {}
        a = [(float(p), float(p) * float(q)) for p, q in res.get("a", [])]
        b = [(float(p), float(p) * float(q)) for p, q in res.get("b", [])]
        return "BYB", a, b

    def _fetch_gate() -> tuple[str, list[tuple[float, float]], list[tuple[float, float]]]:
        d = _http_get_json(
            f"https://api.gateio.ws/api/v4/futures/usdt/order_book?contract={spec['gate']}&interval={spec['gate_iv']}&limit=100"
        )
        m = spec["gate_mult"]
        a = [(float(r["p"]), float(r["p"]) * abs(float(r["s"])) * m) for r in d.get("asks", [])]
        b = [(float(r["p"]), float(r["p"]) * abs(float(r["s"])) * m) for r in d.get("bids", [])]
        return "GATE", a, b

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(fn) for fn in (_fetch_bn, _fetch_okx, _fetch_byb, _fetch_gate)]
        for fut in concurrent.futures.as_completed(futs):
            try:
                ex, a_rows, b_rows = fut.result()
                ex_ok[ex] = True
                for px, usd in a_rows:
                    _add(asks_b, px, usd, ex)
                for px, usd in b_rows:
                    _add(bids_b, px, usd, ex)
            except Exception:
                pass

    ask_total = sum(v["usd"] for v in asks_b.values())
    bid_total = sum(v["usd"] for v in bids_b.values())

    # Filter to sensible side of current price and pick Top 6 biggest walls each side
    ask_items = [(px, v) for px, v in asks_b.items() if px >= last_px * 0.9995]
    bid_items = [(px, v) for px, v in bids_b.items() if px <= last_px * 1.0005]
    top_asks = sorted(ask_items, key=lambda x: -x[1]["usd"])[:6]
    top_bids = sorted(bid_items, key=lambda x: -x[1]["usd"])[:6]

    max_wall = max(
        [v["usd"] for _, v in top_asks] + [v["usd"] for _, v in top_bids] + [1.0]
    )

    def _fmt(items: list[tuple[float, dict[str, Any]]], desc_price: bool) -> list[dict[str, Any]]:
        ordered = sorted(items, key=lambda x: -x[0] if desc_price else x[0])
        out = []
        for px, v in ordered:
            dist_pct = (px - last_px) / last_px * 100.0 if last_px > 0 else 0.0
            ex_sorted = sorted(v["ex"].items(), key=lambda kv: -kv[1])
            out.append({
                "price": px,
                "usd": round(v["usd"]),
                "dist_pct": round(dist_pct, 2),
                "ratio": round(min(100.0, v["usd"] / max_wall * 100.0), 1),
                "ex": {k: round(u) for k, u in ex_sorted},
            })
        return out

    result = {
        "step": step,
        "ex_ok": ex_ok,
        "ask_total": round(ask_total),
        "bid_total": round(bid_total),
        "asks": _fmt(top_asks, desc_price=True),
        "bids": _fmt(top_bids, desc_price=True),
    }
    with _WALL_CACHE_LOCK:
        _WALL_CACHE[coin] = (now, result)
    return result


_OPT_CACHE_LOCK = threading.Lock()
_OPT_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}


def fetch_options_wall(coin: str, last_px: float, ttl: float = 120.0) -> dict[str, Any] | None:
    """Fetch Deribit public option OI and compute near-spot Call Wall, Put Wall, and Max Pain."""
    coin = coin.upper()
    if coin not in ("BTC", "ETH"):
        return None
    now = time.time()
    with _OPT_CACHE_LOCK:
        hit = _OPT_CACHE.get(coin)
        if hit and (now - hit[0]) < ttl:
            return hit[1]

    try:
        url = f"https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency={coin}&kind=option"
        raw = _http_get_json(url, timeout=8.0).get("result") or []
    except Exception:
        with _OPT_CACHE_LOCK:
            hit = _OPT_CACHE.get(coin)
            return hit[1] if hit else None

    by_exp: dict[str, dict[str, Any]] = {}
    for item in raw:
        oi = float(item.get("open_interest") or 0.0)
        if oi <= 0:
            continue
        parts = (item.get("instrument_name") or "").split("-")
        if len(parts) != 4:
            continue
        _, exp_s, strike_s, cp = parts
        try:
            strike = float(strike_s)
        except ValueError:
            continue
        bucket = by_exp.setdefault(exp_s, {"tot_oi": 0.0, "calls": {}, "puts": {}})
        bucket["tot_oi"] += oi
        if cp == "C":
            bucket["calls"][strike] = bucket["calls"].get(strike, 0.0) + oi
        elif cp == "P":
            bucket["puts"][strike] = bucket["puts"].get(strike, 0.0) + oi

    now_utc = dt.datetime.now(dt.timezone.utc)
    upcoming: list[tuple[float, str, dict[str, Any]]] = []
    for exp_s, info in by_exp.items():
        try:
            ed = dt.datetime.strptime(exp_s, "%d%b%y").replace(hour=8, tzinfo=dt.timezone.utc)
        except Exception:
            continue
        days = (ed - now_utc).total_seconds() / 86400.0
        if days > 0.05:
            upcoming.append((days, exp_s, info))
    if not upcoming:
        return None

    # Pick the largest-OI major expiry within the next 10 days (automatically selects Friday/Monthly/Quarterly)
    near_10d = [x for x in upcoming if x[0] <= 10.5]
    chosen = max(near_10d, key=lambda x: x[2]["tot_oi"]) if near_10d else sorted(upcoming, key=lambda x: x[0])[0]
    days_left, exp_s, info = chosen

    # Actionable near-spot Call Wall ([0.99x, 1.18x] spot) & Put Wall ([0.82x, 1.01x] spot)
    near_calls = [(k, v) for k, v in info["calls"].items() if last_px * 0.99 <= k <= last_px * 1.18]
    near_puts = [(k, v) for k, v in info["puts"].items() if last_px * 0.82 <= k <= last_px * 1.01]
    if not near_calls:
        near_calls = [(k, v) for k, v in info["calls"].items() if k >= last_px * 0.99]
    if not near_puts:
        near_puts = [(k, v) for k, v in info["puts"].items() if k <= last_px * 1.01]

    top_calls_raw = sorted(near_calls, key=lambda x: -x[1])[:3]
    top_puts_raw = sorted(near_puts, key=lambda x: -x[1])[:3]

    def _fmt_strike(pair: tuple[float, float]) -> dict[str, Any]:
        k, oi = pair
        return {
            "strike": k,
            "oi": round(oi, 1),
            "usd": round(oi * last_px),
            "dist_pct": round((k - last_px) / last_px * 100.0, 2) if last_px > 0 else 0.0,
        }

    # Max Pain across all strikes of the chosen expiry
    all_strikes = sorted(set(info["calls"].keys()) | set(info["puts"].keys()))
    mp_strike = min(
        all_strikes,
        key=lambda s: sum(max(0.0, s - k) * oi for k, oi in info["calls"].items())
        + sum(max(0.0, k - s) * oi for k, oi in info["puts"].items()),
    ) if all_strikes else last_px

    res = {
        "coin": coin,
        "expiry": exp_s,
        "days_left": round(days_left, 1),
        "tot_oi_ccy": round(info["tot_oi"]),
        "tot_oi_usd": round(info["tot_oi"] * last_px),
        "call_wall": _fmt_strike(top_calls_raw[0]) if top_calls_raw else None,
        "put_wall": _fmt_strike(top_puts_raw[0]) if top_puts_raw else None,
        "max_pain": {
            "strike": mp_strike,
            "dist_pct": round((mp_strike - last_px) / last_px * 100.0, 2) if last_px > 0 else 0.0,
        },
        "top_calls": [_fmt_strike(x) for x in top_calls_raw],
        "top_puts": [_fmt_strike(x) for x in top_puts_raw],
    }
    with _OPT_CACHE_LOCK:
        _OPT_CACHE[coin] = (now, res)
    return res
