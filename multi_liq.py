#!/usr/bin/env python3
"""Multi-exchange real-time liquidation aggregator (Binance, Bybit, Gate.io, HTX + OKX merge).

100% stdlib Python (no external websockets dependency). Respects macOS/system HTTP proxy
for WebSocket TLS tunnels (HTTP CONNECT) and REST polling.
"""

from __future__ import annotations

import base64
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
