#!/usr/bin/env python3
"""OKX dynamic stop-loss helper that keeps SL offset from liquidation price."""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import hashlib
import hmac
import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

BASE_URL = "https://www.okx.com"
DEFAULT_KEY_FILE = Path.home() / "Documents" / "OKX" / "api_grok.txt"


def load_credentials(key_file: Path) -> dict[str, str]:
    """Load apiKey, secretKey, passphrase from the first JSON line of key_file."""
    text = key_file.read_text(encoding="utf-8")
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("{"):
            data = json.loads(line)
            return {
                "apiKey": data["apiKey"],
                "secretKey": data["secretKey"],
                "passphrase": data["passphrase"],
            }
    raise ValueError(f"No JSON credentials object found in {key_file}")


class OkxClient:
    """Minimal OKX v5 REST client using Python stdlib."""

    def __init__(self, api_key: str, secret_key: str, passphrase: str, timeout: float = 10.0):
        self.api_key = api_key
        self.secret_key = secret_key
        self.passphrase = passphrase
        self.timeout = timeout

    def _sign(self, timestamp: str, method: str, request_path: str, body: str) -> str:
        message = f"{timestamp}{method.upper()}{request_path}{body}"
        mac = hmac.new(
            self.secret_key.encode("utf-8"),
            message.encode("utf-8"),
            hashlib.sha256,
        )
        return base64.b64encode(mac.digest()).decode("utf-8")

    def request(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        body_obj: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        query = ""
        if params:
            filtered = {k: v for k, v in params.items() if v is not None and v != ""}
            if filtered:
                query = "?" + urllib.parse.urlencode(filtered)
        request_path = f"{path}{query}"
        body = json.dumps(body_obj, separators=(",", ":")) if body_obj is not None else ""
        timestamp = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        sign = self._sign(timestamp, method, request_path, body)

        headers = {
            "OK-ACCESS-KEY": self.api_key,
            "OK-ACCESS-SIGN": sign,
            "OK-ACCESS-TIMESTAMP": timestamp,
            "OK-ACCESS-PASSPHRASE": self.passphrase,
            "Content-Type": "application/json",
            "User-Agent": "okx-dynamic-sl/1.0",
        }
        req = urllib.request.Request(
            f"{BASE_URL}{request_path}",
            data=body.encode("utf-8") if body else None,
            headers=headers,
            method=method.upper(),
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"HTTP {exc.code} on {request_path}: {detail}") from exc

    def get_account_config(self) -> dict[str, Any]:
        res = self.request("GET", "/api/v5/account/config")
        if res.get("code") != "0":
            raise RuntimeError(f"get_account_config failed: {res}")
        return res["data"][0] if res.get("data") else {}

    def get_positions(self, inst_type: str = "SWAP", inst_id: str | None = None) -> list[dict[str, Any]]:
        res = self.request(
            "GET",
            "/api/v5/account/positions",
            params={"instType": inst_type, "instId": inst_id},
        )
        if res.get("code") != "0":
            raise RuntimeError(f"get_positions failed: {res}")
        return [p for p in res.get("data", []) if float(p.get("pos") or 0) != 0]

    def get_instrument(self, inst_type: str, inst_id: str) -> dict[str, Any]:
        res = self.request(
            "GET",
            "/api/v5/public/instruments",
            params={"instType": inst_type, "instId": inst_id},
        )
        if res.get("code") != "0" or not res.get("data"):
            raise RuntimeError(f"get_instrument failed: {res}")
        return res["data"][0]

    def get_pending_algos(self, inst_type: str = "SWAP", inst_id: str | None = None) -> list[dict[str, Any]]:
        algos: list[dict[str, Any]] = []
        for ord_type in ("conditional", "oco"):
            res = self.request(
                "GET",
                "/api/v5/trade/orders-algo-pending",
                params={"instType": inst_type, "instId": inst_id, "ordType": ord_type},
            )
            if res.get("code") != "0":
                raise RuntimeError(f"get_pending_algos({ord_type}) failed: {res}")
            algos.extend(res.get("data", []))
        return algos

    def get_algo_order(self, algo_id: str) -> dict[str, Any] | None:
        res = self.request("GET", "/api/v5/trade/order-algo", params={"algoId": algo_id})
        if res.get("code") != "0":
            raise RuntimeError(f"get_algo_order failed: {res}")
        data = res.get("data", [])
        return data[0] if data else None

    def get_ticker(self, inst_id: str) -> dict[str, Any]:
        res = self.request("GET", "/api/v5/market/ticker", params={"instId": inst_id})
        if res.get("code") != "0" or not res.get("data"):
            raise RuntimeError(f"get_ticker failed: {res}")
        return res["data"][0]

    def get_pending_orders(self, inst_id: str) -> list[dict[str, Any]]:
        res = self.request("GET", "/api/v5/trade/orders-pending", params={"instId": inst_id})
        if res.get("code") != "0":
            raise RuntimeError(f"get_pending_orders failed: {res}")
        return res.get("data", [])

    def place_limit_order(
        self,
        inst_id: str,
        td_mode: str,
        side: str,
        px: str,
        sz: str,
        pos_side: str = "net",
        ord_type: str = "limit",
        reduce_only: bool = False,
        cl_ord_id: str = "",
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "instId": inst_id,
            "tdMode": td_mode,
            "side": side,
            "ordType": ord_type,
            "px": px,
            "sz": sz,
        }
        if cl_ord_id:
            payload["clOrdId"] = cl_ord_id
        if pos_side in ("long", "short"):
            payload["posSide"] = pos_side
        elif reduce_only:
            payload["reduceOnly"] = True
        res = self.request("POST", "/api/v5/trade/order", body_obj=payload)
        if res.get("code") != "0":
            raise RuntimeError(f"place_limit_order failed: {res}")
        item = res["data"][0]
        if item.get("sCode") not in (None, "", "0"):
            raise RuntimeError(f"place_limit_order rejected: {item}")
        return item

    def get_order(self, inst_id: str, ord_id: str) -> dict[str, Any]:
        res = self.request("GET", "/api/v5/trade/order", params={"instId": inst_id, "ordId": ord_id})
        if res.get("code") != "0" or not res.get("data"):
            raise RuntimeError(f"get_order failed: {res}")
        return res["data"][0]

    def cancel_order(self, inst_id: str, ord_id: str) -> dict[str, Any]:
        res = self.request("POST", "/api/v5/trade/cancel-order", body_obj={"instId": inst_id, "ordId": ord_id})
        return res

    def place_sl_algo(
        self,
        inst_id: str,
        td_mode: str,
        close_side: str,
        pos_side: str,
        sz: str,
        sl_trigger_px: str,
        trigger_px_type: str = "mark",
        reduce_only: bool = True,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "instId": inst_id,
            "tdMode": td_mode,
            "side": close_side,
            "ordType": "conditional",
            "sz": sz,
            "slTriggerPx": sl_trigger_px,
            "slOrdPx": "-1",
            "slTriggerPxType": trigger_px_type,
        }
        if pos_side in ("long", "short"):
            payload["posSide"] = pos_side
        else:
            payload["reduceOnly"] = reduce_only
        res = self.request("POST", "/api/v5/trade/order-algo", body_obj=payload)
        if res.get("code") != "0":
            raise RuntimeError(f"place_sl_algo failed: {res}")
        return res["data"][0]

    def amend_sl_algo(
        self,
        inst_id: str,
        algo_id: str,
        new_sl_trigger_px: str,
        new_sz: str | None = None,
        trigger_px_type: str = "mark",
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "instId": inst_id,
            "algoId": algo_id,
            "newSlTriggerPx": new_sl_trigger_px,
            "newSlOrdPx": "-1",
            "newSlTriggerPxType": trigger_px_type,
        }
        if new_sz:
            payload["newSz"] = new_sz
        res = self.request("POST", "/api/v5/trade/amend-algos", body_obj=payload)
        if res.get("code") != "0":
            raise RuntimeError(f"amend_sl_algo failed: {res}")
        return res["data"][0]


def format_tick_price(price: float, tick_sz: float) -> str:
    """Round price to the instrument tick size without floating point noise."""
    if tick_sz <= 0:
        return f"{price:.1f}"
    decimals = max(0, -int(math.floor(math.log10(tick_sz))))
    rounded = round(round(price / tick_sz) * tick_sz, decimals)
    return f"{rounded:.{decimals}f}"


def format_lot_size(sz: float, lot_sz: float) -> str:
    """Floor size to instrument lotSz and strip trailing zeros."""
    if lot_sz <= 0:
        return str(sz)
    decimals = max(0, -int(math.floor(math.log10(lot_sz))))
    steps = math.floor((sz + 1e-12) / lot_sz)
    val = round(steps * lot_sz, decimals)
    if decimals == 0:
        return str(int(val))
    return f"{val:.{decimals}f}".rstrip("0").rstrip(".")


def ceil_lot_size(sz: float, lot_sz: float) -> float:
    """Ceil size to instrument lotSz."""
    if lot_sz <= 0:
        return sz
    decimals = max(0, -int(math.floor(math.log10(lot_sz))))
    steps = math.ceil((sz - 1e-12) / lot_sz)
    return round(steps * lot_sz, decimals)


def floor_lot_size(sz: float, lot_sz: float) -> float:
    """Floor size to instrument lotSz."""
    if lot_sz <= 0:
        return sz
    decimals = max(0, -int(math.floor(math.log10(lot_sz))))
    steps = math.floor((sz + 1e-12) / lot_sz)
    return round(steps * lot_sz, decimals)


def setup_post_reentry_tp_grid(
    client: OkxClient,
    inst_id: str,
    direction: str,
    pos_side: str,
    td_mode: str,
    reopened_sz: float,
    tick_sz: float,
    lot_sz: float,
    min_sz: float,
    ct_val: float,
    tp_step: float,
    tp_total_pct: float = 0.50,
    tp_slice_pct: float = 0.05,
    tp_min_usd: float = 10.0,
    tp_start_offset: float = 0.0,
    apply_changes: bool = True,
) -> dict[str, Any]:
    """Cancel old TP-side orders and place stepped post-only reduceOnly TP orders up to tp_total_pct of position."""
    close_side = "sell" if direction == "long" else "buy"
    ticker = client.get_ticker(inst_id)
    last_px = float(ticker["last"])
    ask_px = float(ticker["askPx"])
    bid_px = float(ticker["bidPx"])
    ref_px = max(last_px, ask_px) if direction == "long" else min(last_px, bid_px)

    # 1) Cancel ONLY old TP-side limit orders (above ref_px for long, below ref_px for short)
    pending = client.get_pending_orders(inst_id)
    canceled_ids: list[str] = []
    for o in pending:
        if o.get("side") != close_side:
            continue
        o_px_raw = o.get("px")
        if not o_px_raw:
            continue
        o_px = float(o_px_raw)
        is_tp_order = (o_px > ref_px) if direction == "long" else (o_px < ref_px)
        if not is_tp_order:
            continue
        if apply_changes:
            client.cancel_order(inst_id, o["ordId"])
        canceled_ids.append(o["ordId"])

    # 2) Compute TP slices: total = 50% of reopened_sz, each slice = max(5%, min_usd / ct_val)
    total_tp_sz = floor_lot_size(reopened_sz * tp_total_pct, lot_sz)
    min_slice_from_usd = ceil_lot_size(tp_min_usd / ct_val, lot_sz) if ct_val > 0 else min_sz
    min_slice = max(min_sz, min_slice_from_usd)
    raw_slice = floor_lot_size(reopened_sz * tp_slice_pct, lot_sz)
    slice_sz = max(raw_slice, min_slice)

    planned: list[tuple[str, str]] = []
    remaining = total_tp_sz
    level = 1
    while remaining >= min_sz - 1e-12:
        this_sz = slice_sz if remaining >= slice_sz - 1e-12 else remaining
        this_sz = floor_lot_size(this_sz, lot_sz)
        if this_sz < min_sz - 1e-12:
            break
        dist = (tp_start_offset + (level - 1) * tp_step) if tp_start_offset > 0 else (level * tp_step)
        px = (ref_px + dist) if direction == "long" else (ref_px - dist)
        if px <= 0:
            break
        planned.append((format_tick_price(px, tick_sz), format_lot_size(this_sz, lot_sz)))
        remaining = round(remaining - this_sz, 10)
        level += 1

    placed: list[dict[str, Any]] = []
    for px_str, sz_str in planned:
        if not apply_changes:
            placed.append({"px": px_str, "sz": sz_str, "status": "would_place"})
            continue
        try:
            resp = client.place_limit_order(
                inst_id=inst_id,
                td_mode=td_mode,
                side=close_side,
                px=px_str,
                sz=sz_str,
                pos_side=pos_side,
                ord_type="post_only",
                reduce_only=True,
            )
            placed.append({"px": px_str, "sz": sz_str, "ordId": resp.get("ordId"), "sCode": resp.get("sCode")})
        except Exception as exc:
            placed.append({"px": px_str, "sz": sz_str, "error": str(exc)})

    return {
        "ref_px": ref_px,
        "close_side": close_side,
        "canceled_tp_count": len(canceled_ids),
        "canceled_tp_ids": canceled_ids,
        "total_tp_sz": total_tp_sz,
        "slice_sz": slice_sz,
        "placed_tp_count": len(placed),
        "placed_tp": placed,
    }


def compute_target_sl(position: dict[str, Any], offset: float, tick_sz: float) -> tuple[str, str, str]:
    """Return (direction, close_side, target_sl_str) for a position."""
    pos_val = float(position["pos"])
    pos_side = position.get("posSide", "net")
    liq_px_raw = position.get("liqPx")
    if not liq_px_raw:
        raise RuntimeError(f"Position {position['instId']} has no liqPx (liquidation price).")
    liq_px = float(liq_px_raw)
    if liq_px <= 0:
        raise RuntimeError(f"Invalid liqPx={liq_px_raw} for {position['instId']}.")

    if pos_side == "long" or (pos_side == "net" and pos_val > 0):
        direction = "long"
        close_side = "sell"
        target_px = liq_px + offset
    elif pos_side == "short" or (pos_side == "net" and pos_val < 0):
        direction = "short"
        close_side = "buy"
        target_px = liq_px - offset
    else:
        raise RuntimeError(f"Unsupported posSide={pos_side} pos={pos_val}")

    return direction, close_side, format_tick_price(target_px, tick_sz)


def cmd_status(client: OkxClient, inst_id: str | None) -> int:
    cfg = client.get_account_config()
    positions = client.get_positions(inst_type="SWAP", inst_id=inst_id)
    algos = client.get_pending_algos(inst_type="SWAP", inst_id=inst_id)
    summary = {
        "posMode": cfg.get("posMode"),
        "acctLv": cfg.get("acctLv"),
        "positions": [
            {
                "instId": p.get("instId"),
                "posSide": p.get("posSide"),
                "pos": p.get("pos"),
                "availPos": p.get("availPos"),
                "mgnMode": p.get("mgnMode"),
                "lever": p.get("lever"),
                "avgPx": p.get("avgPx"),
                "markPx": p.get("markPx"),
                "liqPx": p.get("liqPx"),
                "upl": p.get("upl"),
                "uplRatio": p.get("uplRatio"),
                "ccy": p.get("ccy"),
            }
            for p in positions
        ],
        "pending_algos": [
            {
                "algoId": a.get("algoId"),
                "instId": a.get("instId"),
                "ordType": a.get("ordType"),
                "side": a.get("side"),
                "posSide": a.get("posSide"),
                "tdMode": a.get("tdMode"),
                "sz": a.get("sz"),
                "closeFraction": a.get("closeFraction"),
                "slTriggerPx": a.get("slTriggerPx"),
                "slOrdPx": a.get("slOrdPx"),
                "slTriggerPxType": a.get("slTriggerPxType"),
                "tpTriggerPx": a.get("tpTriggerPx"),
                "state": a.get("state"),
            }
            for a in algos
        ],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


def find_matching_sl_algo(
    algos: list[dict[str, Any]],
    inst_id: str,
    close_side: str,
    pos_side: str,
) -> dict[str, Any] | None:
    """Find an existing conditional/oco SL algo matching this position."""
    for algo in algos:
        if algo.get("instId") != inst_id:
            continue
        if algo.get("side") != close_side:
            continue
        if pos_side in ("long", "short") and algo.get("posSide") != pos_side:
            continue
        if algo.get("slTriggerPx"):
            return algo
    return None


def sync_once(
    client: OkxClient,
    inst_id: str,
    offset: float,
    tick_sz: float,
    min_delta: float,
    trigger_px_type: str,
    apply_changes: bool,
    be_trigger_roe: float = 0.0,
    be_fee_pct: float = 0.0015,
    be_armed_dir: str | None = None,
) -> dict[str, Any]:
    positions = client.get_positions(inst_type="SWAP", inst_id=inst_id)
    if not positions:
        return {"status": "no_position", "instId": inst_id}
    if len(positions) > 1:
        raise RuntimeError(
            f"Multiple open positions found for {inst_id}: {[p.get('posSide') for p in positions]}"
        )

    pos = positions[0]
    pos_side = pos.get("posSide", "net")
    pos_sz = str(abs(float(pos["pos"]))).rstrip("0").rstrip(".")
    td_mode = pos["mgnMode"]
    liq_px = float(pos["liqPx"])
    mark_px = float(pos["markPx"])
    avg_px = float(pos.get("avgPx") or 0)
    upl_ratio = float(pos.get("uplRatio") or 0)
    direction, close_side, base_sl_str = compute_target_sl(pos, offset, tick_sz)
    base_sl = float(base_sl_str)

    algos = client.get_pending_algos(inst_type="SWAP", inst_id=inst_id)
    existing = find_matching_sl_algo(algos, inst_id, close_side, pos_side)
    existing_sl_val = float(existing["slTriggerPx"]) if existing and existing.get("slTriggerPx") else None

    target_sl = base_sl
    sl_mode = "liq_offset"
    be_px: float | None = None
    now_armed = (be_armed_dir == direction)

    if be_trigger_roe > 0 and avg_px > 0:
        be_px = avg_px * (1.0 + be_fee_pct) if direction == "long" else avg_px * (1.0 - be_fee_pct)
        be_px = float(format_tick_price(be_px, tick_sz))
        if upl_ratio >= be_trigger_roe:
            now_armed = True
        elif existing_sl_val is not None:
            if direction == "long" and existing_sl_val >= avg_px:
                now_armed = True
            elif direction == "short" and existing_sl_val <= avg_px:
                now_armed = True

        if now_armed:
            # Always follow new avgPx +/- fee_pct (even after rolling when ROE < 50%)
            if direction == "long" and be_px > target_sl and be_px < mark_px:
                target_sl = be_px
                sl_mode = "breakeven" if upl_ratio >= be_trigger_roe else "breakeven_rolled"
            elif direction == "short" and be_px < target_sl and be_px > mark_px:
                target_sl = be_px
                sl_mode = "breakeven" if upl_ratio >= be_trigger_roe else "breakeven_rolled"
            elif existing_sl_val is not None:
                # If markPx momentarily crossed be_px, keep existing SL if still safe and tighter than base_sl
                if direction == "long" and existing_sl_val > target_sl and existing_sl_val < mark_px:
                    target_sl = existing_sl_val
                    sl_mode = "breakeven_latched"
                elif direction == "short" and existing_sl_val < target_sl and existing_sl_val > mark_px:
                    target_sl = existing_sl_val
                    sl_mode = "breakeven_latched"
    elif existing_sl_val is not None:
        # Anti-liquidation-only mode: never loosen a manual tighter SL placed by the user
        if direction == "long" and existing_sl_val > target_sl and existing_sl_val < mark_px:
            target_sl = existing_sl_val
            sl_mode = "manual_tighter_preserved"
        elif direction == "short" and existing_sl_val < target_sl and existing_sl_val > mark_px:
            target_sl = existing_sl_val
            sl_mode = "manual_tighter_preserved"

    target_sl_str = format_tick_price(target_sl, tick_sz)
    target_sl = float(target_sl_str)

    # Safety check: SL must stay on the safe side of mark price vs liq price
    if direction == "long" and target_sl >= mark_px:
        return {
            "status": "skipped_unsafe",
            "reason": f"target_sl ({target_sl}) >= markPx ({mark_px})",
            "liqPx": liq_px,
            "markPx": mark_px,
            "be_armed": now_armed,
        }
    if direction == "short" and target_sl <= mark_px:
        return {
            "status": "skipped_unsafe",
            "reason": f"target_sl ({target_sl}) <= markPx ({mark_px})",
            "liqPx": liq_px,
            "markPx": mark_px,
            "be_armed": now_armed,
        }

    result: dict[str, Any] = {
        "instId": inst_id,
        "direction": direction,
        "posSide": pos_side,
        "tdMode": td_mode,
        "sz": pos_sz,
        "avgPx": round(avg_px, 4),
        "uplRatio": round(upl_ratio, 4),
        "markPx": mark_px,
        "liqPx": liq_px,
        "be_armed": now_armed,
        "sl_mode": sl_mode,
        "target_sl": target_sl_str,
        "existing_algo_id": existing.get("algoId") if existing else None,
        "existing_sl": existing.get("slTriggerPx") if existing else None,
        "existing_sz": existing.get("sz") if existing else None,
    }

    if existing:
        cur_sl = float(existing["slTriggerPx"])
        cur_sz = str(existing.get("sz") or "")
        is_full_close = existing.get("closeFraction") == "1" or cur_sz == ""
        sz_matches = is_full_close or (cur_sz == pos_sz)
        if abs(cur_sl - target_sl) < min_delta and sz_matches:
            result["action"] = "unchanged"
            return result
        if not apply_changes:
            result["action"] = "would_amend"
            return result
        resp = client.amend_sl_algo(
            inst_id=inst_id,
            algo_id=existing["algoId"],
            new_sl_trigger_px=target_sl_str,
            new_sz=None if is_full_close else pos_sz,
            trigger_px_type=trigger_px_type,
        )
        result["action"] = "amended"
        result["api_result"] = resp
        return result

    if not apply_changes:
        result["action"] = "would_place"
        return result

    resp = client.place_sl_algo(
        inst_id=inst_id,
        td_mode=td_mode,
        close_side=close_side,
        pos_side=pos_side,
        sz=pos_sz,
        sl_trigger_px=target_sl_str,
        trigger_px_type=trigger_px_type,
    )
    result["action"] = "placed"
    result["existing_algo_id"] = resp.get("algoId")
    result["api_result"] = resp
    return result


def reopen_with_limit_chase(
    client: OkxClient,
    inst_id: str,
    target: dict[str, Any],
    tick_sz: float,
    lot_sz: float,
    min_sz: float,
    retry_sec: float = 10.0,
    apply_changes: bool = True,
    sleep_fn=time.sleep,
) -> dict[str, Any]:
    """Reopen a stopped-out position using limit orders; if unfilled after retry_sec, cancel and re-place near current price."""
    target_sz = float(target["sz"])
    remaining = target_sz
    open_side = target["open_side"]
    td_mode = target["tdMode"]
    pos_side = target["posSide"]
    chase_attempts = 0
    events: list[dict[str, Any]] = []

    while remaining >= min_sz - 1e-12:
        # Abort if position already exists with target size
        cur_positions = client.get_positions(inst_type="SWAP", inst_id=inst_id)
        if cur_positions:
            cur_sz = abs(float(cur_positions[0].get("pos") or 0))
            if cur_sz >= target_sz - min_sz / 2:
                events.append({"event": "position_already_open", "cur_sz": cur_sz})
                break
            remaining = max(0.0, target_sz - cur_sz)
            if remaining < min_sz - 1e-12:
                break

        chase_attempts += 1
        ticker = client.get_ticker(inst_id)
        ref_px = float(ticker["bidPx"] if open_side == "buy" else ticker["askPx"])
        px_str = format_tick_price(ref_px, tick_sz)
        sz_str = format_lot_size(remaining, lot_sz)
        if float(sz_str) < min_sz - 1e-12:
            break

        if not apply_changes:
            events.append({"event": "would_place_reentry", "side": open_side, "px": px_str, "sz": sz_str})
            return {"status": "dry_run", "events": events}

        placed = client.place_limit_order(
            inst_id=inst_id,
            td_mode=td_mode,
            side=open_side,
            px=px_str,
            sz=sz_str,
            pos_side=pos_side,
        )
        ord_id = placed["ordId"]
        ts = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        ev = {"event": "reentry_limit_placed", "chase": chase_attempts, "side": open_side, "px": px_str, "sz": sz_str, "ordId": ord_id}
        events.append(ev)
        print(f"[{ts}] {json.dumps(ev, ensure_ascii=False)}", flush=True)

        deadline = time.monotonic() + retry_sec
        filled_this_round = 0.0
        final_state = "live"
        while True:
            ord_info = client.get_order(inst_id, ord_id)
            final_state = ord_info.get("state", "")
            filled_this_round = float(ord_info.get("accFillSz") or 0)
            if final_state in ("filled", "canceled"):
                break
            if time.monotonic() >= deadline:
                client.cancel_order(inst_id, ord_id)
                sleep_fn(0.3)
                ord_info = client.get_order(inst_id, ord_id)
                final_state = ord_info.get("state", "")
                filled_this_round = float(ord_info.get("accFillSz") or 0)
                ts2 = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                cev = {"event": "reentry_timeout_canceled", "chase": chase_attempts, "ordId": ord_id, "filled": filled_this_round, "state": final_state}
                events.append(cev)
                print(f"[{ts2}] {json.dumps(cev, ensure_ascii=False)}", flush=True)
                break
            sleep_fn(1.0)

        remaining = max(0.0, remaining - filled_this_round)
        if final_state == "filled" or remaining < min_sz - 1e-12:
            ts3 = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            fev = {"event": "reentry_completed", "chase": chase_attempts, "target_sz": target_sz, "remaining": remaining}
            events.append(fev)
            print(f"[{ts3}] {json.dumps(fev, ensure_ascii=False)}", flush=True)
            break

    return {"status": "completed", "chase_attempts": chase_attempts, "events": events}


class ReentryWatcher:
    """Stateful watch loop coordinator supporting SL-triggered auto re-entry and cooldown."""

    def __init__(
        self,
        client: OkxClient,
        inst_id: str,
        offset: float,
        tick_sz: float,
        lot_sz: float,
        min_sz: float,
        min_delta: float,
        trigger_px_type: str,
        apply_changes: bool,
        be_trigger_roe: float = 0.0,
        be_fee_pct: float = 0.0015,
        reentry_enabled: bool = False,
        retry_sec: float = 10.0,
        max_attempts: int = 2,
        cooldown_sec: float = 600.0,
        ct_val: float = 10.0,
        tp_step: float = 0.0,
        tp_total_pct: float = 0.50,
        tp_slice_pct: float = 0.05,
        tp_min_usd: float = 10.0,
        now_fn=time.time,
        sleep_fn=time.sleep,
    ):
        self.client = client
        self.inst_id = inst_id
        self.offset = offset
        self.tick_sz = tick_sz
        self.lot_sz = lot_sz
        self.min_sz = min_sz
        self.min_delta = min_delta
        self.trigger_px_type = trigger_px_type
        self.apply_changes = apply_changes
        self.be_trigger_roe = be_trigger_roe
        self.be_fee_pct = be_fee_pct
        self.reentry_enabled = reentry_enabled
        self.retry_sec = retry_sec
        self.max_attempts = max_attempts
        self.cooldown_sec = cooldown_sec
        self.ct_val = ct_val
        self.tp_step = tp_step
        self.tp_total_pct = tp_total_pct
        self.tp_slice_pct = tp_slice_pct
        self.tp_min_usd = tp_min_usd
        self.now_fn = now_fn
        self.sleep_fn = sleep_fn

        self.last_pos: dict[str, Any] | None = None
        self.consecutive_reentries: int = 0
        self.cooldown_until: float = 0.0
        self.pending_reentry: dict[str, Any] | None = None
        self.be_armed: bool = False
        self.be_direction: str | None = None

    def step(self) -> dict[str, Any]:
        res = sync_once(
            self.client,
            inst_id=self.inst_id,
            offset=self.offset,
            tick_sz=self.tick_sz,
            min_delta=self.min_delta,
            trigger_px_type=self.trigger_px_type,
            apply_changes=self.apply_changes,
            be_trigger_roe=self.be_trigger_roe,
            be_fee_pct=self.be_fee_pct,
            be_armed_dir=self.be_direction if self.be_armed else None,
        )

        # Position is open -> track it and cancel any pending post-cooldown reopen
        if res.get("status") != "no_position":
            if self.pending_reentry is not None:
                self.pending_reentry = None
                self.cooldown_until = 0.0
            cur_dir = res.get("direction")
            if cur_dir and self.be_direction and cur_dir != self.be_direction:
                # Position flipped direction -> reset breakeven latch
                self.be_armed = False
            if cur_dir:
                self.be_direction = cur_dir
            if res.get("be_armed"):
                self.be_armed = True
            if cur_dir and res.get("sz"):
                self.last_pos = {
                    "direction": cur_dir,
                    "open_side": "buy" if cur_dir == "long" else "sell",
                    "posSide": res["posSide"],
                    "tdMode": res["tdMode"],
                    "sz": float(res["sz"]),
                    "algo_id": res.get("existing_algo_id"),
                }
            return res

        # Position closed -> reset breakeven latch for next trade
        self.be_armed = False
        self.be_direction = None

        if not self.reentry_enabled:
            return res

        now = self.now_fn()

        # Case 1: In post-2-stop-out cooldown
        if self.pending_reentry is not None:
            remaining_cd = self.cooldown_until - now
            if remaining_cd > 0:
                return {
                    "status": "cooldown",
                    "instId": self.inst_id,
                    "remaining_sec": int(math.ceil(remaining_cd)),
                }
            target = self.pending_reentry
            self.pending_reentry = None
            self.cooldown_until = 0.0
            self.consecutive_reentries = 1
            reopen_res = reopen_with_limit_chase(
                self.client,
                self.inst_id,
                target,
                self.tick_sz,
                self.lot_sz,
                self.min_sz,
                retry_sec=self.retry_sec,
                apply_changes=self.apply_changes,
                sleep_fn=self.sleep_fn,
            )
            tp_res = None
            if self.tp_step > 0:
                tp_res = setup_post_reentry_tp_grid(
                    self.client,
                    inst_id=self.inst_id,
                    direction=target["direction"],
                    pos_side=target["posSide"],
                    td_mode=target["tdMode"],
                    reopened_sz=float(target["sz"]),
                    tick_sz=self.tick_sz,
                    lot_sz=self.lot_sz,
                    min_sz=self.min_sz,
                    ct_val=self.ct_val,
                    tp_step=self.tp_step,
                    tp_total_pct=self.tp_total_pct,
                    tp_slice_pct=self.tp_slice_pct,
                    tp_min_usd=self.tp_min_usd,
                    apply_changes=self.apply_changes,
                )
            return {"status": "reentered_after_cooldown", "attempt": self.consecutive_reentries, "reopen": reopen_res, "tp_grid": tp_res}

        # Case 2: Position just disappeared -> verify whether tracked SL algo actually triggered
        if self.last_pos and self.last_pos.get("algo_id"):
            algo_id = self.last_pos["algo_id"]
            algo = self.client.get_algo_order(algo_id)
            state = algo.get("state") if algo else ""
            if state in ("effective", "partially_effective"):
                target = dict(self.last_pos)
                self.last_pos = None
                if self.consecutive_reentries < self.max_attempts:
                    self.consecutive_reentries += 1
                    reopen_res = reopen_with_limit_chase(
                        self.client,
                        self.inst_id,
                        target,
                        self.tick_sz,
                        self.lot_sz,
                        self.min_sz,
                        retry_sec=self.retry_sec,
                        apply_changes=self.apply_changes,
                        sleep_fn=self.sleep_fn,
                    )
                    tp_res = None
                    if self.tp_step > 0:
                        tp_res = setup_post_reentry_tp_grid(
                            self.client,
                            inst_id=self.inst_id,
                            direction=target["direction"],
                            pos_side=target["posSide"],
                            td_mode=target["tdMode"],
                            reopened_sz=float(target["sz"]),
                            tick_sz=self.tick_sz,
                            lot_sz=self.lot_sz,
                            min_sz=self.min_sz,
                            ct_val=self.ct_val,
                            tp_step=self.tp_step,
                            tp_total_pct=self.tp_total_pct,
                            tp_slice_pct=self.tp_slice_pct,
                            tp_min_usd=self.tp_min_usd,
                            apply_changes=self.apply_changes,
                        )
                    return {
                        "status": "reentered_after_sl",
                        "sl_algo_id": algo_id,
                        "attempt": self.consecutive_reentries,
                        "max_attempts": self.max_attempts,
                        "reopen": reopen_res,
                        "tp_grid": tp_res,
                    }
                # Exceeded max consecutive re-entries -> start cooldown
                self.pending_reentry = target
                self.cooldown_until = now + self.cooldown_sec
                self.consecutive_reentries = 0
                return {
                    "status": "cooldown_started",
                    "instId": self.inst_id,
                    "sl_algo_id": algo_id,
                    "cooldown_sec": int(self.cooldown_sec),
                }
            if state in ("canceled", "order_failed"):
                self.last_pos = None
                self.consecutive_reentries = 0
                return {
                    "status": "manual_close_detected",
                    "instId": self.inst_id,
                    "sl_algo_id": algo_id,
                    "algo_state": state,
                }
            return {
                "status": "waiting_algo_final_state",
                "instId": self.inst_id,
                "sl_algo_id": algo_id,
                "algo_state": state,
            }

        return res


def compute_smart_offset(inst_id: str, liq_px: float, tick_sz: float, base_offset: float) -> tuple[float, float]:
    """Return (offset_usd, min_delta_usd) scaled safely for any instrument price."""
    if inst_id.startswith("BTC-"):
        return base_offset, 0.5
    if inst_id.startswith("ETH-"):
        return base_offset, 0.2
    pct_offset = liq_px * 0.002  # 0.2% buffer from liquidation price
    offset = min(base_offset, max(tick_sz * 2.0, pct_offset))
    min_delta = max(tick_sz * 2.0, offset * 0.25)
    return offset, min_delta


def sync_sl_catch_order(
    client: OkxClient,
    inst_id: str,
    pos: dict[str, Any],
    direction: str,
    pos_side: str,
    td_mode: str,
    pos_sz: str,
    target_sl: float,
    tick_sz: float,
    min_delta: float,
    catch_offset: float,
    apply_changes: bool,
) -> dict[str, Any]:
    """When position is losing (upl < 0), maintain a same-size limit order at SL - offset (long) / SL + offset (short)."""
    upl = float(pos.get("upl") or 0)
    pending = client.get_pending_orders(inst_id)
    my_orders = [o for o in pending if str(o.get("clOrdId") or "").startswith("slcatch")]

    # Position is profitable or flat -> cancel any old slcatch order
    if upl >= 0:
        canceled = []
        for o in my_orders:
            if apply_changes:
                client.cancel_order(inst_id, o["ordId"])
            canceled.append(o["ordId"])
        return {"catch_action": "canceled_in_profit" if canceled else "none", "canceled": canceled}

    open_side = "buy" if direction == "long" else "sell"
    raw_px = (target_sl - catch_offset) if direction == "long" else (target_sl + catch_offset)
    if raw_px <= 0:
        return {"catch_action": "skipped_invalid_px", "raw_px": raw_px}
    catch_px_str = format_tick_price(raw_px, tick_sz)
    catch_px = float(catch_px_str)

    # Check if an existing slcatch order already matches side, price, and size
    if len(my_orders) == 1:
        cur = my_orders[0]
        if (
            cur.get("side") == open_side
            and str(cur.get("sz") or "") == pos_sz
            and abs(float(cur.get("px") or 0) - catch_px) < min_delta
        ):
            return {"catch_action": "unchanged", "catch_ord_id": cur.get("ordId"), "catch_px": cur.get("px"), "catch_sz": pos_sz}

    if not apply_changes:
        return {"catch_action": "would_place_catch", "side": open_side, "catch_px": catch_px_str, "catch_sz": pos_sz}

    for o in my_orders:
        client.cancel_order(inst_id, o["ordId"])

    cl_id = f"slcatch{int(time.time() * 1000) % 1000000000}"
    placed = client.place_limit_order(
        inst_id=inst_id,
        td_mode=td_mode,
        side=open_side,
        px=catch_px_str,
        sz=pos_sz,
        pos_side=pos_side,
        ord_type="limit",
        reduce_only=False,
        cl_ord_id=cl_id,
    )
    return {
        "catch_action": "placed",
        "catch_ord_id": placed.get("ordId"),
        "clOrdId": cl_id,
        "side": open_side,
        "catch_px": catch_px_str,
        "catch_sz": pos_sz,
    }


def sync_all_positions_once(
    client: OkxClient,
    tick_cache: dict[str, float],
    be_state: dict[str, tuple[bool, str]],
    base_offset: float,
    trigger_px_type: str,
    apply_changes: bool,
    be_trigger_roe: float,
    be_fee_pct: float,
    sl_catch_offset: float = 0.0,
) -> list[dict[str, Any]]:
    """Sync dynamic SL + breakeven + optional losing-position SL-catch limit order across all open SWAP positions."""
    positions = client.get_positions(inst_type="SWAP")
    open_ids: set[str] = set()
    results: list[dict[str, Any]] = []

    for pos in positions:
        inst_id = pos.get("instId")
        if not inst_id:
            continue
        open_ids.add(inst_id)
        liq_raw = pos.get("liqPx")
        if not liq_raw or float(liq_raw) <= 0:
            results.append({"instId": inst_id, "status": "no_liq_px"})
            continue

        if inst_id not in tick_cache:
            inst = client.get_instrument("SWAP", inst_id)
            tick_cache[inst_id] = float(inst["tickSz"])
        tick_sz = tick_cache[inst_id]
        offset, min_delta = compute_smart_offset(inst_id, float(liq_raw), tick_sz, base_offset)

        armed, armed_dir = be_state.get(inst_id, (False, ""))
        res = sync_once(
            client,
            inst_id=inst_id,
            offset=offset,
            tick_sz=tick_sz,
            min_delta=min_delta,
            trigger_px_type=trigger_px_type,
            apply_changes=apply_changes,
            be_trigger_roe=be_trigger_roe,
            be_fee_pct=be_fee_pct,
            be_armed_dir=armed_dir if armed else None,
        )
        cur_dir = res.get("direction") or ""
        if cur_dir:
            if armed_dir and cur_dir != armed_dir:
                be_state[inst_id] = (bool(res.get("be_armed")), cur_dir)
            else:
                be_state[inst_id] = (armed or bool(res.get("be_armed")), cur_dir)

            if sl_catch_offset > 0 and res.get("target_sl"):
                try:
                    catch_res = sync_sl_catch_order(
                        client=client,
                        inst_id=inst_id,
                        pos=pos,
                        direction=cur_dir,
                        pos_side=res["posSide"],
                        td_mode=res["tdMode"],
                        pos_sz=res["sz"],
                        target_sl=float(res["target_sl"]),
                        tick_sz=tick_sz,
                        min_delta=min_delta,
                        catch_offset=sl_catch_offset,
                        apply_changes=apply_changes,
                    )
                    res["sl_catch"] = catch_res
                except Exception as exc:
                    res["sl_catch"] = {"catch_action": "error", "error": str(exc)}
        results.append(res)

    # Reset breakeven latch for any closed positions
    for closed_id in list(be_state.keys()):
        if closed_id not in open_ids:
            del be_state[closed_id]

    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="OKX dynamic stop-loss monitor")
    parser.add_argument("--key-file", type=Path, default=DEFAULT_KEY_FILE)
    parser.add_argument("--inst-id", default="BTC-USD-SWAP")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("status", help="Inspect current SWAP positions and pending algo orders")

    for name in ("sync", "watch", "watch-all"):
        p = sub.add_parser(name, help=f"{name} dynamic SL relative to liqPx")
        p.add_argument("--offset", type=float, default=2.0, help="USD distance from liqPx (default: 2.0)")
        p.add_argument("--min-delta", type=float, default=0.5, help="Minimum SL change to trigger amend")
        p.add_argument("--trigger-type", choices=("mark", "last", "index"), default="mark")
        p.add_argument("--be-roe", type=float, default=0.0, help="Move SL to breakeven+fee when uplRatio >= this (e.g. 0.50 for 50%%)")
        p.add_argument("--be-fee-pct", type=float, default=0.0015, help="Fee buffer around avgPx for breakeven SL (default: 0.0015 = 0.15%%)")
        p.add_argument("--apply", action="store_true", help="Actually place/amend orders (otherwise dry-run)")
        if name in ("watch", "watch-all"):
            p.add_argument("--interval", type=float, default=5.0, help="Polling interval in seconds")
        if name == "watch":
            p.add_argument("--reentry", action="store_true", help="Auto-reopen same position when SL triggers")
            p.add_argument("--reentry-retry-sec", type=float, default=10.0, help="Seconds before canceling & replacing unfilled limit order")
            p.add_argument("--reentry-max-attempts", type=int, default=2, help="Consecutive SL re-entries before cooldown")
            p.add_argument("--reentry-cooldown-sec", type=float, default=600.0, help="Cooldown seconds after max consecutive SL re-entries")
            p.add_argument("--tp-step", type=float, default=0.0, help="Post-reentry TP grid price interval (0 disables TP grid)")
            p.add_argument("--tp-total-pct", type=float, default=0.50, help="Fraction of reopened position to take profit on (default: 0.50)")
            p.add_argument("--tp-slice-pct", type=float, default=0.05, help="Fraction of reopened position per TP level (default: 0.05)")
            p.add_argument("--tp-min-usd", type=float, default=10.0, help="Minimum USD notional per TP order (default: 10.0)")
        if name == "watch-all":
            p.add_argument("--once", action="store_true", help="Run a single sync pass across all positions and exit")
            p.add_argument("--sl-catch-offset", type=float, default=0.0, help="When losing (upl<0), place same-size limit order at SL-/+offset (default: 0 disabled)")

    args = parser.parse_args()
    creds = load_credentials(args.key_file)
    client = OkxClient(creds["apiKey"], creds["secretKey"], creds["passphrase"])

    if args.cmd == "status":
        return cmd_status(client, args.inst_id)

    if args.cmd == "watch-all":
        tick_cache: dict[str, float] = {}
        be_state: dict[str, tuple[bool, str]] = {}
        last_heartbeat = 0.0
        while True:
            ts = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            try:
                results = sync_all_positions_once(
                    client=client,
                    tick_cache=tick_cache,
                    be_state=be_state,
                    base_offset=args.offset,
                    trigger_px_type=args.trigger_type,
                    apply_changes=args.apply,
                    be_trigger_roe=args.be_roe,
                    be_fee_pct=args.be_fee_pct,
                    sl_catch_offset=args.sl_catch_offset,
                )
                if args.once:
                    print(json.dumps(results, ensure_ascii=False, indent=2), flush=True)
                    return 0
                now = time.time()
                changed = [
                    r
                    for r in results
                    if r.get("action") not in ("unchanged", None)
                    or (r.get("sl_catch") or {}).get("catch_action") not in ("unchanged", "none", None)
                ]
                if changed or now - last_heartbeat >= 60.0:
                    last_heartbeat = now
                    print(f"[{ts}] {json.dumps(results, ensure_ascii=False)}", flush=True)
            except Exception as exc:
                print(f"[{ts}] ERROR: {exc}", file=sys.stderr, flush=True)
                if args.once:
                    return 1
            time.sleep(args.interval)

    inst = client.get_instrument("SWAP", args.inst_id)
    tick_sz = float(inst["tickSz"])
    lot_sz = float(inst["lotSz"])
    min_sz = float(inst["minSz"])
    ct_val = float(inst.get("ctVal") or 10.0)

    if args.cmd == "sync":
        res = sync_once(
            client,
            inst_id=args.inst_id,
            offset=args.offset,
            tick_sz=tick_sz,
            min_delta=args.min_delta,
            trigger_px_type=args.trigger_type,
            apply_changes=args.apply,
            be_trigger_roe=args.be_roe,
            be_fee_pct=args.be_fee_pct,
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    watcher = ReentryWatcher(
        client=client,
        inst_id=args.inst_id,
        offset=args.offset,
        tick_sz=tick_sz,
        lot_sz=lot_sz,
        min_sz=min_sz,
        min_delta=args.min_delta,
        trigger_px_type=args.trigger_type,
        apply_changes=args.apply,
        be_trigger_roe=args.be_roe,
        be_fee_pct=args.be_fee_pct,
        reentry_enabled=args.reentry,
        retry_sec=args.reentry_retry_sec,
        max_attempts=args.reentry_max_attempts,
        cooldown_sec=args.reentry_cooldown_sec,
        ct_val=ct_val,
        tp_step=args.tp_step,
        tp_total_pct=args.tp_total_pct,
        tp_slice_pct=args.tp_slice_pct,
        tp_min_usd=args.tp_min_usd,
    )

    while True:
        ts = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        try:
            res = watcher.step()
            print(f"[{ts}] {json.dumps(res, ensure_ascii=False)}", flush=True)
            if res.get("status") in ("reentered_after_sl", "reentered_after_cooldown"):
                # Immediately run next cycle to attach fresh dynamic SL without waiting interval
                continue
        except Exception as exc:
            print(f"[{ts}] ERROR: {exc}", file=sys.stderr, flush=True)
        time.sleep(args.interval)


if __name__ == "__main__":
    raise SystemExit(main())
