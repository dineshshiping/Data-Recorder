"""Normalize broker-specific books into five bid/ask levels."""
from __future__ import annotations

from typing import Any, Iterable

ZERO_LEVEL = {"price": 0.0, "qty": 0, "orders": 0}


def _value(item: Any, *names: str, default=0):
    for name in names:
        if isinstance(item, dict) and name in item:
            return item.get(name)
        if hasattr(item, name):
            return getattr(item, name)
    return default


def normalize_levels(items: Iterable[Any] | None, price_divisor: float = 1.0) -> list[dict]:
    out = []
    for item in list(items or [])[:5]:
        price = float(_value(item, "price", default=0) or 0) / price_divisor
        qty = int(_value(item, "quantity", "qty", default=0) or 0)
        orders = int(_value(item, "orders", "no of orders", "num_of_orders", default=0) or 0)
        out.append({"price": price, "qty": qty, "orders": orders})
    while len(out) < 5:
        out.append(dict(ZERO_LEVEL))
    return out


def validate_book(bids: list[dict], asks: list[dict]) -> bool:
    all_levels = bids + asks
    if any(x["price"] < 0 or x["qty"] < 0 or x["orders"] < 0 for x in all_levels):
        return False
    bp = [x["price"] for x in bids if x["price"] > 0]
    ap = [x["price"] for x in asks if x["price"] > 0]
    if any(bp[i] < bp[i + 1] for i in range(len(bp) - 1)):
        return False
    if any(ap[i] > ap[i + 1] for i in range(len(ap) - 1)):
        return False
    if bp and ap and bp[0] >= ap[0]:
        return False
    return True


def make_depth(
    *, receive_ts: float, exchange_ts: float | None, segment: str, symbol: str, token: str | None,
    sequence_number: int | None, bids: Iterable[Any] | None, asks: Iterable[Any] | None,
    total_buy_qty: int | float | None = None, total_sell_qty: int | float | None = None,
    price_divisor: float = 1.0,
) -> dict:
    raw_bids, raw_asks = list(bids or []), list(asks or [])
    b = normalize_levels(raw_bids, price_divisor)
    a = normalize_levels(raw_asks, price_divisor)
    levels = max(min(len(raw_bids), 5), min(len(raw_asks), 5))
    tbq = int(total_buy_qty) if total_buy_qty is not None else None
    tsq = int(total_sell_qty) if total_sell_qty is not None else None
    totals_valid = (tbq is None or tbq >= 0) and (tsq is None or tsq >= 0)
    return {
        "receive_ts": float(receive_ts), "exchange_ts": float(exchange_ts) if exchange_ts else None,
        "segment": segment, "symbol": symbol, "token": str(token) if token is not None else None,
        "sequence_number": int(sequence_number) if sequence_number is not None else None,
        "levels_received": int(levels),
        "nonzero_bid_levels": sum(x["price"] > 0 for x in b),
        "nonzero_ask_levels": sum(x["price"] > 0 for x in a),
        "total_buy_qty": tbq,
        "total_sell_qty": tsq,
        "book_valid": int(totals_valid and validate_book(b, a)), "bids": b, "asks": a,
    }


def flatten_depth(event_id: int, depth: dict) -> tuple:
    vals = [
        event_id, depth["receive_ts"], depth.get("exchange_ts"), depth["segment"], depth["symbol"],
        depth.get("token"), depth.get("sequence_number"), depth["levels_received"],
        depth["nonzero_bid_levels"], depth["nonzero_ask_levels"], depth.get("total_buy_qty"),
        depth.get("total_sell_qty"), depth["book_valid"],
    ]
    for side in ("bids", "asks"):
        for x in depth[side]:
            vals.extend((x["price"], x["qty"], x["orders"]))
    return tuple(vals)
