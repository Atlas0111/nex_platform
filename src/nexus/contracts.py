"""Offline reference normalization; production Spark jobs must match these semantics."""
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import re

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
INT64_MAX = 2**63 - 1


def parse_id(raw: str) -> int:
    if not re.fullmatch(r"[0-9]+", raw):
        raise ValueError("invalid nonnegative integer")
    value = int(raw)
    if value > INT64_MAX:
        raise ValueError("int64 overflow")
    return value


def parse_decimal(raw: str) -> Decimal:
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", raw):
        raise ValueError("invalid decimal format")
    try:
        value = Decimal(raw)
    except InvalidOperation as exc:
        raise ValueError("invalid decimal") from exc
    _, digits, exponent = value.as_tuple()
    if value <= 0 or -exponent > 18 or len(digits) + exponent > 20:
        raise ValueError("outside positive decimal(38,18)")
    return value


def parse_flag(raw: str) -> bool:
    normalized = raw.lower()
    if normalized not in {"true", "false"}:
        raise ValueError("invalid boolean")
    return normalized == "true"


@dataclass(frozen=True)
class AggTrade:
    symbol: str
    agg_trade_id: int
    price: Decimal
    quantity: Decimal
    first_trade_id: int
    last_trade_id: int
    event_time_us: int
    buyer_is_maker: bool
    best_price_match: bool
    venue: str = "binance"
    market_type: str = "spot"

    @property
    def key(self):
        return self.venue, self.market_type, self.symbol, self.agg_trade_id


def normalize_row(row: list[str], symbol: str, source_date: date) -> AggTrade:
    if len(row) != 8 or not re.fullmatch(r"[A-Z0-9]+", symbol):
        raise ValueError("invalid row width or symbol")
    agg_id, price, qty, first, last, timestamp, maker, match = row
    first_id, last_id = parse_id(first), parse_id(last)
    if first_id > last_id:
        raise ValueError("inverted trade IDs")
    event_us = parse_id(timestamp) * (1000 if source_date < date(2025, 1, 1) else 1)
    try:
        event_date = (EPOCH + timedelta(microseconds=event_us)).date()
    except OverflowError as exc:
        raise ValueError("timestamp overflow") from exc
    if event_date != source_date:
        raise ValueError("event date does not match archive date")
    return AggTrade(symbol, parse_id(agg_id), parse_decimal(price), parse_decimal(qty),
                    first_id, last_id, event_us, parse_flag(maker), parse_flag(match))


def deduplicate(rows):
    """Reference in-memory implementation for fixtures, not production-scale data."""
    seen = {}
    duplicates = 0
    for row in rows:
        if row.key in seen:
            if row != seen[row.key]:
                raise ValueError(f"conflicting event key: {row.key}")
            duplicates += 1
        else:
            seen[row.key] = row
    return list(seen.values()), duplicates
