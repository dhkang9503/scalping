from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN, ROUND_UP


D = Decimal
LEVERAGE = D(100)
SYMBOL = "BTCUSDT"


def down(value, increment):
    return (value / increment).to_integral_value(rounding=ROUND_DOWN) * increment


def up(value, increment):
    return (value / increment).to_integral_value(rounding=ROUND_UP) * increment


def price_at_roe(entry, direction, roe):
    return entry * (1 + direction * roe / LEVERAGE / 100)


def roe_at(entry, direction, price):
    return (price - entry) / entry * direction * LEVERAGE * 100


def recovery_price(entry, direction, close_qty, loss, entry_fees, taker_rate, bps):
    expense_per_unit = (loss + entry_fees) / close_qty
    target = (direction * entry + expense_per_unit) / (direction - taker_rate)
    return target * (1 + direction * bps / 10000)


@dataclass(frozen=True)
class Candle:
    start: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal

    @classmethod
    def from_event(cls, event):
        k = event["k"]
        return cls(k["t"], *(D(k[key]) for key in ("o", "h", "l", "c", "v")))

    @property
    def signal(self):
        return int(self.close > self.open) - int(self.close < self.open)


@dataclass(frozen=True)
class Position:
    qty: Decimal = D(0)
    entry: Decimal = D(0)
    liquidation: Decimal = D(0)

    @property
    def direction(self):
        return 1 if self.qty > 0 else -1

    @property
    def size(self):
        return abs(self.qty)

    @property
    def margin(self):
        return self.size * self.entry / LEVERAGE


def unfavorable_gap(candles, anchor, position, gap):
    window = [c for c in candles if anchor <= c.start < anchor + 5 * 60_000]
    if not window:
        return False
    if position.direction == -1:
        high = max(c.high for c in window)
        return high > position.entry and (high - position.entry) / high * 100 >= gap
    low = min(c.low for c in window)
    return low < position.entry and (position.entry - low) / low * 100 >= gap
