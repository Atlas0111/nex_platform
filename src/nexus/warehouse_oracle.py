"""Independent exact fixed-point arithmetic for the warehouse lab."""
from collections import defaultdict
from decimal import Decimal, localcontext

MINUTE = 60_000_000
FIELDS = ("aggregate_event_count","base_quantity","quote_notional","vwap","open_price",
          "high_price","low_price","close_price","maker_quantity","nonmaker_quantity")


def scaled(value):
    with localcontext() as ctx:
        ctx.prec = 90
        n = Decimal(value)*10**18
        if n != n.to_integral_value() or n <= 0 or n >= 10**38:
            raise ValueError("invalid positive decimal(38,18)")
        return int(n)


def fixed(n, scale):
    sign = "-" if n < 0 else ""
    whole, frac = divmod(abs(n),10**scale)
    return f"{sign}{whole}.{frac:0{scale}d}"


class Bucket:
    def __init__(self):
        self.count = self.qty = self.notional = self.maker = 0
        self.first = self.last = self.low = self.high = None
    def add(self, row):
        p,q = scaled(row["price"]),scaled(row["quantity"])
        key = (row["event_time_us"],row["agg_trade_id"],p)
        self.count += 1
        self.qty += q
        self.notional += p*q
        self.maker += q if row["buyer_is_maker"] else 0
        self.first = min(self.first,key) if self.first else key
        self.last = max(self.last,key) if self.last else key
        self.low = min(self.low,p) if self.low is not None else p
        self.high = max(self.high,p) if self.high is not None else p
        if self.notional >= 10**76 or self.qty >= 10**76:
            raise ValueError("Decimal256 aggregate overflow")
    def values(self):
        return (self.count,fixed(self.qty,18),fixed(self.notional,36),fixed(self.notional//self.qty,18),
                fixed(self.first[2],18),fixed(self.high,18),fixed(self.low,18),fixed(self.last[2],18),
                fixed(self.maker,18),fixed(self.qty-self.maker,18))


class Oracle:
    def __init__(self):
        self.minutes = defaultdict(Bucket)
        self.daily = defaultdict(Bucket)
    def add(self,row):
        key = (row["venue"],row["market_type"],row["symbol"],str(row["event_date"]))
        minute = row["event_time_us"]//MINUTE*MINUTE
        self.minutes[key+(minute,)].add(row)
        self.daily[key].add(row)
    def minute_rows(self):
        return sorted(k+b.values() for k,b in self.minutes.items())
    def daily_rows(self):
        return sorted(k+b.values() for k,b in self.daily.items())
