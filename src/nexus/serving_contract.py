"""Versioned, read-only semantic queries with exact typed result contracts."""
import hashlib
import json
from pathlib import Path
from decimal import Decimal
import re

from nexus.reliability import require,integer,DAY,SYMBOL

ROOT=Path(__file__).resolve().parents[2]
DIMENSIONS=("venue","market_type","symbol","event_date","buyer_is_maker")
MEASURES=("aggregate_trade_count","distinct_aggregate_trade_ids","base_quantity","min_price","max_price")
LABELS={True:"buyer_maker",False:"buyer_taker"}
SCOPE=("binance","spot",SYMBOL,str(DAY))
# SQL is selected only from fixed identifiers/operators; no caller-provided fragments.
TRINO_TABLE="lakehouse.market.agg_trades"
SPARK_VIEW="nexus_serving_reference"


def contract(path=ROOT/"contracts/serving_metrics.json"):
    spec=json.loads(Path(path).read_text(encoding="utf-8"))
    require(spec==EXPECTED,"semantic contract drift: explicit version and implementation review required")
    return spec


def contract_digest(spec):
    require(spec==EXPECTED,"semantic contract drift")
    return hashlib.sha256(json.dumps(spec,sort_keys=True,separators=(",",":")).encode()).hexdigest()


def compile_query(spec,engine,*,snapshot=None,federated=False):
    require(spec==EXPECTED,"semantic contract drift")
    require(engine in ("spark","trino") and type(federated) is bool,"unsupported semantic query")
    require(not (engine=="spark" and (snapshot is not None or federated))
            and not (federated and snapshot is not None),"unsupported semantic source")
    if snapshot is not None:
        require(type(snapshot) is int and 0<snapshot<2**63,"invalid snapshot identifier")
    text_type="STRING" if engine=="spark" else "VARCHAR"
    table=SPARK_VIEW if engine=="spark" else TRINO_TABLE
    if snapshot is not None:
        table+=" FOR VERSION AS OF "+str(snapshot)
    table+=" f"
    dims=["f."+d for d in DIMENSIONS]
    columns=[*dims]
    columns[3]=f"CAST({dims[3]} AS {text_type})"
    if federated:
        table+=" JOIN reference.public.maker_dimension d ON f.buyer_is_maker=d.buyer_is_maker"
        columns.insert(0,"d.label")
    expressions=("COUNT(*)","COUNT(DISTINCT f.agg_trade_id)",
                 f"CAST(SUM(f.quantity) AS {text_type})",
                 f"CAST(MIN(f.price) AS {text_type})",f"CAST(MAX(f.price) AS {text_type})")
    grouping=(["d.label"] if federated else [])+dims
    return ("SELECT "+", ".join(columns+list(expressions))+" FROM "+table+
            " GROUP BY "+", ".join(grouping)+" ORDER BY "+", ".join(dims))


def exact_decimal(value):
    require(isinstance(value,str) and re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?(?:[Ee][+-]?[0-9]{1,3})?",value) is not None
            and len(value)<=128,"expected exact decimal string")
    d=Decimal(value)
    # Decimal(38,18) permits at most 20 integer digits and 18 fractional
    # digits. Accept Spark's exact scientific notation, never binary floats.
    require(d.is_finite() and (d.is_zero() or -18<=d.adjusted()<=19),"decimal magnitude")
    text=format(d,"f")
    text=text.rstrip("0").rstrip(".") if "." in text else text
    require(len(text.partition(".")[2])<=18,"decimal scale")
    return "0" if d.is_zero() else text


def normalize_rows(rows,*,federated=False):
    require(isinstance(rows,list) and 0<len(rows)<=2,"semantic group budget")
    result=[]
    seen=set()
    for raw in rows:
        require(isinstance(raw,(tuple,list)) and len(raw)==(11 if federated else 10),"semantic row width")
        row=list(raw)
        label=row.pop(0) if federated else None
        venue,market,symbol,day,side,n,distinct,q,lo,hi=row
        require((venue,market,symbol,day)==SCOPE and type(side) is bool and side not in seen,
                "semantic group identity")
        require(integer(n) and integer(distinct) and 0<n<=2_000_000 and distinct==n,"semantic grain accounting")
        require(not federated or label==LABELS[side],"semantic dimension label")
        q,lo,hi=map(exact_decimal,(q,lo,hi))
        require(Decimal(q)>0 and 0<Decimal(lo)<=Decimal(hi),"semantic measure bounds")
        seen.add(side)
        result.append({"venue":venue,"market_type":market,"symbol":symbol,"event_date":day,
                       "buyer_is_maker":side,**dict(zip(MEASURES,(n,distinct,q,lo,hi)))})
    return sorted(result,key=lambda x:x["buyer_is_maker"])


def compare(expected,actual,*,federated=False):
    reference=normalize_rows(expected)
    observed=normalize_rows(actual,federated=federated)
    require(reference==observed,"semantic cross-engine mismatch")
    return observed


def validate_group_records(groups):
    require(isinstance(groups,list),"semantic groups")
    columns=DIMENSIONS+MEASURES
    require(all(isinstance(g,dict) and set(g)==set(columns) for g in groups),"semantic record shape")
    normalized=normalize_rows([[g[k] for k in columns] for g in groups])
    require(groups==normalized,"noncanonical semantic evidence")
    return sum(g["aggregate_trade_count"] for g in normalized)


EXPECTED={
  "schema_version": 1,
  "contract_version": "1.0.0",
  "source_grain": [
    "venue",
    "market_type",
    "symbol",
    "agg_trade_id"
  ],
  "group_dimensions": [
    "venue",
    "market_type",
    "symbol",
    "event_date",
    "buyer_is_maker"
  ],
  "timezone": "UTC",
  "measures": [
    {
      "name": "aggregate_trade_count",
      "operation": "count_rows",
      "unit": "aggregate trade events"
    },
    {
      "name": "distinct_aggregate_trade_ids",
      "operation": "count_distinct_agg_trade_id",
      "unit": "aggregate trade IDs within venue/market/symbol/day/maker"
    },
    {
      "name": "base_quantity",
      "operation": "sum_quantity",
      "unit": "base asset units",
      "type": "decimal(38,18)"
    },
    {
      "name": "min_price",
      "operation": "min_price",
      "unit": "quote asset per base asset",
      "type": "decimal(38,18)"
    },
    {
      "name": "max_price",
      "operation": "max_price",
      "unit": "quote asset per base asset",
      "type": "decimal(38,18)"
    }
  ],
  "dimension_join": {
    "key": "buyer_is_maker",
    "cardinality": "many_to_one",
    "coverage": "complete",
    "labels": {
      "true": "buyer_maker",
      "false": "buyer_taker"
    }
  },
  "scope": "One verified UTC symbol/day partition; aggregate trade rows are not underlying individual trade count; buyer-is-maker is not buy/sell direction."
}
