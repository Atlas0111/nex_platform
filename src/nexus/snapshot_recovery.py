"""Actual Iceberg main-pointer rollback and restoration observed by Spark and Trino."""
import argparse
import json
import math
from pathlib import Path
import time

from nexus.ingestion import atomic_json,utc_now
from nexus.reliability import require
from nexus.remote_lakehouse import session,snapshot_id,TABLE,ICEBERG_VERSION
from nexus.trino_serving import query,SQL_TABLE,TRINO_VERSION
from nexus.partition_recovery import prepare,fixture,compare,normalized,spark_rows,counts

PHASES=("corrected","rolled_back","restored")
CHECKS={"runtime_versions","distinct_snapshots","initial_corrected_pointer","actual_rollback_pointer",
        "actual_restore_pointer","spark_parity_all_phases","trino_parity_all_phases",
        "partition_conservation","retained_snapshot_history"}
SCOPE="Synthetic six-partition 24-row fixture. Spark changes the actual Iceberg main pointer to the earlier snapshot and then restores the corrected snapshot. Both Spark and Trino read current rows at all three phases. Single-session visibility timings include query time and retries; no production recovery-time or concurrent-writer claim."

def validate_snapshots(s):
    require(set(s)=={"initial","corrected"} and len(set(s.values()))==2 and
            all(isinstance(v,str) and v.isdigit() and 0<int(v)<2**63 for v in s.values()),"snapshot IDs")

def expected_pointer(s,phase):
    validate_snapshots(s)
    require(phase in PHASES,"phase")
    return s["initial" if phase=="rolled_back" else "corrected"]

def validate_report(r):
    require(r["schema_version"]==1 and r["mode"]=="synthetic_snapshot_recovery" and r["status"]=="passed","report identity")
    require(r["scope"]==SCOPE and r["spark_version"]=="3.5.5" and r["iceberg_version"]==ICEBERG_VERSION and r["trino_version"]==TRINO_VERSION,"runtime and scope")
    s=r["snapshots"]
    validate_snapshots(s)
    require(set(r["phases"])==set(PHASES),"phase coverage")
    for phase,item in r["phases"].items():
        require(item["snapshot_id"]==expected_pointer(s,phase),"actual main pointer")
        expected=fixture(phase!="rolled_back")
        compare(item["spark_rows"],expected)
        compare(item["trino_rows"],expected)
        require(item["partition_counts"]==counts(expected),"partition coverage")
        require(type(item["visibility_attempts"]) is int and 1<=item["visibility_attempts"]<=12,"bounded visibility attempts")
        t=item["visibility_seconds"]
        require(type(t) in (int,float) and math.isfinite(t) and t>=0,"visibility time")
    require(set(r["retained_snapshots"])==set(s.values()) and len(r["retained_snapshots"])==2,"retained history")
    require(set(r["validation"])==CHECKS and all(v is True for v in r["validation"].values()),"validation checks")
    return True

def current_trino(expected):
    sql="SELECT cast(event_date AS varchar),symbol,agg_trade_id,cast(price AS varchar),cast(quantity AS varchar),event_time_us,buyer_is_maker FROM "+SQL_TABLE+" ORDER BY event_date,symbol,agg_trade_id"
    start=time.monotonic()
    for attempt in range(1,13):
        rows=query(sql)
        # Reject malformed data immediately; only a valid stale snapshot can be retried.
        observed=normalized(rows)
        if observed==normalized(expected):
            return rows,attempt,time.monotonic()-start
        require(observed in (normalized(fixture()),normalized(fixture(True))),"unexpected Trino rows")
        if attempt<12:
            time.sleep(2)
    raise ValueError("Trino current snapshot not visible within attempt budget")

def verify(state_path,evidence):
    require(not evidence.exists(),"fresh evidence required")
    state=json.loads(state_path.read_text())
    s=state["snapshots"]
    validate_snapshots(s)
    require(query("SELECT version()")==[[TRINO_VERSION]],"Trino runtime")
    spark=session(state["bucket"])
    spark.sparkContext.setLogLevel("WARN")
    phases={}
    try:
        require(spark.version=="3.5.5","Spark runtime")
        for phase in PHASES:
            target=expected_pointer(s,phase)
            if phase=="rolled_back":
                spark.sql(f"CALL remote.system.rollback_to_snapshot(table => 'market.agg_trades', snapshot_id => {target})").collect()
            elif phase=="restored":
                spark.sql(f"CALL remote.system.set_current_snapshot(table => 'market.agg_trades', snapshot_id => {target})").collect()
            spark.catalog.refreshTable(TABLE)
            pointer=snapshot_id(spark)
            require(pointer==target,"main pointer transition")
            expected=fixture(phase!="rolled_back")
            actual=spark_rows(spark.table(TABLE))
            compare(actual,expected)
            rows,attempts,elapsed=current_trino(expected)
            phases[phase]={"snapshot_id":pointer,"spark_rows":actual,"trino_rows":rows,
                           "partition_counts":counts(actual),"visibility_attempts":attempts,"visibility_seconds":elapsed}
        retained=sorted(str(x[0]) for x in spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots").collect())
        report={"schema_version":1,"mode":"synthetic_snapshot_recovery","status":"passed",
                "run_id":state["run_id"],"completed_at":utc_now(),"engine":"Iceberg main snapshot recovery / Spark / Trino",
                "spark_version":spark.version,"iceberg_version":ICEBERG_VERSION,"trino_version":TRINO_VERSION,
                "snapshots":s,"phases":phases,"retained_snapshots":retained,"validation":dict.fromkeys(sorted(CHECKS),True),"scope":SCOPE}
        validate_report(report)
    finally:
        spark.stop()
    atomic_json(evidence,report)
    print("NEXUS_SNAPSHOT_RECOVERY_BEGIN")
    print(json.dumps(report,sort_keys=True))
    print("NEXUS_SNAPSHOT_RECOVERY_END")

def main():
    p=argparse.ArgumentParser()
    p.add_argument("phase",choices=("prepare","verify"))
    p.add_argument("--state",type=Path,default=Path("data/snapshot_recovery/state.json"))
    p.add_argument("--evidence",type=Path,default=Path("data/evidence/snapshot_recovery.json"))
    a=p.parse_args()
    if a.phase=="prepare":
        prepare(a.state)
    else:
        verify(a.state,a.evidence)

if __name__=="__main__":
    main()
