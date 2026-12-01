"""Isolated snapshot expiration and orphan cleanup; never run against shared tables."""
from datetime import datetime,timezone,timedelta
from nexus.reliability import require
from nexus.lakehouse_pruning import load_table
from nexus.remote_lakehouse import object_key


def validate_lifecycle(r):
    require(r["snapshots_before"]==2 and r["snapshots_after"]==1 and
            r["expired_snapshot_absent"] is True,"snapshot expiration")
    require(r["active_rows"]==4 and r["active_parity"]=={"only_actual":0,"only_expected":0},
            "maintenance parity")
    require(r["orphan_candidates"]==1 and r["orphans_removed"]==1 and
            r["orphan_absent"] is True and r["active_files_preserved"] is True,
            "orphan cleanup accounting")
    return True


def exists(client,bucket,key):
    from nexus.object_storage import code
    try:
        client.head_object(Bucket=bucket,Key=key)
        return True
    except Exception as exc:
        if code(exc) in ("404","NoSuchKey","NotFound"):
            return False
        raise


class RecordingConsumer:
    """Java Consumer proxy: record paths only, with no deletion capability."""
    class Java:
        implements=["java.util.function.Consumer"]

    def __init__(self):
        self.paths=[]

    def accept(self,path):
        self.paths.append(str(path))


def expire_one_snapshot(actions,table,expired_id,retained_id):
    """Use the pinned Iceberg Action API, avoiding CALL parser expressions."""
    require(type(expired_id) is int and type(retained_id) is int and
            0<expired_id<2**63 and 0<retained_id<2**63 and expired_id!=retained_id,
            "unsafe snapshot expiration target")
    table.refresh()
    require(table.currentSnapshot().snapshotId()==retained_id,
            "current snapshot changed before expiration")
    actions.expireSnapshots(table).expireSnapshotId(expired_id).execute()


def run_lifecycle(spark,client,bucket,namespace="remote.maintenance"):
    from pyspark.sql import functions as F
    name=namespace+".lifecycle"
    source=spark.range(4).withColumnRenamed("id","event_id")
    source.writeTo(name).using("iceberg").create()
    table=load_table(spark,name)
    first=str(table.currentSnapshot().snapshotId())
    # Replace the entire synthetic table so the old data file is no longer active.
    expected=source.withColumn("event_id",F.col("event_id")+10)
    expected.writeTo(name).overwrite(F.lit(True))
    table.refresh()
    second=str(table.currentSnapshot().snapshotId())
    require(first!=second,"lifecycle distinct snapshots")
    before=spark.sql(f"SELECT snapshot_id FROM {name}.snapshots").count()
    require(before==2,"unexpected synthetic history")
    active={object_key(str(x[0]),bucket) for x in spark.sql(f"SELECT file_path FROM {name}.files WHERE content=0").collect()}
    require(bool(active) and len(active)<=32,"active file budget")
    actions=spark.sparkContext._jvm.org.apache.iceberg.spark.actions.SparkActions.get(spark._jsparkSession)
    expire_one_snapshot(actions,table,int(first),int(second))
    table.refresh()
    remaining={str(x[0]) for x in spark.sql(f"SELECT snapshot_id FROM {name}.snapshots").collect()}
    require(remaining=={second},"expiration removed wrong snapshot")
    print("NEXUS_MAINTENANCE_EXPIRATION_PASSED",flush=True)
    # Restrict orphan discovery to a dedicated directory in this synthetic table.
    # This lab intentionally advances the cutoff; never copy that to production.
    location=str(table.location()).rstrip("/")
    orphan_uri=location+"/data/nexus-orphan-lab/unused.bin"
    orphan_key=object_key(orphan_uri,bucket)
    client.put_object(Bucket=bucket,Key=orphan_key,Body=b"isolated synthetic orphan",IfNoneMatch="*")
    require(exists(client,bucket,orphan_key),"orphan staging")
    # The SQL procedure enforces a minimum retention interval. The Action API
    # supports an isolated lab cutoff and a custom non-destructive Consumer.
    # List real S3 objects, not fabricated timestamps or paths.
    prefix=orphan_key.rsplit("/",1)[0]+"/"
    listed=client.list_objects_v2(Bucket=bucket,Prefix=prefix,MaxKeys=10)
    objects=listed.get("Contents",[])
    require(not listed.get("IsTruncated") and {x["Key"] for x in objects}=={orphan_key},
            "unexpected objects in isolated orphan prefix")
    candidates=spark.createDataFrame(
        [(f"s3://{bucket}/{x['Key']}",x["LastModified"]) for x in objects],
        "file_path string,last_modified timestamp")
    from pyspark.java_gateway import ensure_callback_server_started
    ensure_callback_server_started(spark.sparkContext._gateway)
    no_delete=RecordingConsumer()
    # Prove the callback works in this exact Spark/Py4J runtime before asking
    # Iceberg to enumerate files; the probe has no storage side effects.
    probe=spark.sparkContext._jvm.java.util.ArrayList()
    probe.add("callback-probe")
    probe.forEach(no_delete)
    require(no_delete.paths==["callback-probe"],"JVM callback preflight")
    no_delete.paths.clear()
    cutoff=int((datetime.now(timezone.utc)+timedelta(minutes=5)).timestamp()*1000)
    result=(actions.deleteOrphanFiles(table).compareToFileList(candidates._jdf)
            .olderThan(cutoff).deleteWith(no_delete).execute())
    dry={str(x) for x in result.orphanFileLocations()}
    require(dry=={orphan_uri} and no_delete.paths==[orphan_uri] and exists(client,bucket,orphan_key),
            "unexpected orphan candidates; refusing deletion")
    # Only the explicitly staged object can be deleted; no generic bulk deletion.
    client.delete_object(Bucket=bucket,Key=orphan_key)
    require(not exists(client,bucket,orphan_key),"orphan deletion mismatch")
    removed=dry
    actual=spark.table(name).select("event_id")
    report={"snapshots_before":before,"snapshots_after":len(remaining),"expired_snapshot_absent":first not in remaining,
            "active_rows":actual.count(),"active_parity":{"only_actual":actual.exceptAll(expected).count(),
            "only_expected":expected.exceptAll(actual).count()},"orphan_candidates":len(dry),"orphans_removed":len(removed),
            "orphan_absent":not exists(client,bucket,orphan_key),
            "active_files_preserved":all(exists(client,bucket,k) for k in active),
            "scope":"Disposable synthetic table; explicit old snapshot ID, dedicated orphan prefix, Iceberg Action candidate discovery with no-op deletion, exact allowlist before single S3 DELETE. Future cutoff is for this isolated fixture only, not production retention."}
    validate_lifecycle(report)
    return report
