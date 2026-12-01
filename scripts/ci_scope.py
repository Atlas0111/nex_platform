"""Conservative CI routing for the changed files in a pull request.

Keep the expensive engine workflows callable and dispatchable. Unknown source,
configuration or workflow changes opt into the full suite rather than silently skip.
Evidence and documentation do not reinstall every engine.
"""
import argparse
from fnmatch import fnmatchcase
import subprocess
import os

LABS=("spark","streaming","warehouse","iceberg","reliability","backfill","cdc","cdc_downstream","observability")
ROUTES={
    "spark":("src/nexus/spark*.py","tests/test_spark*.py","requirements-spark.txt"),
    "streaming":("src/nexus/stream*.py","tests/test_stream*.py","contracts/replay_event.json","requirements-stream.txt","requirements-spark.txt","src/nexus/spark*.py"),
    "warehouse":("src/nexus/warehouse*.py","tests/test_warehouse*.py","warehouse/**","requirements-warehouse.txt"),
    "iceberg":("src/nexus/iceberg*.py","src/nexus/spark*.py","requirements-spark.txt"),
    "reliability":("orchestration/**","requirements-airflow*.txt","tests/test_reliability.py"),
    "backfill":("src/nexus/backfill*.py","src/nexus/warehouse*.py","tests/test_backfill*.py","warehouse/**","requirements-warehouse.txt"),
    "cdc":("src/nexus/cdc_lab.py","src/nexus/cdc_state.py","tests/test_cdc_state.py","infra/cdc/**","requirements-cdc.txt"),
    "cdc_downstream":("src/nexus/cdc*.py","tests/test_cdc*.py","infra/cdc/**","requirements-cdc*.txt","src/nexus/streaming.py","src/nexus/iceberg_lab.py","src/nexus/warehouse.py","requirements-spark.txt","requirements-stream.txt"),
    "observability":("src/nexus/observability.py","tests/test_observability.py","requirements-observability.txt"),
}
SHARED=("src/nexus/etl.py","src/nexus/ingestion.py","src/nexus/contracts.py","src/nexus/__init__.py","contracts/agg_trade.json","requirements-etl.txt")
DOCS=("README.md","AGENTS.md","LICENSE","LICENSE.*","docs/**",".gitignore")


def matches(path,patterns):
    return any(fnmatchcase(path,p) for p in patterns)


def classify(paths):
    flags={k:False for k in ("offline","browser",*LABS)}
    for path in paths:
        if matches(path,DOCS):
            continue
        if path=="frontend/data/snapshot.json":
            flags["browser"]=True
            continue
        if path.startswith("frontend/") or path in ("scripts/check_portal.py",".github/workflows/portal.yml"):
            flags["browser"]=True
            continue
        if path in ("scripts/ci_scope.py","tests/test_ci_scope.py",".github/workflows/ci.yml",
                    "src/nexus/storage_benchmark.py","tests/test_storage_benchmark.py",
                    ".github/workflows/storage_benchmark.yml",
                    "src/nexus/object_storage.py","tests/test_object_storage.py",
                    "requirements-object-storage.txt",".github/workflows/object_storage.yml",
                    "src/nexus/governance.py","tests/test_governance.py","contracts/silver_schema_v1.json",
                    "contracts/catalog_policy.json","src/nexus/release_index.py","tests/test_release_index.py",
                    "contracts/release_capabilities.json","src/nexus/release_receipts.py",
                    "tests/test_release_receipts.py","scripts/export_release.py",
                    "tests/test_release_bundle.py",".github/workflows/release_package.yml",
                    "scripts/verify_distribution.py","tests/test_verify_distribution.py",
                    ".github/workflows/public_release_verify.yml"):
            # Storage fixtures use only the existing ETL dependencies. Historical benchmark is dispatch-only.
            flags["offline"]=True
            continue
        if path=="src/nexus/reliability.py":
            # The release gate runs in the core job on every PR. No Airflow install
            # needed for a pure report-validation change.
            flags["offline"]=True
            continue
        flags["offline"]=True
        if matches(path,SHARED):
            # Shared source contracts affect every historical consumer.
            for k in ("spark","streaming","warehouse","iceberg","reliability","backfill","observability"):
                flags[k]=True
            continue
        selected=[k for k in LABS if matches(path,ROUTES[k]) or path==f".github/workflows/{k}.yml"]
        if selected:
            for k in selected:
                flags[k]=True
        else:
            # Includes new engine workflows and dependency changes until explicitly routed.
            for k in LABS:
                flags[k]=True
    # The downstream lab runs the actual CDC capture/restart internally.
    # Keep standalone CDC if its own workflow changed (validated separately below).
    if flags["cdc_downstream"] and ".github/workflows/cdc.yml" not in paths:
        flags["cdc"]=False
    return flags


def changed_paths(base,head):
    # Use the actual PR merge base and head; include both sides of renames.
    output=subprocess.check_output(["git","diff","--name-only","--no-renames","-z",f"{base}...{head}"])
    return [os.fsdecode(p) for p in output.split(b"\0") if p]


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--base",required=True)
    parser.add_argument("--head",required=True)
    a=parser.parse_args()
    paths=changed_paths(a.base,a.head)
    flags=classify(paths)
    print("Changed files:",*paths,sep="\n  ")
    print("CI scope:",flags)
    with open(os.environ["GITHUB_OUTPUT"],"a",encoding="utf-8") as out:
        for k,v in flags.items():
            out.write(f"{k}={str(v).lower()}\n")


if __name__=="__main__":
    main()
