# NEXUS v1.0 release review

Release candidate. Repository merge, final CI, version tag and deployment verification are separate milestones.

## Scope and acceptance

- Six engineering modules have reviewed historical evidence; the integrated Airflow workflow also passed seven tasks, 18 gate checks and nine fault scenarios.
- One verified source fingerprint across full-day batch engines; bounded 50,000-message replay for streaming. No unique-record double counting.
- Public snapshot links identify actual workflow and source commit. The Python reliability gate rejects mismatched reports; browser smoke tests cover seven pages and missing/invalid snapshot handling.
- Static portal contains no live service controls, private credentials or raw market data.
- Versioned evidence is durable; GitHub Actions artifacts may expire.

## Implemented scope versus original system design

The original system design is a target specification, not a list of implemented production guarantees. The actual implementation has a local filesystem Bronze/Silver generation manifest, explicit bounded CLI backfill, and two Airflow DAGs: market_daily (ETL) and integrated_reliability (sequential module labs). It records failure metadata and rejects invalid rows, but does not implement a separate row-level quarantine store, rolling scheduler, production control database, arbitrary multi-partition warehouse correction or distributed release transaction. Kafka and ClickHouse run temporarily; Iceberg uses HadoopCatalog. The final warehouse and lakehouse are independent consumers of Silver. No object-store concurrency, multi-day integrated run, disaster recovery SLA or complete dependency lockfile is claimed. Core component versions are pinned; the tested ClickHouse patch is recorded in evidence, while its workflow uses the 25.8 LTS image series. Browser checks are functional smoke tests, not a comprehensive accessibility or security audit.

## Release procedure

1. Validate the public snapshot with PYTHONPATH=src python -m nexus.reliability.
2. Run the offline test suite and browser smoke workflow. Inspect its desktop/mobile screenshots.
3. Merge the release candidate PR after checks succeed. Verify main CI.
4. Create the v1.0.0 tag and release against the verified merged commit, only after review. Do not tag a feature branch.
5. Deploy frontend/ to the configured Cloudflare Pages project. Verify that the deployed snapshot matches the merged public JSON, that all seven hash routes render, and that links open the correct repository/workflows. Record the actual deployment URL separately; a repository merge is not evidence of a successful deployment.

## Troubleshooting

| Symptom | Investigation |
|---|---|
| Source unavailable or hash mismatch | Check upstream ZIP/CHECKSUM. Do not bypass validation or assume zero activity. |
| Committed Silver checksum mismatch | Preserve the failure evidence; investigate storage and rebuild in a fresh root. |
| Spark/Kafka/Iceberg runtime resolution | Check Java 17, Spark 3.5.5, Scala 2.12 and pinned Maven runtime. |
| dbt resolver failure | Use the tested independent warehouse environment; see requirements-warehouse.txt. |
| ClickHouse aggregation alias error | Keep aggregation aliases distinct from source fields; compute VWAP in outer projection. |
| Failed module or release gate | Inspect the actual job log, keep prior evidence, fix in a separate reviewed branch. |
| Stale deployment | Compare deployed data/snapshot.json with the current merged commit; check deployment source and build output directory. |
| Local console cannot fetch evidence | Serve frontend/ over HTTP rather than opening index.html as a file. |

When repeating a failed historical workflow after a code change, dispatch a fresh run from the repaired main branch instead of re-running the old commit. Do not publish partial or failed report metrics as successful results.

## Browser verification

Install playwright==1.51.0, run python -m playwright install chromium, then python scripts/check_portal.py. The script serves the actual frontend locally and checks all seven pages at 1440px and 390px, evidence labels, local overflow, repository links, and missing/invalid snapshot states. Screenshots from the actual browser are placed under data/portal_screenshots and uploaded by the browser workflow. No screenshots are fabricated or committed to the public console.

## v2.0 candidate supersedes the v1.0 release checklist

See docs/V2.0_RELEASE_CANDIDATE.md for the current twelve-capability registry, scope and release migration requirements. Existing v1.0 evidence remains historical. NEXUS CI now runs PR-only; no redundant main-push check is required. The formal tag and deployment must still be independently verified.
