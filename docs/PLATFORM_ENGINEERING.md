# Platform engineering

Disposable infrastructure, loopback-only evidence API and bounded local execution. No authenticated IAM, production resource guarantee or externally immutable logging.

## Contents

- [Terraform disposable infrastructure lifecycle](#terraform_lifecycle)
- [Validated read-only evidence API & HTTP telemetry](#evidence_api)
- [Isolated API container deployment & replacement](#api_container)
- [Bounded control-plane recovery & audited execution](#control_acceptance)
- [Bounded planning](#control-plan)
- [Worker recovery](#worker-recovery)
- [Admission policy](#admission-policy)
- [Audit integrity](#audit)

## terraform_lifecycle

**Terraform disposable infrastructure lifecycle** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/terraform_lifecycle).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### v2.4 — Declarative infrastructure lifecycle

Status: verified disposable Terraform/Docker integration.

Terraform 1.11.4 and Docker provider 3.6.2 manage a fresh randomly named local internal network, two pinned image tags and disposable PostgreSQL 16.6 / Kafka 3.8.1 containers. No published host ports, no cloud account, no persistent service. The workflow uses one standard runner and a 15-minute timeout. Local execution requires Linux/WSL2, a dedicated test Docker daemon, and the pinned Terraform binary. Run from repository root with PYTHONPATH=src python -m nexus.terraform_lab after installing the ETL requirements. The Docker provider accesses the local Unix socket; do not point it at a shared or production daemon.

The runner copies the configuration to a private temporary directory, generates a fresh 48-hex-character PostgreSQL credential, checks the exact five-resource saved create plan, applies it, checks the actual state resource set and absence of port bindings, runs real SQL and Kafka producer/consumer probes, requires a repeat plan exit code zero, checks the exact saved destroy plan, applies it, and verifies both empty Terraform state and absence of the exact two containers and network. Image cache retention is intentional. All plans, state, provider downloads and generated credentials remain temporary; only sanitized evidence JSON is retained for seven days. Version pins are not a committed dependency lock or image digest pin. No remote state or production infrastructure claim.

Acceptance expectations: all eleven checks passed; two PostgreSQL rows and three Kafka records match the fixture. No actual observations are published until integration succeeds. The existing v2.3 evidence remains valid and is not rerun.

References: https://registry.terraform.io/providers/kreuzwerker/docker/3.6.2 and https://developer.hashicorp.com/terraform/cli/commands/plan.

First integration run 46616721319 passed SQL and Kafka probes but failed the repeat plan. Docker memory and memory-plus-swap are now explicitly equal (no swap) to avoid daemon-derived defaults. A failed repeat plan prints only resource addresses, action names and changed top-level attribute names; never plan values or credentials. Actual convergence verified on the corrected run.

## Verified execution

Run 46617626509: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46617626509. All eleven checks passed at 2026-12-01T09:34:07.800358+00:00. Five managed resources, exact PostgreSQL and Kafka probe outputs, repeat plan exit 0, empty state and verified container/network removal. Unsigned evidence receipt: frontend/data/evidence/46617626509.json. No paid cloud infrastructure or production claim.


</details>

## evidence_api

**Validated read-only evidence API & HTTP telemetry** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/evidence_api).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### V4.1 — Local evidence API and operational telemetry

Status: verified integration.

A dependency-light Python HTTP service binds only to 127.0.0.1 and validates the existing public snapshot, evidence receipts and distribution configuration before listening. It serves immutable, allowlisted run metadata, a paginated run list (maximum 50 per request), the capability registry, readiness for the loaded snapshot, and process-local HTTP status counters. It never exposes arbitrary files, raw archives, database queries, pipeline execution or credentials. There is no persistent scheduler, public backend, authentication or production hosting claim.

## Reproduce

Install requirements-etl.txt and run:

```sh
PYTHONPATH=src python -m nexus.evidence_api serve
curl http://127.0.0.1:8765/health
curl 'http://127.0.0.1:8765/v1/runs?limit=5&offset=0'
curl http://127.0.0.1:8765/v1/capabilities
curl http://127.0.0.1:8765/metrics
PYTHONPATH=src python -m nexus.evidence_api verify
```

The manual **Local evidence API and telemetry** workflow uses a fresh ephemeral port, actual HTTP requests, exact metadata parity, validation failure on tampered schema, bounded pagination, missing-ID and method guards, and observed request-counter reconciliation. Metrics exclude the response currently being generated and reset on process exit; not real workload traffic or pipeline health. Standard runner, five-minute timeout and seven-day JSON evidence retention. No public distribution changes or historical reruns.

## Verified execution

Run 46623280520: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46623280520. All ten checks passed at 2026-12-01T10:07:10.480186+00:00. Validated 22 capabilities and 22 runs at snapshot version 3.3.0; observed eight completed requests before the metrics response (five 200, one 400, one 404, one 405). Unsigned receipt: frontend/data/evidence/46623280520.json.


</details>

## api_container

**Isolated API container deployment & replacement** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/api_container).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### V4.3 — Isolated API container deployment and restart

Status: verified integration.

Build a version-tagged Python 3.11.11 slim image from a curated tracked-source context: API code, contracts, guides, validated evidence and the pinned PyArrow dependency. The base tag is not digest-pinned; actual compatibility must be established by the integration workflow. No raw market archives, credentials or repository history enter the context. No image push or external runtime network.

Run the API in a non-root container with a read-only root filesystem, no published ports, network none, all capabilities dropped, no-new-privileges, 512 MiB memory, one CPU and 64 PIDs. Actual Docker healthchecks probe the internal loopback listener. Verify the loaded snapshot digest, capability count and allowlisted run detail, issue a rejected HTTP POST, then remove the container and start a new instance from the same image. The replacement must expose the same validated data but no inherited 405 counter. Healthcheck requests may increment the 200 counter concurrently; exact 200 totals are not a restart acceptance criterion.

After the candidate is merged, execute **Isolated API container deployment and restart** once from main. A standard runner with a ten-minute timeout builds one image and retains only a sanitized JSON report for seven days. No registry hosting, public deployment, uptime SLA, failover or production recovery claim.

## Verified execution

Run 46625200713: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46625200713. All twelve checks passed at 2026-12-01T10:18:57.544382+00:00. Both containers healthy, UID 10001, isolated network, read-only root and bounded resources. First container observed five HTTP 200 responses and one 405; replacement observed five 200 and no 405. Same image and snapshot digest, distinct container identities. Unsigned receipt: frontend/data/evidence/46625200713.json.


</details>

## control_acceptance

**Bounded control-plane recovery & audited execution** — [Verified report](https://nex-platform.pages.dev/#evidence-docs/control_acceptance).

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### V5.5 — Joint acceptance evidence and release handoff

Status: joint acceptance verified; candidate review pending.

## PR-CI provenance

The joint acceptance is one capability group and one report with both recovery and admission/audit subreports. This avoids duplicate workflow identifiers and allows the existing receipt ownership model to remain intact. The report records exact PR head and base, merge checkout commit and tree; capture GitHub's successful verify and merge-gate jobs and the selected acceptance step. Check the actual merged main commit tree against the tested tree before archiving. The archival schema supports pull_request only for the new joint mode; all historical dispatch receipts retain their original provenance. This is unsigned, captured metadata, not a GitHub attestation.

## Candidate exit criteria

- Confirm actual joint acceptance and both nested validators, with no skipped required gate.
- Register the combined report once in the validated snapshot, receipt archive, release registry and seven-page portal; do not change historical dates or count unverified capabilities.
- Validate the current candidate through the existing offline suite, browser checks and tracked-source package smoke test.
- Review public distribution separately. Keep nex_platform and the currently deployed site unchanged until a reviewed release import; do not claim deployment or production readiness from a development merge.
- Close superseded stacked PRs with links to the promoted PR after acceptance.

No manual replay of previously verified engines, no new paid resources, no routine CI artifact upload. A separately requested reviewed release package and public candidate acceptance may still require explicit dispatch.

## Verified joint execution

PR #55 and run 46627093543: https://github.com/Atlas0111/NEXUS-Data-Engineering-Platform/actions/runs/46627093543. Required verify and merge-gate jobs succeeded; the selected integration step completed successfully. Tested merge tree c76047da01f9dd38a6370379912aedd0d72b38b1 matches merged commit e21ce9cb55baa84be0865236f369e4f9d47f6eb7. The worker-recovery subreport passed eleven checks, admission/audit passed ten, and the joint report passed all three checks. Completed 2026-12-01T10:30:00.232508+00:00. Archived as frontend/data/evidence/46627093543.json. Not a deployed release.


</details>

## control-plan

**Bounded planning**.

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### V5.1 — Bounded control-plane planning

Status: consolidated implementation candidate; integration pending.

Plan an allowlisted local task DAG with deterministic dependency closure, explicit CPU and memory planning units, a parallelism ceiling, and a conservative attempt-seconds reservation that includes every permitted retry. Reject unknown tasks, excessive budgets and impossible resource requests. Hash the canonical plan and reject any drift on validation. This is a resource admission model, not an actual CPU/memory limiter, billing estimate or distributed scheduler. No arbitrary command input.

Example: PYTHONPATH=src python -m nexus.control_plan --targets verify_publication verify_evidence --output data/control-plan.json

The downstream V5.2 integration exercises this plan together with a durable executor in one opt-in workflow. No independent engine rerun.


</details>

## worker-recovery

**Worker recovery**.

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### V5.2 — Durable bounded local control plane

Status: consolidated implementation candidate; integration pending.

Consume the V5.1 immutable resource plan. SQLite BEGIN IMMEDIATE serializes claims and records attempts, expiring leases and completion tokens. Run the permitted tasks serially, even when the plan allows parallel execution. Reject stale completion tokens, exhaust retries fail-closed and block downstream tasks. Verify a real child-process exit after a committed claim, reclaim the expired lease, finish the DAG and reopen the database to verify the exact event sequence. The DAG validates the two synthetic input adapters, publishes and revalidates typed Parquet, and validates the existing evidence snapshot. Raw task tokens and the SQLite database are not exported.

The plan reserves estimated attempt-seconds, CPU and memory units; the local executor does not enforce hard task-level CPU/memory quotas or distributed leases. The workflow has a five-minute timeout. Lease fencing covers SQLite completion, not arbitrary external effects. The fixture publication is idempotent; there is no exactly-once external execution guarantee.

The V5.4 promoted PR runs this lab in its joint selected CI acceptance. The manual workflow remains available for debugging. One standard runner and seven-day sanitized JSON evidence retention. No historical rerun, scheduled work or public distribution change.


</details>

## admission-policy

**Admission policy**.

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### V5.3 — Control-plane admission policy

Status: promoted implementation candidate; validation pending.

Apply a fail-closed local policy to the validated immutable V5.1 plan. Viewer, operator and reviewer are synthetic role labels, not verified identities. Only the operator can execute the two designated terminal targets, within the existing bounded resource plan. Unknown roles/actions, unauthorized targets, tampered plans and unreviewed policy changes are rejected. The decision contains a canonical policy digest and plan ID; unknown free-text caller inputs are redacted.

V5.4 integrates the gate with an audited execution wrapper. Direct access to the underlying local executor remains available to developers; this is not an authentication, operating-system authorization or production security boundary. No new dependencies or separate runner.


</details>

## audit

**Audit integrity**.

<details>
<summary>Reproduction notes and original experiment scope</summary>

Historical milestone notes below preserve the original scope and commands; see the current evidence registry for acceptance status.

### V5.4 — Audited control-plane execution

Status: promoted implementation candidate; integration pending.

Wrap the local control plane with V5.3 admission. Five denied fixture requests (unauthorized roles, unknown role, altered plan, unauthorized target) must produce decision records but no execution database. One allowed operator executes a bounded two-task DAG, validates existing evidence and reopens the durable state. Link each decision and execution record with canonical SHA-256, including the plan and policy identities. Verify the exact decision sequence and reject a modified historical record.

The audit file is a bounded single-writer local lab. Hash linkage detects inconsistent edits but is neither externally anchored nor tamper-proof against a complete rewrite or truncation. Role labels are synthetic; this is not IAM, an immutable audit service or a production security boundary. No arbitrary commands, paid infrastructure or persistent services. The selected PR CI runs this lab together with V5.2 recovery. The manual workflow remains available for debugging. One standard runner, five-minute timeout, seven-day sanitized evidence retention. No historical engine rerun.


</details>
