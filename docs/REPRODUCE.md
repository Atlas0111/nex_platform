# Reproduce and verify NEXUS

Use Python 3.11, Linux or WSL2. The static console does not require all engines or a cloud account.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --only-binary=:all: -r requirements-etl.txt
PYTHONPATH=src python -m unittest discover -s tests -v
PYTHONPATH=src python -m nexus.reliability
python -m http.server 8000 --directory frontend
```

For browser checks, install playwright==1.51.0, run python -m playwright install chromium, then python scripts/check_portal.py. Screenshots are local outputs, not fabricated evidence.

Use the documented workflows and bounded parameters in [pipelines](PIPELINES.md), [storage and serving](DATA_PLATFORM.md), [recovery](RELIABILITY.md), and [platform engineering](PLATFORM_ENGINEERING.md) to reproduce individual experiments. Do not run all engines simply to review the portfolio.

## distribution

The 26 execution receipts retain original timestamps and source commits. They are unsigned copies of captured GitHub Actions metadata, not GitHub attestations. The private development repository retains the original milestone documents; public source includes six thematic guides and README. Historical notes in folded sections retain their original scope and procedure.

Export only a reviewed development commit:

```bash
python scripts/export_release.py --repository Atlas0111/nex_platform
```

The exporter validates tracked source paths and sizes, excludes development-only notes, preserves historical receipts and rewrites only the distribution configuration. It validates the trusted extracted code; a heuristic secret scan is not a full security audit. The archive omits Git history and raw datasets.

## upgrade

For an existing public checkout, review a read-only upgrade plan:

```bash
python scripts/plan_release_upgrade.py --baseline /path/to/nex_platform --candidate /path/to/reviewed-candidate.zip
```

The planner verifies manifest checksums and exact tracked inventory, requires a higher version and the same destination, and rejects any change/removal of earlier evidence receipts. Review explicit added, changed and removed paths before importing the package into a feature branch. Preserve public Git history.

## rehearsal

```bash
python scripts/rehearse_release.py --repository Atlas0111/nex_platform
```

The rehearsal creates two byte-identical ZIPs, verifies the manifest, runs the trusted extracted release validator, stages every file in a temporary Git index and verifies source identity. It does not publish or deploy.

## acceptance

After import, run python scripts/verify_distribution.py --imported, and independently verify the merged public version using the Verify public release candidate workflow. Optionally supply the deployed HTTPS root to verify exact portal file parity. No historical engine reruns are needed for presentation-only changes. The deployed site is https://nex-platform.pages.dev/. A GitHub Release tag is optional; neither a tag nor a development CI result proves a deployed site is current.
