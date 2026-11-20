# Declarative Automation Bundles Project

This project uses Declarative Automation Bundles (DABs) for deployment.

## For AI Agents: Use Databricks AI Tools

**BEFORE any other action, read the `databricks-core` skill.**

---

## Project Instructions

- Workspace profile: `Wilson-Elser`. Pass `--profile`.
- The workspace URL is set only in `databricks.yml` (each target's `workspace.host`); never hardcode it elsewhere.
- Validate after every change: `databricks bundle validate --target dev --profile <profile>` and
  `databricks bundle validate --strict --target prod --profile <profile>`.
- Layout (see README): `resources/jobs/`, notebooks (.ipynb) under `notebooks/<source>/`, configs in `config/<source>/`
  (`dqx_config.yml`, `issue_log.yml`, `rules/<table>/table.yml`, `rules/<table>/columns/<column>.yml`), the
  implementation's own code in `src/`, imported from the bundle root (`from src.issue_log import ...`; not a wheel),
  tests in `tests/unit/` and `tests/integration/`.
  Prefix files with the source, e.g. `expert_sierra_bronze_dq_check.ipynb`.
- Classic compute (job clusters), not serverless.
- Catalogs and schemas are bundle variables set per target in `databricks.yml`; never hardcode them. Jobs pass them as
  parameters, and notebooks pass them to the framework as `variables`; `config/dqx_defaults.yml` has the dev values
  for interactive runs.
- The checks use the DQX framework (`wilsonelser-dqx` wheel, see `dqx_wheel`). It stays generic: rules, mappings and
  metadata keys for a source live here, not in the framework.
- Comments: one line, precise; no section banners in YAML.
