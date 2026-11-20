# de_dqx_implementation

Wilson Elser's data quality checks, on the [DQX framework](https://dev.azure.com/WEITDataServices/DataServices/_git/DE%20-%20Databricks%20Custom%20DQX)
(`wilsonelser-dqx`, built on Databricks DQX), deployed as a Declarative Automation Bundle. The rules are YAML; the
framework checks each table with its rule pack and writes the results tables.

## Project layout

```
databricks.yml                  the bundle: targets (dev, prod) and their variables
pyproject.toml, uv.lock         Python dependencies, managed with uv
resources/
  jobs/<source>_dq.job.yml      one job per source
  jobs/<source>_dq_issue_log.job.yml   the source's issue log, run when its failed records change
src/
  issue_log.py                  the issue log: failed records merged into a row per issue
notebooks/
  <source>/                     e.g. expert_sierra/expert_sierra_dq_rules_sync.ipynb: publishes the rules to the rule
                                store; expert_sierra_bronze_dq_check.ipynb: checks every linked table with them;
                                expert_sierra_dq_issue_log.ipynb: logs the failures as issues
config/
  dqx_defaults.yml              the notebooks' interactive defaults (the dev target's catalogs and schema)
  <source>/
    dqx_config.yml              the rule store, the tables checked (each linked to its rule pack), reference tables,
                                results tables, metadata keys, actions
    issue_log.yml               the issue log: its table, an issue's key columns, the columns copied
    rules/<table>/
      table.yml                 the table's rule pack: its own rules, and extends each column's
      columns/<column>.yml      a column's rules
tests/
  unit/                         the configs load, and their rules and references are known
  integration/                  the issue log, on Unity Catalog tables (pytest -m integration, TEST_CATALOG set)
```

**Naming.** Prefix files with the source, e.g. `expert_sierra_dq.job.yml`, `expert_sierra_bronze_dq_check.ipynb`,
`config/expert_sierra/`.

**Placeholders.** `${source_catalog}`, `${results_catalog}`, `${results_schema}`, `${rules_catalog}` and
`${rules_schema}` in the configs come from the notebook's `variables`: job parameters, set per target in
`databricks.yml`, else `config/dqx_defaults.yml`.

## The rule store

The rules are written in YAML here, and the checks read them from the rule store's tables. The framework defines the
tables (`dqx_rules`, `dqx_rule_packs`, `dqx_rule_mappings`, `dqx_table_rule_packs`, ...) and how YAML maps to them;
this repo says where they are, in `dqx_config.yml`:

```yaml
rule_store:
  type: table                                   # the checks read the rules from the tables
  schema: "${rules_catalog}.${rules_schema}"    # the tables, under their default names
```

`notebooks/<source>/<source>_dq_rules_sync.ipynb` publishes `config/<source>/rules/` and the config's table links to
them with the framework's `RuleStoreSync`, as the job's first task, so a run always checks with the rules in the repo.
Each rule set replaces its own rows; a broken file writes nothing. Its `prune` parameter (default false) also removes
what the YAML no longer has. `RuleStoreSync(...).to_yaml(folder)` writes the tables back out as YAML.

## Rules

A column's rules, in `config/<source>/rules/<table>/columns/<column>.yml`:

```yaml
rule_packs:
  - id: expert_sierra_hbm_matter_status_code
    columns:
      STATUS_CODE:
        metadata: {business_term: "Claim Status"}
        rules:
          - id: is_not_null_and_not_empty          # the check: a DQX function, by name
            name: "DQ-CLM-0002"                    # the rule's id in the results (rule_name)
            description: "Claim Status - Not Null or Blank"
            dq_dimension: Completeness
            target_threshold: 100
            arguments: {trim_strings: true}
            metadata: {rule_title: "Claim Status - Not Null or Blank"}
```

| Your rule's field | Here |
|---|---|
| `rule_id` | `name`: the rule's identity, `rule_name` in the results; a child pack overrides a rule by it |
| `rule_name` | `metadata.rule_title` (the results have their own `rule_name`, the rule's id), in every results row's `metadata` (and its own column) |
| `check.function`, `check.arguments` | `id` (any DQX check function, by name), `arguments` |
| `description`, `dq_dimension`, `minimum_threshold`, `target_threshold` | the same keys |
| `business_term` (per column) | `columns.<column>.metadata.business_term` |

A table's rule pack, `rules/<table>/table.yml`, has the rules that aren't one column's alone, and `extends` each
column file's pack (and imports its file):

| Kind | Where | Example |
|---|---|---|
| Null, blank | a column's `rules` | `is_not_null`, `is_not_null_and_not_empty` with `trim_strings` |
| List of values | a column's `rules` | `is_in_list`, each text value quoted (`"'OPEN'"`) |
| The same rules on several columns | `for_each_column`, with `rule_templates` anchors | `not_blank` on `MATTER_CODE` and `MATTER_NAME` |
| Unique column, foreign key | a column's `rules`: dataset functions on the column | `is_unique`; `foreign_key` with `ref_df_name` |
| Several columns at once | `rules` (a row) or `dataset_rules` | `sql_expression` with `CLOSE_DATE >= OPEN_DATE`; `is_unique` on `[CLIENT_UNO, MATTER_CODE]` |

To add a column: a file in `columns/`, then its pack in `table.yml`'s `imports` and `extends`. To add a table: a
folder in `rules/` and a link in `dqx_config.yml`'s `tables`; the notebook checks every linked table. A foreign key's
`ref_df_name` is a `reference_tables` entry of `dqx_config.yml`.

The framework's specs list every key: `docs/rule_config-spec.yaml` and `docs/dqx_config-spec.yaml` in its repo.

## Sources

### Expert Sierra

The `expert_sierra_dq` job syncs the rules (`expert_sierra_dq_rules_sync.ipynb`), then
`notebooks/expert_sierra/expert_sierra_bronze_dq_check.ipynb` checks each table's current rows (`is_deleted = false`):

| Table | Rule pack | Rules |
|---|---|---|
| `<source_catalog>.dbo_bronze.hbm_matter` | `expert_sierra_hbm_matter_checks` | `MATTER_UNO` not null and unique; `STATUS_CODE` not blank, in the approved list, and in `hbl_status_matt`; `CLIENT_UNO` in `hbm_client`; code and name not blank; `INACTIVE` Y or N; closed on or after opened; a client's matter codes unique |
| `<source_catalog>.dbo_bronze.hbm_client` | `expert_sierra_hbm_client_checks` | `CLIENT_UNO` not null and unique; `CLIENT_CODE` unique; code and name not blank; `STATUS_CODE` not blank and in the list; `ENTITY_TYPE` C; `INACTIVE` Y or N |
| `<source_catalog>.dbo_bronze.hbm_persnl` | `expert_sierra_hbm_persnl_checks` | `EMPL_UNO` not null and unique; `EMPLOYEE_CODE` unique; code and name not blank; `INACTIVE` Y or N; a valid email and terminated on or after hired (warnings) |

**Results**, in `<results_catalog>.<results_schema>`, set in `config/expert_sierra/dqx_config.yml`:
`dqx_rule_summary`, `dqx_threshold_results`, `dqx_failed_records` and `dqx_run_summary`, every row with its
`table_name` and a column per metadata key (`flatten_metadata`). A rule below its target logs an alert; one below its
minimum fails its table's check, and the task fails after every table is checked.

**Issue log.** The `expert_sierra_dq_issue_log` job (`expert_sierra_dq_issue_log.ipynb`) keeps
`<results_catalog>.<results_schema>.dqx_issues`: a row per issue, a rule failing on a record, however many DQX
runs found it, for a remediation process to work through. A table-update trigger starts it when `dqx_failed_records`
changes (once the writes have stopped for 5 minutes); it reads the rows added since its last run from the table's
change data feed, which its first run turns on, so it doesn't matter how many DQX runs there were in between.

| Column | |
|---|---|
| `issue_key` | sha2 of `key_columns` in `issue_log.yml`: `table_name`, `rule_name`, `record_key` (the record itself when the table has no `record_key_columns`) |
| `status`, `status_updated_ts`, `status_updated_by` | `new` when logged; after that, any status the downstream process uses (`in_progress`, `closed`, `accepted`, ...), not checked against a list. Whoever sets it sets `status_updated_ts` and `status_updated_by`; when the job sets it (logging or reopening an issue), `status_updated_by` is the job's identity (`current_user()`) |
| `assigned_to` | who in ops owns the issue |
| `ticket_id`, `ticket_status`, `ticket_created_ts`, `ticket_updated_ts`, `ticket_updated_by` | the ServiceNow ticket Copilot raised and its state, kept up to date by Copilot, ServiceNow or ops |
| `resolution_notes` | how it was fixed, or why it was accepted |
| `first_seen_ts`, `first_seen_run_id`, `last_seen_ts`, `last_seen_run_id` | the DQX runs (`run_ts`, `dqx_run_id`) that first and last found it |
| `occurrences`, `reopened_count` | failed records found for it; times it was reopened |
| `created_ts`, `updated_ts` | when the job inserted and last updated it |
| the rest | `dqx_failed_records`' columns (`columns` in `issue_log.yml`, else all), from its latest failure |

The status, assignment, ticket and resolution columns belong to the downstream process: Copilot raises a ServiceNow
ticket for each issue with `status = 'new' AND (ticket_id IS NULL OR ticket_created_ts < status_updated_ts)`, that is
new, with no ticket raised since it became new, and records it; Copilot, ServiceNow and ops keep the ticket columns and
the status up to date, each writer setting its `*_updated_by` and `*_updated_ts`. The job never writes the assignment,
ticket and resolution columns, and only sets the status to log or reopen an issue. The table has deletion
vectors, so their updates and the jobs' merges don't conflict unless they change the same row at the same time; a writer that gets a concurrency error retries.

A logged issue keeps its status: a later failure updates `last_seen_*`, `occurrences` and the copied columns. An
issue whose status is in `reopen_statuses` (`issue_log.yml`, any case; default `closed` and `resolved`) that fails in a
run after its `status_updated_ts` is reopened as `new`; any other status (`accepted`, say) is never reopened.

A column `dqx_failed_records` gains (a new metadata key, say) is added to the issue log on the next run; its older rows
have it null. That needs `columns` left out of `issue_log.yml`: with a list, only the columns listed are copied, so a
new one has to be added to it. The `full_refresh` parameter merges every failed record again, e.g. after the change
feed was vacuumed; issues already up to date don't change. The trigger is paused on the dev target (development mode):
run it with `databricks bundle run expert_sierra_dq_issue_log_job`.

## Development

```bash
uv sync                                       # .venv, with the DQX framework from ../DE - Databricks Custom DQX
uv run pytest                                 # the configs load
uv run pytest -m integration                  # the issue log, in a dqx_impl_test_<random> schema of TEST_CATALOG
databricks bundle validate --target dev --profile Wilson-Elser
databricks bundle deploy --target dev --profile Wilson-Elser
databricks bundle run expert_sierra_dq_job --target dev --profile Wilson-Elser
```

Integration tests need `TEST_CATALOG` and `DATABRICKS_CONFIG_PROFILE` (and `DATABRICKS_SERVERLESS_COMPUTE_ID=auto` or
a cluster), from the environment or a git-ignored `.env`; `TEST_SCHEMA` or `TEST_KEEP_SCHEMA=true` keep the schema
(see `tests/conftest.py`).

The job installs the framework from its wheel (`dqx_wheel` in `databricks.yml`). Publish it from the framework repo
first: `uv build --wheel`, then `databricks workspace import` it to `/Workspace/Shared/libraries/wilsonelser-dqx/`.
