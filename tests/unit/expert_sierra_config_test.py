"""The Expert Sierra configs load with the DQX framework, as the notebook loads them; no Spark."""
from pathlib import Path

import pytest
import yaml
from wilsonelser.dqx.config.dqx_config import DQXConfig
from wilsonelser.dqx.config.rule_config import RuleConfig
from wilsonelser.dqx.rules.registry import DQRuleRegistry

LOG_LEVEL = "INFO"                      # this file's tests' log level, the framework's too: "DEBUG" for detail

VARIABLES = yaml.safe_load(Path("config/dqx_defaults.yml").read_text(encoding="utf-8"))
DQX_CONFIG = "config/expert_sierra/dqx_config.yml"
RULES = "config/expert_sierra/rules"
TABLES = {"hbm_matter": "expert_sierra_hbm_matter_checks", "hbm_client": "expert_sierra_hbm_client_checks",
          "hbm_persnl": "expert_sierra_hbm_persnl_checks"}


@pytest.fixture(scope="module")
def config():
    return DQXConfig.load(DQX_CONFIG, VARIABLES)


@pytest.fixture(scope="module")
def rules():
    return RuleConfig.load(RULES, VARIABLES)


def rule_names(rules: list) -> list:
    return [rule["name"] for rule in rules]


def test_each_bronze_table_is_linked_to_its_rule_pack(config, rules):
    links = {link.table.split(".")[-1]: link for link in config.table_links.values()}

    assert {name: link.rule_pack for name, link in links.items()} == TABLES
    assert all(link.table.startswith(f"{VARIABLES['source_catalog']}.dbo_bronze.") for link in links.values())
    assert set(TABLES.values()) <= set(rules.rule_packs)
    assert config.flatten_metadata and {table.key for table in config.enabled_results} == {
        "rule_summary", "threshold_results", "failed_records", "run_summary"}


def test_the_rules_are_read_from_the_rule_store_the_sync_publishes_to(config):
    store = config.rule_store
    schema = f"{VARIABLES['rules_catalog']}.{VARIABLES['rules_schema']}"

    assert (store.type, store.schema) == ("table", schema)
    assert store.table_name("rules") == f"{schema}.dqx_rules"


def test_a_tables_pack_merges_its_column_files_and_for_each_column(rules):
    matter = rules.rule_pack("expert_sierra_hbm_matter_checks")

    assert rule_names(matter["columns"]["STATUS_CODE"]["rules"]) == ["DQ-CLM-0002", "DQ-CLM-0003", "DQ-CLM-0004"]
    assert rule_names(matter["columns"]["MATTER_CODE"]["rules"]) == ["not_blank"]          # for_each_column
    assert rule_names(matter["columns"]["MATTER_UNO"]["rules"]) == ["DQ-MAT-0001", "DQ-MAT-0002"]
    assert rule_names(matter["dataset_rules"]) == ["DQ-MAT-0005"]
    assert matter["columns"]["MATTER_UNO"]["metadata"] == {"business_term": "Matter", "cde": True}


def test_every_rule_is_a_known_dqx_or_built_in_function(rules):
    registry = DQRuleRegistry().register_mappings(DQRuleRegistry.mappings_from_file("package:builtin_rule_mappings.yaml"))

    ids = {rule["id"] for pack in rules.rule_packs.values() for payload in pack.get("columns", {}).values()
           for rule in payload.get("rules", [])}
    ids |= {rule["id"] for pack in rules.rule_packs.values() for rule in pack.get("rules", []) + pack.get(
        "dataset_rules", [])}
    assert {rule_id: registry.kind(rule_id) for rule_id in ids if registry.kind(rule_id) is None} == {}


def test_metadata_keys_and_foreign_keys_reference_what_the_config_defines(config, rules):
    config.metadata_keys.check_rule_packs(rules.rule_packs)

    refs = {rule["arguments"]["ref_df_name"] for pack in rules.rule_packs.values()
            for payload in pack.get("columns", {}).values() for rule in payload.get("rules", [])
            if rule["id"] == "foreign_key"}
    assert refs == {"clients", "matter_statuses"} <= set(config.reference_tables)
