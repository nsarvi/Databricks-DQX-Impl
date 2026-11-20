"""The issue log's config loads, as the notebook loads it; no Spark."""
from pathlib import Path

import pytest
import yaml

from src.issue_log import DEFAULT_KEY_COLUMNS, DEFAULT_REOPEN_STATUSES, IssueLogConfig

LOG_LEVEL = "INFO"                      # this file's tests' log level, the framework's too: "DEBUG" for detail

VARIABLES = yaml.safe_load(Path("config/dqx_defaults.yml").read_text(encoding="utf-8"))
ISSUE_LOG = "config/expert_sierra/issue_log.yml"


def config_file(tmp_path, text: str) -> str:
    path = tmp_path / "issue_log.yml"
    path.write_text(text, encoding="utf-8")
    return str(path)


def test_the_expert_sierra_issue_log_reads_the_failed_records_table():
    config = IssueLogConfig.load(ISSUE_LOG, VARIABLES)
    schema = f"{VARIABLES['results_catalog']}.{VARIABLES['results_schema']}"

    assert config.source_table == f"{schema}.dqx_failed_records"
    assert config.target_table == f"{schema}.dqx_issues"
    assert config.key_columns == list(DEFAULT_KEY_COLUMNS)
    assert config.columns is None
    assert config.reopen_statuses == ["closed", "resolved"]


def test_the_failed_records_table_is_the_dqx_configs():
    dqx = yaml.safe_load(Path("config/expert_sierra/dqx_config.yml").read_text(encoding="utf-8"))

    assert dqx["results"]["failed_records"]["table"] == yaml.safe_load(
        Path(ISSUE_LOG).read_text(encoding="utf-8"))["source_table"]


def test_defaults(tmp_path):
    config = IssueLogConfig.load(config_file(tmp_path, "source_table: a.b.f\ntarget_table: a.b.i\n"), {})

    assert (config.key_columns, config.columns) == (list(DEFAULT_KEY_COLUMNS), None)
    assert config.reopen_statuses == list(DEFAULT_REOPEN_STATUSES)


def test_a_missing_variable_fails(tmp_path):
    with pytest.raises(ValueError, match="no variable results_schema"):
        IssueLogConfig.load(config_file(tmp_path, "source_table: ${results_schema}.f\ntarget_table: a.b.i\n"), {})


def test_an_unknown_key_fails(tmp_path):
    with pytest.raises(ValueError, match=r"unknown key\(s\) status"):
        IssueLogConfig.load(config_file(tmp_path, "source_table: a.b.f\ntarget_table: a.b.i\nstatus: open\n"), {})


def test_key_columns_cant_be_empty(tmp_path):
    with pytest.raises(ValueError, match="key_columns needs at least one column"):
        IssueLogConfig.load(config_file(tmp_path, "source_table: a.b.f\ntarget_table: a.b.i\nkey_columns: []\n"), {})


def test_reopen_statuses_must_be_a_list(tmp_path):
    with pytest.raises(ValueError, match="reopen_statuses must be a list"):
        IssueLogConfig.load(config_file(tmp_path, "source_table: a.b.f\ntarget_table: a.b.i\nreopen_statuses: x\n"), {})
