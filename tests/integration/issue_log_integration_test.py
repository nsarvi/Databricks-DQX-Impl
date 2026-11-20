"""Integration tests of the issue log (src/issue_log.py): each test writes DQX runs' rows to its own failed_records
table and merges them into its own issue log, as the expert_sierra_dq_issue_log job does."""
from datetime import datetime

import pytest

from src.issue_log import IssueLog, IssueLogConfig

pytestmark = pytest.mark.integration

LOG_LEVEL = "INFO"                      # this file's tests' log level, the framework's too: "DEBUG" for detail

FAILED_RECORDS = ("dqx_run_id STRING, run_ts TIMESTAMP, table_name STRING, rule_name STRING, message STRING, "
                  "record_key MAP<STRING,STRING>, record STRING")
OPS_USER = "ops.analyst@example.com"


def ts(hour: int) -> datetime:
    return datetime(2026, 10, 1, hour)


def failure(run: int, matter: str | None, rule: str = "status_known", record: str | None = None) -> tuple:
    """A failed record of run `run` (at hour `run`): hbm_matter's matter `matter`, or without a record_key."""
    key = {"MATTER_UNO": matter} if matter else None
    return (f"r{run}", ts(run), "hbm_matter", rule, f"{rule} failed", key, record or f'{{"MATTER_UNO": "{matter}"}}')


class Tables:
    """A test's failed_records table and issue log."""

    def __init__(self, spark, schema: str, name: str, **settings):
        self.spark, self.source, self.table = spark, f"{schema}.{name}_failed_records", f"{schema}.{name}_issue_log"
        for table in (self.source, self.table):
            spark.sql(f"DROP TABLE IF EXISTS {table}")
        self.config = IssueLogConfig(self.source, self.table, **settings)

    def dqx_run(self, rows: list, schema: str = FAILED_RECORDS):
        self.spark.createDataFrame(rows, schema).write.mode("append").option("mergeSchema", "true").saveAsTable(
            self.source)

    def merge(self, full_refresh: bool = False):
        return IssueLog(self.spark, self.config).run(full_refresh)

    def open_ticket(self, matter: str, ticket_id: str):
        """What Copilot and ServiceNow do: record the ticket raised for an issue."""
        self.spark.sql(f"UPDATE {self.table} SET ticket_id = :ticket, ticket_status = 'open', "
                       "ticket_created_ts = current_timestamp(), ticket_updated_ts = current_timestamp(), "
                       "ticket_updated_by = 'copilot', assigned_to = :by WHERE record_key['MATTER_UNO'] = :matter",
                       args={"ticket": ticket_id, "by": OPS_USER, "matter": matter})

    def issues(self) -> dict:
        """The issue log's rows by matter (record_key's MATTER_UNO, else the record) and rule."""
        return {((row["record_key"] or {}).get("MATTER_UNO") or row["record"], row["rule_name"]): row
                for row in self.spark.table(self.table).collect()}

    def set_status(self, matter: str, status: str, at: datetime, by: str = OPS_USER):
        """What the ops team does: moves an issue on and records when and who."""
        # A parameter, so the time converts as the failed records' run_ts did
        self.spark.sql(f"UPDATE {self.table} SET status = :status, status_updated_ts = :at, status_updated_by = :by "
                       "WHERE record_key['MATTER_UNO'] = :matter",
                       args={"status": status, "at": at, "by": by, "matter": matter})


def test_any_number_of_runs_give_one_new_issue_per_rule_and_record(spark, test_schema):
    tables = Tables(spark, test_schema, "runs")
    tables.dqx_run([failure(1, "m1"), failure(1, "m2")])
    tables.dqx_run([failure(2, "m1"), failure(2, "m2", "client_known")])
    tables.dqx_run([failure(3, "m1")])

    summary = tables.merge()

    issues = tables.issues()
    assert set(issues) == {("m1", "status_known"), ("m2", "status_known"), ("m2", "client_known")}
    assert {row["status"] for row in issues.values()} == {"new"}
    job_user = spark.sql("SELECT current_user()").first()[0]
    assert {row["status_updated_by"] for row in issues.values()} == {job_user}
    m1 = issues[("m1", "status_known")]
    assert (m1["first_seen_run_id"], m1["last_seen_run_id"], m1["occurrences"]) == ("r1", "r3", 3)
    assert (m1["first_seen_ts"], m1["last_seen_ts"], m1["dqx_run_id"]) == (ts(1), ts(3), "r3")
    assert (summary.failures, summary.inserted) == (5, 3)


def test_a_run_without_new_failed_records_changes_nothing(spark, test_schema):
    tables = Tables(spark, test_schema, "rerun")
    tables.dqx_run([failure(1, "m1")])
    tables.merge()
    before = tables.issues()

    summary = tables.merge()

    assert summary.failures == 0 and tables.issues() == before


def test_a_later_run_updates_an_issue_but_not_its_status_and_inserts_new_ones(spark, test_schema):
    tables = Tables(spark, test_schema, "later")
    tables.dqx_run([failure(1, "m1")])
    tables.merge()
    tables.set_status("m1", "in_progress", ts(2))
    tables.dqx_run([failure(3, "m1"), failure(3, "m9")])

    summary = tables.merge()

    issues = tables.issues()
    m1 = issues[("m1", "status_known")]
    assert (m1["status"], m1["last_seen_run_id"], m1["occurrences"], m1["reopened_count"]) == ("in_progress", "r3", 2, 0)
    assert m1["status_updated_by"] == OPS_USER
    assert issues[("m9", "status_known")]["status"] == "new"
    assert summary.failures == 2                        # only the new run's rows were read


def test_a_later_run_keeps_the_ticket_columns(spark, test_schema):
    tables = Tables(spark, test_schema, "ticket")
    tables.dqx_run([failure(1, "m1")])
    tables.merge()
    tables.open_ticket("m1", "INC001")
    tables.dqx_run([failure(2, "m1")])

    tables.merge()

    m1 = tables.issues()[("m1", "status_known")]
    assert (m1["ticket_id"], m1["ticket_status"], m1["ticket_updated_by"]) == ("INC001", "open", "copilot")
    assert (m1["assigned_to"], m1["last_seen_run_id"]) == (OPS_USER, "r2")


def test_a_reopened_issue_keeps_its_ticket_for_copilot_to_replace(spark, test_schema):
    tables = Tables(spark, test_schema, "reticket")
    tables.dqx_run([failure(1, "m1")])
    tables.merge()
    tables.open_ticket("m1", "INC001")
    tables.set_status("m1", "closed", ts(2))
    tables.dqx_run([failure(3, "m1")])

    tables.merge()

    m1 = tables.issues()[("m1", "status_known")]
    assert (m1["status"], m1["ticket_id"], m1["assigned_to"]) == ("new", "INC001", OPS_USER)
    # Copilot's rule for a ticket to raise: new, and no ticket raised since it became new
    assert m1["status_updated_ts"] > m1["ticket_created_ts"]


def test_a_closed_issue_that_fails_again_is_reopened(spark, test_schema):
    tables = Tables(spark, test_schema, "reopen")
    tables.dqx_run([failure(1, "m1"), failure(1, "m2")])
    tables.merge()
    tables.set_status("m1", "closed", ts(2))
    tables.set_status("m2", "closed", ts(5))
    tables.dqx_run([failure(3, "m1"), failure(3, "m2")])

    tables.merge()

    issues = tables.issues()
    m1, m2 = issues[("m1", "status_known")], issues[("m2", "status_known")]
    assert (m1["status"], m1["reopened_count"], m1["last_seen_run_id"]) == ("new", 1, "r3")
    assert m1["status_updated_ts"] > ts(3)
    assert m1["status_updated_by"] == spark.sql("SELECT current_user()").first()[0]
    # The run started before m2 was closed: it saw the record before the fix
    assert (m2["status"], m2["reopened_count"], m2["status_updated_by"]) == ("closed", 0, OPS_USER)


def test_any_reopen_status_reopens_in_any_case(spark, test_schema):
    tables = Tables(spark, test_schema, "statuses")
    tables.dqx_run([failure(1, "m1"), failure(1, "m2")])
    tables.merge()
    tables.set_status("m1", "Closed", ts(2), by="servicenow")
    tables.set_status("m2", "resolved", ts(2))
    tables.dqx_run([failure(3, "m1"), failure(3, "m2")])

    tables.merge()

    issues = tables.issues()
    assert {(row["status"], row["reopened_count"]) for row in issues.values()} == {("new", 1)}


def test_an_accepted_issue_that_fails_again_stays_accepted(spark, test_schema):
    tables = Tables(spark, test_schema, "accepted")
    tables.dqx_run([failure(1, "m1")])
    tables.merge()
    tables.set_status("m1", "accepted", ts(2))
    tables.dqx_run([failure(3, "m1")])

    tables.merge()

    m1 = tables.issues()[("m1", "status_known")]
    assert (m1["status"], m1["reopened_count"], m1["last_seen_run_id"], m1["occurrences"]) == ("accepted", 0, "r3", 2)


def test_without_a_record_key_the_record_tells_issues_apart(spark, test_schema):
    tables = Tables(spark, test_schema, "nokey")
    tables.dqx_run([failure(1, None, record='{"A": 1}'), failure(1, None, record='{"A": 2}'),
                    failure(2, None, record='{"A": 1}')])

    tables.merge()

    issues = tables.issues()
    assert set(issues) == {('{"A": 1}', "status_known"), ('{"A": 2}', "status_known")}
    assert issues[('{"A": 1}', "status_known")]["occurrences"] == 2


def test_columns_failed_records_gains_are_added_to_the_issue_log(spark, test_schema):
    tables = Tables(spark, test_schema, "merge")
    tables.dqx_run([failure(1, "m1")])
    tables.merge()
    tables.dqx_run([(*failure(2, "m1"), "M1"), (*failure(2, "m2"), "M2")], f"{FAILED_RECORDS}, error_code STRING")

    summary = tables.merge()

    issues = tables.issues()
    assert summary.added_columns == ["error_code"]
    assert spark.table(tables.table).columns[-1] == "error_code"
    assert (issues[("m1", "status_known")]["error_code"], issues[("m2", "status_known")]["error_code"]) == ("M1", "M2")


def test_selected_columns_are_the_only_ones_copied_and_added_when_listed(spark, test_schema):
    tables = Tables(spark, test_schema, "selected", columns=["table_name", "rule_name", "record_key", "message"])
    tables.dqx_run([failure(1, "m1")])
    tables.merge()

    assert "record" not in spark.table(tables.table).columns
    tables.config.columns.append("record")
    tables.dqx_run([failure(2, "m1")])
    tables.merge()

    assert tables.issues()[("m1", "status_known")]["record"] == '{"MATTER_UNO": "m1"}'


def test_a_missing_selected_column_fails(spark, test_schema):
    tables = Tables(spark, test_schema, "missing", columns=["table_name", "rule_name", "record_key", "steward"])
    tables.dqx_run([failure(1, "m1")])

    with pytest.raises(ValueError, match="has no column\\(s\\) steward"):
        tables.merge()


def test_a_full_refresh_changes_no_issue_already_up_to_date(spark, test_schema):
    tables = Tables(spark, test_schema, "refresh")
    tables.dqx_run([failure(1, "m1")])
    tables.dqx_run([failure(2, "m1")])
    tables.merge()
    tables.set_status("m1", "in_progress", ts(3))
    before = tables.issues()

    summary = tables.merge(full_refresh=True)

    assert summary.failures == 2 and summary.updated == 0 and tables.issues() == before


def test_no_failed_records_table_yet_logs_nothing(spark, test_schema):
    tables = Tables(spark, test_schema, "none")

    assert tables.merge().failures == 0
    assert not spark.catalog.tableExists(tables.table)


def test_an_issue_log_without_status_updated_by_gets_it(spark, test_schema):
    tables = Tables(spark, test_schema, "upgrade")
    tables.dqx_run([failure(1, "m1")])
    tables.merge()
    spark.sql(f"ALTER TABLE {tables.table} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
    spark.sql(f"ALTER TABLE {tables.table} DROP COLUMN status_updated_by")
    tables.dqx_run([failure(2, "m2")])

    summary = tables.merge()

    assert summary.added_columns == ["status_updated_by"]
    assert tables.issues()[("m2", "status_known")]["status_updated_by"] is not None
