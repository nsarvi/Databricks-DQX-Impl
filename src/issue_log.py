"""The issue log: DQX failed records merged into a row per issue; see the README."""
import logging
import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, MapType, StructType

logger = logging.getLogger(__name__)

STATUS_NEW = "new"
DEFAULT_REOPEN_STATUSES = ("closed", "resolved")
DEFAULT_KEY_COLUMNS = ("table_name", "rule_name", "record_key")
ISSUE_COLUMNS = {
    "issue_key": "STRING",
    "status": "STRING",
    "status_updated_ts": "TIMESTAMP",
    "status_updated_by": "STRING",
    "assigned_to": "STRING",
    "ticket_id": "STRING",
    "ticket_status": "STRING",
    "ticket_created_ts": "TIMESTAMP",
    "ticket_updated_ts": "TIMESTAMP",
    "ticket_updated_by": "STRING",
    "resolution_notes": "STRING",
    "first_seen_ts": "TIMESTAMP",
    "first_seen_run_id": "STRING",
    "last_seen_ts": "TIMESTAMP",
    "last_seen_run_id": "STRING",
    "occurrences": "BIGINT",
    "reopened_count": "INT",
    "created_ts": "TIMESTAMP",
    "updated_ts": "TIMESTAMP",
}
RUN_ID, RUN_TS, RECORD_KEY, RECORD = "dqx_run_id", "run_ts", "record_key", "record"
SOURCE_PROPERTY, VERSION_PROPERTY = "dqx.issue_log.source", "dqx.issue_log.source_version"
CHANGE_DATA_FEED_PROPERTY = "delta.enableChangeDataFeed"
CDF_COLUMNS = ("_change_type", "_commit_version", "_commit_timestamp")


@dataclass
class IssueLogConfig:
    """config/<source>/issue_log.yml, with ${name} placeholders resolved from variables."""
    source_table: str
    target_table: str
    key_columns: list = field(default_factory=lambda: list(DEFAULT_KEY_COLUMNS))
    columns: list | None = None
    reopen_statuses: list = field(default_factory=lambda: list(DEFAULT_REOPEN_STATUSES))

    @classmethod
    def load(cls, path: str | Path, variables: dict) -> "IssueLogConfig":
        def variable(match: re.Match) -> str:
            if match.group(1) not in variables:
                raise ValueError(f"{path}: no variable {match.group(1)}")
            return str(variables[match.group(1)])

        def resolve(value):
            if isinstance(value, str):
                return re.sub(r"\$\{(\w+)\}", variable, value)
            return [resolve(item) for item in value] if isinstance(value, list) else value

        settings = {key: resolve(value) for key, value in
                    (yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}).items()}
        unknown = set(settings) - set(cls.__dataclass_fields__)
        if unknown:
            raise ValueError(f"{path}: unknown key(s) {', '.join(sorted(unknown))}")
        config = cls(**settings)
        if not config.key_columns:
            raise ValueError(f"{path}: key_columns needs at least one column")
        if not isinstance(config.reopen_statuses, list):
            raise ValueError(f"{path}: reopen_statuses must be a list")
        return config


@dataclass
class IssueLogSummary:
    """What a run merged: the failed_records versions read, the failures and the issues inserted and updated."""
    from_version: int | None
    to_version: int | None
    failures: int = 0
    inserted: int = 0
    updated: int = 0
    added_columns: list = field(default_factory=list)


def sql_list(values) -> str:
    """Lower-cased SQL string literals, for lower(column) IN (...)."""
    return ", ".join("'" + str(v).lower().replace("'", "''") + "'" for v in values) or "NULL"


def issue_key(df: DataFrame, key_columns: list):
    """sha2 of the key columns as text; a null record_key falls back to the record."""
    kinds = {f.name: f.dataType for f in df.schema.fields}
    parts = []
    for name in key_columns:
        column = F.col(f"`{name}`")
        text = F.to_json(column) if isinstance(kinds[name], (MapType, StructType, ArrayType)) else column.cast("string")
        if name == RECORD_KEY and RECORD in kinds:
            text = F.coalesce(text, F.col(RECORD))
        parts.append(F.coalesce(text, F.lit("")))
    return F.sha2(F.concat_ws("\u0001", *parts), 256)


def issues(failures: DataFrame, config: IssueLogConfig, copied: list) -> DataFrame:
    """A row per issue: first and last seen, occurrences, and its latest failure's copied columns."""
    latest = F.max_by(F.struct(*[F.col(f"`{c}`") for c in copied]), RUN_TS)
    return (failures.withColumn("issue_key", issue_key(failures, config.key_columns))
            .groupBy("issue_key")
            .agg(F.min(RUN_TS).alias("first_seen_ts"), F.min_by(RUN_ID, RUN_TS).alias("first_seen_run_id"),
                 F.max(RUN_TS).alias("last_seen_ts"), F.max_by(RUN_ID, RUN_TS).alias("last_seen_run_id"),
                 F.count(F.lit(1)).alias("occurrences"), latest.alias("__latest"))
            .select("*", "__latest.*").drop("__latest"))


class IssueLog:
    """Merges DQX's failed records into the issue log."""

    def __init__(self, spark: SparkSession, config: IssueLogConfig):
        self.spark, self.config = spark, config

    def _properties(self, table: str) -> dict:
        return {row["key"]: row["value"] for row in self.spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}

    def _source_columns(self) -> list:
        """The failed_records columns to copy, checked against its schema."""
        schema = self.spark.table(self.config.source_table).schema
        names = schema.names
        copied = self.config.columns or [n for n in names if n not in ISSUE_COLUMNS]
        missing = sorted({*copied, *self.config.key_columns, RUN_ID, RUN_TS} - set(names))
        if missing:
            raise ValueError(f"{self.config.source_table} has no column(s) {', '.join(missing)}")
        clashes = sorted(set(copied) & set(ISSUE_COLUMNS))
        if clashes:
            raise ValueError(f"Copied column(s) {', '.join(clashes)} clash with the issue log's own columns")
        return copied

    def _ensure_table(self, copied: list) -> list:
        """Creates the issue log, or adds the columns it doesn't have yet; returns the columns added."""
        source = self.spark.table(self.config.source_table).schema.fields
        kinds = {**ISSUE_COLUMNS, **{f.name: f.dataType.simpleString() for f in source}}
        if not self.spark.catalog.tableExists(self.config.target_table):
            columns = [*(f"`{n}` {k}" for n, k in ISSUE_COLUMNS.items()), *(f"`{c}` {kinds[c]}" for c in copied)]
            self.spark.sql(f"CREATE TABLE {self.config.target_table} ({', '.join(columns)}) "
                           f"COMMENT 'Data quality issues from {self.config.source_table}: a row per rule failing on a "
                           "record' "
                           "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
            logger.info("Created the issue log %s", self.config.target_table)
            return []
        present = {n.lower() for n in self.spark.table(self.config.target_table).columns}
        added = [c for c in [*ISSUE_COLUMNS, *copied] if c.lower() not in present]
        if added:
            self.spark.sql(f"ALTER TABLE {self.config.target_table} ADD COLUMNS "
                           f"({', '.join(f'`{c}` {kinds[c]}' for c in added)})")
            logger.info("Added column(s) %s to %s", ", ".join(added), self.config.target_table)
        return added

    def _watermark(self) -> int | None:
        """The failed_records version last merged, if it was this source's."""
        properties = self._properties(self.config.target_table)
        if properties.get(SOURCE_PROPERTY) != self.config.source_table or VERSION_PROPERTY not in properties:
            return None
        return int(properties[VERSION_PROPERTY])

    def _save_watermark(self, version: int) -> None:
        self.spark.sql(f"ALTER TABLE {self.config.target_table} SET TBLPROPERTIES "
                       f"('{SOURCE_PROPERTY}' = '{self.config.source_table}', '{VERSION_PROPERTY}' = '{version}')")

    def _failures(self, after: int | None, version: int) -> DataFrame:
        """failed_records' rows added after version `after`, or every row the first time."""
        source = self.config.source_table
        if after is None:
            return self.spark.sql(f"SELECT * FROM {source} VERSION AS OF {version}")
        changes = (self.spark.read.option("readChangeFeed", "true").option("startingVersion", after + 1)
                   .option("endingVersion", version).table(source))
        return changes.filter(F.col("_change_type").isin("insert", "update_postimage")).drop(*CDF_COLUMNS)

    def _merge(self, rows: DataFrame, copied: list) -> DataFrame:
        view = "__dqx_issue_log_updates"
        rows.createOrReplaceTempView(view)
        seen = ("last_seen_ts = s.last_seen_ts, last_seen_run_id = s.last_seen_run_id, "
                "occurrences = t.occurrences + s.occurrences, updated_ts = current_timestamp()"
                + "".join(f", `{c}` = s.`{c}`" for c in copied))
        reopen = (f"WHEN MATCHED AND s.last_seen_ts > t.last_seen_ts "
                  f"AND lower(t.status) IN ({sql_list(self.config.reopen_statuses)}) "
                  "AND s.last_seen_ts > coalesce(t.status_updated_ts, t.last_seen_ts) THEN UPDATE SET "
                  f"status = '{STATUS_NEW}', status_updated_ts = current_timestamp(), "
                  f"status_updated_by = current_user(), reopened_count = t.reopened_count + 1, {seen} ")
        inserted = {**{n: f"s.{n}" for n in ("issue_key", "first_seen_ts", "first_seen_run_id", "last_seen_ts",
                                             "last_seen_run_id", "occurrences")},
                    "status": f"'{STATUS_NEW}'", "status_updated_ts": "current_timestamp()",
                    "status_updated_by": "current_user()", "reopened_count": "0",
                    "created_ts": "current_timestamp()", "updated_ts": "current_timestamp()",
                    **{f"`{c}`": f"s.`{c}`" for c in copied}}
        return self.spark.sql(
            f"MERGE INTO {self.config.target_table} t USING {view} s ON t.issue_key = s.issue_key "
            f"{reopen}"
            f"WHEN MATCHED AND s.last_seen_ts > t.last_seen_ts THEN UPDATE SET {seen} "
            f"WHEN NOT MATCHED THEN INSERT ({', '.join(inserted)}) VALUES ({', '.join(inserted.values())})")

    def run(self, full_refresh: bool = False) -> IssueLogSummary:
        """Merges the failures since the last run (every failure with full_refresh, or the first time)."""
        source = self.config.source_table
        if not self.spark.catalog.tableExists(source):
            logger.info("%s doesn't exist yet: no failures to log", source)
            return IssueLogSummary(None, None)
        if str(self._properties(source).get(CHANGE_DATA_FEED_PROPERTY, "false")).lower() != "true":
            self.spark.sql(f"ALTER TABLE {source} SET TBLPROPERTIES ('{CHANGE_DATA_FEED_PROPERTY}' = 'true')")
            logger.info("Turned on the change data feed of %s", source)
        copied = self._source_columns()
        added = self._ensure_table(copied)
        after = None if full_refresh else self._watermark()
        version = self.spark.sql(f"DESCRIBE HISTORY {source} LIMIT 1").first()["version"]
        summary = IssueLogSummary(after, version, added_columns=added)
        if after is not None and after >= version:
            logger.info("%s: no new versions since %d", source, after)
        else:
            logger.info("%s: merging versions %s to %d into %s", source, "start" if after is None else after + 1,
                        version, self.config.target_table)
            failures = self._failures(after, version)
            summary.failures = failures.count()
            if summary.failures:
                result = self._merge(issues(failures, self.config, copied), copied).first()
                metrics = result.asDict() if result is not None else {}
                summary.inserted = metrics.get("num_inserted_rows", 0)
                summary.updated = metrics.get("num_updated_rows", 0)
            self._save_watermark(version)
        logger.info("Issue log %s: %d failures, %d issues inserted, %d updated", self.config.target_table,
                    summary.failures, summary.inserted, summary.updated)
        return summary
