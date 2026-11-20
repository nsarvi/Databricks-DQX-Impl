"""Shared pytest setup.

Unit tests need no Spark. Integration tests read and write Unity Catalog tables through Databricks Connect, in a
schema set by environment variables:

    TEST_CATALOG      catalog to create the test schema in (required; integration tests are skipped without it)
    TEST_SCHEMA       schema to use (optional); when set, it's kept after the run so the tables can be inspected.
                      When not set, a schema named dqx_impl_test_<random> is created and dropped at the end of the run.
    TEST_KEEP_SCHEMA  true to keep the dqx_impl_test_<random> schema too (optional); its name is printed at the end.

A .env file at the repo root (KEY=value lines, git-ignored) sets these, and DATABRICKS_CONFIG_PROFILE, for a local
run; the environment wins.
"""
import logging
import os
import uuid
from pathlib import Path

import pytest

# Databricks Connect takes a cluster or serverless, never both
COMPUTE_KEYS = ("DATABRICKS_CLUSTER_ID", "DATABRICKS_SERVERLESS_COMPUTE_ID")
# Libraries that are noisy at DEBUG: kept at INFO when the tests log at DEBUG
QUIET_LOGGERS = ("py4j", "urllib3", "grpc", "databricks.sdk", "pyspark")


def _load_env_file(path: Path) -> None:
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        key, separator, value = line.strip().partition("=")
        key = key.strip()
        if not separator or not key or key.startswith("#"):
            continue
        # One compute only: a cluster already chosen (say by the Databricks extension) wins over .env's serverless
        if key in COMPUTE_KEYS and any(os.environ.get(k) for k in COMPUTE_KEYS):
            continue
        os.environ.setdefault(key, value.strip().strip('"').strip("'"))


_load_env_file(Path(__file__).resolve().parents[1] / ".env")


# The log level given for the run (--log-cli-level, else DQX_LOG_LEVEL), if any; the level when a test file has no
# LOG_LEVEL; and the running test's level
_run_level: str | None = None
_default_level = "INFO"
_level = logging.INFO


def pytest_configure(config):
    """The framework's logs go to pytest's live log, not to the framework's own console handler too. Each test logs at
    its file's LOG_LEVEL, the framework and src/ too; --log-cli-level or DQX_LOG_LEVEL, when given, sets every test's
    level instead."""
    from wilsonelser.dqx.runtime.logging_utils import LEVEL_ENV_VAR, NAMESPACE, LoggingHandler

    global _run_level, _default_level
    LoggingHandler()                                    # sets up the framework's console handler once
    framework = logging.getLogger(NAMESPACE)
    framework.propagate = True
    for handler in framework.handlers:                  # kept, so it isn't added again, but silent
        handler.setLevel(logging.CRITICAL + 1)
    _run_level = config.getoption("log_cli_level") or os.environ.get(LEVEL_ENV_VAR)
    _default_level = str(_run_level or config.getini("log_cli_level") or "INFO")
    config.option.log_cli_level = "DEBUG"               # the live log shows what the running test's level lets through
    _set_level(_default_level)
    for name in QUIET_LOGGERS:
        logging.getLogger(name).setLevel(logging.INFO)


def _set_level(level: str) -> None:
    """The running test's level: the root logger's (so the tests' and src/'s loggers') and the framework's."""
    from wilsonelser.dqx.runtime.logging_utils import NAMESPACE

    global _level
    _level = logging.getLevelNamesMapping().get(str(level).upper(), logging.INFO)
    logging.getLogger().setLevel(_level)
    logging.getLogger(NAMESPACE).setLevel(_level)


def pytest_sessionstart(session):
    # The live log's handler passes every level (see pytest_configure): this keeps it to the running test's
    plugin = session.config.pluginmanager.get_plugin("logging-plugin")
    if plugin is not None:
        plugin.log_cli_handler.addFilter(lambda record: record.levelno >= _level)


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_protocol(item):
    _set_level(_run_level or getattr(item.module, "LOG_LEVEL", None) or _default_level)
    yield


def _true(value: str | None) -> bool:
    return str(value or "").strip().lower() in ("1", "true", "yes", "y")


def pytest_collection_modifyitems(config, items):
    if os.environ.get("TEST_CATALOG"):
        return
    skip = pytest.mark.skip(reason="Set TEST_CATALOG to a catalog you can create schemas in to run integration tests")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def spark():
    from databricks.connect import DatabricksSession
    return DatabricksSession.builder.getOrCreate()


_kept: list = []


@pytest.fixture(scope="session")
def test_schema(spark):
    """The integration tests' schema, catalog.schema: created once per run, dropped after unless kept."""
    catalog = os.environ["TEST_CATALOG"]
    keep = bool(os.environ.get("TEST_SCHEMA")) or _true(os.environ.get("TEST_KEEP_SCHEMA"))
    schema = f"`{catalog}`.`{os.environ.get('TEST_SCHEMA') or f'dqx_impl_test_{uuid.uuid4().hex[:8]}'}`"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    yield schema
    if keep:
        _kept.append(schema)
    else:
        spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def pytest_terminal_summary(terminalreporter):
    for schema in _kept:
        terminalreporter.write_line(f"Kept the test schema {schema}: drop it with DROP SCHEMA {schema} CASCADE")
