"""Tests for the Coverage Report preview and the last discovery run lookup of `DiscoveryClient`."""

from datetime import datetime, timezone
from typing import Optional, Union

import pytest
import requests_mock

from datamasque.client import (
    ConnectionConfig,
    ConnectionId,
    CoveragePreview,
    CoverageReasonCode,
    CoverageWarningCode,
    DataMasqueApiError,
    DataMasqueClient,
    DataMasqueException,
    MaskLevel,
    Ruleset,
    RulesetId,
    RunId,
)
from tests.helpers import database_connection_config

RULESET_ID = RulesetId("6f1c2f0e-3c0b-4c53-9d3c-0a4f5f1f7b11")
CONNECTION_ID = ConnectionId("0b9e6f6a-54f4-4f0e-8a51-2a0b3a3f8f22")
DISCOVERY_RUN_ID = RunId(12)

LAST_RUN_URL = f"http://test-server/api/connections/{CONNECTION_ID}/last-discovery-run-id/"
PREVIEW_URL = f"http://test-server/api/rulesets/{RULESET_ID}/coverage-preview/?discovery_run={DISCOVERY_RUN_ID}"

COVERAGE_PREVIEW = {
    "discovery_run": DISCOVERY_RUN_ID,
    "connection": CONNECTION_ID,
    "resolved_at": "2026-12-04T01:02:03Z",
    "ruleset": RULESET_ID,
    "level": "unmasked",
    "columns": [
        {
            "schema": "public",
            "table": "customers",
            "column": "driverslicense",
            "level": "masked",
            "reasons": ["kept_format", "kept_length"],
        },
        {
            "schema": "public",
            "table": "customers",
            "column": "email",
            "level": "unmasked",
            "reasons": ["not_covered_by_ruleset"],
        },
        {
            "schema": None,
            "table": "orders",
            "column": "notes",
            "level": "unmasked",
            "reasons": ["failed_to_determine_result"],
        },
        {
            "schema": "public",
            "table": "customers",
            "column": "middle_name",
            "level": "masked",
            "reasons": [],
        },
    ],
    "not_in_discovery_report": [{"schema": "public", "table": "customers", "column": "middle_name"}],
    "warnings": [{"code": "columns_not_in_discovery_report", "paths": ["public.customers.middle_name"]}],
}


def _saved_connection() -> ConnectionConfig:
    return database_connection_config().model_copy(update={"id": CONNECTION_ID, "name": "my_connection"})


@pytest.mark.parametrize("run_id", [DISCOVERY_RUN_ID, None], ids=["finished_run", "no_run"])
def test_get_last_discovery_run_id(client: DataMasqueClient, run_id: Optional[RunId]) -> None:
    """The run ID the server reports is returned, or `None` when it reports none."""
    with requests_mock.Mocker() as m:
        m.get(LAST_RUN_URL, json={"last_discovery_run_id": run_id})

        assert client.get_last_discovery_run_id(CONNECTION_ID) == run_id


@pytest.mark.parametrize(
    "ruleset",
    [RULESET_ID, Ruleset(name="test_ruleset", id=RULESET_ID)],
    ids=["ruleset_id", "ruleset"],
)
def test_coverage_preview_of_a_discovery_run(client: DataMasqueClient, ruleset: Union[Ruleset, RulesetId]) -> None:
    """The preview has the mask level and reason codes of each column, and the warnings, as typed models."""
    with requests_mock.Mocker() as m:
        m.get(PREVIEW_URL, json=COVERAGE_PREVIEW, complete_qs=True)
        preview = client.get_coverage_preview(ruleset, discovery_run_id=DISCOVERY_RUN_ID)

    assert preview.discovery_run == DISCOVERY_RUN_ID
    assert preview.connection == CONNECTION_ID
    assert preview.resolved_at == datetime(2026, 12, 4, 1, 2, 3, tzinfo=timezone.utc)
    assert preview.ruleset == RULESET_ID
    assert preview.level is MaskLevel.unmasked
    assert [
        (column.schema_name, column.table, column.column, column.level, column.reasons) for column in preview.columns
    ] == [
        (
            "public",
            "customers",
            "driverslicense",
            MaskLevel.masked,
            [CoverageReasonCode.kept_format, CoverageReasonCode.kept_length],
        ),
        ("public", "customers", "email", MaskLevel.unmasked, [CoverageReasonCode.not_covered_by_ruleset]),
        (None, "orders", "notes", MaskLevel.unmasked, [CoverageReasonCode.failed_to_determine_result]),
        ("public", "customers", "middle_name", MaskLevel.masked, []),
    ]
    assert [(name.schema_name, name.table, name.column) for name in preview.not_in_discovery_report] == [
        ("public", "customers", "middle_name")
    ]
    assert [(warning.code, warning.paths) for warning in preview.warnings] == [
        (CoverageWarningCode.columns_not_in_discovery_report, ["public.customers.middle_name"])
    ]


def test_saved_coverage_preview_loads_again() -> None:
    """A preview saved as JSON with its Python field names loads as the same preview."""
    preview = CoveragePreview.model_validate(COVERAGE_PREVIEW)

    assert CoveragePreview.model_validate_json(preview.model_dump_json()) == preview


@pytest.mark.parametrize("connection", [CONNECTION_ID, _saved_connection()], ids=["connection_id", "connection"])
def test_coverage_preview_of_a_connection(
    client: DataMasqueClient, connection: Union[ConnectionConfig, ConnectionId]
) -> None:
    """A connection gets the preview of its last discovery run."""
    with requests_mock.Mocker() as m:
        m.get(LAST_RUN_URL, json={"last_discovery_run_id": DISCOVERY_RUN_ID})
        m.get(PREVIEW_URL, json=COVERAGE_PREVIEW, complete_qs=True)
        preview = client.get_coverage_preview(RULESET_ID, connection=connection)

    assert preview.discovery_run == DISCOVERY_RUN_ID


@pytest.mark.parametrize(
    ("connection", "expected_name"),
    [(CONNECTION_ID, CONNECTION_ID), (_saved_connection(), "my_connection")],
    ids=["connection_id", "connection"],
)
def test_coverage_preview_of_a_connection_with_no_discovery_run(
    client: DataMasqueClient, connection: Union[ConnectionConfig, ConnectionId], expected_name: str
) -> None:
    """A connection with no finished discovery run raises an error that names it, and no preview is requested."""
    with requests_mock.Mocker() as m:
        m.get(LAST_RUN_URL, json={"last_discovery_run_id": None})
        with pytest.raises(DataMasqueException, match=f'Connection "{expected_name}" has no finished') as exc_info:
            client.get_coverage_preview(RULESET_ID, connection=connection)

    assert not isinstance(exc_info.value, DataMasqueApiError)
    assert m.call_count == 1


def test_coverage_preview_needs_exactly_one_of_connection_and_discovery_run(client: DataMasqueClient) -> None:
    """Both or neither of `connection` and `discovery_run_id` raise `ValueError` before any request."""
    with requests_mock.Mocker() as m:
        with pytest.raises(ValueError, match="but not both"):
            client.get_coverage_preview(RULESET_ID)  # ty: ignore[no-matching-overload]

        with pytest.raises(ValueError, match="but not both"):
            client.get_coverage_preview(  # ty: ignore[no-matching-overload]
                RULESET_ID, connection=CONNECTION_ID, discovery_run_id=DISCOVERY_RUN_ID
            )

    assert m.call_count == 0


def test_coverage_preview_of_unsaved_resources(client: DataMasqueClient, ruleset: Ruleset) -> None:
    """A ruleset or connection with no `id` raises `ValueError` before any request."""
    with requests_mock.Mocker() as m:
        with pytest.raises(ValueError, match="Ruleset has not been created yet"):
            client.get_coverage_preview(ruleset, connection=CONNECTION_ID)

        with pytest.raises(ValueError, match="Connection has not been created yet"):
            client.get_coverage_preview(RULESET_ID, connection=database_connection_config())

    assert m.call_count == 0
