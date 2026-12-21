"""Tests for discovery-config support in the DataMasque client."""

from datetime import datetime
from typing import Any

import pytest
import requests_mock
from pydantic import JsonValue, ValidationError

from datamasque.client import DataMasqueClient
from datamasque.client.exceptions import DataMasqueApiError
from datamasque.client.models.discovery_config import (
    DiscoveryConfig,
    DiscoveryConfigId,
    DiscoveryConfigKind,
    DiscoveryConfigType,
    DiscoveryKind,
    unwrap_discovery_config_id,
)
from datamasque.client.models.status import ValidationStatus
from tests.helpers import PROJECT, PROJECT_ID

CONFIG_ID_1 = "aaaaaaaa-1111-2222-3333-444444444444"
CONFIG_ID_2 = "bbbbbbbb-1111-2222-3333-444444444444"


@pytest.fixture
def sample_config_list_response() -> dict[str, Any]:
    return {
        "count": 2,
        "next": None,
        "previous": None,
        "results": [
            {
                "id": CONFIG_ID_1,
                "name": "my_config",
                "project": PROJECT,
                "config_type": "database",
                "discovery_kind": "structured",
                "archived": False,
                "created": "2025-01-01T12:00:00Z",
                "modified": "2025-01-02T12:00:00Z",
            },
            {
                "id": CONFIG_ID_2,
                "name": "another_config",
                "project": PROJECT,
                "config_type": "file",
                "discovery_kind": "unstructured",
                "archived": False,
                "created": "2025-02-01T12:00:00Z",
                "modified": "2025-02-02T12:00:00Z",
            },
        ],
    }


@pytest.fixture
def sample_config_detail_response() -> dict[str, Any]:
    return {
        "id": CONFIG_ID_1,
        "name": "my_config",
        "project": PROJECT,
        "config_yaml": "labels: []\nmetadata_rules: []\nidd_rules: []\n",
        "config_type": "database",
        "archived": False,
        "created": "2025-01-01T12:00:00Z",
        "modified": "2025-01-02T12:00:00Z",
    }


@pytest.fixture
def discovery_config() -> DiscoveryConfig:
    return DiscoveryConfig(
        name="test_config",
        project=PROJECT,
        yaml="labels: []\nmetadata_rules: []\nidd_rules: []\n",
        config_type="database",
    )


def test_list_discovery_configs(client: DataMasqueClient, sample_config_list_response: dict[str, Any]) -> None:
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/discovery/configs/",
            json=sample_config_list_response,
            status_code=200,
        )
        configs = client.list_discovery_configs()

    assert len(configs) == 2
    assert configs[0].id == DiscoveryConfigId(CONFIG_ID_1)
    assert configs[0].name == "my_config"
    assert configs[0].yaml is None
    assert configs[0].discovery_kind is DiscoveryConfigKind.structured
    assert configs[1].name == "another_config"
    assert configs[1].discovery_kind is DiscoveryConfigKind.unstructured


def test_list_discovery_configs_pagination(client: DataMasqueClient) -> None:
    page1 = {
        "count": 3,
        "next": "http://test-server/api/discovery/configs/?limit=2&offset=2",
        "previous": None,
        "results": [
            {
                "id": CONFIG_ID_1,
                "name": "c1",
                "project": PROJECT,
                "config_type": "database",
                "archived": False,
                "created": "2025-01-01T12:00:00Z",
                "modified": "2025-01-01T12:00:00Z",
            },
            {
                "id": CONFIG_ID_2,
                "name": "c2",
                "project": PROJECT,
                "config_type": "database",
                "archived": False,
                "created": "2025-01-01T12:00:00Z",
                "modified": "2025-01-01T12:00:00Z",
            },
        ],
    }
    page2 = {
        "count": 3,
        "next": None,
        "previous": "http://test-server/api/discovery/configs/?limit=2",
        "results": [
            {
                "id": "cccccccc-1111-2222-3333-444444444444",
                "name": "c3",
                "project": PROJECT,
                "config_type": "database",
                "archived": False,
                "created": "2025-01-01T12:00:00Z",
                "modified": "2025-01-01T12:00:00Z",
            },
        ],
    }

    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/discovery/configs/",
            [{"json": page1, "status_code": 200}, {"json": page2, "status_code": 200}],
        )
        configs = client.list_discovery_configs()

    assert [c.name for c in configs] == ["c1", "c2", "c3"]


def test_list_discovery_configs_empty(client: DataMasqueClient) -> None:
    empty_response = {"count": 0, "next": None, "previous": None, "results": []}

    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/discovery/configs/", json=empty_response, status_code=200)
        configs = client.list_discovery_configs()

    assert configs == []


def test_get_discovery_config(client: DataMasqueClient, sample_config_detail_response: dict[str, Any]) -> None:
    with requests_mock.Mocker() as m:
        m.get(
            f"http://test-server/api/discovery/configs/{CONFIG_ID_1}/",
            json=sample_config_detail_response,
            status_code=200,
        )
        config = client.get_discovery_config(DiscoveryConfigId(CONFIG_ID_1))

    assert config.id == DiscoveryConfigId(CONFIG_ID_1)
    assert config.name == "my_config"
    assert config.yaml == "labels: []\nmetadata_rules: []\nidd_rules: []\n"


def test_get_discovery_config_by_name_found(
    client: DataMasqueClient, sample_config_detail_response: dict[str, Any]
) -> None:
    list_response = {
        "count": 1,
        "next": None,
        "previous": None,
        "results": [
            {
                "id": CONFIG_ID_1,
                "name": "my_config",
                "project": PROJECT,
                "config_type": "database",
                "archived": False,
                "created": "2025-01-01T12:00:00Z",
                "modified": "2025-01-02T12:00:00Z",
            },
        ],
    }

    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/discovery/configs/",
            json=list_response,
            status_code=200,
        )
        m.get(
            f"http://test-server/api/discovery/configs/{CONFIG_ID_1}/",
            json=sample_config_detail_response,
            status_code=200,
        )
        config = client.get_discovery_config_by_name("my_config", DiscoveryConfigType.database, PROJECT_ID)

    assert config is not None
    assert config.name == "my_config"
    assert m.request_history[0].qs == {
        "name_exact": ["my_config"],
        "config_type": ["database"],
        "project": [str(PROJECT_ID)],
        "limit": ["1"],
    }


def test_get_discovery_config_by_name_not_found(client: DataMasqueClient) -> None:
    empty_response = {"count": 0, "next": None, "previous": None, "results": []}

    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/discovery/configs/",
            json=empty_response,
            status_code=200,
        )
        config = client.get_discovery_config_by_name("nonexistent", DiscoveryConfigType.database, PROJECT_ID)

    assert config is None


def test_get_discovery_config_by_name_raises_when_server_omits_id(client: DataMasqueClient) -> None:
    list_response_without_id = {
        "count": 1,
        "next": None,
        "previous": None,
        "results": [
            {
                "name": "my_config",
                "project": PROJECT,
                "config_type": "database",
                "archived": False,
                "created": "2025-01-01T12:00:00Z",
                "modified": "2025-01-02T12:00:00Z",
            },
        ],
    }

    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/discovery/configs/",
            json=list_response_without_id,
            status_code=200,
        )
        with pytest.raises(DataMasqueApiError, match="without an `id`"):
            client.get_discovery_config_by_name("my_config", DiscoveryConfigType.database, PROJECT_ID)


def test_create_discovery_config(client: DataMasqueClient, discovery_config: DiscoveryConfig) -> None:
    create_response = {
        "id": CONFIG_ID_1,
        "name": "test_config",
        "project": PROJECT,
        "config_yaml": "labels: []\nmetadata_rules: []\nidd_rules: []\n",
        "config_type": "database",
        "is_valid": "in_progress",
        "archived": False,
        "created": "2025-06-01T10:00:00Z",
        "modified": "2025-06-01T10:00:00Z",
    }

    with requests_mock.Mocker() as m:
        m.post(
            "http://test-server/api/discovery/configs/",
            json=create_response,
            status_code=201,
        )
        result = client.create_discovery_config(discovery_config)

    assert result is discovery_config
    assert result.id == DiscoveryConfigId(CONFIG_ID_1)
    assert result.is_valid is ValidationStatus.in_progress
    assert result.created == datetime.fromisoformat("2025-06-01T10:00:00+00:00")
    assert result.modified == datetime.fromisoformat("2025-06-01T10:00:00+00:00")

    request_body = m.last_request.json()
    assert request_body["name"] == "test_config"
    assert request_body["config_yaml"] == "labels: []\nmetadata_rules: []\nidd_rules: []\n"
    assert request_body["config_type"] == "database"
    assert request_body["project"] == PROJECT
    # Server-managed read-only fields must not be echoed back in the request body.
    assert "id" not in request_body
    assert "is_valid" not in request_body
    assert "created" not in request_body
    assert "modified" not in request_body


def test_update_discovery_config(client: DataMasqueClient, discovery_config: DiscoveryConfig) -> None:
    discovery_config.id = DiscoveryConfigId(CONFIG_ID_1)

    update_response = {
        "id": CONFIG_ID_1,
        "name": "test_config",
        "project": PROJECT,
        "config_yaml": "labels: []\nmetadata_rules: []\nidd_rules: []\n",
        "config_type": "database",
        "archived": False,
        "created": "2025-06-01T10:00:00Z",
        "modified": "2025-06-02T10:00:00Z",
    }

    with requests_mock.Mocker() as m:
        m.put(
            f"http://test-server/api/discovery/configs/{CONFIG_ID_1}/",
            json=update_response,
            status_code=200,
        )
        result = client.update_discovery_config(discovery_config)

    assert result is discovery_config
    assert result.modified == datetime.fromisoformat("2025-06-02T10:00:00+00:00")

    request_body = m.last_request.json()
    assert request_body["name"] == "test_config"
    assert request_body["config_yaml"] == "labels: []\nmetadata_rules: []\nidd_rules: []\n"
    # The id identifies the config in the URL, not the request body.
    assert "id" not in request_body


def test_update_discovery_config_no_id_raises(client: DataMasqueClient, discovery_config: DiscoveryConfig) -> None:
    with pytest.raises(ValueError, match="id is None"):
        client.update_discovery_config(discovery_config)


def test_update_discovery_config_without_yaml_raises(
    client: DataMasqueClient, discovery_config: DiscoveryConfig
) -> None:
    discovery_config.id = DiscoveryConfigId(CONFIG_ID_1)
    discovery_config.yaml = None

    with pytest.raises(ValueError, match="without YAML content"):
        client.update_discovery_config(discovery_config)


def test_create_or_update_discovery_config_create(client: DataMasqueClient, discovery_config: DiscoveryConfig) -> None:
    empty_list = {"count": 0, "next": None, "previous": None, "results": []}
    create_response = {
        "id": CONFIG_ID_1,
        "name": "test_config",
        "project": PROJECT,
        "config_yaml": "labels: []\nmetadata_rules: []\nidd_rules: []\n",
        "config_type": "database",
        "archived": False,
        "created": "2025-06-01T10:00:00Z",
        "modified": "2025-06-01T10:00:00Z",
    }

    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/discovery/configs/", json=empty_list, status_code=200)
        m.post("http://test-server/api/discovery/configs/", json=create_response, status_code=201)
        result = client.create_or_update_discovery_config(discovery_config)

    assert result.id == DiscoveryConfigId(CONFIG_ID_1)
    assert m.request_history[0].method == "GET"
    assert m.request_history[0].qs["project"] == [PROJECT]
    assert m.request_history[1].method == "POST"
    assert m.request_history[1].json()["project"] == PROJECT


def test_create_or_update_discovery_config_update(client: DataMasqueClient, discovery_config: DiscoveryConfig) -> None:
    list_response = {
        "count": 1,
        "next": None,
        "previous": None,
        "results": [
            {
                "id": CONFIG_ID_1,
                "name": "test_config",
                "project": PROJECT,
                "config_type": "database",
                "archived": False,
                "created": "2025-06-01T10:00:00Z",
                "modified": "2025-06-01T10:00:00Z",
            },
        ],
    }
    update_response = {
        "id": CONFIG_ID_1,
        "name": "test_config",
        "project": PROJECT,
        "config_yaml": "labels: []\nmetadata_rules: []\nidd_rules: []\n",
        "config_type": "database",
        "archived": False,
        "created": "2025-06-01T10:00:00Z",
        "modified": "2025-06-02T10:00:00Z",
    }

    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/discovery/configs/", json=list_response, status_code=200)
        m.put(
            f"http://test-server/api/discovery/configs/{CONFIG_ID_1}/",
            json=update_response,
            status_code=200,
        )
        result = client.create_or_update_discovery_config(discovery_config)

    assert result.id == DiscoveryConfigId(CONFIG_ID_1)
    # The upsert resolves the id from the list response alone — no detail GET before the PUT.
    assert [r.method for r in m.request_history] == ["GET", "PUT"]


def test_delete_discovery_config_by_id(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.delete(f"http://test-server/api/discovery/configs/{CONFIG_ID_1}/", status_code=204)
        client.delete_discovery_config_by_id_if_exists(DiscoveryConfigId(CONFIG_ID_1))

    assert m.call_count == 1


def test_delete_discovery_config_by_id_not_found(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.delete(f"http://test-server/api/discovery/configs/{CONFIG_ID_1}/", status_code=404)
        client.delete_discovery_config_by_id_if_exists(DiscoveryConfigId(CONFIG_ID_1))


def test_delete_discovery_config_by_name(client: DataMasqueClient, sample_config_list_response: dict[str, Any]) -> None:
    with requests_mock.Mocker() as m:
        # The server filters by name, so only the matching config is listed.
        only_match = {**sample_config_list_response, "count": 1, "results": sample_config_list_response["results"][:1]}
        m.get("http://test-server/api/discovery/configs/", json=only_match, status_code=200)
        m.delete(f"http://test-server/api/discovery/configs/{CONFIG_ID_1}/", status_code=204)
        client.delete_discovery_config_by_name_if_exists("my_config", DiscoveryConfigType.database, PROJECT_ID)

    assert m.request_history[0].method == "GET"
    assert m.request_history[0].qs == {
        "name_exact": ["my_config"],
        "config_type": ["database"],
        "project": [str(PROJECT_ID)],
        "limit": ["1"],
    }
    assert m.request_history[1].method == "DELETE"


def test_delete_discovery_config_by_name_not_found(client: DataMasqueClient) -> None:
    empty_response = {"count": 0, "next": None, "previous": None, "results": []}

    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/discovery/configs/", json=empty_response, status_code=200)
        client.delete_discovery_config_by_name_if_exists("nonexistent", DiscoveryConfigType.database, PROJECT_ID)

    assert m.call_count == 1
    assert m.request_history[0].method == "GET"


def test_delete_discovery_config_by_name_raises_when_server_omits_id(client: DataMasqueClient) -> None:
    list_response_without_id = {
        "count": 1,
        "next": None,
        "previous": None,
        "results": [
            {
                "name": "my_config",
                "project": PROJECT,
                "config_type": "database",
                "archived": False,
                "created": "2025-01-01T12:00:00Z",
                "modified": "2025-01-02T12:00:00Z",
            },
        ],
    }

    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/discovery/configs/",
            json=list_response_without_id,
            status_code=200,
        )
        with pytest.raises(DataMasqueApiError, match="without an `id`"):
            client.delete_discovery_config_by_name_if_exists("my_config", DiscoveryConfigType.database, PROJECT_ID)


def test_get_default_discovery_config_yaml(client: DataMasqueClient) -> None:
    yaml_body = "labels: []\nmetadata_rules: []\nidd_rules: []\n"

    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/discovery/configs/defaults/",
            text=yaml_body,
            status_code=200,
            headers={"Content-Type": "application/x-yaml"},
        )
        result = client.get_default_discovery_config_yaml()

    assert result == yaml_body
    assert m.last_request.qs == {}


def test_get_default_discovery_config_yaml_asks_for_the_type_and_kind(client: DataMasqueClient) -> None:
    yaml_body = "discovery_kind: unstructured\nlabels: []\n"

    with requests_mock.Mocker(case_sensitive=True) as m:
        m.get(
            "http://test-server/api/discovery/configs/defaults/",
            text=yaml_body,
            status_code=200,
            headers={"Content-Type": "application/x-yaml"},
        )
        result = client.get_default_discovery_config_yaml(
            config_type=DiscoveryConfigType.file, discovery_kind=DiscoveryKind.unstructured
        )

    assert result == yaml_body
    assert m.last_request.qs == {"config_type": ["file"], "discovery_kind": ["unstructured"]}


@pytest.mark.parametrize(
    "kwargs, expected_query",
    [
        ({"config_type": DiscoveryConfigType.database}, {"config_type": ["database"]}),
        ({"discovery_kind": DiscoveryKind.structured}, {"discovery_kind": ["structured"]}),
    ],
)
def test_get_default_discovery_config_yaml_sends_only_the_parameters_given(
    client: DataMasqueClient, kwargs: dict[str, Any], expected_query: dict[str, list[str]]
) -> None:
    with requests_mock.Mocker(case_sensitive=True) as m:
        m.get("http://test-server/api/discovery/configs/defaults/", text="labels: []\n", status_code=200)
        client.get_default_discovery_config_yaml(**kwargs)

    assert m.last_request.qs == expected_query


def test_get_default_discovery_config_yaml_raises_when_the_server_refuses_the_kind(client: DataMasqueClient) -> None:
    refusal = {"discovery_kind": "`discovery_kind` `unstructured` is available for a `file` config only."}
    with requests_mock.Mocker(case_sensitive=True) as m:
        m.get("http://test-server/api/discovery/configs/defaults/", json=refusal, status_code=400)
        with pytest.raises(DataMasqueApiError) as exc_info:
            client.get_default_discovery_config_yaml(
                config_type=DiscoveryConfigType.database, discovery_kind=DiscoveryKind.unstructured
            )

    assert m.last_request.qs == {"config_type": ["database"], "discovery_kind": ["unstructured"]}
    assert exc_info.value.response.status_code == 400
    assert exc_info.value.response.json() == refusal


def test_default_discovery_config_parameters_are_keyword_only(client: DataMasqueClient) -> None:
    with pytest.raises(TypeError, match="takes 1 positional argument but 2 were given"):
        client.get_default_discovery_config_yaml(DiscoveryConfigType.file)  # ty: ignore[too-many-positional-arguments]  # The test verifies keyword-only enforcement.


def test_discovery_config_parses_validation_fields() -> None:
    """`is_valid` and `validation_error` round-trip from API responses."""
    config = DiscoveryConfig.model_validate(
        {
            "id": CONFIG_ID_1,
            "name": "my_config",
            "project": PROJECT,
            "config_type": "database",
            "config_yaml": "labels: []",
            "is_valid": "invalid",
            "validation_error": "bad shape on line 3",
            "created": "2025-01-01T12:00:00Z",
            "modified": "2025-01-02T12:00:00Z",
        }
    )

    assert config.is_valid is ValidationStatus.invalid
    assert config.validation_error == "bad shape on line 3"


def test_discovery_config_validation_fields_optional() -> None:
    """Older / lighter API responses without validation fields still parse."""
    config = DiscoveryConfig.model_validate(
        {
            "id": CONFIG_ID_1,
            "name": "my_config",
            "project": PROJECT,
            "config_type": "database",
            "created": "2025-01-01T12:00:00Z",
            "modified": "2025-01-02T12:00:00Z",
        }
    )

    assert config.is_valid is None
    assert config.validation_error is None
    assert config.discovery_kind is None


def test_discovery_config_reads_an_unknown_discovery_kind_and_does_not_send_it() -> None:
    config = DiscoveryConfig.model_validate(
        {
            "id": CONFIG_ID_1,
            "name": "my_config",
            "config_type": "file",
            "discovery_kind": "unknown",
        }
    )

    assert config.discovery_kind is DiscoveryConfigKind.unknown
    assert "discovery_kind" not in config.model_dump(exclude_none=True, by_alias=True, mode="json")


def test_unwrap_discovery_config_id_passes_through_strings() -> None:
    assert unwrap_discovery_config_id(CONFIG_ID_1) == CONFIG_ID_1
    assert unwrap_discovery_config_id(None) is None


def test_unwrap_discovery_config_id_extracts_id_from_model() -> None:
    config = DiscoveryConfig(name="x", project=PROJECT, config_type="database", id=DiscoveryConfigId(CONFIG_ID_1))
    assert unwrap_discovery_config_id(config) == CONFIG_ID_1


def test_unwrap_discovery_config_id_raises_without_id() -> None:
    config = DiscoveryConfig(name="x", project=PROJECT, config_type="database")
    with pytest.raises(ValueError, match="id is None"):
        unwrap_discovery_config_id(config)


def _build_config_response(is_valid: str, **extra: JsonValue) -> dict[str, JsonValue]:
    return {
        "id": CONFIG_ID_1,
        "name": "test_config",
        "project": PROJECT,
        "config_type": "database",
        "is_valid": is_valid,
        "validation_error": None,
        **extra,
    }


def test_discovery_config_reads_validation_errors_field() -> None:
    config = DiscoveryConfig.model_validate(
        _build_config_response(
            "invalid",
            validation_error="Unknown mask 'foo'",
            validation_errors=[
                {"message": "Unknown mask 'foo'", "line_number": 3, "column_number": 5},
                {"message": "Config is not valid"},
            ],
        )
    )

    assert config.is_valid is ValidationStatus.invalid
    positioned, message_only = config.validation_error_details
    assert positioned.message == "Unknown mask 'foo'"
    assert positioned.line_number == 3
    assert positioned.column_number == 5
    assert message_only.message == "Config is not valid"
    assert message_only.line_number is None
    assert message_only.column_number is None
    assert "validation_errors" not in (config.model_extra or {})


def test_discovery_config_without_either_errors_key_has_no_details() -> None:
    config = DiscoveryConfig.model_validate(_build_config_response("valid"))

    assert config.validation_error_details == []


def test_discovery_config_promotes_errors_payload() -> None:
    config = DiscoveryConfig.model_validate(
        _build_config_response(
            "invalid",
            validation_error="Unknown mask 'foo'",
            errors={"config_yaml": [{"message": "Unknown mask 'foo'", "line_number": 3, "column_number": 5}]},
        )
    )

    assert config.is_valid is ValidationStatus.invalid
    assert len(config.validation_error_details) == 1
    detail = config.validation_error_details[0]
    assert detail.message == "Unknown mask 'foo'"
    assert detail.line_number == 3
    assert detail.column_number == 5
    assert "errors" not in (config.model_extra or {})


def test_discovery_config_accepts_flat_details_list() -> None:
    config = DiscoveryConfig.model_validate(
        _build_config_response(
            "invalid",
            validation_error_details=[{"message": "Unknown mask 'foo'", "line_number": 3}],
        )
    )

    assert [detail.message for detail in config.validation_error_details] == ["Unknown mask 'foo'"]


def test_discovery_config_accepts_empty_errors_map() -> None:
    config = DiscoveryConfig.model_validate(_build_config_response("valid", errors={}))

    assert config.validation_error_details == []


def test_discovery_config_rejects_non_list_error_group() -> None:
    with pytest.raises(ValidationError, match="config_yaml"):
        DiscoveryConfig.model_validate(_build_config_response("invalid", errors={"config_yaml": "Unknown mask 'foo'"}))


def test_discovery_config_rejects_null_error_group() -> None:
    with pytest.raises(ValidationError, match="config_yaml"):
        DiscoveryConfig.model_validate(_build_config_response("invalid", errors={"config_yaml": None}))


def test_discovery_config_rejects_malformed_error_entry() -> None:
    with pytest.raises(ValidationError):
        DiscoveryConfig.model_validate(
            _build_config_response("invalid", errors={"config_yaml": ["Unknown mask 'foo'"]})
        )


def test_create_discovery_config_with_empty_yaml_raises(client: DataMasqueClient) -> None:
    config = DiscoveryConfig(name="test_config", project=PROJECT, yaml="", config_type="database")

    with requests_mock.Mocker() as m:
        with pytest.raises(ValueError, match="without YAML content"):
            client.create_discovery_config(config)

        assert not any(request.method == "POST" for request in m.request_history)


def test_update_discovery_config_with_empty_yaml_raises(client: DataMasqueClient) -> None:
    config = DiscoveryConfig(id=CONFIG_ID_1, name="test_config", project=PROJECT, yaml="", config_type="database")

    with requests_mock.Mocker() as m:
        with pytest.raises(ValueError, match="without YAML content"):
            client.update_discovery_config(config)

        assert not any(request.method == "PUT" for request in m.request_history)
