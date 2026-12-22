"""Tests for listing and moving resources with the DataMasque client."""

from datetime import datetime
from typing import Any, Callable, Optional, cast

import pytest
import requests_mock

from datamasque.client import (
    CertificateFile,
    ConnectionResource,
    DatabaseConnectionConfig,
    DataMasqueApiError,
    DataMasqueClient,
    DataMasqueException,
    DiscoveryConfig,
    DiscoveryConfigLibrary,
    DiscoveryConfigType,
    MaskType,
    OracleWalletFile,
    Project,
    ProjectId,
    Resource,
    ResourceDetails,
    ResourceExpansion,
    ResourceMoveConflictError,
    ResourceMoveConflictReason,
    ResourceOrdering,
    ResourceTypeName,
    RGConfig,
    Ruleset,
    RulesetLibrary,
    RulesetResource,
    SeedFile,
    SnowflakeKeyFile,
    SslZipFile,
    TableReference,
)
from datamasque.client.models.resource import RESOURCE_DETAILS_PARSER_BY_TYPE_NAME

RULESET = {
    "id": "0b6c2f0e-4a0d-4d8e-9a57-2f0f3c1d9e11",
    "name": "mask_customers",
    "project": "7-banking",
    "created": "2026-10-01T10:00:00Z",
    "modified": "2026-10-02T10:00:00Z",
    "mask_type": "database",
}
CONNECTION = {
    "id": "5e3b8a40-7c2d-4f61-b1a9-0d4e6f2c8b77",
    "name": "customers_db",
    "project": "7-banking",
    "created": None,
    "modified": None,
    "mask_type": "database",
}
BUILT_IN_SEED = {
    "id": "9a1d3c55-2b7e-4c0a-8f16-3e5d7b9c1a24",
    "name": "first_names.csv",
    "project": None,
    "created": "2026-01-01T00:00:00Z",
    "modified": "2026-01-01T00:00:00Z",
}


def page(results: dict[str, list[dict]], next_url: Optional[str] = None) -> dict:
    return {
        "count": sum(len(rows) for rows in results.values()),
        "next": next_url,
        "previous": None,
        "results": results,
    }


def test_list_resources_groups_them_by_type_name(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/resources/",
            json=page({"rulesets": [RULESET], "connections": [CONNECTION], "seeds": [BUILT_IN_SEED]}),
        )
        resources = client.list_resources()

    assert sorted(resources) == ["connections", "rulesets", "seeds"]
    (ruleset,) = resources[ResourceTypeName.rulesets]
    assert isinstance(ruleset, RulesetResource)
    assert ruleset.id == RULESET["id"]
    assert ruleset.name == "mask_customers"
    assert ruleset.project == "7-banking"
    assert ruleset.created == datetime.fromisoformat("2026-10-01T10:00:00+00:00")
    assert ruleset.mask_type is MaskType.database
    (connection,) = resources[ResourceTypeName.connections]
    assert isinstance(connection, ConnectionResource)
    assert connection.created is None
    (seed,) = resources[ResourceTypeName.seeds]
    assert type(seed) is Resource
    assert seed.project is None
    assert seed.position is None
    assert seed.details is None


def test_list_resources_lists_certificate_files(client: DataMasqueClient) -> None:
    certificate = {**BUILT_IN_SEED, "name": "root-ca.pem", "project": "7-banking"}
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/resources/", json=page({"certificates": [certificate]}))
        resources = client.list_resources()

    (listed,) = resources[ResourceTypeName.certificates]
    assert listed.name == "root-ca.pem"


def test_list_resources_leaves_out_a_type_the_client_does_not_know(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/resources/",
            json=page({"rulesets": [RULESET], "a_future_type": [{**RULESET, "id": "other"}]}),
        )
        resources = client.list_resources()

    assert list(resources) == [ResourceTypeName.rulesets]


def test_list_resources_sends_its_filters(client: DataMasqueClient) -> None:
    retail = Project.model_validate(
        {
            "id": 8,
            "reference": "8-retail",
            "name": "Retail",
            "created": "2026-10-01T10:00:00Z",
            "updated": "2026-10-01T10:00:00Z",
        }
    )
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/resources/", json=page({"rulesets": [], "connections": []}))
        client.list_resources(
            projects=[ProjectId(7), retail],
            types=[ResourceTypeName.rulesets, ResourceTypeName.connections],
            search="customers",
            ordering=ResourceOrdering.modified,
        )

    assert m.last_request.qs == {
        "project": ["7", "8"],
        "type": ["rulesets", "connections"],
        "search": ["customers"],
        "ordering": ["modified"],
        "offset": ["0"],
    }


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        ({}, "type"),
        ({"descending": True}, "-type"),
        ({"ordering": ResourceOrdering.project}, "project"),
        ({"ordering": ResourceOrdering.project, "descending": True}, "-project"),
    ],
)
def test_list_resources_sends_its_ordering(client: DataMasqueClient, kwargs: dict[str, Any], expected: str) -> None:
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/resources/", json=page({}))
        client.list_resources(**kwargs)

    assert m.last_request.qs["ordering"] == [expected]


def test_list_resources_keeps_each_resources_position(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/resources/",
            json=page({"connections": [CONNECTION | {"position": 1}], "rulesets": [RULESET | {"position": 0}]}),
        )
        resources = client.list_resources(ordering=ResourceOrdering.modified, descending=True)

    in_order = sorted(
        (resource for group in resources.values() for resource in group),
        key=lambda resource: cast(int, resource.position),
    )
    assert [resource.id for resource in in_order] == [RULESET["id"], CONNECTION["id"]]


@pytest.mark.parametrize(
    ("projects", "types", "expected"),
    [
        ([], None, {type_name.value: [] for type_name in ResourceTypeName}),
        ([], [ResourceTypeName.rulesets], {"rulesets": []}),
        ([ProjectId(7)], [], {}),
    ],
)
def test_list_resources_with_an_empty_filter_returns_no_resources_without_a_request(
    client: DataMasqueClient,
    projects: list[ProjectId],
    types: Optional[list[ResourceTypeName]],
    expected: dict[str, list[Resource]],
) -> None:
    with requests_mock.Mocker() as m:
        resources = client.list_resources(projects=projects, types=types)

    assert resources == expected
    assert m.call_count == 0


def test_list_resources_follows_every_page_and_merges_the_groups(client: DataMasqueClient) -> None:
    next_url = "http://test-server/api/resources/?limit=2&offset=2"
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/resources/",
            [
                {"json": page({"rulesets": [RULESET], "connections": [CONNECTION]}, next_url=next_url)},
                {"json": page({"rulesets": [RULESET | {"id": "c3d1e5f7-0000-4000-8000-000000000001"}]})},
            ],
        )
        resources = client.list_resources(page_size=2)

    assert [ruleset.id for ruleset in resources[ResourceTypeName.rulesets]] == [
        RULESET["id"],
        "c3d1e5f7-0000-4000-8000-000000000001",
    ]
    assert [connection.id for connection in resources[ResourceTypeName.connections]] == [CONNECTION["id"]]
    assert m.call_count == 2
    assert m.request_history[1].qs == {"limit": ["2"], "offset": ["2"]}


def test_list_resources_raises_for_a_caller_who_cannot_list_them(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/resources/", status_code=403, json={"detail": "Forbidden"})

        with pytest.raises(DataMasqueApiError) as raised:
            client.list_resources()

    assert raised.value.response.status_code == 403


# The bodies each type's own endpoint returns, without `config_yaml`, as `expand=details` adds them to a row.
CONNECTION_DETAILS = {
    "id": CONNECTION["id"],
    "name": "customers_db",
    "project": "7-banking",
    "mask_type": "database",
    "db_type": "mysql",
    "host": "customers.example.com",
    "port": 3306,
    "database": "customers",
    "user": "masker",
}
SSL_ZIP_DETAILS = {
    "id": "1f2e3d4c-0000-4000-8000-000000000001",
    "name": "mysql_ssl.zip",
    "project": "7-banking",
    "created_date": "2026-10-01T10:00:00Z",
    "modified_date": "2026-10-02T10:00:00Z",
}
ORACLE_WALLET_DETAILS = SSL_ZIP_DETAILS | {"id": "1f2e3d4c-0000-4000-8000-000000000002", "name": "wallet.zip"}
SNOWFLAKE_KEY_DETAILS = SSL_ZIP_DETAILS | {"id": "1f2e3d4c-0000-4000-8000-000000000003", "name": "snowflake.p8"}
CERTIFICATE_DETAILS = SSL_ZIP_DETAILS | {
    "id": "1f2e3d4c-0000-4000-8000-000000000004",
    "name": "root-ca.pem",
    "certificates": [{"is_ca": True, "is_self_signed": True, "not_valid_after": "2031-05-01T00:00:00Z"}],
    "unusable_reason": None,
}
SEED_DETAILS = {
    "id": BUILT_IN_SEED["id"],
    "name": "first_names.csv",
    "project": None,
    "created_date": "2026-01-01T00:00:00Z",
    "modified_date": "2026-01-01T00:00:00Z",
}
TABLE_REFERENCE_DETAILS = {
    "id": "1f2e3d4c-0000-4000-8000-000000000005",
    "name": "customer_identities",
    "project": "7-banking",
    "connection": CONNECTION["id"],
    "source": "identities/customers.csv",
    "options": {"format": "csv", "delimiter": ",", "encoding": "utf-8", "quotechar": '"', "null_string": None},
    "created": "2026-10-01T10:00:00Z",
    "modified": "2026-10-02T10:00:00Z",
}
RULESET_DETAILS = {
    "id": RULESET["id"],
    "name": "mask_customers",
    "project": "7-banking",
    "mask_type": "database",
    "is_valid": "valid",
}
RULESET_LIBRARY_DETAILS = {
    "id": "1f2e3d4c-0000-4000-8000-000000000006",
    "name": "email_functions",
    "project": "7-banking",
    "is_valid": "valid",
    "created": "2026-10-01T10:00:00Z",
    "modified": "2026-10-02T10:00:00Z",
}
DISCOVERY_CONFIG_DETAILS = {
    "id": "1f2e3d4c-0000-4000-8000-000000000007",
    "name": "find_customers",
    "project": "7-banking",
    "config_type": "database",
    "discovery_kind": "structured",
    "archived": False,
    "created": "2026-10-01T10:00:00Z",
    "modified": "2026-10-02T10:00:00Z",
}
DISCOVERY_CONFIG_LIBRARY_DETAILS = {
    "id": "1f2e3d4c-0000-4000-8000-000000000008",
    "name": "customer_labels",
    "project": "7-banking",
    "is_valid": "valid",
    "validation_error": None,
    "usage_count": 0,
    "created": "2026-10-01T10:00:00Z",
    "modified": "2026-10-02T10:00:00Z",
}
RG_CONFIG_DETAILS = {
    "id": "1f2e3d4c-0000-4000-8000-000000000009",
    "name": "generate_customers",
    "project": "7-banking",
    "archived": False,
    "created": "2026-10-01T10:00:00Z",
    "modified": "2026-10-02T10:00:00Z",
}


def listed_with_details(details: dict[str, Any]) -> dict[str, Any]:
    """Builds the listing row of the resource that `details` describes, with `details` added."""
    summary_fields = ("id", "name", "project", "created", "modified", "mask_type", "config_type")
    return {field: details[field] for field in summary_fields if field in details} | {"details": details}


@pytest.mark.parametrize(
    ("type_name", "details", "expected_model"),
    [
        (ResourceTypeName.connections, CONNECTION_DETAILS, DatabaseConnectionConfig),
        (ResourceTypeName.connection_filesets, SSL_ZIP_DETAILS, SslZipFile),
        (ResourceTypeName.oracle_wallets, ORACLE_WALLET_DETAILS, OracleWalletFile),
        (ResourceTypeName.snowflake_keys, SNOWFLAKE_KEY_DETAILS, SnowflakeKeyFile),
        (ResourceTypeName.certificates, CERTIFICATE_DETAILS, CertificateFile),
        (ResourceTypeName.table_references, TABLE_REFERENCE_DETAILS, TableReference),
        (ResourceTypeName.rulesets, RULESET_DETAILS, Ruleset),
        (ResourceTypeName.ruleset_libraries, RULESET_LIBRARY_DETAILS, RulesetLibrary),
        (ResourceTypeName.discovery_configs, DISCOVERY_CONFIG_DETAILS, DiscoveryConfig),
        (ResourceTypeName.discovery_config_libraries, DISCOVERY_CONFIG_LIBRARY_DETAILS, DiscoveryConfigLibrary),
        (ResourceTypeName.ruleset_generation_configs, RG_CONFIG_DETAILS, RGConfig),
        (ResourceTypeName.seeds, SEED_DETAILS, SeedFile),
    ],
)
def test_list_resources_with_details_gives_each_type_its_model(
    client: DataMasqueClient,
    type_name: ResourceTypeName,
    details: dict[str, Any],
    expected_model: type[ResourceDetails],
) -> None:
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/resources/", json=page({type_name.value: [listed_with_details(details)]}))
        resources = client.list_resources(expand=[ResourceExpansion.details])

    (resource,) = resources[type_name]
    assert type(resource.details) is expected_model
    assert cast(ResourceDetails, resource.details).name == details["name"]


def test_dumping_a_listed_connection_keeps_the_fields_of_its_connection_type(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/resources/",
            json=page({ResourceTypeName.connections.value: [listed_with_details(CONNECTION_DETAILS)]}),
        )
        resources = client.list_resources(expand=[ResourceExpansion.details])

    (connection,) = resources[ResourceTypeName.connections]
    dumped_details = connection.model_dump()["details"]
    assert dumped_details["db_type"] == "mysql"
    assert dumped_details["host"] == "customers.example.com"
    assert dumped_details["port"] == 3306


def test_every_resource_type_has_a_details_parser() -> None:
    assert set(RESOURCE_DETAILS_PARSER_BY_TYPE_NAME) == set(ResourceTypeName)


@pytest.mark.parametrize(
    ("type_name", "details"),
    [
        (ResourceTypeName.rulesets, RULESET_DETAILS),
        (ResourceTypeName.ruleset_libraries, RULESET_LIBRARY_DETAILS),
        (ResourceTypeName.discovery_configs, DISCOVERY_CONFIG_DETAILS),
        (ResourceTypeName.discovery_config_libraries, DISCOVERY_CONFIG_LIBRARY_DETAILS),
        (ResourceTypeName.ruleset_generation_configs, RG_CONFIG_DETAILS),
    ],
)
@pytest.mark.parametrize(
    ("yaml_fields", "expected_yaml"),
    [
        ({}, None),
        ({"config_yaml": "version: '1.0'\n"}, "version: '1.0'\n"),
    ],
)
def test_listed_details_have_yaml_only_when_the_body_has_config_yaml(
    client: DataMasqueClient,
    type_name: ResourceTypeName,
    details: dict[str, Any],
    yaml_fields: dict[str, str],
    expected_yaml: Optional[str],
) -> None:
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/resources/",
            json=page({type_name.value: [listed_with_details(details | yaml_fields)]}),
        )
        resources = client.list_resources(expand=[ResourceExpansion.details])

    (resource,) = resources[type_name]
    listed_details = resource.details
    assert isinstance(listed_details, (Ruleset, RulesetLibrary, DiscoveryConfig, DiscoveryConfigLibrary, RGConfig))
    assert listed_details.yaml == expected_yaml


@pytest.mark.parametrize(
    ("kwargs", "expected_params"),
    [
        ({"expand": [ResourceExpansion.details]}, {"expand": ["details"]}),
        (
            {"expand": [ResourceExpansion.details], "include_yaml": True},
            {"expand": ["details"], "include_yaml": ["true"]},
        ),
        ({"include_yaml": True}, {"include_yaml": ["true"]}),
    ],
)
def test_list_resources_sends_expand_and_include_yaml(
    client: DataMasqueClient, kwargs: dict[str, Any], expected_params: dict[str, list[str]]
) -> None:
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/resources/", json=page({}))
        client.list_resources(**kwargs)

    assert m.last_request.qs == {"ordering": ["type"], "offset": ["0"]} | expected_params


def test_list_resources_with_include_yaml_alone_returns_summaries(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/resources/", json=page({"rulesets": [RULESET]}))
        resources = client.list_resources(include_yaml=True)

    (ruleset,) = resources[ResourceTypeName.rulesets]
    assert ruleset.details is None


def test_list_resources_with_details_raises_when_the_server_returns_no_details(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/resources/", json=page({"rulesets": [RULESET]}))
        with pytest.raises(DataMasqueException) as raised:
            client.list_resources(expand=[ResourceExpansion.details])

    assert str(raised.value) == (
        "The server returned no `details` for a listed resource; `expand=details` requires server version 3.27.01"
    )


SAVED_MODEL_ID = "1f2e3d4c-0000-4000-8000-00000000000a"
YAML_MODEL_SAVES: list[tuple[Callable[[DataMasqueClient, Optional[str]], object], str]] = [
    (
        lambda client, yaml: client.create_or_update_ruleset(
            Ruleset(name="mask_customers", project="7-banking", yaml=yaml)
        ),
        "Cannot save a ruleset without YAML content (yaml is empty or unset); "
        "fetch the ruleset with its YAML using "
        "`list_resources(expand=[ResourceExpansion.details], include_yaml=True)` first",
    ),
    (
        lambda client, yaml: client.create_or_update_ruleset_library(
            RulesetLibrary(name="email_functions", project="7-banking", yaml=yaml)
        ),
        "Cannot save a ruleset library without YAML content (yaml is empty or unset); "
        "fetch the ruleset library with its YAML using `get_ruleset_library` first",
    ),
    (
        lambda client, yaml: client.create_or_update_discovery_config(
            DiscoveryConfig(
                name="find_customers", project="7-banking", config_type=DiscoveryConfigType.database, yaml=yaml
            )
        ),
        "Cannot save a discovery config without YAML content (yaml is empty or unset); "
        "fetch the discovery config with its YAML using `get_discovery_config` first",
    ),
    (
        lambda client, yaml: client.create_or_update_discovery_config_library(
            DiscoveryConfigLibrary(name="customer_labels", project="7-banking", yaml=yaml)
        ),
        "Cannot save a discovery config library without YAML content (yaml is empty or unset); "
        "fetch the discovery config library with its YAML using `get_discovery_config_library` first",
    ),
    (
        lambda client, yaml: client.create_or_update_rg_config(
            RGConfig(name="generate_customers", project="7-banking", yaml=yaml)
        ),
        "Cannot save an RG config without YAML content (yaml is empty or unset); "
        "fetch the RG config with its YAML using `get_rg_config` first",
    ),
    (
        lambda client, yaml: client.create_ruleset_library(
            RulesetLibrary(name="email_functions", project="7-banking", yaml=yaml)
        ),
        "Cannot create a ruleset library without YAML content (yaml is empty or unset); "
        "fetch the ruleset library with its YAML using `get_ruleset_library` first",
    ),
    (
        lambda client, yaml: client.update_ruleset_library(
            RulesetLibrary(id=SAVED_MODEL_ID, name="email_functions", project="7-banking", yaml=yaml)
        ),
        "Cannot update a ruleset library without YAML content (yaml is empty or unset); "
        "fetch the ruleset library with its YAML using `get_ruleset_library` first",
    ),
    (
        lambda client, yaml: client.create_discovery_config(
            DiscoveryConfig(
                name="find_customers",
                project="7-banking",
                config_type=DiscoveryConfigType.database,
                yaml=yaml,
            )
        ),
        "Cannot create a discovery config without YAML content (yaml is empty or unset); "
        "fetch the discovery config with its YAML using `get_discovery_config` first",
    ),
    (
        lambda client, yaml: client.update_discovery_config(
            DiscoveryConfig(
                id=SAVED_MODEL_ID,
                name="find_customers",
                project="7-banking",
                config_type=DiscoveryConfigType.database,
                yaml=yaml,
            )
        ),
        "Cannot update a discovery config without YAML content (yaml is empty or unset); "
        "fetch the discovery config with its YAML using `get_discovery_config` first",
    ),
    (
        lambda client, yaml: client.create_discovery_config_library(
            DiscoveryConfigLibrary(name="customer_labels", project="7-banking", yaml=yaml)
        ),
        "Cannot create a discovery config library without YAML content (yaml is empty or unset); "
        "fetch the discovery config library with its YAML using `get_discovery_config_library` first",
    ),
    (
        lambda client, yaml: client.update_discovery_config_library(
            DiscoveryConfigLibrary(id=SAVED_MODEL_ID, name="customer_labels", project="7-banking", yaml=yaml)
        ),
        "Cannot update a discovery config library without YAML content (yaml is empty or unset); "
        "fetch the discovery config library with its YAML using `get_discovery_config_library` first",
    ),
    (
        lambda client, yaml: client.create_rg_config(
            RGConfig(name="generate_customers", project="7-banking", yaml=yaml)
        ),
        "Cannot create an RG config without YAML content (yaml is empty or unset); "
        "fetch the RG config with its YAML using `get_rg_config` first",
    ),
    (
        lambda client, yaml: client.update_rg_config(
            RGConfig(id=SAVED_MODEL_ID, name="generate_customers", project="7-banking", yaml=yaml)
        ),
        "Cannot update an RG config without YAML content (yaml is empty or unset); "
        "fetch the RG config with its YAML using `get_rg_config` first",
    ),
]


@pytest.mark.parametrize("yaml", [None, ""])
@pytest.mark.parametrize(("save", "expected_message"), YAML_MODEL_SAVES)
def test_save_without_yaml_raises_without_a_request(
    client: DataMasqueClient,
    save: Callable[[DataMasqueClient, Optional[str]], object],
    expected_message: str,
    yaml: Optional[str],
) -> None:
    with requests_mock.Mocker() as m:
        with pytest.raises(ValueError) as raised:
            save(client, yaml)

    assert str(raised.value) == expected_message
    assert m.call_count == 0


# The move methods accept a listed `Resource` or a plain ID.
MOVING = {
    ResourceTypeName.rulesets: [RulesetResource.model_validate(RULESET)],
    ResourceTypeName.connections: [CONNECTION["id"]],
}
MOVE_REQUEST = {
    "destination": "8",
    "resources": [{"type": "rulesets", "id": RULESET["id"]}, {"type": "connections", "id": CONNECTION["id"]}],
}
NAME_CLASH = {
    "reason": "name_in_use",
    "detail": 'The destination project already contains a connection named "customers_db".',
    "type": "connections",
    "id": CONNECTION["id"],
    "name": "customers_db",
}


def test_get_resource_move_conflicts_sends_the_resources_and_destination(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.post("http://test-server/api/resources/move-check/", json={"conflicts": [NAME_CLASH]})
        conflicts = client.get_resource_move_conflicts(MOVING, ProjectId(8))

    assert m.last_request.json() == MOVE_REQUEST
    assert len(conflicts) == 1
    assert conflicts[0].reason is ResourceMoveConflictReason.name_in_use
    assert conflicts[0].type is ResourceTypeName.connections
    assert conflicts[0].name == "customers_db"


def test_move_resources_returns_the_count_moved(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.post("http://test-server/api/resources/move/", json={"moved": 2})
        result = client.move_resources(MOVING, ProjectId(8))

    assert m.last_request.json() == MOVE_REQUEST
    assert result.moved == 2


def test_move_resources_raises_the_conflicts_that_stopped_the_move(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.post(
            "http://test-server/api/resources/move/",
            status_code=409,
            json={"detail": "No resources moved.", "conflicts": [NAME_CLASH]},
        )
        with pytest.raises(ResourceMoveConflictError, match="No resources moved.") as exc_info:
            client.move_resources(MOVING, ProjectId(8))

    assert [conflict.id for conflict in exc_info.value.conflicts] == [CONNECTION["id"]]


def test_move_resources_raises_an_api_error_for_a_409_with_no_conflicts(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.post("http://test-server/api/resources/move/", status_code=409, json={"detail": "A file appeared."})
        with pytest.raises(DataMasqueApiError) as exc_info:
            client.move_resources(MOVING, ProjectId(8))

    assert not isinstance(exc_info.value, ResourceMoveConflictError)


def test_move_resources_raises_an_api_error_for_a_409_that_is_not_json(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m:
        m.post("http://test-server/api/resources/move/", status_code=409, text="Conflict")
        with pytest.raises(DataMasqueApiError) as exc_info:
            client.move_resources(MOVING, ProjectId(8))

    assert not isinstance(exc_info.value, ResourceMoveConflictError)
    assert str(exc_info.value) == "API request to http://test-server/api/resources/move/ failed with status 409"


@pytest.mark.parametrize("status_code", [400, 403, 404])
def test_move_resources_raises_an_api_error_with_the_status(
    client: DataMasqueClient, caplog: pytest.LogCaptureFixture, status_code: int
) -> None:
    with requests_mock.Mocker() as m:
        m.post("http://test-server/api/resources/move/", status_code=status_code, json={"detail": "Refused."})
        with pytest.raises(DataMasqueApiError) as exc_info:
            client.move_resources(MOVING, ProjectId(8))

    assert exc_info.value.response is not None
    assert exc_info.value.response.status_code == status_code
    assert str(exc_info.value) == (
        f"API request to http://test-server/api/resources/move/ failed with status {status_code}"
    )
    assert any(record.getMessage().startswith("Request data was:") for record in caplog.records)


def test_move_resources_moves_what_list_resources_returned_to_a_project(client: DataMasqueClient) -> None:
    retail = Project.model_validate(
        {
            "id": 8,
            "reference": "8-retail",
            "name": "Retail",
            "created": "2026-10-01T10:00:00Z",
            "updated": "2026-10-01T10:00:00Z",
        }
    )
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/resources/", json=page({"rulesets": [RULESET], "connections": [CONNECTION]}))
        m.post("http://test-server/api/resources/move/", json={"moved": 2})
        client.move_resources(client.list_resources(), retail)

    assert m.last_request.json() == MOVE_REQUEST


def test_move_resources_takes_a_listed_resources_project_as_the_destination(client: DataMasqueClient) -> None:
    listed = RulesetResource.model_validate(RULESET)
    with requests_mock.Mocker() as m:
        m.post("http://test-server/api/resources/move/", json={"moved": 2})
        client.move_resources(MOVING, cast(str, listed.project))

    assert m.last_request.json()["destination"] == "7"


@pytest.mark.parametrize("resources", [{}, {ResourceTypeName.rulesets: []}])
def test_moving_no_resources_raises_without_a_request(client: DataMasqueClient, resources: dict) -> None:
    with requests_mock.Mocker() as m:
        with pytest.raises(ValueError, match="at least one resource"):
            client.move_resources(resources, ProjectId(8))

        with pytest.raises(ValueError, match="at least one resource"):
            client.get_resource_move_conflicts(resources, ProjectId(8))

    assert m.call_count == 0
