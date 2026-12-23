"""Tests for `ConnectionClient` (CRUD + Snowflake-specific behaviour)."""

from datetime import datetime, timezone
from typing import Any, Union

import pytest
import requests_mock

from datamasque.client import DataMasqueClient, Project, ProjectId
from datamasque.client.exceptions import DataMasqueApiError, DataMasqueException
from datamasque.client.models.connection import (
    AzureConnectionConfig,
    BigQueryConnectionConfig,
    CassandraConnectionConfig,
    ConnectionConfig,
    ConnectionId,
    CosmosDbConnectionConfig,
    CustomSqlMode,
    DatabaseConnectionConfig,
    DatabaseType,
    DatabricksConnectionConfig,
    DocumentDbConnectionConfig,
    DynamoConnectionConfig,
    GcsConnectionConfig,
    LicenseLock,
    MongoConnectionConfig,
    MountedShareConnectionConfig,
    MssqlLinkedServerConnectionConfig,
    S3ConnectionConfig,
    SalesforceConnectionConfig,
    SapAseConnectionConfig,
    SnowflakeConnectionConfig,
    SqlConnectionConfig,
    SseConfig,
    SseSelection,
    validate_connection,
)
from tests.helpers import (
    OTHER_PROJECT,
    PROJECT,
    PROJECT_ID,
    sample_mounted_share_connection_json,
    snowflake_connection_config,
)


@pytest.mark.parametrize("connection_config", ["database", "file"], indirect=True)
def test_create_or_update_connection(client, connection_config):
    """Create a new connection, the test is parameterized to run with both a db and file connection."""
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/connections/", json=[], status_code=200)  # no existing connections
        m.post("http://test-server/api/connections/", json={"id": "2"}, status_code=201)

        result = client.create_or_update_connection(connection_config)
        assert result.id == ConnectionId("2")


@pytest.mark.parametrize("connection_config", ["database"], indirect=True)
@pytest.mark.parametrize("engine_options", [None, {}, {"pool_size": 5}])
def test_create_or_update_connection_engine_options(client, connection_config, engine_options):
    """Create a new connection with engine options. They should only be passed on the API if truthy."""
    connection_config.engine_options = engine_options
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/connections/", json=[], status_code=200)  # no existing connections
        m.post("http://test-server/api/connections/", json={"id": "2"}, status_code=201)

        result = client.create_or_update_connection(connection_config)
        assert result.id == ConnectionId("2")

        request_body = m.last_request.json()
        if engine_options:
            assert request_body["engine_options"] == engine_options
        else:
            assert "engine_options" not in request_body


def test_create_or_update_connection_update(client, connection_config):
    """Update a connection."""
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/connections/",
            json=[
                connection_config.model_dump(exclude_none=True, by_alias=True, mode="json")
                | {"id": "1", "mask_type": "database"}
            ],
            status_code=200,
        )
        m.put("http://test-server/api/connections/1/", json={"id": "1"}, status_code=200)
        result = client.create_or_update_connection(connection_config)
        assert result.id == ConnectionId("1")


def test_create_or_update_connection_create_fail(client, connection_config, existing_connection_json):
    """Fail to create a connection."""
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/connections/",
            json=[existing_connection_json],
            status_code=200,
        )
        m.post("http://test-server/api/connections/", status_code=400)

        with pytest.raises(DataMasqueApiError):
            client.create_or_update_connection(connection_config)


def test_create_or_update_connection_sends_the_project(
    client: DataMasqueClient, connection_config: ConnectionConfig
) -> None:
    """The lookup for an existing connection is filtered to the connection's project, and the body carries it."""
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/connections/", json=[], status_code=200)
        m.post("http://test-server/api/connections/", json={"id": "2"}, status_code=201)

        client.create_or_update_connection(connection_config)

    assert m.request_history[0].qs == {"project": [PROJECT]}
    assert m.last_request.json()["project"] == PROJECT


def test_create_or_update_connection_ignores_same_name_in_another_project(
    client: DataMasqueClient, connection_config: ConnectionConfig
) -> None:
    """A same-named connection in another project is not updated, because the listing is filtered by project."""
    other_project_connection = sample_mounted_share_connection_json(name=connection_config.name, id="1") | {
        "project": "2-banking"
    }
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/connections/", json=[other_project_connection], status_code=200)
        m.get(
            f"http://test-server/api/connections/?project={PROJECT}",
            json=[],
            status_code=200,
            complete_qs=True,
        )
        m.post("http://test-server/api/connections/", json={"id": "2"}, status_code=201)

        result = client.create_or_update_connection(connection_config)

    assert result.id == ConnectionId("2")
    assert [request.method for request in m.request_history] == ["GET", "POST"]


@pytest.mark.parametrize("project", [ProjectId(2), OTHER_PROJECT])
def test_list_connections_filters_by_project(client: DataMasqueClient, project: Union[ProjectId, Project]) -> None:
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/connections/", json=[], status_code=200)
        client.list_connections(project)

    assert m.last_request.qs == {"project": ["2"]}


def test_list_connections_keeps_same_name_in_different_projects(client: DataMasqueClient) -> None:
    """Connection names are unique per project, so an unfiltered listing can hold two connections with one name."""
    connections = [
        sample_mounted_share_connection_json(name="shared", id="1"),
        sample_mounted_share_connection_json(name="shared", id="2") | {"project": OTHER_PROJECT.reference},
    ]
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/connections/", json=connections, status_code=200)
        result = client.list_connections()

    assert m.last_request.qs == {}
    assert [(connection.id, connection.project) for connection in result] == [
        ("1", PROJECT),
        ("2", OTHER_PROJECT.reference),
    ]


def test_list_connnections(client):
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/connections/",
            json=[
                # Realistic API data, hence why it's so verbose
                {
                    "name": "s3",
                    "project": PROJECT,
                    "bucket": "my-s3-bucket",
                    "base_directory": "",
                    "type": "s3_connection",
                    "mask_type": "file",
                    "version": "1.0",
                    "id": "88dabb63-aca5-4cc4-8f76-f78736a42f39",
                    "oracle_wallet": None,
                    "connection_fileset": None,
                    "is_file_mask_source": True,
                    "is_file_mask_destination": False,
                },
                {
                    "name": "azure",
                    "project": PROJECT,
                    "type": "azure_blob_connection",
                    "base_directory": "",
                    "mask_type": "file",
                    "container": "mycontainer",
                    "version": "1.0",
                    "connection_string_encrypted": "some_base64_here",
                    "id": "490502e5-5bf6-4abb-b67b-c6091d40ecf0",
                    "oracle_wallet": None,
                    "connection_fileset": None,
                    "is_file_mask_source": True,
                    "is_file_mask_destination": True,
                },
                {
                    "name": "mounted_share_dest",
                    "project": PROJECT,
                    "type": "mounted_share_connection",
                    "base_directory": "dest",
                    "mask_type": "file",
                    "version": "1.0",
                    "id": "7ba07e3d-f917-4bee-bfc0-c42b9b01a06e",
                    "oracle_wallet": None,
                    "connection_fileset": None,
                    "is_file_mask_source": False,
                    "is_file_mask_destination": True,
                },
                {
                    "version": "1.0",
                    "host": "my-mysql-host",
                    "port": 3306,
                    "user": "me",
                    "db_type": "mysql",
                    "database": "mydatabase",
                    "name": "mysql",
                    "project": PROJECT,
                    "schema": "",
                    "is_read_only": False,
                    "password_encrypted": "some_base64_here",
                    "id": "f0557fb3-1c9a-4cb1-bcf4-9699cf496bf7",
                    "oracle_wallet": None,
                    "connection_fileset": None,
                    "mask_type": "database",
                    "is_file_mask_source": False,
                    "is_file_mask_destination": False,
                },
                {
                    "version": "1.0",
                    "mask_type": "database",
                    "name": "db_dynamo",
                    "project": PROJECT,
                    "s3_bucket_name": "my-dynamo-staging-bucket",
                    "dynamo_append_datetime": False,
                    "dynamo_append_suffix": "-masked",
                    "dynamo_replace_tables": True,
                    "dynamo_default_region": None,
                    "dynamo_default_sse": {
                        "selection": "account_managed",
                        "kms_key_id": "arn:aws:kms:us-west-2:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab",
                    },
                    "db_type": "dynamo_db",
                    "host": "",
                    "port": None,
                    "user": "",
                    "password": "",
                    "database": "",
                    "schema": "",
                    "id": "d7257552-0485-4806-b0fb-d72b4d268073",
                    "oracle_wallet": None,
                    "connection_fileset": None,
                    "is_file_mask_source": False,
                    "is_file_mask_destination": False,
                },
                {
                    "version": "1.0",
                    "host": "mssql-linked-host",
                    "port": 3306,
                    "user": "mine",
                    "db_type": "mssql_linked",
                    "database": "database_name",
                    "name": "mssql-linked",
                    "project": PROJECT,
                    "schema": "",
                    "is_read_only": False,
                    "password_encrypted": "some_base64_here",
                    "id": "48a7af45-f63f-4e05-bf9f-7b1cc3a0e89d",
                    "oracle_wallet": None,
                    "connection_fileset": None,
                    "mask_type": "database",
                    "linked_server": "name.database.schema",
                    "is_file_mask_source": False,
                    "is_file_mask_destination": False,
                },
                {
                    "version": "1.0",
                    "mask_type": "database",
                    "name": "db_dynamo_2",
                    "project": PROJECT,
                    "s3_bucket_name": "my-dynamo-staging-bucket-2",
                    "dynamo_append_datetime": False,
                    "dynamo_append_suffix": "-masked",
                    "dynamo_replace_tables": True,
                    "dynamo_default_region": None,
                    "db_type": "dynamo_db",
                    "host": "",
                    "port": None,
                    "user": "",
                    "password": "",
                    "database": "",
                    "schema": "",
                    "id": "d7257552-0485-4806-b0fb-d72b4d123456",
                    "oracle_wallet": None,
                    "connection_fileset": None,
                    "is_file_mask_source": False,
                    "is_file_mask_destination": False,
                },
                {
                    "version": "1.0",
                    "user": "snowman",
                    "db_type": "snowflake",
                    "database": "icicle",
                    "name": "snowflake",
                    "project": PROJECT,
                    "schema": "snowball",
                    "snowflake_role": "snowballs do indeed roll",
                    "snowflake_account_id": "ABCDEF-123456",
                    "snowflake_warehouse": "warehouse1",
                    "host": "snowflake.com",
                    "port": 443,
                    "is_read_only": False,
                    "password_encrypted": "some_base64_here",
                    "id": "f0557fb3-1c9a-4cb1-bcf4-9699cf496bf7",
                    "oracle_wallet": None,
                    "connection_fileset": None,
                    "mask_type": "database",
                    "is_file_mask_source": False,
                    "is_file_mask_destination": False,
                },
                {
                    "version": "1.0",
                    "user": "frosty",
                    "db_type": "snowflake",
                    "database": "igloo",
                    "name": "snowflake_minimal_with_key",
                    "project": PROJECT,
                    "snowflake_account_id": "ACCOUNT-1234",
                    "snowflake_warehouse": "clothing_store",
                    "snowflake_private_key": "2831289a-4398-abcd-4112-fe09a1239f89",
                    "snowflake_private_key_passphrase_encrypted": "some base64 here",
                    "id": "f0557fb3-1c9a-4cb1-bcf4-9699cf496bf7",
                    "mask_type": "database",
                },
            ],
            status_code=200,
        )
        connections = client.list_connections()
        assert len(connections) == 9

        s3_connection = connections[0]
        assert isinstance(s3_connection, S3ConnectionConfig)
        assert s3_connection.id == "88dabb63-aca5-4cc4-8f76-f78736a42f39"
        assert s3_connection.bucket == "my-s3-bucket"
        assert s3_connection.base_directory == ""

        azure_connection = connections[1]
        assert isinstance(azure_connection, AzureConnectionConfig)
        assert azure_connection.container == "mycontainer"
        assert azure_connection.connection_string is None
        assert azure_connection.is_file_mask_source is True
        assert azure_connection.is_file_mask_destination is True

        mounted_share_connection = connections[2]
        assert isinstance(mounted_share_connection, MountedShareConnectionConfig)
        assert mounted_share_connection.is_file_mask_source is False
        assert mounted_share_connection.is_file_mask_destination is True
        assert mounted_share_connection.base_directory == "dest"

        database_connection = connections[3]
        assert isinstance(database_connection, DatabaseConnectionConfig)
        assert database_connection.database_type is DatabaseType.mysql
        assert database_connection.database == "mydatabase"
        assert database_connection.user == "me"
        assert database_connection.password is None
        assert database_connection.db_schema is None

        dynamo_connection = connections[4]
        assert isinstance(dynamo_connection, DynamoConnectionConfig)
        assert dynamo_connection.s3_bucket_name == "my-dynamo-staging-bucket"
        assert dynamo_connection.dynamo_append_datetime is False
        assert dynamo_connection.dynamo_replace_tables is True
        assert dynamo_connection.dynamo_append_suffix == "-masked"
        assert dynamo_connection.dynamo_default_sse == SseConfig(
            selection=SseSelection.account_managed,
            kms_key_id="arn:aws:kms:us-west-2:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab",
        )

        mssql_linked_connection = connections[5]
        assert isinstance(mssql_linked_connection, MssqlLinkedServerConnectionConfig)
        assert mssql_linked_connection.database_type is DatabaseType.mssql_linked
        assert mssql_linked_connection.database == "database_name"
        assert mssql_linked_connection.user == "mine"
        assert mssql_linked_connection.password is None
        assert mssql_linked_connection.db_schema == ""
        assert mssql_linked_connection.linked_server == "name.database.schema"

        dynamo_connection = connections[6]
        assert isinstance(dynamo_connection, DynamoConnectionConfig)
        assert dynamo_connection.s3_bucket_name == "my-dynamo-staging-bucket-2"
        assert dynamo_connection.dynamo_append_datetime is False
        assert dynamo_connection.dynamo_replace_tables is True
        assert dynamo_connection.dynamo_append_suffix == "-masked"
        assert dynamo_connection.dynamo_default_sse == SseConfig(
            selection=SseSelection.dynamodb_owned,
            kms_key_id=None,
        )

        snowflake_connection = connections[7]
        assert isinstance(snowflake_connection, SnowflakeConnectionConfig)
        assert snowflake_connection.database_type is DatabaseType.snowflake
        assert snowflake_connection.database == "icicle"
        assert snowflake_connection.db_schema == "snowball"
        assert snowflake_connection.host == "snowflake.com"
        assert snowflake_connection.port == 443
        assert snowflake_connection.user == "snowman"
        assert snowflake_connection.snowflake_role == "snowballs do indeed roll"
        assert snowflake_connection.snowflake_account_id == "ABCDEF-123456"
        assert snowflake_connection.snowflake_warehouse == "warehouse1"
        assert snowflake_connection.is_read_only is False

        minimal_snowflake_connection = connections[8]
        assert isinstance(minimal_snowflake_connection, SnowflakeConnectionConfig)
        assert minimal_snowflake_connection.database_type is DatabaseType.snowflake
        assert minimal_snowflake_connection.database == "igloo"
        assert minimal_snowflake_connection.db_schema is None
        assert minimal_snowflake_connection.host == ""
        assert minimal_snowflake_connection.port is None
        assert minimal_snowflake_connection.user == "frosty"
        assert minimal_snowflake_connection.snowflake_role == ""
        assert minimal_snowflake_connection.snowflake_account_id == "ACCOUNT-1234"
        assert minimal_snowflake_connection.snowflake_warehouse == "clothing_store"
        assert minimal_snowflake_connection.is_read_only is False
        assert minimal_snowflake_connection.snowflake_private_key == "2831289a-4398-abcd-4112-fe09a1239f89"


def test_delete_connection_by_id(client):
    connection_id = ConnectionId("f0557fb3-1c9a-4cb1-bcf4-9699cf496bf7")
    with requests_mock.Mocker() as m:
        m.delete(f"http://test-server/api/connections/{connection_id}/", status_code=200)
        client.delete_connection_by_id_if_exists(connection_id)


def test_delete_connection_by_name(client):
    connection_name = "my-connection"
    connection_id = "f0557fb3-1c9a-4cb1-bcf4-9699cf496bf7"
    connection_with_same_name_id = "abcd1234-1234-5678-90ab-cdefcdefcdef"
    other_connection_id = "bcbcbcbc-5454-6565-7676-123412341234"
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/connections/",
            json=[
                sample_mounted_share_connection_json(name=connection_name, id=connection_id),
                sample_mounted_share_connection_json(name="some_other_connection", id=other_connection_id),
                # There shouldn't ever be two connections with the same name, but we check both are deleted
                sample_mounted_share_connection_json(name=connection_name, id=connection_with_same_name_id),
            ],
            status_code=200,
        )
        m.delete(f"http://test-server/api/connections/{connection_id}/", status_code=200)
        m.delete(
            f"http://test-server/api/connections/{connection_with_same_name_id}/",
            status_code=200,
        )

        client.delete_connection_by_name_if_exists(connection_name, PROJECT_ID)

    assert m.call_count == 3
    assert m.request_history[0].method == "GET"
    assert m.request_history[0].qs == {"project": [str(PROJECT_ID)]}
    assert m.request_history[1].method == "DELETE"
    assert m.request_history[2].method == "DELETE"


def test_delete_connection_that_does_not_exist(client):
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/connections/",
            json=[
                sample_mounted_share_connection_json(
                    name="not_this_connection",
                    id="abcd1234-1234-5678-90ab-cdefcdefcdef",
                ),
                sample_mounted_share_connection_json(
                    name="not_this_connection_either",
                    id="bcbcbcbc-5454-6565-7676-123412341234",
                ),
            ],
            status_code=200,
        )
        client.delete_connection_by_name_if_exists("my_connection", PROJECT_ID)

    assert m.call_count == 1
    assert m.request_history[0].method == "GET"


# Removed from Snowflake connections in server 3.26.18.
SNOWFLAKE_EXTERNAL_STAGE_FIELDS = (
    "s3_bucket_name",
    "iam_role_arn",
    "snowflake_azure_container_name",
    "snowflake_azure_connection_string",
    "snowflake_azure_connection_string_encrypted",
    "snowflake_storage_integration_name",
)


def test_create_snowflake_connection(client):
    """Creating a Snowflake connection sends none of the removed fields."""
    config = snowflake_connection_config()

    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/connections/", json=[], status_code=200)
        m.post("http://test-server/api/connections/", json={"id": "2"}, status_code=201)

        result = client.create_or_update_connection(config)
        assert result.id == ConnectionId("2")

        request_data = m.last_request.json()
        assert request_data["dbpassword"] == "test_password"
        assert request_data["schema"] == ""
        assert "snowflake_stage_location" not in request_data
        for field in SNOWFLAKE_EXTERNAL_STAGE_FIELDS:
            assert field not in request_data


def test_snowflake_connection_model_dump_omits_external_stage_fields():
    config = snowflake_connection_config()
    api_dict = config.model_dump(exclude_none=True, by_alias=True, mode="json")

    assert "snowflake_stage_location" not in api_dict
    for field in SNOWFLAKE_EXTERNAL_STAGE_FIELDS:
        assert field not in api_dict


def test_list_snowflake_connection_from_older_server_drops_external_stage(client):
    """
    A connection listed by a server older than 3.26.18 still parses.

    Those servers return the external stage location and its storage settings.
    The SDK drops them and does not send them back on update.
    """
    with requests_mock.Mocker() as m:
        m.get(
            "http://test-server/api/connections/",
            json=[
                {
                    "version": "1.0",
                    "user": "s3_user",
                    "db_type": "snowflake",
                    "database": "s3_db",
                    "name": "snowflake_s3",
                    "project": PROJECT,
                    "snowflake_account_id": "S3-ACCOUNT",
                    "snowflake_warehouse": "s3_warehouse",
                    "snowflake_storage_integration_name": "s3_integration",
                    "s3_bucket_name": "s3-bucket",
                    "iam_role_arn": "arn:aws:iam::123456789012:role/s3-role",
                    "snowflake_stage_location": "aws_s3",
                    "password_encrypted": "encrypted",
                    "id": "s3-connection-id",
                    "mask_type": "database",
                },
            ],
            status_code=200,
        )

        (conn,) = client.list_connections()

    assert isinstance(conn, SnowflakeConnectionConfig)
    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert "snowflake_stage_location" not in api_dict
    for field in SNOWFLAKE_EXTERNAL_STAGE_FIELDS:
        assert field not in api_dict


def test_s3_connection_model_validate():
    payload = {
        "id": "88dabb63-aca5-4cc4-8f76-f78736a42f39",
        "name": "s3",
        "project": PROJECT,
        "mask_type": "file",
        "type": "s3_connection",
        "base_directory": "data/",
        "is_file_mask_source": True,
        "is_file_mask_destination": False,
        "bucket": "my-bucket",
        "iam_role_arn": "arn:aws:iam::111122223333:role/s3-role",
    }

    conn = S3ConnectionConfig.model_validate(payload)

    assert isinstance(conn, S3ConnectionConfig)
    assert conn.id == "88dabb63-aca5-4cc4-8f76-f78736a42f39"
    assert conn.name == "s3"
    assert conn.bucket == "my-bucket"
    assert conn.base_directory == "data/"
    assert conn.is_file_mask_source is True
    assert conn.is_file_mask_destination is False
    assert conn.iam_role_arn == "arn:aws:iam::111122223333:role/s3-role"


def test_connection_model_validate_parses_license_lock() -> None:
    payload = {
        "id": "88dabb63-aca5-4cc4-8f76-f78736a42f39",
        "name": "s3",
        "project": PROJECT,
        "mask_type": "file",
        "type": "s3_connection",
        "base_directory": "data/",
        "is_file_mask_source": True,
        "is_file_mask_destination": False,
        "bucket": "my-bucket",
        "license_lock": {
            "locked_at": "2026-01-01T12:00:00Z",
            "editable_from": "2026-04-01T12:00:00Z",
        },
    }

    conn = validate_connection(payload)

    assert isinstance(conn.license_lock, LicenseLock)
    assert conn.license_lock.locked_at == datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    assert conn.license_lock.editable_from == datetime(2026, 4, 1, 12, 0, tzinfo=timezone.utc)


def test_connection_model_validate_null_license_lock() -> None:
    payload = {
        "id": "id-1",
        "name": "s3",
        "project": PROJECT,
        "mask_type": "file",
        "type": "s3_connection",
        "base_directory": "",
        "is_file_mask_source": True,
        "is_file_mask_destination": False,
        "bucket": "my-bucket",
        "license_lock": None,
    }

    conn = validate_connection(payload)
    assert conn.license_lock is None


def test_connection_model_validate_parses_freeze_fields() -> None:
    payload = {
        "id": "db-1",
        "name": "pg",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "postgres",
        "host": "h",
        "port": 5432,
        "database": "d",
        "user": "u",
        "schema": "public",
        "target_frozen": True,
        "frozen_target_fields": ["host", "port"],
        "deletion_frozen": True,
    }

    conn = validate_connection(payload)

    assert conn.target_frozen is True
    assert conn.frozen_target_fields == ["host", "port"]
    assert conn.deletion_frozen is True


def test_connection_freeze_fields_default_when_absent() -> None:
    payload = {
        "id": "db-1",
        "name": "pg",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "postgres",
        "host": "h",
        "port": 5432,
        "database": "d",
        "user": "u",
        "schema": "public",
    }

    conn = validate_connection(payload)

    assert conn.target_frozen is False
    assert conn.frozen_target_fields == []
    assert conn.deletion_frozen is False


_LICENSE_LOCK_PAYLOAD = {"locked_at": "2026-01-01T12:00:00Z", "editable_from": "2026-04-01T12:00:00Z"}


@pytest.mark.parametrize(
    "config_class, payload",
    [
        # Default serializer.
        (
            S3ConnectionConfig,
            {
                "id": "id-1",
                "name": "s3",
                "project": PROJECT,
                "mask_type": "file",
                "type": "s3_connection",
                "base_directory": "",
                "is_file_mask_source": True,
                "is_file_mask_destination": False,
                "bucket": "my-bucket",
            },
        ),
        # Each subclass below overrides `@model_serializer`, so exclusion must be proven for each.
        (
            DatabaseConnectionConfig,
            {
                "id": "db-1",
                "name": "pg",
                "project": PROJECT,
                "mask_type": "database",
                "db_type": "postgres",
                "host": "h",
                "port": 5432,
                "database": "d",
                "user": "u",
                "schema": "public",
                "is_read_only": False,
            },
        ),
        (
            DynamoConnectionConfig,
            {
                "id": "dyn-1",
                "name": "dyn",
                "project": PROJECT,
                "mask_type": "database",
                "db_type": "dynamo_db",
                "s3_bucket_name": "bucket",
                "dynamo_append_datetime": False,
                "dynamo_append_suffix": "-masked",
                "dynamo_replace_tables": True,
                "dynamo_default_region": "us-east-1",
            },
        ),
        (
            MongoConnectionConfig,
            {
                "id": "mongo-1",
                "name": "mongo",
                "project": PROJECT,
                "mask_type": "database",
                "db_type": "mongodb",
                "host": "mongo.example",
                "port": 27017,
                "database": "people",
                "user": "alice",
                "auth_source": "admin",
                "tls": True,
                "direct_connection": False,
                "replica_set": "rs0",
                "is_read_only": False,
            },
        ),
        (
            SnowflakeConnectionConfig,
            {
                "id": "sf-1",
                "name": "snowflake",
                "project": PROJECT,
                "mask_type": "database",
                "db_type": "snowflake",
                "user": "snowman",
                "database": "icicle",
                "snowflake_account_id": "ABCDEF-123456",
                "snowflake_warehouse": "warehouse1",
                "snowflake_storage_integration_name": "mysi",
                "host": "snowflake.com",
                "port": 443,
                "s3_bucket_name": "ice-bucket",
                "iam_role_arn": "role",
                "snowflake_stage_location": "aws_s3",
                "is_read_only": False,
            },
        ),
    ],
)
def test_read_only_server_fields_are_excluded_when_serializing(
    config_class: type[ConnectionConfig], payload: dict
) -> None:
    # `license_lock` and the target-freeze fields are server-populated and read-only, so they must
    # never be sent back on create/update. Cover the subclasses with custom `@model_serializer`
    # overrides, not just the default serializer.
    conn = config_class.model_validate(
        {
            **payload,
            "license_lock": _LICENSE_LOCK_PAYLOAD,
            "target_frozen": True,
            "frozen_target_fields": ["host"],
            "deletion_frozen": True,
        }
    )

    dumped = conn.model_dump(by_alias=True, mode="json")
    for field in ("license_lock", "target_frozen", "frozen_target_fields", "deletion_frozen"):
        assert field not in dumped


def test_s3_connection_model_validate_no_iam_role():
    payload = {
        "id": "id-1",
        "name": "s3",
        "project": PROJECT,
        "mask_type": "file",
        "type": "s3_connection",
        "base_directory": "",
        "is_file_mask_source": True,
        "is_file_mask_destination": False,
        "bucket": "my-bucket",
    }

    conn = S3ConnectionConfig.model_validate(payload)
    assert conn.iam_role_arn is None


def test_databricks_connection_model_validate():
    payload = {
        "id": "db-id-1",
        "name": "databricks",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "databricks",
        "server_hostname": "adb-1234.azuredatabricks.net",
        "http_path": "/sql/1.0/warehouses/abcd1234",
        "access_token": "dapi1234",
        "catalog": "main",
        "schema": "default",
        "is_read_only": False,
    }

    conn = DatabricksConnectionConfig.model_validate(payload)

    assert isinstance(conn, DatabricksConnectionConfig)
    assert conn.id == "db-id-1"
    assert conn.server_hostname == "adb-1234.azuredatabricks.net"
    assert conn.http_path == "/sql/1.0/warehouses/abcd1234"
    assert conn.access_token == "dapi1234"
    assert conn.catalog == "main"
    assert conn.db_schema == "default"
    assert conn.database_type is DatabaseType.databricks


def test_databricks_connection_model_validate_blanks_encrypted_token():
    payload = {
        "id": "db-id-2",
        "name": "databricks",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "databricks",
        "server_hostname": "adb-1234.azuredatabricks.net",
        "http_path": "/sql/1.0/warehouses/abcd1234",
        "access_token_encrypted": "some_base64_here",
        "catalog": "main",
        "is_read_only": False,
    }

    conn = DatabricksConnectionConfig.model_validate(payload)

    assert isinstance(conn, DatabricksConnectionConfig)
    assert conn.access_token is None


def test_validate_connection_dispatches_databricks():
    payload = {
        "id": "db-id-3",
        "name": "databricks",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "databricks",
        "server_hostname": "adb-1234.azuredatabricks.net",
        "http_path": "/sql/1.0/warehouses/abcd1234",
        "catalog": "main",
        "is_read_only": False,
    }

    conn = validate_connection(payload)

    assert isinstance(conn, DatabricksConnectionConfig)
    assert conn.catalog == "main"


def test_azure_connection_model_validate_blanks_encrypted_connection_string():
    payload = {
        "id": "490502e5-5bf6-4abb-b67b-c6091d40ecf0",
        "name": "azure",
        "project": PROJECT,
        "mask_type": "file",
        "type": "azure_blob_connection",
        "base_directory": "",
        "container": "mycontainer",
        "is_file_mask_source": True,
        "is_file_mask_destination": True,
        # The API only returns the encrypted form; the plaintext is never sent back.
        "connection_string_encrypted": "some_base64_here",
    }

    conn = AzureConnectionConfig.model_validate(payload)

    assert isinstance(conn, AzureConnectionConfig)
    assert conn.container == "mycontainer"
    assert conn.connection_string is None
    assert conn.id == "490502e5-5bf6-4abb-b67b-c6091d40ecf0"


def test_gcs_connection_model_validate_blanks_encrypted_service_account_key():
    payload = {
        "id": "0f9f5d2e-8d1a-4a1f-9f57-3f2c1b0c9a11",
        "name": "gcs",
        "project": PROJECT,
        "mask_type": "file",
        "type": "gcs_connection",
        "base_directory": "inbound",
        "bucket": "my-gcs-bucket",
        "is_file_mask_source": True,
        "is_file_mask_destination": False,
        # The API only returns the encrypted form; the plaintext is never sent back.
        "service_account_key_encrypted": "some_base64_here",
    }

    conn = validate_connection(payload)

    assert isinstance(conn, GcsConnectionConfig)
    assert conn.bucket == "my-gcs-bucket"
    assert conn.base_directory == "inbound"
    assert conn.service_account_key is None
    assert conn.id == "0f9f5d2e-8d1a-4a1f-9f57-3f2c1b0c9a11"


def test_gcs_connection_serializes_the_key_for_create():
    conn = GcsConnectionConfig(
        project=PROJECT,
        name="gcs",
        bucket="my-gcs-bucket",
        service_account_key='{"type": "service_account"}',
        is_file_mask_source=True,
    )

    payload = conn.model_dump(exclude_none=True)

    assert payload["type"] == "gcs_connection"
    assert payload["mask_type"] == "file"
    assert payload["service_account_key"] == '{"type": "service_account"}'
    assert "service_account_key_encrypted" not in payload


def test_mounted_share_connection_model_validate():
    payload = sample_mounted_share_connection_json(id="7ba07e3d-f917-4bee-bfc0-c42b9b01a06e", name="mount")

    conn = MountedShareConnectionConfig.model_validate(payload)

    assert isinstance(conn, MountedShareConnectionConfig)
    assert conn.name == "mount"
    assert conn.base_directory == ""
    assert conn.id == "7ba07e3d-f917-4bee-bfc0-c42b9b01a06e"


def test_database_connection_model_validate_drops_schema_for_mysql():
    payload = {
        "id": "f0557fb3-1c9a-4cb1-bcf4-9699cf496bf7",
        "name": "mysql",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "mysql",
        "host": "my-mysql-host",
        "port": 3306,
        "database": "mydatabase",
        "user": "me",
        "schema": "should_be_dropped",  # MySQL has no schemas — must be discarded.
        "is_read_only": False,
    }

    conn = DatabaseConnectionConfig.model_validate(payload)

    assert isinstance(conn, DatabaseConnectionConfig)
    assert conn.database_type is DatabaseType.mysql
    assert conn.db_schema is None
    assert conn.password is None


def test_database_connection_model_validate_keeps_schema_for_postgres():
    payload = {
        "id": "abc",
        "name": "pg",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "postgres",
        "host": "pg-host",
        "port": 5432,
        "database": "pgdb",
        "user": "pg",
        "schema": "public",
        "is_read_only": False,
    }

    conn = DatabaseConnectionConfig.model_validate(payload)
    assert conn.db_schema == "public"


def test_database_connection_model_validate_databricks_lakebase():
    payload = {
        "id": "abc-lakebase",
        "name": "lakebase",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "databricks_lakebase",
        "host": "lakebase-host",
        "port": 5432,
        "database": "lakebasedb",
        "user": "lakebase_user",
        "schema": "public",
        "is_read_only": False,
    }

    conn = DatabaseConnectionConfig.model_validate(payload)

    assert isinstance(conn, DatabaseConnectionConfig)
    assert conn.database_type is DatabaseType.databricks_lakebase
    assert conn.db_schema == "public"


def test_mssql_linked_connection_model_validate_includes_linked_server():
    payload = {
        "id": "48a7af45-f63f-4e05-bf9f-7b1cc3a0e89d",
        "name": "mssql-linked",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "mssql_linked",
        "host": "mssql-linked-host",
        "port": 3306,
        "database": "database_name",
        "user": "mine",
        "schema": "",
        "is_read_only": False,
        "linked_server": "name.database.schema",
    }

    conn = MssqlLinkedServerConnectionConfig.model_validate(payload)

    assert isinstance(conn, MssqlLinkedServerConnectionConfig)
    assert conn.database_type is DatabaseType.mssql_linked
    assert conn.linked_server == "name.database.schema"


def test_dynamo_connection_model_validate_with_sse():
    payload = {
        "id": "d7257552-0485-4806-b0fb-d72b4d268073",
        "name": "db_dynamo",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "dynamo_db",
        "s3_bucket_name": "my-dynamo-staging-bucket",
        "dynamo_append_datetime": False,
        "dynamo_append_suffix": "-masked",
        "dynamo_replace_tables": True,
        "dynamo_default_region": None,
        "dynamo_default_sse": {
            "selection": "account_managed",
            "kms_key_id": "arn:aws:kms:us-west-2:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab",
        },
    }

    conn = DynamoConnectionConfig.model_validate(payload)

    assert isinstance(conn, DynamoConnectionConfig)
    assert conn.s3_bucket_name == "my-dynamo-staging-bucket"
    assert conn.dynamo_default_sse == SseConfig(
        selection=SseSelection.account_managed,
        kms_key_id="arn:aws:kms:us-west-2:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab",
    )
    assert conn.id == "d7257552-0485-4806-b0fb-d72b4d268073"


def test_dynamo_connection_model_validate_without_sse_uses_default():
    payload = {
        "id": "id-2",
        "name": "db_dynamo",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "dynamo_db",
        "s3_bucket_name": "bucket",
        "dynamo_append_datetime": False,
        "dynamo_append_suffix": "-masked",
        "dynamo_replace_tables": True,
        "dynamo_default_region": "us-east-1",
    }

    conn = DynamoConnectionConfig.model_validate(payload)

    # Falls back to the dataclass default when the API omits the field.
    assert conn.dynamo_default_sse == SseConfig(selection=SseSelection.dynamodb_owned, kms_key_id=None)


@pytest.mark.parametrize("stage_location", ["aws_s3", "azure_blob_storage", "local", "spcs"])
def test_snowflake_connection_model_validate_drops_external_stage_location(stage_location):
    """Stage locations from servers older than 3.26.18 are dropped and not sent back."""
    payload = {
        "id": "f0557fb3-1c9a-4cb1-bcf4-9699cf496bf7",
        "name": "snowflake",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "snowflake",
        "user": "snowman",
        "database": "icicle",
        "schema": "snowball",
        "snowflake_role": "snowballs do indeed roll",
        "snowflake_account_id": "ABCDEF-123456",
        "snowflake_warehouse": "warehouse1",
        "snowflake_storage_integration_name": "mysi",
        "host": "snowflake.com",
        "port": 443,
        "s3_bucket_name": "ice-bucket",
        "iam_role_arn": "swiss roll",
        "snowflake_azure_container_name": "ice-container",
        "snowflake_azure_connection_string_encrypted": "encrypted",
        "snowflake_stage_location": stage_location,
        "is_read_only": False,
    }

    conn = SnowflakeConnectionConfig.model_validate(payload)

    assert isinstance(conn, SnowflakeConnectionConfig)
    assert conn.password is None
    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert "snowflake_stage_location" not in api_dict
    for field in SNOWFLAKE_EXTERNAL_STAGE_FIELDS:
        assert field not in api_dict


def test_snowflake_connection_model_validate_minimal_payload():
    payload = {
        "id": "id-3",
        "name": "snowflake",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "snowflake",
        "user": "frosty",
        "database": "igloo",
        "snowflake_account_id": "ACCOUNT-1234",
        "snowflake_warehouse": "clothing_store",
    }

    conn = SnowflakeConnectionConfig.model_validate(payload)

    assert conn.host == ""
    assert conn.port is None
    assert conn.db_schema is None


def test_connection_config_dispatch_picks_subclass():
    """`ConnectionConfig.model_validate` dispatches by `mask_type` and `type`/`db_type`."""
    s3_payload = {
        "id": "id-s3",
        "name": "s3",
        "project": PROJECT,
        "mask_type": "file",
        "type": "s3_connection",
        "base_directory": "",
        "is_file_mask_source": True,
        "is_file_mask_destination": False,
        "bucket": "b",
    }
    db_payload = {
        "id": "id-pg",
        "name": "pg",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "postgres",
        "host": "h",
        "port": 5432,
        "database": "d",
        "user": "u",
        "schema": "public",
        "is_read_only": False,
    }

    assert isinstance(validate_connection(s3_payload), S3ConnectionConfig)
    assert isinstance(validate_connection(db_payload), DatabaseConnectionConfig)


def test_connection_config_dispatch_unknown_mask_type_raises():
    with pytest.raises(DataMasqueException, match="Unexpected connection mask_type"):
        validate_connection({"mask_type": "unknown", "id": "x", "name": "x"})


def test_connection_config_dispatch_unknown_file_type_raises():
    with pytest.raises(DataMasqueException, match="Unexpected file connection type"):
        validate_connection({"mask_type": "file", "type": "totally_made_up", "id": "x", "name": "x"})


def test_dynamo_connection_round_trip_with_iam_role_and_prefix():
    """`iam_role_arn` and `export_s3_prefix` survive a full from-API → to-API round trip."""
    payload = {
        "id": "id-dynamo-1",
        "name": "db_dynamo",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "dynamo_db",
        "s3_bucket_name": "staging-bucket",
        "dynamo_append_datetime": False,
        "dynamo_append_suffix": "-masked",
        "dynamo_replace_tables": True,
        "dynamo_default_region": "us-east-1",
        "iam_role_arn": "arn:aws:iam::111122223333:role/dynamo-role",
        "export_s3_prefix": "team/dynamo/",
    }

    conn = DynamoConnectionConfig.model_validate(payload)
    assert conn.iam_role_arn == "arn:aws:iam::111122223333:role/dynamo-role"
    assert conn.export_s3_prefix == "team/dynamo/"

    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert api_dict["iam_role_arn"] == "arn:aws:iam::111122223333:role/dynamo-role"
    assert api_dict["export_s3_prefix"] == "team/dynamo/"


def test_dynamo_connection_model_dump_omits_unset_iam_role_and_prefix():
    """When the new optional fields are unset, `model_dump` must omit them entirely (not send `null`)."""
    conn = DynamoConnectionConfig(
        project=PROJECT,
        name="db_dynamo",
        s3_bucket_name="bucket",
        dynamo_append_datetime=False,
        dynamo_append_suffix="-masked",
        dynamo_replace_tables=True,
        dynamo_default_region="us-east-1",
    )

    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert "iam_role_arn" not in api_dict
    assert "export_s3_prefix" not in api_dict


def test_dynamo_model_validate_defaults_to_none_when_fields_absent():
    """An older server that doesn't return the new fields still deserializes cleanly."""
    payload = {
        "id": "id-dynamo-2",
        "name": "db_dynamo",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "dynamo_db",
        "s3_bucket_name": "bucket",
        "dynamo_append_datetime": False,
        "dynamo_append_suffix": "-masked",
        "dynamo_replace_tables": True,
        "dynamo_default_region": "us-east-1",
    }

    conn = DynamoConnectionConfig.model_validate(payload)
    assert conn.iam_role_arn is None
    assert conn.export_s3_prefix is None


def test_mongo_connection_model_dump_minimal():
    """An unauthenticated, plain TCP connection sends only the required keys plus the defaulted booleans."""
    conn = MongoConnectionConfig(
        project=PROJECT,
        name="mongo",
        host="mongo.example",
        database="people",
    )

    d = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert d["name"] == "mongo"
    assert d["db_type"] == "mongodb"
    assert d["mask_type"] == "database"
    assert d["host"] == "mongo.example"
    assert d["port"] == 27017
    assert d["database"] == "people"
    assert d["auth_source"] == "admin"
    assert d["is_read_only"] is False


def test_mongo_connection_model_dump_full():
    conn = MongoConnectionConfig(
        project=PROJECT,
        name="mongo",
        host="mongo.example",
        port=27018,
        database="people",
        user="alice",
        password="hunter2",
        auth_source="other-db",
        tls=True,
        direct_connection=True,
        replica_set="rs0",
        is_read_only=True,
    )

    d = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert d["name"] == "mongo"
    assert d["db_type"] == "mongodb"
    assert d["mask_type"] == "database"
    assert d["host"] == "mongo.example"
    assert d["port"] == 27018
    assert d["database"] == "people"
    assert d["auth_source"] == "other-db"
    assert d["is_read_only"] is True
    assert d["dbpassword"] == "hunter2"
    assert d["tls"] is True
    assert d["direct_connection"] is True
    assert d["replica_set"] == "rs0"


def test_mongo_connection_model_dump_omits_falsy_optional_flags():
    """`tls`, `direct_connection`, `user`, `password`, and `replica_set` are only sent when truthy."""
    conn = MongoConnectionConfig(
        project=PROJECT,
        name="mongo",
        host="mongo.example",
        database="people",
        user="",
        password="",
        tls=False,
        direct_connection=False,
        replica_set="",
    )

    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    for absent in ("user", "dbpassword", "tls", "direct_connection", "replica_set"):
        assert absent not in api_dict


def test_mongo_connection_retry_writes_defaults_true_and_is_omitted():
    """retry_writes defaults to True (matching the server default), so it is left out of the payload."""
    conn = MongoConnectionConfig(project=PROJECT, name="mongo", host="mongo.example", database="people")
    assert conn.retry_writes is True
    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert "retry_writes" not in api_dict


def test_mongo_connection_sends_retry_writes_when_disabled():
    """retry_writes is sent only when explicitly disabled (e.g. AWS DocumentDB rejects retryable writes)."""
    conn = MongoConnectionConfig(
        project=PROJECT, name="mongo", host="mongo.example", database="people", retry_writes=False
    )
    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert api_dict["retry_writes"] is False


def test_documentdb_connection_sends_retry_writes_when_disabled():
    """A DocumentDB connection inherits retry_writes and sends it when disabled."""
    conn = DocumentDbConnectionConfig(
        project=PROJECT, name="docdb", host="docdb.example", database="people", retry_writes=False
    )
    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert api_dict["db_type"] == "documentdb"
    assert api_dict["retry_writes"] is False


def test_mongo_connection_model_validate_blanks_encrypted_password():
    payload = {
        "id": "mongo-id-1",
        "name": "mongo",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "mongodb",
        "host": "mongo.example",
        "port": 27017,
        "database": "people",
        "user": "alice",
        # The API only ever returns the encrypted form; the plaintext is never echoed back.
        "password_encrypted": "some_base64_here",
        "auth_source": "admin",
        "tls": True,
        "direct_connection": False,
        "replica_set": "rs0",
        "is_read_only": False,
    }

    conn = MongoConnectionConfig.model_validate(payload)

    assert isinstance(conn, MongoConnectionConfig)
    assert conn.id == "mongo-id-1"
    assert conn.host == "mongo.example"
    assert conn.user == "alice"
    assert conn.password is None
    assert conn.tls is True
    assert conn.replica_set == "rs0"
    assert conn.database_type is DatabaseType.mongodb


def test_mongo_connection_model_validate_defaults_when_optional_fields_missing():
    payload = {
        "id": "mongo-id-2",
        "name": "mongo-min",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "mongodb",
        "host": "mongo.example",
        "database": "people",
    }

    conn = MongoConnectionConfig.model_validate(payload)
    assert conn.port == 27017
    assert conn.user == ""
    assert conn.auth_source == "admin"
    assert conn.tls is False
    assert conn.direct_connection is False
    assert conn.replica_set == ""
    assert conn.is_read_only is False


def test_connection_config_dispatch_picks_mongo_subclass():
    payload = {
        "id": "mongo-id-3",
        "name": "mongo",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "mongodb",
        "host": "mongo.example",
        "database": "people",
    }
    assert isinstance(validate_connection(payload), MongoConnectionConfig)


def test_mongo_tls_ca_fields_emitted_when_tls_enabled():
    conn = MongoConnectionConfig(
        project=PROJECT,
        name="mongo",
        host="mongo.example",
        database="people",
        tls=True,
        tls_ca_file="/certs/rds-ca.pem",
        tls_allow_invalid_certificates=True,
    )
    d = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert d["tls"] is True
    assert d["tls_ca_file"] == "/certs/rds-ca.pem"
    assert d["tls_allow_invalid_certificates"] is True


def test_mongo_tls_ca_fields_omitted_when_unset_but_tls_enabled():
    conn = MongoConnectionConfig(project=PROJECT, name="mongo", host="mongo.example", database="people", tls=True)
    d = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert d["tls"] is True
    assert "tls_ca_file" not in d
    assert "tls_allow_invalid_certificates" not in d


def test_mongo_tls_ca_fields_omitted_when_tls_disabled():
    """Even when set, the TLS-dependent fields are not sent while TLS is disabled."""
    conn = MongoConnectionConfig(
        project=PROJECT,
        name="mongo",
        host="mongo.example",
        database="people",
        tls=False,
        tls_ca_file="/certs/rds-ca.pem",
        tls_allow_invalid_certificates=True,
    )
    d = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    for absent in ("tls", "tls_ca_file", "tls_allow_invalid_certificates"):
        assert absent not in d


def test_mongo_tls_ca_fields_roundtrip():
    payload = {
        "id": "mongo-tls-1",
        "name": "mongo",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "mongodb",
        "host": "mongo.example",
        "database": "people",
        "tls": True,
        "tls_ca_file": "/certs/rds-ca.pem",
        "tls_allow_invalid_certificates": True,
    }
    conn = MongoConnectionConfig.model_validate(payload)
    assert conn.tls is True
    assert conn.tls_ca_file == "/certs/rds-ca.pem"
    assert conn.tls_allow_invalid_certificates is True


def test_mongo_tls_ca_fields_default_when_missing():
    payload = {
        "id": "mongo-tls-2",
        "name": "mongo",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "mongodb",
        "host": "mongo.example",
        "database": "people",
    }
    conn = MongoConnectionConfig.model_validate(payload)
    assert conn.tls_ca_file == ""
    assert conn.tls_allow_invalid_certificates is False


def test_documentdb_connection_model_dump():
    conn = DocumentDbConnectionConfig(
        project=PROJECT,
        name="docdb",
        host="dtq-documentdb.cluster.example",
        database="people",
        user="dmadmin",
        password="hunter2",
        tls=True,
        tls_ca_file="/certs/rds-ca.pem",
        retry_writes=False,
    )
    d = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert d["db_type"] == "documentdb"
    assert d["mask_type"] == "database"
    assert d["dbpassword"] == "hunter2"
    assert d["tls"] is True
    assert d["tls_ca_file"] == "/certs/rds-ca.pem"
    assert d["retry_writes"] is False
    assert conn.database_type is DatabaseType.documentdb


def test_connection_config_dispatch_picks_documentdb_subclass():
    payload = {
        "id": "docdb-id-1",
        "name": "docdb",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "documentdb",
        "host": "dtq-documentdb.cluster.example",
        "database": "people",
    }
    conn = validate_connection(payload)
    assert isinstance(conn, DocumentDbConnectionConfig)
    assert conn.database_type is DatabaseType.documentdb


def _cosmosdb_connection(**overrides) -> CosmosDbConnectionConfig:
    """Build a Cosmos DB config, leaving the port to the connection type's own default."""
    return CosmosDbConnectionConfig(
        project=PROJECT,
        name="cosmos",
        host="dtq-cosmos.mongo.cosmos.azure.com",
        database="people",
        user="dtq-cosmos",
        password="hunter2",
        **overrides,
    )


def test_cosmosdb_connection_defaults_port_tls_and_retry_writes():
    """
    Cosmos DB listens on 10255, only accepts TLS connections and rejects retryable writes.

    The config carries all three as defaults. `tls` and `retry_writes` are omitted from the payload
    because the server defaults the same way for this connection type; the port is always sent.
    """
    conn = _cosmosdb_connection()
    d = conn.model_dump(exclude_none=True, by_alias=True, mode="json")
    assert d["db_type"] == "cosmosdb"
    assert d["mask_type"] == "database"
    assert conn.port == 10255
    assert d["port"] == 10255
    assert conn.tls is True
    assert conn.retry_writes is False
    assert "tls" not in d
    assert "retry_writes" not in d
    assert conn.database_type is DatabaseType.cosmosdb


def test_cosmosdb_connection_sends_values_that_differ_from_its_own_defaults():
    """
    The Mongo serializer prunes a field whose value matches the default the server would apply.

    Cosmos DB inverts two of MongoDB's defaults, so pruning against MongoDB's would drop exactly
    the value the caller set and leave the server applying the opposite.
    """
    d = _cosmosdb_connection(tls=False, retry_writes=True).model_dump(exclude_none=True, by_alias=True, mode="json")
    assert d["tls"] is False
    assert d["retry_writes"] is True


def test_connection_config_dispatch_picks_cosmosdb_subclass():
    payload = {
        "id": "cosmos-id-1",
        "name": "cosmos",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "cosmosdb",
        "host": "dtq-cosmos.mongo.cosmos.azure.com",
        "database": "people",
    }
    conn = validate_connection(payload)
    assert isinstance(conn, CosmosDbConnectionConfig)
    assert conn.database_type is DatabaseType.cosmosdb


@pytest.mark.parametrize(
    ("database_type", "message"),
    [
        (DatabaseType.mongodb, "For MongoDB"),
        (DatabaseType.documentdb, "For AWS DocumentDB"),
        (DatabaseType.cosmosdb, "For Azure Cosmos DB"),
    ],
)
def test_database_connection_config_rejects_document_store_database_types(
    database_type: DatabaseType, message: str
) -> None:
    """`DatabaseConnectionConfig` is for SQL engines; each document store has its own class."""
    with pytest.raises(ValueError, match=message):
        DatabaseConnectionConfig(
            project=PROJECT,
            name="doc-store",
            host="doc-store.example",
            port=27017,
            database="people",
            user="alice",
            password="hunter2",
            database_type=database_type,
        )


def test_create_or_update_mongo_connection(client):
    """End-to-end: a Mongo connection round-trips through `create_or_update_connection`."""
    conn = MongoConnectionConfig(
        project=PROJECT,
        name="mongo",
        host="mongo.example",
        database="people",
        user="alice",
        password="hunter2",
        replica_set="rs0",
    )

    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/connections/", json=[], status_code=200)
        m.post(
            "http://test-server/api/connections/",
            json={"id": "mongo-id-9"},
            status_code=201,
        )
        result = client.create_or_update_connection(conn)

    assert result.id == ConnectionId("mongo-id-9")
    sent = m.last_request.json()
    assert sent["mask_type"] == "database"
    assert sent["db_type"] == "mongodb"
    assert sent["dbpassword"] == "hunter2"
    assert sent["replica_set"] == "rs0"


def _database_connection(database_type: DatabaseType, **extra) -> DatabaseConnectionConfig:
    return DatabaseConnectionConfig(
        project=PROJECT,
        name="conn",
        host="mydb.abc123.ap-southeast-2.rds.amazonaws.com",
        port=5432,
        database="db",
        user="user",
        password="secret",
        database_type=database_type,
        **extra,
    )


@pytest.mark.parametrize(
    "database_type",
    [
        DatabaseType.postgres,
        DatabaseType.mysql,
        DatabaseType.mariadb,
        DatabaseType.oracle,
        DatabaseType.mssql,
        DatabaseType.db2_luw,
        DatabaseType.redshift,
    ],
)
def test_database_connection_sends_tagging_iam_role_for_aws_hosted_engines(database_type):
    """The engines that can sit behind an RDS, Aurora or Redshift endpoint can carry a tagging role."""
    extra = (
        {"s3_bucket_name": "bucket", "s3_redshift_iam_role": "arn:aws:iam::123456789012:role/redshift-s3"}
        if database_type is DatabaseType.redshift
        else {}
    )
    conn = _database_connection(database_type, iam_role_arn="arn:aws:iam::119836602066:role/tagger", **extra)

    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")

    assert api_dict["iam_role_arn"] == "arn:aws:iam::119836602066:role/tagger"


@pytest.mark.parametrize(
    "database_type",
    [
        DatabaseType.db2i,
        DatabaseType.informix,
        DatabaseType.saphana,
        # The two worth documenting rather than merely covering. `mssql_linked` inherits the field
        # through `MssqlLinkedServerConnectionConfig` and is excluded only by its own enum value;
        # `databricks_lakebase` is AWS-hosted, so it reads like an omission from the taggable set
        # until you know it presents no endpoint tagging can act on.
        DatabaseType.mssql_linked,
        DatabaseType.databricks_lakebase,
    ],
)
def test_database_connection_omits_tagging_iam_role_for_engines_that_cannot_be_aws_resources(database_type):
    """Mirrors how `s3_redshift_iam_role` is pruned: the server has no such field on these engines."""
    conn = _database_connection(database_type, iam_role_arn="arn:aws:iam::119836602066:role/tagger")

    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")

    assert "iam_role_arn" not in api_dict


def test_database_connection_omits_tagging_iam_role_when_unset():
    conn = _database_connection(DatabaseType.postgres)

    assert "iam_role_arn" not in conn.model_dump(exclude_none=True, by_alias=True, mode="json")


def test_redshift_connection_keeps_its_cluster_s3_role_separate_from_its_tagging_role():
    """Two ARNs with different meanings: the cluster's own S3 access, and the role DataMasque assumes to tag."""
    conn = _database_connection(
        DatabaseType.redshift,
        s3_bucket_name="bucket",
        s3_redshift_iam_role="arn:aws:iam::123456789012:role/redshift-s3",
        iam_role_arn="arn:aws:iam::119836602066:role/tagger",
    )

    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")

    assert api_dict["s3_redshift_iam_role"] == "arn:aws:iam::123456789012:role/redshift-s3"
    assert api_dict["iam_role_arn"] == "arn:aws:iam::119836602066:role/tagger"


def _sql_server_connection_json(**extra) -> dict:
    """A SQL Server connection as `GET /api/connections/` returns it, with no port of its own."""
    return {
        "id": "9f1d2c4e-5b6a-4f8d-9c0e-1a2b3c4d5e6f",
        "name": "mssql_named_instance",
        "mask_type": "database",
        "db_type": "mssql",
        "host": "sql-server.example.com",
        "database": "mssqldb",
        "user": "mssqluser",
        "schema": "dbo",
        "is_read_only": False,
        **extra,
    }


def test_mssql_connection_read_from_the_api_keeps_its_named_instance_and_blank_port():
    """A named instance is reached through the SQL Server Browser, so the server stores no port."""
    conn = DatabaseConnectionConfig.model_validate(_sql_server_connection_json(instance="SQLEXPRESS"))

    assert conn.instance == "SQLEXPRESS"
    assert conn.port is None


def test_mssql_connection_read_from_the_api_without_an_instance_has_none():
    conn = DatabaseConnectionConfig.model_validate(_sql_server_connection_json(port=1433))

    assert conn.instance is None
    assert conn.port == 1433


def test_mssql_connection_round_trips_its_named_instance_back_to_the_api():
    conn = DatabaseConnectionConfig.model_validate(_sql_server_connection_json(instance="SQLEXPRESS"))

    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")

    assert api_dict["instance"] == "SQLEXPRESS"
    assert "port" not in api_dict


def test_create_mssql_connection_sends_the_named_instance(client):
    config = DatabaseConnectionConfig(
        project=PROJECT,
        name="mssql_named_instance",
        host="sql-server.example.com",
        database="mssqldb",
        user="mssqluser",
        password="secret",
        database_type=DatabaseType.mssql,
        instance="SQLEXPRESS",
    )

    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/connections/", json=[], status_code=200)
        m.post("http://test-server/api/connections/", json={"id": "mssql-id-1"}, status_code=201)

        result = client.create_or_update_connection(config)

    assert result.id == ConnectionId("mssql-id-1")
    sent = m.last_request.json()
    assert sent["instance"] == "SQLEXPRESS"
    assert sent["db_type"] == "mssql"


def test_mssql_linked_server_connection_keeps_its_named_instance():
    """A linked-server connection names the instance that holds the linked server."""
    conn = MssqlLinkedServerConnectionConfig(
        name="mssql_linked",
        host="sql-server.example.com",
        database="mssqldb",
        user="mssqluser",
        password="secret",
        database_type=DatabaseType.mssql_linked,
        linked_server="other.db.dbo",
        instance="SQLEXPRESS",
    )

    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")

    assert api_dict["instance"] == "SQLEXPRESS"


@pytest.mark.parametrize(
    "database_type",
    [
        DatabaseType.postgres,
        DatabaseType.mysql,
        DatabaseType.oracle,
        DatabaseType.db2_luw,
        DatabaseType.redshift,
    ],
)
def test_database_connection_omits_the_named_instance_for_engines_without_one(database_type):
    """These engines have no `instance` field on the server, so sending one would be rejected."""
    extra = (
        {"s3_bucket_name": "bucket", "s3_redshift_iam_role": "arn:aws:iam::123456789012:role/redshift-s3"}
        if database_type is DatabaseType.redshift
        else {}
    )
    conn = _database_connection(database_type, instance="SQLEXPRESS", **extra)

    api_dict = conn.model_dump(exclude_none=True, by_alias=True, mode="json")

    assert "instance" not in api_dict


def test_database_connection_omits_the_named_instance_when_unset():
    conn = _database_connection(DatabaseType.mssql)

    assert "instance" not in conn.model_dump(exclude_none=True, by_alias=True, mode="json")


@pytest.mark.parametrize(
    ("database_type", "message"),
    [
        (DatabaseType.cassandra, "For Apache Cassandra"),
        (DatabaseType.sap_ase, "For SAP ASE"),
        (DatabaseType.salesforce, "For Salesforce"),
        (DatabaseType.bigquery, "For BigQuery"),
    ],
)
def test_database_connection_config_rejects_engines_with_their_own_class(
    database_type: DatabaseType, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        DatabaseConnectionConfig(
            project=PROJECT,
            name="own-class",
            host="db.example",
            port=1,
            database="people",
            user="alice",
            password="hunter2",
            database_type=database_type,
        )


def test_cassandra_connection_serializes_password_as_dbpassword():
    conn = CassandraConnectionConfig(
        project=PROJECT,
        name="cassandra",
        host="cassandra.example",
        database="people",
        user="alice",
        password="hunter2",
        local_datacenter="dc1",
    )

    d = conn.model_dump(exclude_none=True, by_alias=True, mode="json")

    assert d["db_type"] == "cassandra"
    assert d["mask_type"] == "database"
    assert d["port"] == 9042
    assert d["database"] == "people"
    assert d["dbpassword"] == "hunter2"
    assert "password" not in d
    assert d["local_datacenter"] == "dc1"
    assert d["tls"] is False
    assert d["direct_connection"] is False
    assert conn.database_type is DatabaseType.cassandra


def test_cassandra_connection_without_credentials_omits_user_and_password():
    """Cassandra allows unauthenticated access; the server rejects a username sent without a password."""
    d = CassandraConnectionConfig(
        project=PROJECT, name="cassandra", host="cassandra.example", database="people"
    ).model_dump(exclude_none=True, by_alias=True, mode="json")

    assert "user" not in d
    assert "dbpassword" not in d


def test_connection_config_dispatch_picks_cassandra_subclass():
    payload = {
        "id": "cassandra-id-1",
        "name": "cassandra",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "cassandra",
        "host": "cassandra.example",
        "port": 9042,
        "database": "people",
        "user": "alice",
        "password_encrypted": "some_base64_here",
        "tls": True,
        "direct_connection": True,
    }

    conn = validate_connection(payload)

    assert isinstance(conn, CassandraConnectionConfig)
    assert conn.password is None
    assert conn.tls is True
    assert conn.direct_connection is True
    assert "password_encrypted" not in conn.model_dump()


def test_sap_ase_connection_serializes_without_a_schema():
    """ASE has no schema setting: the schema is the table owner."""
    conn = SapAseConnectionConfig(
        project=PROJECT,
        name="sap_ase",
        host="ase.example",
        database="people",
        user="sa",
        password="hunter2",
        tls=True,
        tls_server_name="ase.internal.example",
        connect_timeout=30,
    )

    d = conn.model_dump(exclude_none=True, by_alias=True, mode="json")

    assert d["db_type"] == "sap_ase"
    assert d["mask_type"] == "database"
    assert d["port"] == 5000
    assert d["dbpassword"] == "hunter2"
    assert "password" not in d
    assert "schema" not in d
    assert d["tls"] is True
    assert d["tls_server_name"] == "ase.internal.example"
    assert d["connect_timeout"] == 30
    assert conn.database_type is DatabaseType.sap_ase


def test_sap_ase_connection_omits_unset_tls_options():
    d = SapAseConnectionConfig(
        project=PROJECT, name="sap_ase", host="ase.example", database="people", user="sa"
    ).model_dump(exclude_none=True, by_alias=True, mode="json")

    assert "tls_server_name" not in d
    assert "connect_timeout" not in d
    assert "dbpassword" not in d


def test_connection_config_dispatch_picks_sap_ase_subclass():
    payload = {
        "id": "sap-ase-id-1",
        "name": "sap_ase",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "sap_ase",
        "host": "ase.example",
        "port": 5000,
        "database": "people",
        "user": "sa",
        "password_encrypted": "some_base64_here",
    }

    conn = validate_connection(payload)

    assert isinstance(conn, SapAseConnectionConfig)
    assert conn.password is None
    assert conn.database_type is DatabaseType.sap_ase


def test_salesforce_connection_serializes_for_create():
    conn = SalesforceConnectionConfig(
        project=PROJECT,
        name="salesforce",
        instance_url="https://example--uat.sandbox.my.salesforce.com",
        login_url="https://example--uat.sandbox.my.salesforce.com",
        client_id="3MVG9consumerkey",
        user="masking@example.com.uat",
        salesforce_private_key_path="salesforce-masking.key",
        salesforce_private_key_passphrase="hunter2",
    )

    d = conn.model_dump(exclude_none=True, by_alias=True, mode="json")

    assert d["db_type"] == "salesforce"
    assert d["mask_type"] == "database"
    assert d["login_url"] == "https://example--uat.sandbox.my.salesforce.com"
    assert d["salesforce_private_key_path"] == "salesforce-masking.key"
    assert d["salesforce_private_key_passphrase"] == "hunter2"
    # Unset, so the server applies its own default.
    assert "api_version" not in d
    assert "host" not in d
    assert "dbpassword" not in d
    assert conn.database_type is DatabaseType.salesforce


def test_salesforce_connection_without_passphrase_omits_it():
    """An unencrypted private key needs no passphrase."""
    d = SalesforceConnectionConfig(
        project=PROJECT,
        name="salesforce",
        instance_url="https://example.my.salesforce.com",
        login_url="https://example.my.salesforce.com",
        client_id="3MVG9consumerkey",
        user="masking@example.com",
        salesforce_private_key_path="salesforce-masking.key",
    ).model_dump(exclude_none=True, by_alias=True, mode="json")

    assert "salesforce_private_key_passphrase" not in d


def test_connection_config_dispatch_picks_salesforce_subclass():
    payload = {
        "id": "salesforce-id-1",
        "name": "salesforce",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "salesforce",
        "instance_url": "https://example.my.salesforce.com",
        "login_url": "https://example.my.salesforce.com",
        "client_id": "3MVG9consumerkey",
        "user": "masking@example.com",
        "salesforce_private_key_path": "salesforce-masking.key",
        "salesforce_private_key_passphrase_encrypted": "some_base64_here",
        "api_version": "62.0",
    }

    conn = validate_connection(payload)

    assert isinstance(conn, SalesforceConnectionConfig)
    assert conn.salesforce_private_key_passphrase is None
    assert "salesforce_private_key_passphrase_encrypted" not in conn.model_dump()
    # The version the server stored is kept, so sending the connection back does not change it.
    assert conn.model_dump(exclude_none=True)["api_version"] == "62.0"


def _bigquery_connection(**overrides) -> BigQueryConnectionConfig:
    fields: dict[str, Any] = {
        "project": PROJECT,
        "name": "bigquery",
        "project_id": "my-gcp-project",
        "dataset": "people",
        "location": "australia-southeast2",
        "service_account_key": '{"type": "service_account"}',
        "acknowledge_time_travel_recovery": True,
    }
    return BigQueryConnectionConfig(**{**fields, **overrides})


def test_bigquery_connection_serializes_for_create():
    conn = _bigquery_connection(maximum_bytes_billed=100 * 1024 * 1024, is_read_only=True)

    d = conn.model_dump(exclude_none=True, by_alias=True, mode="json")

    assert d == {
        "project": PROJECT,
        "name": "bigquery",
        "project_id": "my-gcp-project",
        "dataset": "people",
        "location": "australia-southeast2",
        "service_account_key": '{"type": "service_account"}',
        "maximum_bytes_billed": 100 * 1024 * 1024,
        "is_read_only": True,
        "acknowledge_time_travel_recovery": True,
        "mask_type": "database",
        "db_type": "bigquery",
    }
    assert conn.database_type is DatabaseType.bigquery


def test_bigquery_connection_omits_an_unset_byte_cap():
    """Left unset, the server applies no cap of its own."""
    d = _bigquery_connection().model_dump(exclude_none=True, by_alias=True, mode="json")

    assert "maximum_bytes_billed" not in d
    assert d["is_read_only"] is False


def test_bigquery_connection_hides_the_key_from_repr():
    assert "service_account" not in repr(_bigquery_connection())


@pytest.mark.parametrize("missing", ["project_id", "dataset", "location", "acknowledge_time_travel_recovery"])
def test_bigquery_connection_requires_its_fields(missing: str) -> None:
    fields = _bigquery_connection().model_dump(exclude_none=True)
    del fields[missing]

    with pytest.raises(ValueError, match=missing):
        BigQueryConnectionConfig(**fields)


@pytest.mark.parametrize("maximum_bytes_billed", [0, -1])
def test_bigquery_connection_rejects_a_byte_cap_below_one(maximum_bytes_billed: int) -> None:
    with pytest.raises(ValueError, match="maximum_bytes_billed"):
        _bigquery_connection(maximum_bytes_billed=maximum_bytes_billed)


def test_connection_config_dispatch_picks_bigquery_subclass():
    payload = {
        "id": "bigquery-id-1",
        "name": "bigquery",
        "project": PROJECT,
        "mask_type": "database",
        "db_type": "bigquery",
        "project_id": "my-gcp-project",
        "dataset": "people",
        "location": "australia-southeast2",
        "service_account_key_encrypted": "some_base64_here",
        "maximum_bytes_billed": 1024,
        "is_read_only": False,
        "acknowledge_time_travel_recovery": True,
        "version": "1.0",
    }

    conn = validate_connection(payload)

    assert isinstance(conn, BigQueryConnectionConfig)
    assert conn.service_account_key is None
    assert conn.maximum_bytes_billed == 1024
    assert "service_account_key_encrypted" not in conn.model_dump()


SQL_CONNECTION_PAYLOADS: dict[str, dict[str, Any]] = {
    "postgres": {"host": "h", "port": 5432, "database": "d", "user": "u", "schema": "s"},
    "mssql_linked": {"host": "h", "port": 1433, "database": "d", "user": "u", "schema": "s", "linked_server": "l"},
    "snowflake": {"database": "d", "user": "u", "snowflake_account_id": "a", "snowflake_warehouse": "w", "schema": "s"},
    "databricks": {"server_hostname": "h", "http_path": "/p", "catalog": "c", "schema": "s"},
    "cassandra": {"host": "h", "port": 9042, "database": "d"},
    "sap_ase": {"host": "h", "port": 5000, "database": "d", "user": "u"},
    "bigquery": {
        "project_id": "p",
        "dataset": "d",
        "location": "US",
        "acknowledge_time_travel_recovery": True,
    },
}


def _sql_connection_payload(db_type: str, **fields: Any) -> dict[str, Any]:
    """A connection as a server returns it, with `fields` added."""
    connection = {"id": "1", "name": "orders", "project": PROJECT, "mask_type": "database", "db_type": db_type}
    return connection | SQL_CONNECTION_PAYLOADS[db_type] | fields


def _read_sql_connection(db_type: str, **fields: Any) -> Any:
    return validate_connection(_sql_connection_payload(db_type, **fields))


def _get_update_request_body(client: DataMasqueClient, connection: ConnectionConfig) -> dict[str, Any]:
    """Update the stored `connection`, and return the request body the client sends."""
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/connections/", json=[_sql_connection_payload("postgres")])
        m.put("http://test-server/api/connections/1/", json={"id": "1"}, status_code=200)
        client.create_or_update_connection(connection)

    body: dict[str, Any] = m.last_request.json()
    return body


@pytest.mark.parametrize("db_type", SQL_CONNECTION_PAYLOADS)
def test_custom_sql_is_not_sent_when_the_server_returned_none(client: DataMasqueClient, db_type: str) -> None:
    """The server keeps its stored value when an update leaves the key out."""
    connection = _read_sql_connection(db_type)

    assert connection.custom_sql is None
    assert "custom_sql" not in _get_update_request_body(client, connection)


@pytest.mark.parametrize("db_type", SQL_CONNECTION_PAYLOADS)
@pytest.mark.parametrize("value", ["deny", "allow", "a_mode_of_a_newer_server"])
def test_custom_sql_round_trips(client: DataMasqueClient, db_type: str, value: str) -> None:
    """A value the client does not know is kept as its text, and is sent back unchanged."""
    connection = _read_sql_connection(db_type, custom_sql=value)

    assert "custom_sql" in type(connection).model_fields
    assert connection.custom_sql == value
    assert _get_update_request_body(client, connection)["custom_sql"] == value


@pytest.mark.parametrize(
    "config_type",
    [
        DynamoConnectionConfig,
        MongoConnectionConfig,
        DocumentDbConnectionConfig,
        CosmosDbConnectionConfig,
        SalesforceConnectionConfig,
        S3ConnectionConfig,
        AzureConnectionConfig,
        GcsConnectionConfig,
        MountedShareConnectionConfig,
    ],
)
def test_connections_that_receive_no_sql_have_no_custom_sql_field(config_type: type[ConnectionConfig]) -> None:
    assert "custom_sql" not in config_type.model_fields


@pytest.mark.parametrize("mode", CustomSqlMode)
def test_custom_sql_is_read_as_a_mode(mode: CustomSqlMode) -> None:
    assert _read_sql_connection("postgres", custom_sql=mode.value).custom_sql is mode


@pytest.mark.parametrize("mode", CustomSqlMode)
def test_custom_sql_set_by_the_caller_is_sent(client: DataMasqueClient, mode: CustomSqlMode) -> None:
    connection = _read_sql_connection("postgres")
    assert isinstance(connection, SqlConnectionConfig)
    assert connection.custom_sql is None

    connection.custom_sql = mode
    assert _get_update_request_body(client, connection)["custom_sql"] == mode.value
