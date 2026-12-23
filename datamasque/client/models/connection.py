"""Connection configuration models for the DataMasque API."""

from datetime import datetime
from enum import Enum
from typing import Any, Callable, Literal, NewType, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, model_serializer, model_validator

from datamasque.client.exceptions import DataMasqueException
from datamasque.client.models.files import FileId

ConnectionId = NewType("ConnectionId", str)


def unwrap_connection_id(value: Any) -> Any:
    """
    Coerce a `ConnectionConfig` to its `id`; pass other values through unchanged.

    Used by request-model validators that accept either a `ConnectionId`
    or a full `ConnectionConfig` for user convenience.
    Raises `ValueError` if the config has no `id`
    (i.e. the caller hasn't yet created it on the server).
    """

    if isinstance(value, ConnectionConfig):
        if value.id is None:
            raise ValueError("Connection has not been created yet (id is None)")
        return value.id

    return value


class DatabaseType(Enum):
    """Supported database engines for `DatabaseConnectionConfig`."""

    postgres = "postgres"
    mysql = "mysql"
    oracle = "oracle"
    mariadb = "mariadb"
    mssql = "mssql"
    redshift = "redshift"
    dynamodb = "dynamo_db"
    db2_luw = "db2_luw"
    db2i = "db2i"
    mssql_linked = "mssql_linked"
    snowflake = "snowflake"
    mongodb = "mongodb"
    documentdb = "documentdb"
    cosmosdb = "cosmosdb"
    databricks_lakebase = "databricks_lakebase"
    databricks = "databricks"
    informix = "informix"
    saphana = "saphana"
    cassandra = "cassandra"
    sap_ase = "sap_ase"
    salesforce = "salesforce"
    bigquery = "bigquery"


class CustomSqlMode(str, Enum):
    """Whether rulesets can run custom SQL on a connection."""

    deny = "deny"
    allow = "allow"


class SseSelection(Enum):
    """Mirrors the available options in the AWS console for DynamoDB Server-Side Encryption."""

    dynamodb_owned = "dynamodb_owned"
    aws_managed = "aws_managed"
    account_managed = "account_managed"
    use_source = "use_source"


class SseConfig(BaseModel):
    """
    Server-side encryption configuration for a DynamoDB connection.

    `kms_key_id` is required when `selection` is `SseSelection.account_managed`
    and must be `None` for every other selection.
    """

    model_config = ConfigDict(extra="forbid")

    selection: SseSelection
    kms_key_id: Optional[str] = None  # Required when `selection` is `account_managed`; must be None otherwise

    @model_validator(mode="after")
    def _validate_kms_key(self) -> "SseConfig":
        if self.selection is SseSelection.account_managed:
            if self.kms_key_id is None:
                raise ValueError(
                    "A KMS key ID must be specified when the SSE key is stored in your account, and owned "
                    "and managed by you."
                )
        elif self.kms_key_id is not None:
            raise ValueError(
                "A KMS key ID can only be specified when the SSE key is stored in your account, and "
                "owned and managed by you."
            )
        return self


class LicenseLock(BaseModel):
    """
    Read-only license-lock metadata for a connection.

    The server reports this only on instances whose license has a finite connection cap
    and counts this connection's type against that cap,
    once the connection's first run has finished successfully;
    otherwise it is `null`.
    """

    model_config = ConfigDict(extra="allow")

    locked_at: datetime
    editable_from: datetime


class ConnectionConfig(BaseModel):
    """
    Base class for all connection configurations.

    Use `validate_connection(payload)` to deserialize an API response
    into the appropriate concrete subclass.
    """

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    name: str
    project: Optional[str] = None
    """
    The project it belongs to: the `<id>-<slug>` reference a GET returns, such as `Project.reference`,
    or the project's ID as a string.
    Left as `None`, a create goes into the client's `default_project`, else the server's default project.
    """
    id: Optional[ConnectionId] = None
    # Server-populated and read-only, so it is excluded when serializing a config back to the API.
    license_lock: Optional[LicenseLock] = Field(default=None, exclude=True)
    # Whether the connection's protected fields are currently locked under the license edit lock.
    target_frozen: bool = Field(default=False, exclude=True)
    # The protected fields currently locked, as server config keys (e.g. `schema`, not `db_schema`);
    # empty when `target_frozen` is False.
    frozen_target_fields: list[str] = Field(default_factory=list, exclude=True)
    # Whether deleting the connection is currently blocked. Not always equal to `target_frozen`:
    # deletion stays allowed while over the connection cap, so a downgrade can be recovered from.
    deletion_frozen: bool = Field(default=False, exclude=True)


class SqlConnectionConfig(ConnectionConfig):
    """Abstract base for the connections that can receive custom SQL from a ruleset."""

    custom_sql: Optional[Union[CustomSqlMode, str]] = Field(default=None, union_mode="left_to_right")
    """
    Whether rulesets can run custom SQL on this connection. With `deny`, the server refuses a run that has any:
    `run_sql` or `build_temp_table` SQL, a `mask_table` `where`, a join `on` or a `from_table_reference` `where`.
    On a connection read from the server, `None` means that it has no value, which allows custom SQL.
    An update with `None` keeps the value that the server stores.
    A value that this version of the client does not know is its text.

    Requires server version 3.26.25.
    An older server ignores it, and runs custom SQL.
    """


class DynamoConnectionConfig(ConnectionConfig):
    """Connection configuration for a DynamoDB table."""

    s3_bucket_name: Optional[str] = None
    dynamo_append_datetime: bool = False
    dynamo_append_suffix: str = "-MASKED"
    dynamo_replace_tables: bool = True
    dynamo_default_region: Optional[str] = None
    dynamo_default_sse: SseConfig = SseConfig(selection=SseSelection.dynamodb_owned, kms_key_id=None)
    iam_role_arn: Optional[str] = None
    export_s3_prefix: Optional[str] = None

    mask_type: Literal["database"] = "database"
    db_type: Literal["dynamo_db"] = "dynamo_db"

    @property
    def database_type(self) -> DatabaseType:
        return DatabaseType.dynamodb

    @model_serializer(mode="wrap")
    def _serialize(self, handler: Callable) -> dict:
        d = handler(self)
        # The admin server requires these placeholder fields for Dynamo connections.
        d.setdefault("host", "")
        d.setdefault("port", None)
        d.setdefault("user", "")
        d.setdefault("password", "")
        d.setdefault("database", "")
        d.setdefault("schema", "")
        return d

    @model_validator(mode="before")
    @classmethod
    def _strip_server_only_fields(cls, data: dict) -> dict:
        """Drop fields that come back from the server but aren't part of this model."""
        if isinstance(data, dict):
            for key in ("password_encrypted", "dbpassword"):
                data.pop(key, None)
        return data


class MongoConnectionConfig(ConnectionConfig):
    """Connection configuration for a MongoDB instance."""

    host: str = ""
    port: int = 27017
    database: str = ""
    user: str = ""
    password: Optional[str] = None
    auth_source: str = "admin"
    tls: bool = False
    tls_ca_file: str = ""
    tls_allow_invalid_certificates: bool = False
    direct_connection: bool = False
    retry_writes: bool = True
    replica_set: str = ""
    is_read_only: bool = False

    mask_type: Literal["database"] = "database"
    db_type: Literal["mongodb"] = "mongodb"

    @property
    def database_type(self) -> DatabaseType:
        return DatabaseType.mongodb

    @model_serializer(mode="wrap")
    def _serialize(self, handler: Callable) -> dict:
        d = handler(self)
        # The server expects the password under the `dbpassword` key.
        password = d.pop("password", None)
        if password:
            d["dbpassword"] = password
        # `tls` and `retry_writes` are pruned against this class's own default, not MongoDB's:
        # the subclasses invert them, so a hardcoded comparison would drop the very value the
        # caller set and let the server apply its default instead.
        defaults = type(self).model_fields
        if not d.get("tls"):
            d.pop("tls_ca_file", None)
            d.pop("tls_allow_invalid_certificates", None)
        else:
            if not d.get("tls_ca_file"):
                d.pop("tls_ca_file", None)
            if not d.get("tls_allow_invalid_certificates"):
                d.pop("tls_allow_invalid_certificates", None)
        if d.get("tls") == defaults["tls"].default:
            d.pop("tls", None)
        if not d.get("direct_connection"):
            d.pop("direct_connection", None)
        if d.get("retry_writes") == defaults["retry_writes"].default:
            d.pop("retry_writes", None)
        if not d.get("replica_set"):
            d.pop("replica_set", None)
        if not d.get("user"):
            d.pop("user", None)
        return d

    @model_validator(mode="before")
    @classmethod
    def _strip_encrypted_password(cls, data: dict) -> dict:
        if isinstance(data, dict):
            for key in ("password_encrypted", "dbpassword"):
                data.pop(key, None)
        return data


class DocumentDbConnectionConfig(MongoConnectionConfig):
    """
    Connection configuration for an AWS DocumentDB cluster.

    DocumentDB is MongoDB wire-compatible,
    so it reuses `MongoConnectionConfig` (including the TLS handling)
    and only differs by `db_type`/`database_type`.
    """

    db_type: Literal["documentdb"] = "documentdb"  # ty: ignore[incompatible-attribute-override]  # Pydantic requires this discriminator.

    @property
    def database_type(self) -> DatabaseType:
        return DatabaseType.documentdb


class CosmosDbConnectionConfig(MongoConnectionConfig):
    """
    Connection configuration for an Azure Cosmos DB account.

    Cosmos DB listens on 10255, only accepts TLS connections and rejects retryable inserts, so it
    differs from `MongoConnectionConfig` by `db_type`/`database_type` and those three defaults.

    They are defaults, not constraints. Setting one the other way sends it to the server: with
    retryable writes on, masking still runs (it only updates) but the run-history insert is
    rejected, so the run is not recorded.
    """

    db_type: Literal["cosmosdb"] = "cosmosdb"  # ty: ignore[incompatible-attribute-override]  # Pydantic requires this discriminator.
    port: int = 10255
    tls: bool = True
    retry_writes: bool = False

    @property
    def database_type(self) -> DatabaseType:
        return DatabaseType.cosmosdb


# Servers before 3.26.18 still return these on Snowflake connections. With `extra="allow"`
# they would be sent back on create/update unless dropped here.
_SNOWFLAKE_EXTERNAL_STAGE_KEYS = (
    "s3_bucket_name",
    "iam_role_arn",
    "snowflake_azure_container_name",
    "snowflake_azure_connection_string",
    "snowflake_azure_connection_string_encrypted",
    "snowflake_storage_integration_name",
    "snowflake_stage_location",
)


class SnowflakeConnectionConfig(SqlConnectionConfig):
    """
    Connection configuration for a Snowflake database.

    Supports password authentication (`password`)
    and key-pair authentication (`snowflake_private_key` + optional `snowflake_private_key_passphrase`).
    """

    database: str
    # Optional because connections leave these unset when DataMasque runs inside Snowflake SPCS:
    # the server detects SPCS from its environment and the agent uses the container's OAuth token,
    # the SNOWFLAKE_HOST/SNOWFLAKE_ACCOUNT env and the app-owned QUERY_WAREHOUSE, so user/account/
    # warehouse are None. Mirrors the app's canonical model
    # (agent .../schemas/connection/connection.py), which types these `| None = None`.
    user: Optional[str] = None
    snowflake_account_id: Optional[str] = None
    snowflake_warehouse: Optional[str] = None
    host: str = ""
    port: Optional[int] = None
    db_schema: Optional[str] = Field(default=None, alias="schema")
    snowflake_role: str = ""
    is_read_only: bool = False
    password: Optional[str] = None
    snowflake_private_key: Optional[FileId] = None
    snowflake_private_key_passphrase: Optional[str] = None

    mask_type: Literal["database"] = "database"
    db_type: Literal["snowflake"] = "snowflake"

    @property
    def database_type(self) -> DatabaseType:
        return DatabaseType.snowflake

    @model_serializer(mode="wrap")
    def _serialize(self, handler: Callable) -> dict:
        d = handler(self)
        # The server expects the password under the `dbpassword` key.
        password = d.pop("password", None)
        if password is not None:
            d["dbpassword"] = password
        # Snowflake requires `schema` even when the user hasn't set one.
        if d.get("schema") is None:
            d["schema"] = ""
        return d

    @model_validator(mode="before")
    @classmethod
    def _strip_server_only_fields(cls, data: dict) -> dict:
        if isinstance(data, dict):
            for key in ("password_encrypted", "dbpassword", *_SNOWFLAKE_EXTERNAL_STAGE_KEYS):
                data.pop(key, None)
        return data


# Engines that can sit behind an Amazon RDS, Aurora or Redshift endpoint, and so can carry a role
# for DataMasque to assume when tagging the resource. Aurora needs no entry of its own: it uses
# these same engines with a cluster endpoint.
_AWS_TAGGABLE_DATABASE_TYPES = frozenset(
    {
        DatabaseType.postgres,
        DatabaseType.mysql,
        DatabaseType.mariadb,
        DatabaseType.oracle,
        DatabaseType.mssql,
        DatabaseType.db2_luw,
        DatabaseType.redshift,
    }
)


class DatabaseConnectionConfig(SqlConnectionConfig):
    """
    Connection configuration for a SQL database.

    Use `DynamoConnectionConfig` for DynamoDB, `SnowflakeConnectionConfig` for Snowflake,
    `MongoConnectionConfig` for MongoDB, `CassandraConnectionConfig` for Apache Cassandra,
    `SapAseConnectionConfig` for SAP ASE (Sybase), `SalesforceConnectionConfig` for Salesforce
    and `BigQueryConnectionConfig` for BigQuery.
    """

    host: str
    # The server leaves the port unset when the connection reaches its database another way: a SQL
    # Server named instance resolved by the SQL Server Browser, or an engine with a default port.
    port: Optional[int] = None
    database: str
    user: str
    password: Optional[str] = None
    database_type: DatabaseType
    engine_options: Optional[dict] = None
    db_schema: Optional[str] = Field(default=None, alias="schema")
    data_encoding: Optional[str] = None
    # The SQL Server named instance to connect to, in place of a port. Only `mssql` and
    # `mssql_linked` carry it on the server, so it is pruned for the rest.
    instance: Optional[str] = None
    is_read_only: bool = False
    s3_bucket_name: Optional[str] = None
    s3_redshift_iam_role: Optional[str] = None
    # An IAM role for DataMasque to assume when tagging this database's AWS resource after a run.
    # Only the engines in `_AWS_TAGGABLE_DATABASE_TYPES` can be an RDS instance, Aurora cluster or
    # Redshift cluster, so it is pruned for the rest. Distinct from `s3_redshift_iam_role`, which is
    # the role the Redshift cluster itself uses to reach S3.
    iam_role_arn: Optional[str] = None

    @model_validator(mode="after")
    def _reject_special_engines(self) -> "DatabaseConnectionConfig":
        if self.database_type is DatabaseType.dynamodb:
            raise ValueError("For DynamoDB, use the DynamoConnectionConfig class instead")
        if self.database_type is DatabaseType.snowflake:
            raise ValueError("For Snowflake, use the SnowflakeConnectionConfig class instead")
        if self.database_type is DatabaseType.mongodb:
            raise ValueError("For MongoDB, use the MongoConnectionConfig class instead")
        if self.database_type is DatabaseType.documentdb:
            raise ValueError("For AWS DocumentDB, use the DocumentDbConnectionConfig class instead")
        if self.database_type is DatabaseType.cosmosdb:
            raise ValueError("For Azure Cosmos DB, use the CosmosDbConnectionConfig class instead")
        if self.database_type is DatabaseType.databricks:
            raise ValueError("For Databricks SQL Warehouse, use the DatabricksConnectionConfig class instead")
        if self.database_type is DatabaseType.cassandra:
            raise ValueError("For Apache Cassandra, use the CassandraConnectionConfig class instead")
        if self.database_type is DatabaseType.sap_ase:
            raise ValueError("For SAP ASE (Sybase), use the SapAseConnectionConfig class instead")
        if self.database_type is DatabaseType.salesforce:
            raise ValueError("For Salesforce, use the SalesforceConnectionConfig class instead")
        if self.database_type is DatabaseType.bigquery:
            raise ValueError("For BigQuery, use the BigQueryConnectionConfig class instead")
        return self

    mask_type: Literal["database"] = "database"

    @property
    def db_type(self) -> str:
        return self.database_type.value

    @model_serializer(mode="wrap")
    def _serialize(self, handler: Callable) -> dict:
        d = handler(self)
        # The server expects the password under the `dbpassword` key.
        password = d.pop("password", None)
        if password is not None:
            d["dbpassword"] = password
        d.pop("database_type", None)
        d["db_type"] = self.db_type

        # The server requires certain fields to be present or absent
        # depending on the engine type.
        db_type = self.database_type
        if db_type in {DatabaseType.mysql, DatabaseType.mariadb} or d.get("schema") is None:
            d["schema"] = ""
        if db_type not in {DatabaseType.mysql, DatabaseType.mariadb, DatabaseType.oracle, DatabaseType.postgres}:
            d.pop("data_encoding", None)
        if db_type is not DatabaseType.redshift:
            d.pop("s3_bucket_name", None)
            d.pop("s3_redshift_iam_role", None)
        if db_type not in _AWS_TAGGABLE_DATABASE_TYPES:
            d.pop("iam_role_arn", None)
        if db_type not in {DatabaseType.mssql, DatabaseType.mssql_linked}:
            d.pop("instance", None)
        if not d.get("engine_options"):
            d.pop("engine_options", None)
        return d

    @model_validator(mode="before")
    @classmethod
    def _normalize_incoming(cls, data: dict) -> dict:
        if isinstance(data, dict):
            for key in ("password_encrypted", "dbpassword"):
                data.pop(key, None)

            # Determine the engine type from whichever key is present.
            engine = data.get("database_type") or data.get("db_type", "")
            if isinstance(engine, DatabaseType):
                engine = engine.value

            # The API returns a `schema` value for engines that don't have schemas (MySQL/MariaDB).
            # Drop it so the model accurately reflects "not applicable".
            if engine in {DatabaseType.mysql.value, DatabaseType.mariadb.value}:
                data.pop("schema", None)

            # Map `db_type` → `database_type` for incoming payloads.
            if "db_type" in data and "database_type" not in data:
                data["database_type"] = data.pop("db_type")
        return data


class MssqlLinkedServerConnectionConfig(DatabaseConnectionConfig):
    """Connection configuration for a Microsoft SQL Server linked-server setup."""

    linked_server: str = ""


class FileConnectionConfig(ConnectionConfig):
    """
    Abstract base for file-based connections.

    `is_file_mask_source` and `is_file_mask_destination`
    control whether the connection can be used as the source, destination, or both of a masking run.
    """

    base_directory: str = ""
    is_file_mask_source: bool = False
    is_file_mask_destination: bool = False

    mask_type: Literal["file"] = "file"


class S3ConnectionConfig(FileConnectionConfig):
    """Connection configuration for an S3 bucket."""

    type: Literal["s3_connection"] = "s3_connection"
    bucket: str = ""
    iam_role_arn: Optional[str] = None


class AzureConnectionConfig(FileConnectionConfig):
    """
    Connection configuration for an Azure Blob Storage container.

    `connection_string` comes back encrypted from `list_connections`
    and is write-only in practice.
    """

    type: Literal["azure_blob_connection"] = "azure_blob_connection"
    container: str = ""
    connection_string: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def _strip_encrypted_connection_string(cls, data: dict) -> dict:
        if isinstance(data, dict):
            # The API returns the encrypted form; drop it so `connection_string` stays None.
            data.pop("connection_string_encrypted", None)
        return data


class GcsConnectionConfig(FileConnectionConfig):
    """
    Connection configuration for a Google Cloud Storage bucket.

    `service_account_key` holds the contents of a service account's JSON key file,
    or the ARN of an AWS Secrets Manager secret that holds it.

    Requires server version 3.26.19.
    """

    type: Literal["gcs_connection"] = "gcs_connection"
    bucket: str = ""
    service_account_key: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def _strip_encrypted_service_account_key(cls, data: dict) -> dict:
        if isinstance(data, dict):
            # The API returns the encrypted form; drop it so `service_account_key` stays None.
            data.pop("service_account_key_encrypted", None)
        return data


class MountedShareConnectionConfig(FileConnectionConfig):
    """Connection configuration for a mounted file share."""

    type: Literal["mounted_share_connection"] = "mounted_share_connection"


class DatabricksConnectionConfig(SqlConnectionConfig):
    """Connection configuration for a Databricks SQL Warehouse."""

    server_hostname: str
    http_path: str
    access_token: Optional[str] = None
    catalog: str
    db_schema: Optional[str] = Field(default=None, alias="schema")
    is_read_only: bool = False
    version: str = "1.0"

    mask_type: Literal["database"] = "database"
    db_type: Literal["databricks"] = "databricks"

    @property
    def database_type(self) -> DatabaseType:
        return DatabaseType.databricks

    @model_validator(mode="before")
    @classmethod
    def _strip_encrypted_token(cls, data: dict) -> dict:
        if isinstance(data, dict):
            data.pop("access_token_encrypted", None)
        return data


class CassandraConnectionConfig(SqlConnectionConfig):
    """
    Connection configuration for an Apache Cassandra keyspace.

    `database` is the keyspace.
    `user` and `password` are optional, but a username needs a password.
    Set `direct_connection` when the node addresses the cluster advertises are unreachable,
    for example behind NAT or in containers.

    Requires server version 3.26.19.
    """

    host: str
    port: int = 9042
    database: str
    user: Optional[str] = None
    password: Optional[str] = None
    local_datacenter: Optional[str] = None
    tls: bool = False
    direct_connection: bool = False
    is_read_only: bool = False

    mask_type: Literal["database"] = "database"
    db_type: Literal["cassandra"] = "cassandra"

    @property
    def database_type(self) -> DatabaseType:
        return DatabaseType.cassandra

    @model_serializer(mode="wrap")
    def _serialize(self, handler: Callable) -> dict:
        d = handler(self)
        # The server expects the password under the `dbpassword` key.
        password = d.pop("password", None)
        if password is not None:
            d["dbpassword"] = password
        return d

    @model_validator(mode="before")
    @classmethod
    def _strip_encrypted_password(cls, data: dict) -> dict:
        if isinstance(data, dict):
            for key in ("password_encrypted", "dbpassword"):
                data.pop(key, None)
        return data


class SapAseConnectionConfig(SqlConnectionConfig):
    """
    Connection configuration for an SAP ASE (Sybase) database.

    ASE has no schema setting: the schema is the table owner,
    and an unqualified name resolves to the connecting user's table first, then to `dbo`'s.
    With `tls` on, the server certificate is always verified;
    `tls_server_name` only changes the name it is verified against.

    Requires server version 3.26.19.
    """

    host: str
    port: int = 5000
    database: str
    user: str
    password: Optional[str] = None
    tls: bool = False
    tls_server_name: Optional[str] = None
    connect_timeout: Optional[int] = None
    is_read_only: bool = False

    mask_type: Literal["database"] = "database"
    db_type: Literal["sap_ase"] = "sap_ase"

    @property
    def database_type(self) -> DatabaseType:
        return DatabaseType.sap_ase

    @model_serializer(mode="wrap")
    def _serialize(self, handler: Callable) -> dict:
        d = handler(self)
        # The server expects the password under the `dbpassword` key.
        password = d.pop("password", None)
        if password is not None:
            d["dbpassword"] = password
        return d

    @model_validator(mode="before")
    @classmethod
    def _strip_encrypted_password(cls, data: dict) -> dict:
        if isinstance(data, dict):
            for key in ("password_encrypted", "dbpassword"):
                data.pop(key, None)
        return data


class SalesforceConnectionConfig(ConnectionConfig):
    """
    Connection configuration for a Salesforce org.

    Salesforce is reached over HTTPS with an OAuth JWT bearer assertion,
    so it carries no host, port, database or password.
    `login_url` is the org's My Domain URL and is sent verbatim as the JWT audience,
    which Salesforce compares exactly.
    `salesforce_private_key_path` is relative to the DataMasque files sandbox,
    or to the connection fileset when one is attached.
    `salesforce_private_key_passphrase` is only needed for an encrypted key.
    `api_version` is the server's default unless set.

    Requires server version 3.26.19.
    Salesforce is a preview connection type there:
    the server refuses to create one until an administrator enables preview features
    under Settings, Preview Features.
    """

    instance_url: str
    login_url: str
    client_id: str
    user: str
    salesforce_private_key_path: str
    salesforce_private_key_passphrase: Optional[str] = None
    # Left unset so the server applies its own default, which it stores on the connection.
    # A default here would keep pinning new connections to it after the server moves on.
    api_version: Optional[str] = None
    is_read_only: bool = False

    mask_type: Literal["database"] = "database"
    db_type: Literal["salesforce"] = "salesforce"

    @property
    def database_type(self) -> DatabaseType:
        return DatabaseType.salesforce

    @model_validator(mode="before")
    @classmethod
    def _strip_encrypted_passphrase(cls, data: dict) -> dict:
        if isinstance(data, dict):
            data.pop("salesforce_private_key_passphrase_encrypted", None)
        return data


class BigQueryConnectionConfig(SqlConnectionConfig):
    """
    Connection configuration for a BigQuery dataset, reached with a service account key.

    `project_id` is the Google Cloud project, not the DataMasque `project` the connection belongs to.
    `service_account_key` holds the contents of a service account's JSON key file,
    or the ARN of an AWS Secrets Manager secret that holds it.
    `maximum_bytes_billed` fails any BigQuery job that would bill more than that many bytes.
    `acknowledge_time_travel_recovery` acknowledges that original data can be recovered through BigQuery time travel
    until the dataset's time travel window and its 7-day fail-safe end;
    the server refuses to save the connection unless it is `True`.

    Requires server version 3.26.22.
    BigQuery is a preview connection type there:
    the server refuses to create one until an administrator enables preview features
    under Settings, Preview Features.
    """

    project_id: str
    dataset: str
    location: str
    service_account_key: Optional[str] = Field(default=None, repr=False)
    maximum_bytes_billed: Optional[int] = Field(default=None, ge=1)
    is_read_only: bool = False
    acknowledge_time_travel_recovery: bool

    mask_type: Literal["database"] = "database"
    db_type: Literal["bigquery"] = "bigquery"

    @property
    def database_type(self) -> DatabaseType:
        return DatabaseType.bigquery

    @model_validator(mode="before")
    @classmethod
    def _strip_encrypted_service_account_key(cls, data: dict) -> dict:
        if isinstance(data, dict):
            # The API returns the encrypted form; drop it so `service_account_key` stays None.
            data.pop("service_account_key_encrypted", None)
        return data


FILE_TYPE_MAP: dict[str, type[FileConnectionConfig]] = {
    "s3_connection": S3ConnectionConfig,
    "azure_blob_connection": AzureConnectionConfig,
    "gcs_connection": GcsConnectionConfig,
    "mounted_share_connection": MountedShareConnectionConfig,
}

DB_TYPE_MAP: dict[str, type[ConnectionConfig]] = {
    DatabaseType.dynamodb.value: DynamoConnectionConfig,
    DatabaseType.mongodb.value: MongoConnectionConfig,
    DatabaseType.documentdb.value: DocumentDbConnectionConfig,
    DatabaseType.cosmosdb.value: CosmosDbConnectionConfig,
    DatabaseType.snowflake.value: SnowflakeConnectionConfig,
    DatabaseType.mssql_linked.value: MssqlLinkedServerConnectionConfig,
    DatabaseType.databricks.value: DatabricksConnectionConfig,
    DatabaseType.cassandra.value: CassandraConnectionConfig,
    DatabaseType.sap_ase.value: SapAseConnectionConfig,
    DatabaseType.salesforce.value: SalesforceConnectionConfig,
    DatabaseType.bigquery.value: BigQueryConnectionConfig,
    # others use the default `DatabaseConnectionConfig`
}


def validate_connection(payload: dict) -> ConnectionConfig:
    """
    Validate an API response payload into the appropriate concrete `ConnectionConfig` subclass.

    Dispatches on `mask_type`, then on `type` (file) or `db_type` (database).
    """

    mask_type = payload.get("mask_type")

    if mask_type == "file":
        file_type = payload.get("type", "")
        klass = FILE_TYPE_MAP.get(file_type)
        if klass is None:
            raise DataMasqueException(f"Unexpected file connection type: {file_type}")
        return klass.model_validate(payload)

    if mask_type == "database":
        db_type = payload.get("db_type", "")
        db_klass = DB_TYPE_MAP.get(db_type, DatabaseConnectionConfig)
        return db_klass.model_validate(payload)

    raise DataMasqueException(f"Unexpected connection mask_type: {mask_type}")
