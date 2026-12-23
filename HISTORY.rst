=======
History
=======

1.12.0 (unreleased)
-------------------

* Added ``expand`` and ``include_yaml`` to ``list_resources``, with ``ResourceExpansion`` and ``ResourceDetails``.
  With ``ResourceExpansion.details`` in ``expand``, each ``Resource`` has ``details``:
  the client's model of the resource, such as ``ConnectionConfig`` or ``Ruleset``.
  Every resource type has a model, and the listing still costs one request for each page.
  ``page_size`` now defaults to ``None``, so the server chooses the size of a page: 500 resources, or 100 with ``expand``.
  Rulesets, ruleset libraries, discovery configs, discovery config libraries and RG configs
  have ``yaml`` set to ``None`` unless ``include_yaml`` is set.
  ``list_resources`` raises ``DataMasqueException`` when the server returns a resource without its details.
* ``create_or_update_ruleset``, and the ``create_*``, ``update_*`` and ``create_or_update_*`` methods
  of ruleset libraries, discovery configs, discovery config libraries and RG configs,
  raise ``ValueError`` before any request when ``yaml`` is empty or ``None``.
* **Breaking:** ``Ruleset.yaml`` is now ``Optional[str]`` and defaults to ``None``, the same as the other models with YAML.
  It was a ``str`` that defaulted to ``""``.
  A ruleset listed without its YAML, such as by ``list_rulesets_using_library``, has ``yaml`` set to ``None``.

Requires server version 3.27.01.

1.11.0 (2026-12-22)
-------------------

* ``delete_project`` can delete the project's resources with the project, with ``delete_resources=True``,
  instead of moving them to a destination project.
  The destination is now optional, and exactly one of the two must be given.
  ``get_project_delete_conflicts`` takes ``delete_resources`` too.
* Added ``get_project_delete_check``, which returns a ``ProjectDeleteCheck``:
  the conflicts that prevent the delete, and the number of resources that it would move or delete,
  by type in ``resource_counts`` and in total in ``resource_count``,
  and a ``resources_token`` that identifies those resources.
* ``delete_project`` takes ``resources_token`` with ``delete_resources=True``:
  pass the ``resources_token`` from ``get_project_delete_check``,
  and the server refuses when a resource has been added to or deleted from the project since,
  so a resource created after the check is not deleted unseen.
* ``delete_project`` no longer fails with a ``KeyError`` on a refusal that has no ``conflicts``;
  it raises ``ProjectDeleteConflictError`` with no conflicts.
* Added ``in_use``, ``run_in_progress`` and ``license_restricted`` to ``ProjectDeleteConflictReason``.
* Added ``custom_sql`` to the connection models that can receive custom SQL from a ruleset:
  ``DatabaseConnectionConfig``, ``MssqlLinkedServerConnectionConfig``, ``SnowflakeConnectionConfig``,
  ``DatabricksConnectionConfig``, ``CassandraConnectionConfig``, ``SapAseConnectionConfig`` and ``BigQueryConnectionConfig``.
  It takes a ``CustomSqlMode``: ``deny`` or ``allow``.
  It is ``None`` when the connection has no value, and an update with ``None`` keeps the value that the server stores.
  A value that the client does not know is kept as its text.
  An older server ignores it.

Deleting a project's resources and ``custom_sql`` require server version 3.26.25.

1.10.1 (2026-12-20)
-------------------

* ``DiscoveryConfig.validation_error_details`` reads the server's ``validation_errors`` field
  as well as the ``errors`` wrapper keyed by ``config_yaml``,
  so an invalid ``create_discovery_config`` or ``update_discovery_config``
  keeps the line and column of each validation error.

1.10.0 (2026-12-17)
-------------------

* Added ``older_link_format`` and ``request_mismatch`` to ``InstanceSecretLinkErrorCode``.

Requires server version 3.26.24.

1.9.0 (2026-12-15)
------------------

* ``SchemaDiscoveryColumn`` now requires ``is_primary_key``, ``is_unique_key`` and ``uk_constraint_names``.
* Added ``get_smtp_settings`` and ``update_smtp_settings``, with ``SmtpSettings`` and ``SmtpSettingsUpdateRequest``.
  An update sends only the fields it sets, so the server keeps the others, including the password,
  except that sending ``email_tls_ssl`` as ``""`` also clears the username and password.
  A port set to ``None`` is sent as ``null``, which resets the port to the server default, 25.

Requires server version 3.26.23.

1.8.0 (2026-12-04)
------------------

* Added ``json_string_indexes`` to ``FileDiscoveryLocatorResult``:
  the indexes into ``locator``, counted from 0, of the elements discovery read as serialized JSON.
  It is ``None`` when there are none, or when the server predates the field.

1.7.0 (2026-12-04)
------------------

* Added ``BigQueryConnectionConfig`` and ``DatabaseType.bigquery`` for BigQuery connections.
  BigQuery connections are masked by Safe Data Copy only.
  ``acknowledge_time_travel_recovery`` is required, and the server refuses to save the connection unless it is ``True``.
* Added methods for the instance secret fingerprint
  and for linking the instance secret with another DataMasque instance.
* Added ``rotate_instance_secret``, which replaces the instance secret with a newly generated one.
* Added ``get_current_instance_secret_links``, which returns the links that rotating the instance secret would end.
* Added remote providers, the customer-hosted services that the ``remote_http`` mask sends values to:
  ``RemoteProvider`` and ``list_remote_providers``, ``get_remote_provider``, ``get_remote_provider_by_name``,
  ``create_remote_provider``, ``update_remote_provider``, ``create_or_update_remote_provider``,
  ``delete_remote_provider_by_id_if_exists``, ``delete_remote_provider_by_name_if_exists``
  and ``test_remote_provider``.
  The secret is write-only: the server never returns it, and ``has_secret`` says whether one is saved.
  ``query`` holds fixed query string pairs that every request carries,
  and ``item_values`` (a list of ``RemoteProviderItemValue``) holds fixed fields written into every item of the request body.
  The server refuses the parameter names ``dm_values``, ``dm_value`` and ``dm_key`` in any case.
  Every call needs an administrator.
* Added an optional ``instance`` field to ``DatabaseConnectionConfig``: the SQL Server named instance,
  taken from the Instance input in the connection form's advanced settings.
  It round-trips through ``list_connections`` and ``create_or_update_connection``,
  and is sent only for ``mssql`` and ``mssql_linked``, the two engines that have it on the server.
* ``DatabaseConnectionConfig.port`` is now optional.
  A SQL Server connection that names an instance is reached through the SQL Server Browser and stores no port,
  so a connection saved that way previously failed to deserialize.

Requires server version 3.26.23

1.6.0 (2026-11-20)
------------------

* Added project models and management APIs.
* Added resource management APIs.
* Added ``CertificateFile``, the file type for X.509 certificates that DataMasque trusts to verify a server,
  with the details of each certificate in ``certificates``.
  ``ResourceTypeName`` gains ``certificates``.
* ``list_resources`` leaves out a resource type that the client does not know,
  and a ``ProjectDeleteConflict`` of such a type has ``type`` set to ``None``,
  so a newer server's resource types do not break the client.
* ``move_resources`` moves all the resources or none, skips a resource already in the destination, and raises ``ResourceMoveConflictError`` on a conflict.
* Added ``default_project`` to ``DataMasqueInstanceConfig``.
* Added a ``project`` field to ``ConnectionConfig``, ``Ruleset``, ``RulesetLibrary``, ``DiscoveryConfig``,
  ``DiscoveryConfigLibrary``, ``RGConfig`` and ``TableReference``.
  A GET sets it to the ``<id>-<slug>`` reference of the resource's project, such as ``1-default``.
  It takes a project's ``<id>-<slug>`` reference, such as ``Project.reference``, or its ID as a string,
  and is sent to the server when it is set.
  Left unset, a create goes into the client's ``default_project``, else the server's default project.
  Each create sets the model's ``project`` to the project the server stored it in.
* **Breaking:** names are unique per project, so every by-name helper takes a required ``project``:
  ``get_*_by_name``, ``delete_*_by_name_if_exists`` and ``get_file_of_type_by_name``.
  These ``project`` parameters take a ``Project`` or its ``ProjectId``.
  ``create_or_update_*`` updates an existing resource only when it has the same name in the same project.
  If the model has no ``project``, it looks in the client's ``default_project``, else the server's only active project,
  and raises ``DataMasqueException`` when there is no active project or more than one.
* **Breaking:** ``upload_file`` and ``upload_file_if_not_exists`` take a required ``project``.
* **Breaking:** ``namespace`` is removed from ``RulesetLibrary`` and ``DiscoveryConfigLibrary``,
  and the client drops it from server responses so that it is never sent back.
  The library by-name helpers take ``project`` in its place.
* **Breaking:** ``get_unfinished_runs`` returns its runs keyed by ``ConnectionId`` instead of connection name,
  because two connections in different projects can share a name.
* ``list_connections``, ``list_table_references`` and ``list_files_of_type`` take an optional ``project`` filter.
* ``DataMasqueFile`` gains a read-only ``project`` field, which is ``None`` for built-in seeds.
* ``get_generated_rulesets`` sets each ruleset's ``project`` to the project the server put the generation result in.
* Added Git APIs for rulesets, ruleset libraries, discovery configs and discovery config libraries.
* Added bundle export and import APIs.
* ``RunInfo`` and ``UnfinishedRun`` gain a required ``project`` field:
  the run's project, taken from its ruleset's project when the run starts.
* Added optional keyword-only ``config_type`` and ``discovery_kind`` arguments to ``get_default_discovery_config_yaml``,
  typed by ``DiscoveryConfigType`` and the new ``DiscoveryKind`` enum.
  ``discovery_kind=DiscoveryKind.unstructured`` with ``config_type=DiscoveryConfigType.file``
  returns the template of an unstructured discovery config,
  which counts the occurrences of its labels in the text of documents.
* Added a read-only ``discovery_kind`` field to ``DiscoveryConfig``, typed by the new ``DiscoveryConfigKind`` enum:
  what the config looks for, ``structured`` or ``unstructured``,
  or ``unknown`` when its YAML does not parse, is not a mapping, or names a kind that does not exist.
* Added methods that read an unstructured discovery run's results:
  ``get_unstructured_discovery_directory_page``, ``iter_unstructured_discovery_directories``,
  ``get_unstructured_discovery_file_page``, ``iter_unstructured_discovery_files``,
  ``get_unstructured_discovery_summary`` and ``get_unstructured_discovery_report``.
* Added ``get_last_unstructured_discovery_run_id``,
  which returns the ID of a connection's newest finished unstructured discovery run that is not a dry run,
  or ``None`` when it has none.
* Added ``discovery_kind`` to ``RunInfo``: ``DiscoveryKind.structured`` or ``DiscoveryKind.unstructured``
  for a file discovery run, ``None`` for a run that ran no discovery task.
* Added ``ai_engine_model`` and ``ai_engine_version`` to ``RunInfo``:
  the AI Engine model and engine version the run's ``ai_detect`` matchers use,
  ``None`` when the run recorded none, such as a run that uses no AI Engine,
  or on a server that does not report them.
* Added an optional ``path`` field to ``SchemaDiscoveryColumn``: where a document-database field sits within its document,
  as a list of keys with ``*`` for an array position, such as ``["contact", "*", "email"]``.
  It is ``None`` for relational columns, and results stored by DataMasque 3.26.16 or earlier.

Requires server version 3.26.22

1.5.1 (2026-11-05)
------------------

* Every request now has a connect and a read timeout,
  so a server that stops answering raises ``DataMasqueTransportError`` instead of hanging the caller.
  Set them with ``connect_timeout_seconds`` (default 10) and ``read_timeout_seconds`` (default 300)
  on the instance config models.

1.5.0 (2026-10-07)
------------------

* **Breaking:** Snowflake masking now stages inside Snowflake, so ``SnowflakeConnectionConfig``
  no longer has the external staging fields ``s3_bucket_name``, ``iam_role_arn``,
  ``snowflake_azure_container_name``, ``snowflake_azure_connection_string``,
  ``snowflake_azure_connection_string_encrypted`` and ``snowflake_storage_integration_name``.
  ``snowflake_stage_location`` and the ``SnowflakeStageLocation`` enum are removed: the server
  detects a Snowflake SPCS deployment from its own environment, so the client no longer states it.
* Snowflake connections listed from an older server still parse: the removed fields and
  ``snowflake_stage_location`` are dropped rather than raising a validation error, and are not sent
  back on ``create_or_update_connection``.
* Added ``GcsConnectionConfig`` for Google Cloud Storage file connections (``type: gcs_connection``),
  with ``bucket`` and ``service_account_key``:
  the contents of a service account's JSON key file, or the ARN of an AWS Secrets Manager secret that holds it.
  ``validate_connection`` and ``list_connections`` accept the new type.
* Added ``CassandraConnectionConfig`` for Apache Cassandra (``db_type: cassandra``).
  ``database`` is the keyspace; ``user`` and ``password`` are optional,
  and ``local_datacenter``, ``tls`` and ``direct_connection`` are supported.
* Added ``SapAseConnectionConfig`` for SAP ASE (Sybase) (``db_type: sap_ase``),
  with ``tls``, ``tls_server_name`` and ``connect_timeout``.
  It sends no ``schema``: in ASE the schema is the table owner.
* Added ``SalesforceConnectionConfig`` for Salesforce (``db_type: salesforce``),
  which signs in with an OAuth JWT bearer assertion
  (``instance_url``, ``login_url``, ``client_id``, ``user`` and ``salesforce_private_key_path``,
  with an optional ``salesforce_private_key_passphrase`` and ``api_version``).
  Salesforce is a preview connection type on server 3.26.19:
  creating one fails until an administrator enables preview features.
* ``DatabaseType`` gains ``cassandra``, ``sap_ase`` and ``salesforce``.
  ``DatabaseConnectionConfig`` rejects them in favour of the classes above,
  and ``validate_connection`` and ``list_connections`` dispatch to those classes.

Requires server version 3.26.19

1.4.0 (2026-09-25)
------------------

* Added ``LicenseLock`` (``locked_at`` and ``editable_from``) and a read-only ``license_lock`` field on connection configs.
  The server reports it only on instances whose license caps the number of connections
  and counts that connection's type against the cap,
  once a connection's first run has finished successfully;
  otherwise it is ``None``.
  It is excluded when a config is serialized back to the API,
  as it must never be sent on create or update.

* Added ``unlicensed_feature_warnings`` to ``Ruleset`` and ``RulesetLibrary``: at most one sentence naming the features
  each uses that the server's license does not allow.

* Added read-only ``target_frozen``, ``frozen_target_fields`` and ``deletion_frozen`` fields on connection configs.
  ``target_frozen`` is ``True`` while the connection's protected fields are locked under the license edit lock,
  ``frozen_target_fields`` lists those locked fields as server config keys, such as ``schema`` (empty when not frozen),
  and ``deletion_frozen`` is whether deleting the connection is currently blocked
  (it can differ from ``target_frozen``: deletion stays allowed while over the connection cap).
  All three are excluded when a config is serialized back to the API.

Requires server version 3.26.18

1.3.1 (2026-09-09)
------------------

* Added ``max_length_unit`` to ``SchemaDiscoveryColumn``, typed by the new ``LengthUnit`` enum
  (``chars`` or ``bytes``), reporting the unit a column's ``max_length`` is counted in.
  It is ``None`` for results from older servers that do not report a unit.

Requires server version 3.26.17

1.3.0 (2026-09-04)
------------------

* Added ``CosmosDbConnectionConfig`` and the ``cosmosdb`` ``DatabaseType``, for Azure Cosmos DB.
  It differs from ``MongoConnectionConfig`` by ``db_type`` and three defaults: ``port`` 10255,
  ``tls`` on, because Cosmos DB only accepts TLS connections, and ``retry_writes`` off, because
  Cosmos DB rejects retryable inserts.

* ``DatabaseConnectionConfig`` now rejects the ``documentdb`` and ``cosmosdb`` database types with a
  message naming the class to use, as it already did for MongoDB, DynamoDB, Snowflake and Databricks.

* The MongoDB serializer prunes ``tls`` and ``retry_writes`` against the concrete class's default
  rather than MongoDB's, so a Cosmos DB config that sets either the other way now sends it instead
  of leaving the server to apply its own default.

Requires server version 3.26.17

1.2.5 (2026-08-17)
------------------

* Added ``iam_role_arn`` to ``DatabaseConnectionConfig``: the IAM role DataMasque assumes to tag
  the connection's AWS resource, for resources in another AWS account. Sent only for the engines
  that can be an Amazon RDS instance, Aurora cluster or Redshift cluster.

Requires server version 3.26.16

1.2.4 (2026-08-12)
------------------

* Added ``rg_config`` to ``ValidationErrorType``, covering ruleset generation config validation errors.

Requires server version 3.26.15

1.2.3 (2026-08-12)
------------------

* Added file-discovery value counts:

  * ``value_count`` on ``FileDiscoveryLocatorResult``, the total over the files in the group.
  * ``value_counts`` and ``value_count_status`` on ``FileDiscoveryFile``, typed by ``ValueCountStatus``.

Requires server version 3.26.15

1.2.2 (2026-07-31)
------------------

* Added ``validation_error_details`` to ``DiscoveryConfig``.
* Added ``usage_count`` to ``DiscoveryConfigLibrary``.
* ``create_discovery_config``, ``update_discovery_config``, ``create_discovery_config_library``, and
  ``update_discovery_config_library`` now raise ``ValueError`` when the passed entity has no ``yaml``
  content, instead of sending a request the server rejects.

Requires server version 3.26.14

1.2.1 (2026-07-30)
------------------

* Added ruleset generation configuration

1.2.0 (2026-07-27)
------------------

* Made discovery config libraries untyped, matching the DataMasque 3.26.14 server. A single
  library is now identified by ``(namespace, name)`` and may be imported by both database and
  file discovery configs. **Breaking:** removed the ``config_type`` field from
  ``DiscoveryConfigLibrary`` and the ``config_type`` argument from
  ``get_discovery_config_library_by_name``, ``create_or_update_discovery_config_library``, and
  ``delete_discovery_config_library_by_name_if_exists``. Requires a 3.26.14 or later server.

1.1.8 (2026-07-27)
------------------

* Added typed Safe Data Preview support:

  * ``safe_data_preview`` on ``InDataDiscoveryConfig`` (via ``SafeDataPreviewOptions``) to configure or disable it.
  * ``safe_data_preview`` on schema-discovery result columns and file-discovery locators, typed by ``kind``.

* Added ``row_count`` to ``TableConstraints`` in schema-discovery ``table_metadata``.
* Added table-reference management APIs (``list_table_references``, ``create_table_reference``, and friends),
  along with the ``TableReference`` and ``TableReferenceOptions`` models.

1.1.7 (2026-07-14)
------------------

* Added ``retry_writes`` to ``MongoConnectionConfig`` (default ``True``), serialized only when
  disabled. Set it to ``False`` for AWS DocumentDB, which rejects retryable writes.
* Updated the validation error API on ``Ruleset`` and ``RulesetLibrary``.

1.1.6 (2026-07-13)
------------------

* Added discovery-config-library management APIs (``list_discovery_config_libraries``, ``create_discovery_config_library``, and friends).

1.1.5 (2026-06-29)
------------------

* Added support for DataMasque deployments on Snowpark Container Services (SPCS):

  * Added ``spcs_pat`` to ``DataMasqueInstanceConfig`` for authenticating through the SPCS app gateway.
  * Added ``SpcsGatewayAuthError``, raised when the gateway rejects the PAT.
  * Added the ``spcs`` option to ``SnowflakeStageLocation``.
  * Made several ``SnowflakeConnectionConfig`` fields optional, since SPCS-staged connections leave them unset.

1.1.4 (2026-06-29)
------------------

* Added ``DatabaseType.saphana`` for SAP HANA support.

1.1.3 (2026-06-26)
------------------

* Added ``tls_ca_file`` and ``tls_allow_invalid_certificates`` to ``MongoConnectionConfig``,
  serialized only when TLS is enabled (``tls_ca_file`` only when set,
  ``tls_allow_invalid_certificates`` only when ``True``).
* Added ``DatabaseType.documentdb`` and ``DocumentDbConnectionConfig`` for AWS DocumentDB,
  which is MongoDB wire-compatible and reuses ``MongoConnectionConfig`` (differing only by ``db_type``).

1.1.2 (2026-06-26)
------------------

* Completed wiring of the ``finished_with_warnings`` status for ``AsyncRulesetGenerationTaskStatus``.
* Added the ``cancelled`` status to ``AsyncRulesetGenerationTaskStatus``.

1.1.1 (2026-06-25)
------------------

* Made ``DiscoveryMatch.label`` optional (it is absent for non-sensitive/ignore matches).
* Added the ``finished_with_warnings`` status to ``AsyncRulesetGenerationTaskStatus``.
* ``get_db_discovery_result_report`` may now return ``bytes`` (a zip)
  when the server splits a large DB-discovery report,
  and ruleset generation from CSV now detects and forwards zip uploads.

1.1.0 (2026-06-24)
------------------

* Added discovery configuration models and management APIs.
* Added schema-discovery and file-data-discovery APIs that take a saved discovery configuration
  (``start_schema_discovery_run_from_config`` / ``start_file_data_discovery_run_from_config``).
  Adoption is recommended; the older APIs that take individual options will be deprecated in a future release.
* Corrected the file-data-discovery ``include``/``skip`` filter syntax and added ``ignore_rules`` support.
* Added ``InvalidDiscoveryConfigError`` and ``DiscoveryConfigNotFoundError``,
  raised when a discovery run can't start due to an unusable or missing discovery config.
* Added ``get_discovery_run_config_snapshot_yaml`` to retrieve the discovery-config YAML
  that was effective at the start of a given discovery run.
* Added ``is_user_subscribed`` to ``MaskingRunRequest`` to subscribe the requesting user to a run's email notifications.
* Added ``auto_pull`` / ``auto_pull_branch`` to ``MaskingRunOptions``
  to refresh the run's ruleset from git before starting.
* Added ``validation_error`` (and ``validation_error_type`` for rulesets) to ``Ruleset`` and ``RulesetLibrary``.
* Exposed git provenance on ``Ruleset`` and ``RulesetLibrary`` as a nested ``git`` field (``GitSnapshot``).
* Read-only fields (``id``, ``is_valid``, ``validation_error``, etc.)
  are no longer echoed back in ``Ruleset`` / ``RulesetLibrary`` create/update request bodies.
* Fixed ``SslZipFile`` uploads to send the required ``database_type=mysql`` form field.
* **Breaking:** ``delete_ruleset_by_name_if_exists`` now requires a ``ruleset_type`` argument,
  since ruleset names are unique only per type.

1.0.5 (2026-06-18)
------------------

* Renamed the ``DatabaseType.sql_server`` member to ``DatabaseType.mssql`` to match the DataMasque server's wire value and the sibling ``mssql_linked`` member. The value is unchanged (``"mssql"``).

1.0.4 (2026-06-09)
------------------

* Added ``informix`` to ``DatabaseType`` enum.
* Pool HTTP connections via a per-client ``requests.Session`` so TCP/TLS connections are reused across calls. Note: a client is not thread-safe; construct one per worker.
* Send a descriptive ``User-Agent`` identifying the SDK name, version, Python interpreter, and OS.
* Only re-authenticate and replay on a ``401`` for requests that actually sent a token (gate the retry on ``requires_authorization``).

1.0.3 (2026-05-27)
------------------

* Added ``databricks`` to ``DatabaseType`` enum.
* Removed ``DatabricksDeltaS3ConnectionConfig``.

1.0.2 (2026-05-14)
------------------

* Added ``DatabricksDeltaS3ConnectionConfig`` for Databricks Delta tables stored in S3.

1.0.1 (2026-05-11)
------------------

* Added ``databricks_lakebase`` to ``DatabaseType`` enum.

1.0.0 (2026-04-21)
------------------

* **First public open-source release.**
* All request and response types are now pydantic v2 models.
* Added support for many new APIs.
* Added ``DataMasqueIfmClient`` for the in-flight masking (IFM) API.
* Overhauled error handling and added new exception types.
* Certain request models now accept either a server-assigned ID or the corresponding object
  (``ConnectionConfig``, ``Ruleset``) for entity-reference fields.
* Added ``token_source`` callable-based authentication
  to both ``DataMasqueInstanceConfig`` and ``DataMasqueIfmInstanceConfig``
  as an alternative to ``password``.
* Ruleset is now mandatory on masking run requests.
* Fixed file data discovery API to accept both JSON path and standard locators.
* Replaced the CSV-only ``get_rulesets_generated_from_csv`` with ``get_generated_rulesets``,
  which handles all three async-ruleset-generation flows (CSV, column selection, file selection).

0.6.3 (2026-04-10)
------------------

* Added ``db2i`` to ``DatabaseType`` enum.

0.6.2 (2026-03-17)
------------------

* Added ``RULESET_LIBRARY_MANAGER`` user role.
* Fixed superuser role value (``admin`` instead of empty string).
* Superusers can now be created via the users API.
* Fixed API field for user roles (``user_roles`` instead of ``roles``/``is_superuser``).

0.6.1 (2026-03-16)
------------------

* Added ``InvalidLibraryError`` exception type.

0.6.0 (2026-03-11)
------------------

* Added support for ruleset libraries.
* Removed ``too_big`` from ruleset validation statuses (no longer used).
* Migrated toolchain to ``uv`` with ``ruff``.
* Added support for ``validating`` run status.

0.5.1 (2026-03-10)
------------------

* Added ``delete_user_by_id_if_exists`` and ``delete_user_by_username_if_exists``.

0.4.12 (2026-01-29)
-------------------

* Added support for downloading files.
* Fixed positional argument call in ``dmclient.py``.

0.4.11 (2025-12-11)
-------------------

* Fixed ``start_async_ruleset_generation_from_csv`` to use new file upload specification.

0.4.10 (2025-12-10)
-------------------

* Fixed issue with file uploads when request was retried after a 401 response.

0.4.9 (2025-11-26)
------------------

* Added ``get_run_report`` and ``start_schema_discovery_run`` endpoints.

0.4.8 (2025-09-19)
------------------

* Updated ``admin_install`` endpoint to support username parameter

0.4.7 (2025-08-29)
------------------

* Added support for Redshift

0.4.6 (2025-07-18)
------------------

* Added support for ``engine_options`` in database connection config
* Updated ``ruleset`` endpoint to use ``upsert`` behaviour
* Updated Snowflake connection handling for encrypted connection strings

0.4.5 (2025-06-30)
------------------

* Added support for ``hash_columns`` in ruleset generator requests.

0.4.4 (2025-06-09)
------------------

* Added support for Azure Blob Storage as a Snowflake staging platform.

0.4.3 (2025-05-16)
------------------

* Added support for specifying Snowflake staging platform.

0.4.2 (2025-04-03)
------------------

* Added support for Snowflake keypair authentication.

0.4.1 (2025-03-25)
------------------

* Made snowflake role field optional.

0.4.0 (2025-03-17)
------------------

* Added support for Snowflake connections.

0.3.0 (2024-10-24)
------------------

* Added support for asynchronous ruleset generation with ``start_async_ruleset_generation``.
* Added support for CSV-based ruleset generation with ``start_async_ruleset_generation_from_csv`` and ``get_rulesets_generated_from_csv``.

0.2.9 (2024-09-27)
------------------

* Added support for the ``dynamo_default_sse`` configuration option on DynamoDB connections.

0.2.7 (2024-08-26)
------------------

* Fixed the user creation API.

0.2.6 (2024-08-09)
------------------

* Removed the ``run_not_started`` pseudo-status from the ``MaskingRunStatus`` enum.
* Added support for the ``data_encoding`` connection parameter on MySQL and MariaDB.

0.2.5 (2024-08-07)
------------------

* Added support for the ``finished_with_warnings`` run status.

0.2.4 (2024-08-01)
------------------

* Added support for MSSQL Linked Server connections.

0.2.3 (2024-07-30)
------------------

* Fixed ``set_locality`` passing in "locality" rather than "region".

0.2.2 (2024-07-29)
------------------

* Add support for passing a filename or StringIO when uploading a license
* Add handling for HTTP 502 errors

0.2.1 (2024-07-23)
------------------

* Add Ruleset model
* Fix numerous issues with the new Connection models
* Introduce a separate model for Dynamo connections

0.2.0 (2024-07-22)
------------------

* Drastic simplification of the config models
* Add new features:
    * file data discovery
    * file ruleset generation
    * locality
    * seed file deletion
    * list connections and delete connections
    * user APIs
* Use v2 ruleset generation API

0.1.2 (2024-01-22)
------------------

* Export RunID, remove RunFailureReason
* Run tests using Tox against Python 3.9 and above

0.1.1 (2024-01-19)
------------------

* First release
