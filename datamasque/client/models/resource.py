"""Resource listing models for the DataMasque API."""

from collections.abc import Mapping, Sequence
from datetime import datetime
from enum import Enum
from typing import Callable, Optional, Union

from pydantic import BaseModel, ConfigDict, SerializeAsAny

from datamasque.client.models.connection import ConnectionConfig, validate_connection
from datamasque.client.models.discovery_config import DiscoveryConfig, DiscoveryConfigType
from datamasque.client.models.discovery_config_library import DiscoveryConfigLibrary
from datamasque.client.models.files import (
    CertificateFile,
    OracleWalletFile,
    SeedFile,
    SnowflakeKeyFile,
    SslZipFile,
)
from datamasque.client.models.resource_type import ResourceTypeName
from datamasque.client.models.rg_config import RGConfig
from datamasque.client.models.ruleset import Ruleset
from datamasque.client.models.ruleset_library import RulesetLibrary
from datamasque.client.models.runs import MaskType
from datamasque.client.models.table_reference import TableReference

ResourceDetails = Union[
    ConnectionConfig,
    SslZipFile,
    OracleWalletFile,
    SnowflakeKeyFile,
    CertificateFile,
    TableReference,
    Ruleset,
    RulesetLibrary,
    DiscoveryConfig,
    DiscoveryConfigLibrary,
    RGConfig,
    SeedFile,
]
"""The client's model of a listed resource, as `Resource.details` holds it."""

RESOURCE_DETAILS_PARSER_BY_TYPE_NAME: dict[ResourceTypeName, Callable[[dict], ResourceDetails]] = {
    ResourceTypeName.connections: validate_connection,
    ResourceTypeName.connection_filesets: SslZipFile.model_validate,
    ResourceTypeName.oracle_wallets: OracleWalletFile.model_validate,
    ResourceTypeName.snowflake_keys: SnowflakeKeyFile.model_validate,
    ResourceTypeName.certificates: CertificateFile.model_validate,
    ResourceTypeName.table_references: TableReference.model_validate,
    ResourceTypeName.rulesets: Ruleset.model_validate,
    ResourceTypeName.ruleset_libraries: RulesetLibrary.model_validate,
    ResourceTypeName.discovery_configs: DiscoveryConfig.model_validate,
    ResourceTypeName.discovery_config_libraries: DiscoveryConfigLibrary.model_validate,
    ResourceTypeName.ruleset_generation_configs: RGConfig.model_validate,
    ResourceTypeName.seeds: SeedFile.model_validate,
}
"""The function that turns a listed resource's `details` body into the client's model, for each type."""


class ResourceExpansion(str, Enum):
    """A part that `list_resources` can add to each resource it lists."""

    details = "details"
    """The resource's full model, in `Resource.details`."""


class Resource(BaseModel):
    """
    One resource in the resources listing: the summary the listing gives, and its full model when requested.

    Connections, rulesets and discovery configs are listed as the subclasses that add the field each carries.
    """

    model_config = ConfigDict(extra="allow")

    id: str
    name: str
    project: Optional[str] = None
    """Its project's `<id>-<slug>` reference, or `None` for a resource in no project, such as a built-in seed."""
    created: Optional[datetime] = None
    """`None` for a type that does not record it, currently connections."""
    modified: Optional[datetime] = None
    """`None` for a type that does not record it, currently connections."""
    position: Optional[int] = None
    """
    Its index, counting from 0, among every resource the listing matched, in the listing's ordering.
    It changes with the filters and ordering, so it does not identify the resource.
    Requires server version 3.26.22, and is `None` on an older server.
    """
    # `ConnectionConfig` is a base class; without `SerializeAsAny` a dump keeps only its base fields.
    details: Optional[SerializeAsAny[ResourceDetails]] = None
    """
    The client's model of the resource, such as `ConnectionConfig` or `Ruleset`,
    when `list_resources` is called with `ResourceExpansion.details`, else `None`.
    """


class ResourceOrdering(str, Enum):
    """
    A column `list_resources` sorts by, with the columns that break ties after it.

    Ties are broken by type, then name, then project name, then ID, leaving out the column sorted by.
    Types sort in the order `ResourceTypeName` declares them.
    Names and project names compare ignoring case.
    """

    type = "type"
    name = "name"
    project = "project"
    """
    Sorts by project name.
    A resource in no project sorts after every project,
    or before every project when `descending` is set.
    """
    modified = "modified"
    """A resource with no `modified` time sorts as the oldest."""


class ConnectionResource(Resource):
    """A connection in the resources listing."""

    mask_type: MaskType


class RulesetResource(Resource):
    """A ruleset in the resources listing."""

    mask_type: MaskType


class DiscoveryConfigResource(Resource):
    """A discovery config in the resources listing."""

    config_type: DiscoveryConfigType


# The model each type's rows are listed as; a type not named here is listed as `Resource`.
RESOURCE_MODEL_BY_TYPE_NAME: dict[str, type[Resource]] = {
    ResourceTypeName.connections.value: ConnectionResource,
    ResourceTypeName.rulesets.value: RulesetResource,
    ResourceTypeName.discovery_configs.value: DiscoveryConfigResource,
}

# Resources by type, each given as a listed `Resource` or its ID, in the shape `list_resources` returns.
ResourcesByType = Mapping[ResourceTypeName, Sequence[Union[Resource, str]]]


class ResourceMoveConflictReason(str, Enum):
    """The kind of a move conflict. Each kind stops a move, except `already_in_destination`."""

    already_in_destination = "already_in_destination"
    """The resource is already in the destination project."""
    name_in_use = "name_in_use"
    """The destination project already contains a resource of the same type and name."""
    name_in_selection = "name_in_selection"
    """Another resource of the same type and name is moving too, from another project."""
    file_exists = "file_exists"
    """The destination project already has a file or directory where the resource's files would move to."""


class ResourceMoveConflict(BaseModel):
    """A conflict of a resource with the destination project. Only `already_in_destination` does not stop a move."""

    model_config = ConfigDict(extra="allow")

    reason: ResourceMoveConflictReason
    detail: str
    """A message that describes the conflict."""
    type: ResourceTypeName
    id: str
    name: str
    path: Optional[str] = None
    """For `file_exists`: the path of the file or directory, relative to the DataMasque files directory."""


class ResourceMoveResult(BaseModel):
    """The outcome of `move_resources`."""

    model_config = ConfigDict(extra="allow")

    moved: int
    """The number of resources that moved, leaving out any that were already in the destination."""
