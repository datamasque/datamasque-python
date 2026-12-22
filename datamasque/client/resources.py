import logging
from collections import defaultdict
from collections.abc import Sequence
from typing import Optional

from datamasque.client.base import BaseClient
from datamasque.client.exceptions import DataMasqueException, ResourceMoveConflictError
from datamasque.client.models.project import ProjectIdentifier, unwrap_project_id
from datamasque.client.models.resource import (
    RESOURCE_DETAILS_PARSER_BY_TYPE_NAME,
    RESOURCE_MODEL_BY_TYPE_NAME,
    Resource,
    ResourceExpansion,
    ResourceMoveConflict,
    ResourceMoveResult,
    ResourceOrdering,
    ResourcesByType,
)
from datamasque.client.models.resource_type import RESOURCE_TYPE_NAME_VALUES, ResourceTypeName

logger = logging.getLogger(__name__)


def _move_request(resources: ResourcesByType, destination: ProjectIdentifier) -> dict[str, object]:
    keys = [
        {"type": type_name.value, "id": resource.id if isinstance(resource, Resource) else resource}
        for type_name, group in resources.items()
        for resource in group
    ]
    if not keys:
        raise ValueError("Specify at least one resource to move")

    # The API takes the destination as a string: an id or `<id>-<slug>`.
    return {"destination": str(unwrap_project_id(destination)), "resources": keys}


def _get_listed_resource(type_name: ResourceTypeName, row: dict, has_details: bool) -> Resource:
    summary = {field: value for field, value in row.items() if field != "details"}
    resource = RESOURCE_MODEL_BY_TYPE_NAME.get(type_name, Resource).model_validate(summary)
    if has_details:
        # An older server ignores `expand`, so a missing `details` would otherwise look like a resource with no model.
        if "details" not in row:
            raise DataMasqueException(
                "The server returned no `details` for a listed resource; "
                "`expand=details` requires server version 3.27.01"
            )

        resource.details = RESOURCE_DETAILS_PARSER_BY_TYPE_NAME[type_name](row["details"])

    return resource


def _get_conflicts(body: dict) -> list[ResourceMoveConflict]:
    return [ResourceMoveConflict.model_validate(conflict) for conflict in body["conflicts"]]


class ResourceClient(BaseClient):
    """Resource listing and move API methods. Mixed into `DataMasqueClient`."""

    def list_resources(
        self,
        *,
        projects: Optional[Sequence[ProjectIdentifier]] = None,
        types: Optional[Sequence[ResourceTypeName]] = None,
        search: Optional[str] = None,
        ordering: ResourceOrdering = ResourceOrdering.type,
        descending: bool = False,
        page_size: Optional[int] = None,
        expand: Optional[Sequence[ResourceExpansion]] = None,
        include_yaml: bool = False,
    ) -> dict[ResourceTypeName, list[Resource]]:
        """
        Returns the resources the caller can manage, grouped by type, fetched in pages of `page_size`.

        With no `page_size`, the server chooses the size of a page: 500 resources, or 100 with `expand`.

        `projects` limits them to those projects, each given as a `Project`, its `ProjectId` or its `<id>-<slug>` form;
        `types` to those types; and `search` to resources whose name contains every word of it, ignoring case.
        Each group's resources come in `ordering`, descending when `descending` is set.
        Columns that break ties are always sorted ascending.
        Sort the resources of every group together by `position` to get the whole listing in order.
        `ordering` and `descending` require server version 3.26.22.
        An older server ignores them, and each resource's `position` is `None`.
        The groups are the requested types, or every type the server has when `types` is not given.
        A type the server lists that this client does not know is left out.
        An empty `projects` or `types` matches no resources, without a request to the server.
        Connections, rulesets and discovery configs are listed as `ConnectionResource`, `RulesetResource`
        and `DiscoveryConfigResource`.

        With `ResourceExpansion.details` in `expand`, each resource's `details` holds the client's model of it,
        as the type's own endpoint returns it.
        The listing costs one request for each page.
        Each type gives its model:

        - `connections`: the `ConnectionConfig` subclass for its database or file type, as `list_connections` gives.
        - `connection_filesets`: `SslZipFile`.
        - `oracle_wallets`: `OracleWalletFile`.
        - `snowflake_keys`: `SnowflakeKeyFile`.
        - `certificates`: `CertificateFile`.
        - `table_references`: `TableReference`.
        - `rulesets`: `Ruleset`.
        - `ruleset_libraries`: `RulesetLibrary`.
        - `discovery_configs`: `DiscoveryConfig`.
        - `discovery_config_libraries`: `DiscoveryConfigLibrary`.
        - `ruleset_generation_configs`: `RGConfig`.
        - `seeds`: `SeedFile`.

        Every type in `ResourceTypeName` has a model.
        `expand` requires server version 3.27.01.
        The models of rulesets, ruleset libraries, discovery configs, discovery config libraries and RG configs
        have `yaml` set to `None`, unless `include_yaml` is set.
        The `create_*`, `update_*` and `create_or_update_*` methods of these types
        raise `ValueError` for a model whose `yaml` is empty or `None`.
        `include_yaml` has no effect without `ResourceExpansion.details` in `expand`.

        Raises:
            DataMasqueApiError: the server rejects the request, for example because a project does not exist.
            DataMasqueException: `expand` has `ResourceExpansion.details` and the server returns a resource
                without its details, because the server is older than version 3.27.01.
        """

        # `requests` leaves out a parameter whose value is an empty list, which would remove the filter.
        if projects is not None and not projects:
            return {type_name: [] for type_name in types or list(ResourceTypeName)}

        if types is not None and not types:
            return {}

        params: dict[str, object] = {}
        if projects is not None:
            params["project"] = [unwrap_project_id(project) for project in projects]
        if types is not None:
            params["type"] = [type_name.value for type_name in types]
        if search is not None:
            params["search"] = search
        params["ordering"] = f"-{ordering.value}" if descending else ordering.value
        if expand is not None:
            params["expand"] = [expansion.value for expansion in expand]
        if include_yaml:
            params["include_yaml"] = "true"

        has_details = expand is not None and ResourceExpansion.details in expand

        resources: defaultdict[ResourceTypeName, list[Resource]] = defaultdict(list)
        for results in self._iter_pages("/api/resources/", params=params, page_size=page_size):
            for type_name, rows in results.items():
                if type_name not in RESOURCE_TYPE_NAME_VALUES:
                    # A newer server can list a type this client does not know; leave it out rather than fail.
                    logger.debug('Skipped the resources of the unknown type "%s"', type_name)
                    continue
                known_type_name = ResourceTypeName(type_name)
                resources[known_type_name].extend(
                    _get_listed_resource(known_type_name, row, has_details) for row in rows
                )

        return dict(resources)

    def get_resource_move_conflicts(
        self,
        resources: ResourcesByType,
        destination: ProjectIdentifier,
    ) -> list[ResourceMoveConflict]:
        """
        Checks whether `resources` can move to the destination project, without moving them.

        `resources` can contain up to 2,000 resources.

        Returns:
            The conflicts for `resources` (if any). An `already_in_destination` conflict does not stop a move.

        Raises:
            ValueError: `resources` is empty.
            DataMasqueApiError: the server rejects the request, for example because the destination does not exist
                or `resources` contains more than 2,000 resources.
        """

        response = self.make_request("POST", "/api/resources/move-check/", data=_move_request(resources, destination))
        return _get_conflicts(response.json())

    def move_resources(
        self,
        resources: ResourcesByType,
        destination: ProjectIdentifier,
    ) -> ResourceMoveResult:
        """
        Moves `resources` to the destination project, with their files and runs.

        `resources` can be the result of `list_resources`, or any part of it, and can contain up to 2,000 resources.
        All of them move, or none do.
        A resource already in the destination stays there, and the others move.
        `get_resource_move_conflicts` lists the conflicts without trying to move anything. An `already_in_destination` conflict does not stop a move.
        Rulesets, discovery configs and RG configs whose library imports resolve differently after the move
        are marked invalid.

        Raises:
            ValueError: `resources` is empty.
            ResourceMoveConflictError: a resource conflicts with the destination, or with another resource in
                `resources`; its `conflicts` says why.
            DataMasqueApiError: the server rejects the move, for example because the destination does not exist,
                `resources` contains more than 2,000 resources,
                or the caller does not have permission to move one of the resource types.
        """

        request_data = _move_request(resources, destination)
        response = self.make_request(
            "POST",
            "/api/resources/move/",
            data=request_data,
            require_status_check=False,
        )
        if response.status_code == 409:
            try:
                body = response.json()
            except ValueError:
                body = None
            if isinstance(body, dict) and "conflicts" in body:
                raise ResourceMoveConflictError(
                    str(body["detail"]),
                    response=response,
                    conflicts=_get_conflicts(body),
                )

        self._raise_for_status(response, request_data=request_data)
        result = ResourceMoveResult.model_validate(response.json())
        logger.info("Moved %d resources to project %s", result.moved, unwrap_project_id(destination))
        return result
