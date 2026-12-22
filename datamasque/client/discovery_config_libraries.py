import logging
from typing import Optional, Union

from datamasque.client.base import BaseClient, require_yaml
from datamasque.client.exceptions import DataMasqueApiError
from datamasque.client.models.discovery_config_library import DiscoveryConfigLibrary, DiscoveryConfigLibraryId
from datamasque.client.models.project import ProjectId, ProjectIdentifier, unwrap_project_id

logger = logging.getLogger(__name__)


class DiscoveryConfigLibraryClient(BaseClient):
    """Discovery config library CRUD API methods. Mixed into `DataMasqueClient`."""

    def list_discovery_config_libraries(self) -> list[DiscoveryConfigLibrary]:
        """
        Lists all discovery config libraries.

        Unlike most list endpoints, this one is not paginated;
        the server returns every library in a single response.
        Note: the YAML content is not included in the list response for performance.
        Use `get_discovery_config_library` to retrieve the full library with its YAML body.
        """

        response = self.make_request("GET", "/api/discovery/config-libraries/")
        return [DiscoveryConfigLibrary.model_validate(item) for item in response.json()]

    def get_discovery_config_library(self, library_id: DiscoveryConfigLibraryId) -> DiscoveryConfigLibrary:
        """Retrieves a single discovery config library by ID, including its YAML content."""

        response = self.make_request("GET", f"/api/discovery/config-libraries/{library_id}/")
        return DiscoveryConfigLibrary.model_validate(response.json())

    def _get_discovery_config_library_id_by_name(
        self, name: str, project: Union[ProjectId, str]
    ) -> Optional[DiscoveryConfigLibraryId]:
        """Returns the ID of the library with the given name in the given project, or `None` if there is none."""

        response = self.make_request(
            "GET",
            "/api/discovery/config-libraries/",
            params={"name_exact": name, "project": project},
        )
        entries = [DiscoveryConfigLibrary.model_validate(item) for item in response.json()]
        matches = [entry for entry in entries if entry.name == name]
        if not matches:
            return None

        if matches[0].id is None:
            raise DataMasqueApiError(
                "Server returned a discovery config library list entry without an `id`.",
                response=response,
            )

        return matches[0].id

    def get_discovery_config_library_by_name(
        self, name: str, project: ProjectIdentifier
    ) -> Optional[DiscoveryConfigLibrary]:
        """
        Looks for a discovery config library matching the given name (case-sensitive, exact match) in the given project.

        `project` is a `Project`, its `ProjectId` or its `<id>-<slug>` form.
        Returns it (with full YAML content) if found, otherwise `None`.
        """

        library_id = self._get_discovery_config_library_id_by_name(name, unwrap_project_id(project))
        if library_id is None:
            return None

        return self.get_discovery_config_library(library_id)

    def create_discovery_config_library(self, library: DiscoveryConfigLibrary) -> DiscoveryConfigLibrary:
        """
        Creates a new discovery config library on the server.

        Sets the library's server-assigned fields
        (`id`, `is_valid`, `validation_error`, `usage_count`, `created`, `modified`) and returns the library.

        Raises:
            ValueError: The library's `yaml` is empty or `None`, as it is on a library listed without its YAML.
        """

        require_yaml(
            library.yaml,
            "create a discovery config library",
            "discovery config library",
            "get_discovery_config_library",
        )
        data = library.model_dump(exclude_none=True, by_alias=True, mode="json") | self._default_project_field(
            library.project
        )
        response = self.make_request("POST", "/api/discovery/config-libraries/", data=data)
        created = DiscoveryConfigLibrary.model_validate(response.json())
        library.id = created.id
        library.project = created.project
        library.is_valid = created.is_valid
        library.validation_error = created.validation_error
        library.usage_count = created.usage_count
        library.created = created.created
        library.modified = created.modified
        logger.info('Creation of discovery config library "%s" successful', library.name)
        return library

    def update_discovery_config_library(self, library: DiscoveryConfigLibrary) -> DiscoveryConfigLibrary:
        """
        Performs a full update of the discovery config library.

        The library must have its `id` set (i.e., it must have been previously created or retrieved from the server)
        and its `yaml` content present.
        """

        if library.id is None:
            raise ValueError("Cannot update a discovery config library that has not been created yet (id is None)")

        require_yaml(
            library.yaml,
            "update a discovery config library",
            "discovery config library",
            "get_discovery_config_library",
        )
        data = library.model_dump(exclude_none=True, by_alias=True, mode="json")
        response = self.make_request("PUT", f"/api/discovery/config-libraries/{library.id}/", data=data)
        updated = DiscoveryConfigLibrary.model_validate(response.json())
        library.is_valid = updated.is_valid
        library.validation_error = updated.validation_error
        library.usage_count = updated.usage_count
        library.modified = updated.modified
        logger.debug('Update of discovery config library "%s" successful', library.name)
        return library

    def create_or_update_discovery_config_library(self, library: DiscoveryConfigLibrary) -> DiscoveryConfigLibrary:
        """
        Creates the library, or updates the existing one with the same name in the same project.

        With no `project` set, the client's `default_project` is used, else the server's only active project,
        and `DataMasqueException` is raised when it has no active project or more than one.
        Sets the library's `id` property.

        Raises:
            ValueError: The library's `yaml` is empty or `None`, as it is on a library listed without its YAML.
        """

        require_yaml(
            library.yaml, "save a discovery config library", "discovery config library", "get_discovery_config_library"
        )
        library_id = self._get_discovery_config_library_id_by_name(library.name, self._resolve_project(library.project))
        if library_id is not None:
            library.id = library_id
            return self.update_discovery_config_library(library)

        return self.create_discovery_config_library(library)

    def delete_discovery_config_library_by_id_if_exists(
        self, library_id: DiscoveryConfigLibraryId, *, force: bool = False
    ) -> None:
        """
        Deletes the discovery config library with the given ID.

        No-op if the library does not exist.

        If the library is imported by any discovery configs,
        the server will return 409 Conflict unless `force=True` is passed.
        """

        params = {"force": "true"} if force else None
        self._delete_if_exists(f"/api/discovery/config-libraries/{library_id}/", params=params)

    def delete_discovery_config_library_by_name_if_exists(
        self, name: str, project: ProjectIdentifier, *, force: bool = False
    ) -> None:
        """
        Deletes the discovery config library with the given name in the given project.

        `project` is a `Project`, its `ProjectId` or its `<id>-<slug>` form.
        No-op if no such library exists.
        """

        library_id = self._get_discovery_config_library_id_by_name(name, unwrap_project_id(project))
        if library_id is not None:
            self.delete_discovery_config_library_by_id_if_exists(library_id, force=force)
