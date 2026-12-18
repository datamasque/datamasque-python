import logging
from typing import Iterator, Optional

from requests import Response

from datamasque.client.base import BaseClient
from datamasque.client.exceptions import ProjectDeleteConflictError
from datamasque.client.models.project import (
    Project,
    ProjectCreateRequest,
    ProjectDeleteCheck,
    ProjectDeleteConflict,
    ProjectIdentifier,
    ProjectUpdateRequest,
    unwrap_project_id,
)

logger = logging.getLogger(__name__)


def _get_conflicts(response: Response) -> list[ProjectDeleteConflict]:
    """
    Returns the conflicts in a delete check or a refused delete.

    A refusal that gives its reason only in the message has no `conflicts`, which gives an empty list.
    """
    return [ProjectDeleteConflict.model_validate(conflict) for conflict in response.json().get("conflicts", [])]


def _get_delete_params(destination: Optional[ProjectIdentifier], delete_resources: bool) -> dict[str, object]:
    """
    Returns the query parameters that tell the server what to do with the resources of a project being deleted.

    Raises:
        ValueError: both a destination and `delete_resources` are given, or neither.
    """
    if (destination is None) != delete_resources:
        raise ValueError("Specify either a destination project or `delete_resources=True`, and not both.")

    if destination is None:
        return {"resources": "delete"}

    return {"destination": unwrap_project_id(destination)}


class ProjectClient(BaseClient):
    """Project API methods. Mixed into `DataMasqueClient`."""

    def iter_projects(self, *, include_archived: bool = False) -> Iterator[Project]:
        """
        Lazily iterate projects via the paginated endpoint.

        Archived projects are skipped unless `include_archived` is set.
        """

        params = {"include_archived": "true"} if include_archived else None
        return self._iter_paginated("/api/projects/", model=Project, params=params)

    def list_projects(self, *, include_archived: bool = False) -> list[Project]:
        """
        Lists projects.

        Archived projects are left out unless `include_archived` is set.
        """

        return list(self.iter_projects(include_archived=include_archived))

    def get_project(self, project: ProjectIdentifier) -> Project:
        """
        Retrieves a single project, given as a `Project`, its `ProjectId` or its `<id>-<slug>` form.

        Archived projects can be retrieved too.
        """

        response = self.make_request("GET", f"/api/projects/{unwrap_project_id(project)}/")
        return Project.model_validate(response.json())

    def create_project(self, request: ProjectCreateRequest) -> Project:
        """
        Creates a new project on the server, and returns it as the server stored it.

        Raises:
            DataMasqueApiError: the server rejects the name (see `ProjectCreateRequest`), or any other non-2xx response.
        """

        data = request.model_dump(mode="json")
        response = self.make_request("POST", "/api/projects/", data=data)
        project = Project.model_validate(response.json())
        logger.info('Creation of project "%s" successful', project.name)
        return project

    def update_project(self, project: ProjectIdentifier, request: ProjectUpdateRequest) -> Project:
        """
        Renames a project or changes its description, and returns the updated project.

        Only admin users can, and API tokens cannot.
        Renaming invalidates rulesets, discovery configs and generator configs that import a library of the project
        by the old project name. Imports without a project name stay valid.
        It also moves the project's seed and credential files, keeping connections working.
        Seed and table references in rulesets that name the old project are not rewritten.

        Raises:
            DataMasqueApiError: the server rejects the name (see `ProjectCreateRequest`),
                a file already exists where one of the project's files would move,
                the project does not exist or is deleted, or any other non-2xx response.
        """

        project_id = unwrap_project_id(project)
        data = request.model_dump(mode="json", exclude_none=True)
        response = self.make_request("PATCH", f"/api/projects/{project_id}/", data=data)
        updated_project = Project.model_validate(response.json())
        logger.info("Update of project %s successful", project_id)
        return updated_project

    def get_project_delete_check(
        self,
        project: ProjectIdentifier,
        destination: Optional[ProjectIdentifier] = None,
        *,
        delete_resources: bool = False,
    ) -> ProjectDeleteCheck:
        """
        Checks whether `delete_project` can delete the project, and counts its resources, without deleting it.

        Give either a destination, to check moving the project's resources to it,
        or `delete_resources=True`, to check deleting the resources with the project.
        The result has the conflicts, and the number of resources that the delete would move or delete.

        No conflicts means `delete_project` can delete the project with the same arguments,
        unless the resources change first.
        A resource created after the check is moved or deleted too;
        with `delete_resources=True`, pass the result's `resources_token` to `delete_project`
        to have the server refuse instead.

        With `delete_resources=True`, the check can change a run.
        A run on one of the project's connections that has stopped but still shows as in progress
        gets its final status, failed or cancelled, as it does when the run is retrieved,
        so that run is not reported as in progress.

        Raises:
            ValueError: both a destination and `delete_resources=True` are given, or neither.
            DataMasqueApiError: the destination does not exist, is deleted, or is the project;
                the project does not exist, is already deleted, or is the only project that is not deleted;
                or any other non-2xx response.
        """

        response = self.make_request(
            "GET",
            f"/api/projects/{unwrap_project_id(project)}/delete-check/",
            params=_get_delete_params(destination, delete_resources),
        )
        return ProjectDeleteCheck.model_validate(response.json())

    def get_project_delete_conflicts(
        self,
        project: ProjectIdentifier,
        destination: Optional[ProjectIdentifier] = None,
        *,
        delete_resources: bool = False,
    ) -> list[ProjectDeleteConflict]:
        """
        Returns the conflicts that would prevent `delete_project` deleting the project.

        It takes the same arguments as `get_project_delete_check`, and returns only that check's conflicts.
        With `delete_resources=True` it can change a stopped run's status, as that method does.
        An empty list means `delete_project` can delete the project with the same arguments,
        unless the resources change first.

        Raises:
            ValueError: both a destination and `delete_resources=True` are given, or neither.
            DataMasqueApiError: the destination does not exist, is deleted, or is the project;
                the project does not exist, is already deleted, or is the only project that is not deleted;
                or any other non-2xx response.
        """

        return self.get_project_delete_check(project, destination, delete_resources=delete_resources).conflicts

    def delete_project(
        self,
        project: ProjectIdentifier,
        destination: Optional[ProjectIdentifier] = None,
        *,
        delete_resources: bool = False,
        resources_token: Optional[str] = None,
    ) -> None:
        """
        Deletes a project, after moving every resource in it to the destination project or deleting them.

        Give either a destination, to move the resources to it,
        or `delete_resources=True`, to delete the resources with the project.

        With `delete_resources=True`, which cannot be undone:

        - Every resource in the project is deleted as its own delete method deletes it,
          and is no longer listed or usable.
        - Connection filesets, Oracle wallets, Snowflake keys, certificates and seeds are removed with their files.
        - Runs stay with the deleted project.
        - A project with no resources is deleted, and nothing else is.
        - Nothing is pushed to or removed from Git.

        `resources_token` identifies the resources that the caller expects the delete to delete:
        the `resources_token` that `get_project_delete_check` gave.
        When a resource has been added to or deleted from the project since that check, the server refuses,
        so a resource created after the check is not deleted unseen.
        Without it, the server deletes every resource in the project at the time of the call.

        When the resources cannot move or cannot be deleted, the server changes nothing.
        The server refuses to delete the resources
        when a resource of another project, a remote provider or the AI Engine setting uses one of them;
        remove that use first, or move the resources.
        `ProjectDeleteConflictReason` has every reason for a refusal.
        `get_project_delete_check` lists the same conflicts without trying to delete the project.

        Raises:
            ValueError: both a destination and `delete_resources=True` are given, or neither;
                or `resources_token` is given without `delete_resources=True`.
            ProjectDeleteConflictError: the resources cannot move to the destination, or cannot be deleted;
                its `conflicts` says why.
                Its `conflicts` is empty when the server gives the reason only in the message,
                such as when the project's resources are not those of `resources_token`.
            DataMasqueApiError: the destination does not exist, is deleted, or is the project;
                the project does not exist, is already deleted, or is the only project that is not deleted;
                or any other non-2xx response.
        """

        project_id = unwrap_project_id(project)
        params = _get_delete_params(destination, delete_resources)
        if resources_token is not None:
            if not delete_resources:
                raise ValueError("`resources_token` is only accepted with `delete_resources=True`.")

            params["resources_token"] = resources_token

        response = self.make_request(
            "DELETE",
            f"/api/projects/{project_id}/",
            params=params,
            require_status_check=False,
        )
        if response.status_code == 409:
            raise ProjectDeleteConflictError(
                str(response.json()["detail"]),
                response=response,
                conflicts=_get_conflicts(response),
            )

        self._raise_for_status(response)
        logger.info("Deletion of project %s successful", project_id)
