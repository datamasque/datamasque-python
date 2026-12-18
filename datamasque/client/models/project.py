"""Project models for the DataMasque API."""

from datetime import datetime
from enum import Enum
from typing import NewType, Optional, Union

from pydantic import BaseModel, ConfigDict, field_validator, model_validator

from datamasque.client.models.resource_type import RESOURCE_TYPE_NAME_VALUES, ResourceTypeName

ProjectId = NewType("ProjectId", int)


def drop_namespace(cls: type, data: object) -> object:
    """
    Drops the deprecated `namespace` field that the server still returns on libraries.

    The models allow extra fields, so a kept `namespace` would be sent back on update,
    and the server lets `namespace` override `project`.
    """

    if isinstance(data, dict) and "namespace" in data:
        data = {key: value for key, value in data.items() if key != "namespace"}

    return data


class Project(BaseModel):
    """A project: the top-level grouping that connections, rulesets and other resources belong to."""

    model_config = ConfigDict(extra="allow")

    id: ProjectId
    reference: str
    """The `<id>-<slug>` string other resources use to refer to this project."""
    name: str
    description: str = ""
    created: datetime
    updated: datetime
    has_git_synced_resources: Optional[bool] = None
    """
    Whether any library, discovery config library, ruleset or discovery config in the project
    that is not deleted is synced with git.

    A resource edited since its last push is not counted.
    Only `get_project` sets it; other calls leave it `None`.
    After a rename, a git-synced resource's next push writes a new copy under the new name and the old copy stays.
    DataMasque does not move files in the repository.
    """


# A project, given as a `Project`, its `ProjectId`, or its `<id>-<slug>` form such as a listed resource's `project`.
ProjectIdentifier = Union[ProjectId, Project, str]


def unwrap_project_id(project: ProjectIdentifier) -> ProjectId:
    """
    Return the ID of `project`.

    Raises:
        ValueError: `project` is a string that is not a project reference in the form `<id>-<slug>`.
    """
    if isinstance(project, Project):
        return project.id

    if isinstance(project, str):
        try:
            return ProjectId(int(project.split("-")[0]))
        except ValueError:
            raise ValueError(
                f'"{project}" is not a project ID or reference. '
                "Specify the ID as an integer, or a reference in the form `3-myproject`."
            ) from None

    return project


class ProjectCreateRequest(BaseModel):
    """
    Request body for `POST /api/projects/`.

    A name must not be `.`, start with `DataMasque_`, or contain `/`, `..` or a control character,
    and must differ, ignoring case, from the name of every other active project.
    The server trims leading and trailing whitespace from `name` and `description`.
    """

    model_config = ConfigDict(extra="forbid")

    name: str
    description: str = ""


class ProjectUpdateRequest(BaseModel):
    """
    Request body for `PATCH /api/projects/{id}/`.

    A field left as `None` is not sent, so the server keeps its current value.
    A new `name` follows the rules of `ProjectCreateRequest`.
    """

    model_config = ConfigDict(extra="forbid")

    name: Optional[str] = None
    description: Optional[str] = None


class ProjectDeleteConflictReason(str, Enum):
    """
    Why a project's resources cannot move to the destination project, or be deleted, when the project is deleted.

    A move gives `name_in_use`, `file_exists` or `unexpected_file`.
    A delete of the resources gives `in_use`, `run_in_progress`, `license_restricted` or `unexpected_file`.
    """

    name_in_use = "name_in_use"
    """The destination project already contains a resource of the same type and name."""
    file_exists = "file_exists"
    """The destination project already has a file or directory where the resource's files would move to."""
    unexpected_file = "unexpected_file"
    """The project's directory contains a file or directory that belongs to none of its resources."""
    in_use = "in_use"
    """
    A resource of another project, a remote provider or the AI Engine setting uses the resource,
    so it cannot be deleted.
    A resource that several things use has one `in_use` conflict for each use.
    Only with `delete_resources=True`.
    """
    run_in_progress = "run_in_progress"
    """
    A run that uses the connection is in progress, so the connection cannot be deleted.
    Only with `delete_resources=True`.
    """
    license_restricted = "license_restricted"
    """
    The license does not allow the project's connections to be deleted.
    Only with `delete_resources=True`.
    """


class ProjectDeleteConflict(BaseModel):
    """
    A conflict that prevents a project being deleted.

    It prevents the project's resources moving to the destination project, or being deleted with the project.
    """

    model_config = ConfigDict(extra="allow")

    reason: ProjectDeleteConflictReason
    detail: str
    """A message that describes the conflict."""
    type: Optional[ResourceTypeName] = None
    """
    For `name_in_use` and `file_exists`: the type of the resource that would move.
    For `in_use` and `run_in_progress`: the type of the resource that cannot be deleted.
    `None` for a type this client does not know, which a newer server can report.
    """
    id: Optional[str] = None
    """
    For `name_in_use` and `file_exists`: the ID of the resource that would move.
    For `in_use` and `run_in_progress`: the ID of the resource that cannot be deleted.
    """
    name: Optional[str] = None
    """
    For `name_in_use` and `file_exists`: the name of the resource that would move.
    For `in_use` and `run_in_progress`: the name of the resource that cannot be deleted.
    """
    path: Optional[str] = None
    """For `file_exists` and `unexpected_file`: the path of the file or directory."""

    @field_validator("type", mode="before")
    @classmethod
    def _drop_unknown_type(cls, value: object) -> object:
        return value if value is None or value in RESOURCE_TYPE_NAME_VALUES else None


class ProjectDeleteCheck(BaseModel):
    """What `get_project_delete_check` found: whether a project can be deleted, and which resources it has."""

    model_config = ConfigDict(extra="allow")

    conflicts: list[ProjectDeleteConflict]
    """Every conflict that prevents the delete. Empty when the project can be deleted."""
    resource_counts: Optional[dict[ResourceTypeName, int]] = None
    """
    The number of resources that deleting the project would move or delete, for each resource type.

    Every type is present, with 0 for a type the project has no resources of.
    A type this client does not know, which a newer server can report, is left out.
    `None` when the server predates the field.
    """
    resource_count: Optional[int] = None
    """
    The total number of resources that deleting the project would move or delete.

    It counts every type the server reported, including a type that `resource_counts` leaves out.
    `None` when the server predates `resource_counts`.
    """
    resources_token: Optional[str] = None
    """
    Identifies the resources that were counted.

    It stays the same until a resource is added to or deleted from the project.
    Pass it to `delete_project` with `delete_resources=True`,
    and the server refuses when the project's resources are no longer those that this check counted.
    `None` when the server predates the field.
    """

    @model_validator(mode="before")
    @classmethod
    def _total_and_drop_unknown_types(cls, data: object) -> object:
        if not isinstance(data, dict):
            return data

        counts = data.get("resource_counts")
        if not isinstance(counts, dict):
            return data

        total = sum(count for count in counts.values() if isinstance(count, int))
        known_counts = {
            type_name: count for type_name, count in counts.items() if type_name in RESOURCE_TYPE_NAME_VALUES
        }
        return {"resource_count": total, **data, "resource_counts": known_counts}
