import enum
from typing import Any, NewType, Optional

from pydantic import Field

from datamasque.client.models.git import GitTrackedEntity
from datamasque.client.models.status import ValidationErrorDetails, ValidationStatus

RulesetId = NewType("RulesetId", str)


def unwrap_ruleset_id(value: Any) -> Any:
    """
    Coerce a `Ruleset` to its `id`; pass other values through unchanged.

    Used by request-model validators that accept either a `RulesetId`
    or a full `Ruleset` for user convenience.
    Raises `ValueError` if the ruleset has no `id`
    (i.e. the caller hasn't yet created it on the server).
    """

    if isinstance(value, Ruleset):
        if value.id is None:
            raise ValueError("Ruleset has not been created yet (id is None)")
        return value.id

    return value


class RulesetType(enum.Enum):
    """Ruleset type (database masking or file masking)."""

    file = "file"
    database = "database"


class Ruleset(GitTrackedEntity):
    """Represents a ruleset."""

    name: str
    project: Optional[str] = None
    """
    The project it belongs to: the `<id>-<slug>` reference a GET returns, such as `Project.reference`,
    or the project's ID as a string.
    Left as `None`, a create goes into the client's `default_project`, else the server's default project.
    """
    yaml: Optional[str] = Field(default=None, alias="config_yaml")
    """`None` on a ruleset listed without its YAML, such as by `list_rulesets_using_library`."""
    ruleset_type: RulesetType = Field(default=RulesetType.database, alias="mask_type")

    # Server-populated read-only fields, excluded from request bodies.
    id: Optional[RulesetId] = Field(default=None, exclude=True)
    is_valid: Optional[ValidationStatus] = Field(default=None, exclude=True)
    validation_errors: list[ValidationErrorDetails] = Field(default_factory=list, exclude=True)
    """Validation errors surfaced by the server; empty when valid."""
    unlicensed_feature_warnings: Optional[list[str]] = Field(default=None, exclude=True)
    """
    At most one sentence, naming every feature the ruleset uses that the server's license does not allow.
    Empty when the ruleset needs nothing its license withholds,
    and `None` when the server does not know which features the ruleset uses, for example before it has passed
    validation. `None` is not the same as having no warnings.
    """
