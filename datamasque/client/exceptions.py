import enum
from typing import TYPE_CHECKING

from requests import Response

from datamasque.client.models.project import ProjectDeleteConflict

if TYPE_CHECKING:
    from datamasque.client.models.resource import ResourceMoveConflict


class DataMasqueException(Exception):
    """Generic exception base class."""


class DataMasqueUserError(DataMasqueException):
    """Raised when error occurs during user creation or configuration."""


class DataMasqueApiError(DataMasqueException):
    """
    Raised when the DataMasque server responds to a request with a non-2xx status code.

    The triggering `Response` is always available on the `.response` attribute,
    so callers can inspect the status code, headers, and body for richer error handling.

    502 Bad Gateway responses are raised as `DataMasqueNotReadyError` instead.
    """

    def __init__(self, message: str, *, response: Response) -> None:
        super().__init__(message)
        self.response = response


class FailedToStartError(DataMasqueApiError):
    """
    Raised when `start_masking_run` fails to create the run.

    Inherits `.response` from `DataMasqueApiError`,
    so callers can read the server's status code and error body directly.
    """


class InvalidRulesetError(FailedToStartError):
    """Specific error for when runs fail to start due to having an invalid ruleset."""


class InvalidLibraryError(FailedToStartError):
    """Specific error for when runs fail to start due to having an invalid ruleset library."""


class InvalidDiscoveryConfigError(FailedToStartError):
    """
    Raised when a discovery run fails to start because the referenced config is present but unusable.

    The config exists but is not in a `valid` validation state, or its YAML is rejected when the run starts.
    A config that cannot be found raises `DiscoveryConfigNotFoundError` instead.
    """


class DiscoveryConfigNotFoundError(FailedToStartError):
    """
    Raised when a discovery run references a discovery config that cannot be found.

    The config does not exist or is the wrong type for the run.
    """


class RGConfigNotFoundError(DataMasqueApiError):
    """
    Raised when ruleset generation references an RG config that cannot be found.

    The config does not exist, or has been deleted.
    """


class ProjectDeleteConflictError(DataMasqueApiError):
    """
    Raised when `delete_project` cannot move the project's resources to the destination project, or cannot delete them.

    The server deletes and moves nothing in this case.

    Attributes:
        conflicts: Every reason the resources cannot move or cannot be deleted.
            Empty when the server gives the reason only in the message,
            such as when the project's resources are not those of `resources_token`.
    """

    def __init__(self, message: str, *, response: Response, conflicts: list[ProjectDeleteConflict]) -> None:
        super().__init__(message, response=response)
        self.conflicts = conflicts


class ResourceMoveConflictError(DataMasqueApiError):
    """
    Raised when `move_resources` finds a conflict.

    The server moves nothing in this case.

    Attributes:
        conflicts: Every resource that stopped the move, and why.
    """

    def __init__(self, message: str, *, response: Response, conflicts: "list[ResourceMoveConflict]") -> None:
        super().__init__(message, response=response)
        self.conflicts = conflicts


class InstanceSecretLinkErrorCode(enum.Enum):
    """Why a step of instance secret linking failed."""

    malformed_code = "malformed_code"
    """The code is not a valid link code."""
    newer_link_format = "newer_link_format"
    """The code was created by a newer version of DataMasque."""
    older_link_format = "older_link_format"
    """The code was created by an older version of DataMasque. Upgrade the other DataMasque instance."""
    wrong_code_kind = "wrong_code_kind"
    """A response code was given where a request code was expected, or the other way round."""
    invalid_public_key = "invalid_public_key"
    """The request code contains a key that is not valid."""
    own_request = "own_request"
    """The linking request was sent to the same DataMasque instance that generated it."""
    request_expired = "request_expired"
    """The request code has expired. Create a new request code."""
    request_created_in_future = "request_created_in_future"
    """The request code has a creation time in the future. Check the clocks of both DataMasque instances."""
    unknown_request = "unknown_request"
    """The request that matches the response code was not found."""
    request_mismatch = "request_mismatch"
    """The response code does not match the request, so it may have been changed. Create a new request code."""
    unseal_failed = "unseal_failed"
    """The instance secret in the response code could not be opened."""
    invalid_secret = "invalid_secret"
    """The response code contains an invalid instance secret."""
    same_secret = "same_secret"
    """This DataMasque instance already has the same instance secret as the other DataMasque instance."""
    active_runs = "active_runs"
    """Runs are in progress. Cancel them or wait for them to finish."""
    verification_stale = "verification_stale"
    """The instance secret changed or was shared since the response code was verified. Verify the response again."""
    host_header_too_long = "host_header_too_long"
    """The hostname used to access DataMasque is longer than 253 characters, the longest that DNS allows."""
    insecure_instance_secret = "insecure_instance_secret"
    """The instance secret is too short, or contains invalid characters. Rotate it, then try again."""


class InstanceSecretLinkError(DataMasqueApiError):
    """
    Raised when a step of instance secret linking fails, for example because a code has expired.

    The reason is on the `.code` attribute, and the message says what to do next.
    """

    def __init__(self, message: str, *, code: InstanceSecretLinkErrorCode, response: Response) -> None:
        super().__init__(message, response=response)
        self.code = code


class LicenseActivationErrorCode(enum.Enum):
    """Why a step of license activation failed."""

    no_pending_license = "no_pending_license"
    """
    No license is pending activation. Upload a license that requires activation.

    From `activate_license`, this can also mean that an earlier call has already activated the license.
    Compare the `uuid` from `get_current_license_info` with the `uuid` of the `PendingLicense`
    that `upload_license_file` returned.
    If they match and `is_activated` is `True`, the license is already activated.
    """
    invalid_pending_license = "invalid_pending_license"
    """The license pending activation is invalid; the message says why. Abandon it, then upload a valid license."""
    environment_unreadable = "environment_unreadable"
    """The server cannot read the identity of its platform; the message says why."""
    host_header_too_long = "host_header_too_long"
    """
    The hostname used to access DataMasque is longer than 253 characters, the longest that DNS allows.

    For this client, that is the host in its base URL.
    Connect through a hostname of at most 253 characters, then try again.
    """
    malformed_code = "malformed_code"
    """
    The code is not a valid activation response code.
    Copy the whole response code from the DataMasque Portal, then try again.
    """
    newer_activation_format = "newer_activation_format"
    """The response code was created for a newer version of DataMasque. Upgrade DataMasque, then try again."""
    wrong_code_kind = "wrong_code_kind"
    """
    The code is an activation request code.
    Pass the response code that the DataMasque Portal returns for it instead.
    """
    wrong_deployment = "wrong_deployment"
    """
    The response code was issued for another deployment,
    or for a request code that this deployment has since replaced,
    for example because the pending license was replaced or DataMasque restarted.
    Get a new request code with `get_license_activation_request`, activate it in the DataMasque Portal,
    then try again with the new response code.
    Activating again from the same deployment uses no further purchased deployment.
    """
    bad_signature = "bad_signature"
    """
    The response code was not signed for the pending license,
    for example because it was altered after the DataMasque Portal issued it.
    Copy the whole response code from the DataMasque Portal again, then try again.
    """
    usage_data_corrupted = "usage_data_corrupted"
    """
    The usage data of the license that the pending license replaces is corrupted.
    Contact support@datamasque.com.
    """


class LicenseActivationError(DataMasqueApiError):
    """
    Raised when a step of license activation fails, for example because no license is pending activation.

    The reason is on the `.code` attribute, and the message says what to do next.
    """

    def __init__(self, message: str, *, code: LicenseActivationErrorCode, response: Response) -> None:
        super().__init__(message, response=response)
        self.code = code


class DataMasqueTransportError(DataMasqueException):
    """
    Raised when a request to the DataMasque server fails before any response is received.

    Covers connection refused, timeout, DNS failure, SSL handshake failure,
    and similar transport-layer errors.
    The originating `requests` exception is chained via `__cause__`.
    """


class DataMasqueNotReadyError(DataMasqueException):
    """Raised when the DataMasque server is not healthy, normally because it is still starting up."""


class AsyncRulesetGenerationInProgressError(DataMasqueException):
    """Raised when attempting to retrieve results from a ruleset generation request that has not yet completed."""


class DataMasqueIfmError(DataMasqueException):
    """Generic base exception for IFM (in-flight masking) client errors."""


class IfmAuthError(DataMasqueIfmError):
    """Raised when the IFM client cannot obtain or refresh a JWT (e.g. invalid credentials, missing scope)."""


class SpcsGatewayAuthError(DataMasqueException):
    """
    Raised when a Snowflake SPCS app gateway rejects the configured `spcs_pat`.

    The message includes the Snowflake-provided detail, request id,
    and a hint at the likely cause
    (for example an expired token, or a network policy that excludes your IP).

    Deliberately a direct subclass of `DataMasqueException` rather than
    `DataMasqueApiError`:
    the client's 401 re-authenticate-and-retry path keys off `DataMasqueApiError`,
    so keeping this outside that subtree
    ensures a gateway rejection aborts immediately instead of looping.
    """


class RunNotCancellableError(DataMasqueUserError):
    """
    Raised when `cancel_run` is called against a run that is no longer eligible for cancellation.

    Typically this happens when the run is already finished, failed, or in the cancelling state itself.
    """
