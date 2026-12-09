"""Typed response shapes for the license endpoints."""

from datetime import date, datetime, time
from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, field_validator


class SwitchableLicenseMetadata(BaseModel):
    """Metadata for switchable license management (AWS Marketplace, etc.)."""

    model_config = ConfigDict(extra="allow")

    can_switch_license_source: Optional[bool] = None
    license_source: Optional[str] = None
    license_select_time: Optional[datetime] = None
    aws_account_number: Optional[str] = None
    last_checkout_success_time: Optional[datetime] = None
    last_checkout_success_type: Optional[str] = None
    last_checkout_error: Optional[str] = None
    last_checkout_license_arn: Optional[str] = None
    last_checkout_product_name: Optional[str] = None
    last_checkout_contract_expiry: Optional[datetime] = None
    last_checkout_agreement_id: Optional[str] = None
    last_checkout_agreement_url: Optional[str] = None
    checkout_mode: Optional[str] = None
    selected_product_sku: Optional[str] = None
    allow_fallback: Optional[bool] = None
    last_checkout_success_license_count: Optional[int] = None
    iam_role_arn: Optional[str] = None


class LicenseInfo(BaseModel):
    """
    The license in effect on the server.

    Returned by `GET /api/license/`, by `upload_license_file` and by `activate_license`.

    Core fields (`uuid`, `name`, `type`, `is_expired`, `uploadable`)
    are always present in the server response.
    Other fields vary by license type and server version.
    """

    model_config = ConfigDict(extra="allow")

    uuid: str
    name: str
    type: str
    is_expired: bool
    uploadable: bool
    version: Optional[str] = None
    raw_type: Optional[str] = None
    expiry_date: Optional[datetime] = None
    """
    Midnight on the expiry date when the server sends only a date, such as `2027-12-01`.
    `None` when the license does not expire.
    """
    quota_tb: Optional[float] = None
    maximum_node_count: Optional[int] = None
    row_limit: Optional[int] = None
    platform_name: Optional[str] = None
    platform_code: Optional[str] = None
    days_until_expiry: Optional[int] = None
    is_contract_product: Optional[bool] = None
    contract_license_type: Optional[str] = None
    switchable_license_metadata: Optional[SwitchableLicenseMetadata] = None
    requires_activation: Optional[bool] = None
    """
    `True` when the license cannot mask until this deployment has activated it.
    `None` on a server without license activation.
    A license with `requires_activation` `True` and `is_activated` `False` cannot mask;
    other checks, such as expiry, also apply.
    """
    is_activated: Optional[bool] = None
    """
    `True` when this deployment has a verified activation.
    Always `False` when `requires_activation` is `False`,
    and `None` on a server without license activation.
    """

    @field_validator("expiry_date", mode="before")
    @classmethod
    def _widen_date_to_datetime(cls, value: Any) -> Any:
        """Reads a date-only expiry as midnight, which older pydantic versions refuse for a `datetime` field."""
        if isinstance(value, str) and len(value) == len("YYYY-MM-DD"):
            value = date.fromisoformat(value)
        if isinstance(value, date) and not isinstance(value, datetime):
            return datetime.combine(value, time())
        return value


class PendingLicense(BaseModel):
    """
    A license that requires activation, uploaded but not yet activated.

    The server keeps the previous license in effect while this one is pending,
    and the pending license grants nothing until it is activated.

    To activate it, call `get_license_activation_request`
    and paste its `request_code` into the activation page of the DataMasque Portal.
    Then pass the response code that the Portal returns to `activate_license`.
    Until the license is activated, `get_current_license_info` returns the previous license.
    `abandon_pending_license` removes the pending license instead.
    """

    model_config = ConfigDict(extra="allow")

    uuid: str
    name: str
    type: str
    """The license type the server applies, such as `foundation`."""
    raw_type: str
    """The license type as written in the license file, such as `FOUNDATION`."""
    platform_name: str
    """The platform the license is issued for, such as `Docker` or `AWS Marketplace BYOL`."""
    start_date: date
    expiry_date: Optional[date] = None
    """`None` when the license does not expire."""


class LicenseActivationRequestCode(BaseModel):
    """
    The activation request code for the license that is pending activation.

    Paste `request_code` into the activation page of the DataMasque Portal,
    then pass the response code that the Portal returns to `activate_license`.
    The server returns the same code until the pending license is abandoned or replaced,
    the platform identity of the DataMasque instance changes,
    or DataMasque restarts.
    """

    model_config = ConfigDict(extra="allow")

    request_code: str
    """The code to paste into the activation page of the DataMasque Portal, starting with `DMACT1.REQ.`."""
    environment_fingerprint: Optional[str]
    """
    The identity of the platform the DataMasque instance runs on.
    On EC2 it is the instance ID, such as `ec2:i-0123456789abcdef0`.
    `None` on a platform with no identity that DataMasque supports,
    such as a virtual machine or Docker host outside of a cloud platform.
    """
    created_at: datetime
    """
    When the server created this request.
    It changes only when the server creates a new request, as described above.
    """
