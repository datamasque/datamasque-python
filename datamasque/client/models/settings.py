"""Typed shapes for the SMTP settings in `GET` and `PATCH /api/settings/`."""

from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field


class SmtpSettings(BaseModel):
    """
    The SMTP settings that `GET /api/settings/` returns.

    DataMasque treats SMTP as not configured while `email_host` is blank.
    The server never returns the password: `has_password` says whether one is set.
    """

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    sender: str = Field(alias="SENDER")
    email_host: str = Field(alias="EMAIL_HOST")
    email_port: Optional[int] = Field(alias="EMAIL_PORT")
    email_host_user: str = Field(alias="EMAIL_HOST_USER")
    email_tls_ssl: str = Field(alias="EMAIL_TLS_SSL")
    """`""` for no encryption, `"SSL"` or `"TLS"`."""
    has_password: bool


class SmtpSettingsUpdateRequest(BaseModel):
    """
    Request body for an SMTP update through `PATCH /api/settings/`.

    A field left as `None` is not sent, so the server keeps its current value.
    The one exception is `email_port`: set to `None`, it is sent as `null`, which resets the port to the server default, 25.
    When `email_tls_ssl` is sent as `""`, the server also clears the username and password.
    """

    model_config = ConfigDict(extra="forbid", populate_by_name=True, validate_assignment=True)

    sender: Optional[str] = Field(default=None, serialization_alias="SENDER")
    email_host: Optional[str] = Field(default=None, serialization_alias="EMAIL_HOST")
    email_port: Optional[int] = Field(default=None, serialization_alias="EMAIL_PORT")
    email_host_user: Optional[str] = Field(default=None, serialization_alias="EMAIL_HOST_USER")
    email_host_password: Optional[str] = Field(default=None, repr=False, serialization_alias="EMAIL_HOST_PASSWORD")
    email_tls_ssl: Optional[Literal["", "SSL", "TLS"]] = Field(default=None, serialization_alias="EMAIL_TLS_SSL")
