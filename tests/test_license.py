"""Tests for `LicenseClient`."""

import uuid
from datetime import date, datetime
from io import StringIO
from pathlib import Path
from typing import Any, Optional
from unittest.mock import mock_open, patch

import pytest
import requests_mock
from pydantic import BaseModel

from datamasque.client import DataMasqueClient
from datamasque.client.exceptions import (
    DataMasqueApiError,
    LicenseActivationError,
    LicenseActivationErrorCode,
)
from datamasque.client.models.license import LicenseActivationRequestCode, LicenseInfo, PendingLicense

INSTALLED_LICENSE_JSON = {
    "uuid": "0f6f2c1e-9a53-4b8e-8d0c-2f1d6f0f8a11",
    "name": "Test License",
    "type": "enterprise",
    "is_expired": False,
    "uploadable": True,
    "expiry_date": "2027-12-01",
    "requires_activation": False,
    "is_activated": False,
}

# What a server without license activation sends: no `requires_activation` or `is_activated`.
LEGACY_LICENSE_JSON = {
    key: value for key, value in INSTALLED_LICENSE_JSON.items() if key not in {"requires_activation", "is_activated"}
}

PENDING_LICENSE_JSON = {
    "uuid": "6b1f4d2a-3c7e-4f19-a0b5-9e8d7c6b5a42",
    "name": "Test License",
    "type": "foundation",
    "raw_type": "FOUNDATION",
    "platform_name": "Docker",
    "start_date": "2026-12-01",
    "expiry_date": "2027-12-01",
    "status": "pending",
}

# What `POST /api/license-upload/` sends for an installed license: the license plus its upload `status`.
INSTALLED_UPLOAD_JSON = {**INSTALLED_LICENSE_JSON, "status": "installed"}


def test_upload_license_file(client):
    with patch("datamasque.client.base.open", mock_open(read_data=b"license content")) as m_open:
        with requests_mock.Mocker() as m_request:
            m_request.post("http://test-server/api/license-upload/", json=INSTALLED_UPLOAD_JSON, status_code=200)
            client.upload_license_file(Path("path/to/test_license_file"))

    m_open.assert_called_once_with(Path("path/to/test_license_file"), "rb")
    assert "Content-Type: application/octet-stream" in m_request.request_history[0].text
    assert "license content" in m_request.request_history[0].text


def test_upload_license_file_stringio(client):
    with requests_mock.Mocker() as m_request:
        m_request.post("http://test-server/api/license-upload/", json=INSTALLED_UPLOAD_JSON, status_code=200)
        client.upload_license_file(StringIO("license content"))

    assert "Content-Type: application/octet-stream" in m_request.request_history[0].text
    assert "license content" in m_request.request_history[0].text


@pytest.mark.parametrize(
    ("response_json", "expected_class", "expected_fields"),
    [
        pytest.param(
            INSTALLED_UPLOAD_JSON,
            LicenseInfo,
            {
                "uuid": INSTALLED_LICENSE_JSON["uuid"],
                "expiry_date": datetime(2027, 12, 1),
                "requires_activation": False,
                "is_activated": False,
            },
            id="installed",
        ),
        pytest.param(
            PENDING_LICENSE_JSON,
            PendingLicense,
            {
                "uuid": PENDING_LICENSE_JSON["uuid"],
                "raw_type": "FOUNDATION",
                "platform_name": "Docker",
                "start_date": date(2026, 12, 1),
                "expiry_date": date(2027, 12, 1),
            },
            id="pending",
        ),
        pytest.param(
            {**PENDING_LICENSE_JSON, "expiry_date": None},
            PendingLicense,
            {"uuid": PENDING_LICENSE_JSON["uuid"], "expiry_date": None},
            id="pending-without-expiry",
        ),
        # A server without pending licenses sends no `status`, and has installed the license.
        pytest.param(
            LEGACY_LICENSE_JSON,
            LicenseInfo,
            {
                "uuid": INSTALLED_LICENSE_JSON["uuid"],
                "expiry_date": datetime(2027, 12, 1),
                "requires_activation": None,
                "is_activated": None,
            },
            id="legacy-server",
        ),
    ],
)
def test_upload_license_file_returns_license_for_upload_status(
    client: DataMasqueClient,
    response_json: dict[str, Any],
    expected_class: type[BaseModel],
    expected_fields: dict[str, Any],
) -> None:
    with requests_mock.Mocker() as m_request:
        m_request.post("http://test-server/api/license-upload/", json=response_json, status_code=200)
        result = client.upload_license_file(StringIO("license content"))

    assert type(result) is expected_class
    assert result.model_dump(include=set(expected_fields)) == expected_fields


def test_abandon_pending_license_sends_delete(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m_request:
        m_request.delete("http://test-server/api/license/pending/", status_code=204)
        client.abandon_pending_license()

    assert m_request.call_count == 1
    assert m_request.request_history[0].method == "DELETE"


@pytest.mark.parametrize(
    ("status_code", "response_json"),
    [
        # The client re-authenticates once on a 401, so this case sees the retry rejected too.
        pytest.param(401, {"detail": "Authentication credentials were not provided."}, id="unauthenticated"),
        pytest.param(403, {"detail": "You do not have permission to perform this action."}, id="forbidden"),
        pytest.param(404, {"detail": "Not found."}, id="server-predates"),
    ],
)
def test_abandon_pending_license_raises_api_error_with_server_response(
    client: DataMasqueClient, status_code: int, response_json: dict[str, str]
) -> None:
    with requests_mock.Mocker() as m_request:
        m_request.post("http://test-server/api/auth/token/login/", json={"key": "k"}, status_code=200)
        m_request.delete("http://test-server/api/license/pending/", json=response_json, status_code=status_code)
        with pytest.raises(DataMasqueApiError) as exc_info:
            client.abandon_pending_license()

    assert exc_info.value.response.status_code == status_code
    assert exc_info.value.response.json() == response_json


def test_get_current_license_info(client):
    license_data = {
        "uuid": str(uuid.uuid4()),
        "name": "Test License",
        "type": "enterprise",
        "is_expired": False,
        "uploadable": True,
    }
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/license/", json=license_data, status_code=200)
        result = client.get_current_license_info()

    assert isinstance(result, LicenseInfo)
    assert result.uuid == license_data["uuid"]
    assert result.name == "Test License"


@pytest.mark.parametrize(
    ("response_json", "expected_requires_activation", "expected_is_activated"),
    [
        pytest.param(
            {**INSTALLED_LICENSE_JSON, "requires_activation": True, "is_activated": True}, True, True, id="activated"
        ),
        pytest.param(LEGACY_LICENSE_JSON, None, None, id="legacy-server"),
    ],
)
def test_get_current_license_info_reads_activation_fields(
    client: DataMasqueClient,
    response_json: dict[str, Any],
    expected_requires_activation: Optional[bool],
    expected_is_activated: Optional[bool],
) -> None:
    """The activation fields are declared under the names the server sends, so none land in the extras."""
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/license/", json=response_json, status_code=200)
        result = client.get_current_license_info()

    assert result.requires_activation is expected_requires_activation
    assert result.is_activated is expected_is_activated
    assert result.model_extra == {}


ACTIVATION_REQUEST_URL = "http://test-server/api/license/activation/request/"


@pytest.mark.parametrize("environment_fingerprint", ["ec2:i-0123456789abcdef0", None])
def test_get_license_activation_request(client: DataMasqueClient, environment_fingerprint: Optional[str]) -> None:
    response_json = {
        "request_code": "DMACT1.REQ.eyJob3N0bmFtZSI6InRlc3RzZXJ2ZXIifQ.0a1b2c3d",
        "environment_fingerprint": environment_fingerprint,
        "created_at": "2026-12-07T04:00:00Z",
    }
    with requests_mock.Mocker() as m_request:
        m_request.get(ACTIVATION_REQUEST_URL, json=response_json, status_code=200)
        result = client.get_license_activation_request()

    assert isinstance(result, LicenseActivationRequestCode)
    assert result.request_code == response_json["request_code"]
    assert result.environment_fingerprint == environment_fingerprint
    assert result.created_at == datetime.fromisoformat("2026-12-07T04:00:00+00:00")
    assert result.model_extra == {}


@pytest.mark.parametrize("error_code", [code.value for code in LicenseActivationErrorCode])
def test_get_license_activation_request_raises_license_activation_error_for_an_activation_error(
    client: DataMasqueClient, error_code: str
) -> None:
    message = "DataMasque cannot create an activation request code."
    response_json = {"code": error_code, "message": message}
    with requests_mock.Mocker() as m_request:
        m_request.get(ACTIVATION_REQUEST_URL, json=response_json, status_code=400)
        with pytest.raises(LicenseActivationError, match=message) as exc_info:
            client.get_license_activation_request()

    assert exc_info.value.code is LicenseActivationErrorCode(error_code)
    assert exc_info.value.response.json() == response_json


@pytest.mark.parametrize(
    ("status_code", "response_json"),
    [
        pytest.param(400, {"code": "from_a_newer_server", "message": "Something new."}, id="unknown-code"),
        pytest.param(400, {"code": "no_pending_license"}, id="no-message"),
        pytest.param(400, ["no_pending_license"], id="list-body"),
        pytest.param(403, {"detail": "You do not have permission to perform this action."}, id="forbidden"),
        pytest.param(404, {"detail": "Not found."}, id="server-predates-activation"),
    ],
)
def test_get_license_activation_request_raises_api_error_for_another_failure(
    client: DataMasqueClient, status_code: int, response_json: Any
) -> None:
    with requests_mock.Mocker() as m_request:
        m_request.get(ACTIVATION_REQUEST_URL, json=response_json, status_code=status_code)
        with pytest.raises(DataMasqueApiError) as exc_info:
            client.get_license_activation_request()

    assert not isinstance(exc_info.value, LicenseActivationError)
    assert exc_info.value.response.status_code == status_code
    assert exc_info.value.response.json() == response_json


def test_get_license_activation_request_raises_api_error_for_a_400_that_is_not_json(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m_request:
        m_request.get(ACTIVATION_REQUEST_URL, text="Bad Request", status_code=400)
        with pytest.raises(DataMasqueApiError) as exc_info:
            client.get_license_activation_request()

    assert not isinstance(exc_info.value, LicenseActivationError)
    assert exc_info.value.response.status_code == 400


ACTIVATION_RESPONSE_URL = "http://test-server/api/license/activation/response/"
RESPONSE_CODE = "DMACT1.RES.eyJhY3RpdmF0aW9uX2lkIjoiYTEifQ.9f8e7d6c"
ACTIVATED_LICENSE_JSON = {**INSTALLED_LICENSE_JSON, "requires_activation": True, "is_activated": True}


def test_activate_license_posts_response_code_and_returns_installed_license(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m_request:
        m_request.post(ACTIVATION_RESPONSE_URL, json=ACTIVATED_LICENSE_JSON, status_code=200)
        result = client.activate_license(RESPONSE_CODE)

    assert m_request.request_history[0].json() == {"response_code": RESPONSE_CODE}
    assert isinstance(result, LicenseInfo)
    assert result.uuid == ACTIVATED_LICENSE_JSON["uuid"]
    assert result.requires_activation is True
    assert result.is_activated is True


def test_activate_license_refuses_an_empty_response_code(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m_request:
        with pytest.raises(ValueError, match="`response_code` must not be empty."):
            client.activate_license("")

    assert m_request.call_count == 0


@pytest.mark.parametrize(
    "error_code",
    [
        LicenseActivationErrorCode.no_pending_license,
        LicenseActivationErrorCode.invalid_pending_license,
        LicenseActivationErrorCode.wrong_deployment,
        LicenseActivationErrorCode.bad_signature,
    ],
)
def test_activate_license_raises_license_activation_error_for_an_activation_error(
    client: DataMasqueClient, error_code: LicenseActivationErrorCode
) -> None:
    message = "DataMasque refused the activation response code."
    response_json = {"code": error_code.value, "message": message}
    with requests_mock.Mocker() as m_request:
        m_request.post(ACTIVATION_RESPONSE_URL, json=response_json, status_code=400)
        with pytest.raises(LicenseActivationError, match=message) as exc_info:
            client.activate_license(RESPONSE_CODE)

    assert exc_info.value.code is error_code
    assert exc_info.value.response.json() == response_json


@pytest.mark.parametrize(
    ("status_code", "response_json"),
    [
        pytest.param(400, {"code": "from_a_newer_server", "message": "Something new."}, id="unknown-code"),
        pytest.param(400, {"response_code": ["This field is required."]}, id="validation-error"),
        pytest.param(403, {"detail": "You do not have permission to perform this action."}, id="forbidden"),
        pytest.param(404, {"detail": "Not found."}, id="server-predates-activation"),
    ],
)
def test_activate_license_raises_api_error_for_another_failure(
    client: DataMasqueClient, status_code: int, response_json: Any
) -> None:
    with requests_mock.Mocker() as m_request:
        m_request.post(ACTIVATION_RESPONSE_URL, json=response_json, status_code=status_code)
        with pytest.raises(DataMasqueApiError) as exc_info:
            client.activate_license(RESPONSE_CODE)

    assert not isinstance(exc_info.value, LicenseActivationError)
    assert exc_info.value.response.status_code == status_code
    assert exc_info.value.response.json() == response_json
