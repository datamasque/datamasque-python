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
from datamasque.client.exceptions import DataMasqueApiError
from datamasque.client.models.license import LicenseInfo, PendingLicense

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
        pytest.param(404, {"error": "No license is pending activation."}, id="none-pending"),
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
