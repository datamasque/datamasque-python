"""Tests for `LicenseClient`."""

import uuid
from io import StringIO
from pathlib import Path
from unittest.mock import mock_open, patch

import pytest
import requests_mock

from datamasque.client import DataMasqueClient
from datamasque.client.exceptions import DataMasqueApiError
from datamasque.client.models.license import LicenseInfo, PendingLicense

INSTALLED_LICENSE_JSON = {
    "uuid": "0f6f2c1e-9a53-4b8e-8d0c-2f1d6f0f8a11",
    "name": "Test License",
    "type": "enterprise",
    "is_expired": False,
    "uploadable": True,
    "requires_activation": False,
    "is_activated": False,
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


def test_upload_license_file_returns_installed_license(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m_request:
        m_request.post("http://test-server/api/license-upload/", json=INSTALLED_UPLOAD_JSON, status_code=200)
        result = client.upload_license_file(StringIO("license content"))

    assert isinstance(result, LicenseInfo)
    assert result.uuid == INSTALLED_LICENSE_JSON["uuid"]


def test_upload_license_file_returns_pending_license(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m_request:
        m_request.post("http://test-server/api/license-upload/", json=PENDING_LICENSE_JSON, status_code=200)
        result = client.upload_license_file(StringIO("license content"))

    assert isinstance(result, PendingLicense)
    assert result.uuid == PENDING_LICENSE_JSON["uuid"]


def test_upload_license_file_on_server_without_upload_status(client: DataMasqueClient) -> None:
    """A server without pending licenses sends the license with no `status`, and has installed it."""
    with requests_mock.Mocker() as m_request:
        m_request.post("http://test-server/api/license-upload/", json=INSTALLED_LICENSE_JSON, status_code=200)
        result = client.upload_license_file(StringIO("license content"))

    assert isinstance(result, LicenseInfo)


def test_abandon_pending_license(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m_request:
        m_request.delete("http://test-server/api/license/pending/", status_code=204)
        client.abandon_pending_license()

    assert m_request.call_count == 1
    assert m_request.request_history[0].method == "DELETE"


def test_abandon_pending_license_when_none_pending(client: DataMasqueClient) -> None:
    with requests_mock.Mocker() as m_request:
        m_request.delete(
            "http://test-server/api/license/pending/",
            json={"error": "No license is pending activation."},
            status_code=404,
        )
        with pytest.raises(DataMasqueApiError) as exc_info:
            client.abandon_pending_license()

    assert exc_info.value.response.status_code == 404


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


def test_get_current_license_info_activation_fields(client: DataMasqueClient) -> None:
    """The activation fields are declared under the names the server sends, so none land in the extras."""
    license_data = {**INSTALLED_LICENSE_JSON, "requires_activation": True, "is_activated": True}
    with requests_mock.Mocker() as m:
        m.get("http://test-server/api/license/", json=license_data, status_code=200)
        result = client.get_current_license_info()

    assert result.requires_activation is True
    assert result.is_activated is True
    assert result.model_extra == {}
