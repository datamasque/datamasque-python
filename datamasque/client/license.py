import logging
from typing import Union

from datamasque.client.base import BaseClient, FileOrContent, UploadFile, read_file_or_content
from datamasque.client.models.license import LicenseInfo, PendingLicense

logger = logging.getLogger(__name__)


class LicenseClient(BaseClient):
    """License management API methods. Mixed into `DataMasqueClient`."""

    def upload_license_file(self, license_file: FileOrContent) -> Union[LicenseInfo, PendingLicense]:
        """
        Uploads a DataMasque license.

        Specify the path to a license (.dmlicense) filename,
        or pass a `StringIO` or `BytesIO` containing the license content.

        Returns the installed license as a `LicenseInfo`.
        A license that requires activation does not replace the installed license:
        the server keeps it pending, and this returns it as a `PendingLicense`.
        """

        license_file_name, content = read_file_or_content(license_file, "license.lic")
        content.seek(0)

        response = self.make_request(
            method="POST",
            path="/api/license-upload/",
            files=[
                UploadFile(
                    field_name="license_file",
                    filename=license_file_name,
                    content=content,
                    content_type="application/octet-stream",
                ),
            ],
        )
        body = response.json()
        # A server without pending licenses sends no `status`, and always installs the license.
        if body.get("status") == "pending":
            logger.info("License uploaded and pending activation.")
            return PendingLicense.model_validate(body)

        logger.info("License upload successful.")
        return LicenseInfo.model_validate(body)

    def get_current_license_info(self) -> LicenseInfo:
        """Returns information about the license currently installed on the server."""

        response = self.make_request("GET", "/api/license/")
        return LicenseInfo.model_validate(response.json())

    def abandon_pending_license(self) -> None:
        """
        Removes the license that is pending activation.

        The license installed before the upload stays in effect.
        Raises `DataMasqueApiError` with status 404 when no license is pending,
        or when the server predates pending licenses.
        """

        self.make_request("DELETE", "/api/license/pending/")
        logger.info("Pending license abandoned.")
