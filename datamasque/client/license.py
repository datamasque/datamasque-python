import logging
from typing import Union

from datamasque.client.base import BaseClient, FileOrContent, UploadFile, read_file_or_content
from datamasque.client.exceptions import LicenseActivationError, LicenseActivationErrorCode
from datamasque.client.models.license import LicenseActivationRequestCode, LicenseInfo, PendingLicense

logger = logging.getLogger(__name__)


class LicenseClient(BaseClient):
    """
    License management API methods. Mixed into `DataMasqueClient`.

    Example usage, uploading a license that may require activation:

    .. code-block:: python

        from datamasque.client import LicenseActivationError, PendingLicense

        uploaded = client.upload_license_file("datamasque.dmlicense")
        if isinstance(uploaded, PendingLicense):
            try:
                activation_request = client.get_license_activation_request()
            except LicenseActivationError as error:
                print(f"DataMasque cannot create the code ({error.code.value}): {error}")
            else:
                print(f"Paste this code into the DataMasque Portal: {activation_request.request_code}")
    """

    def upload_license_file(self, license_file: FileOrContent) -> Union[LicenseInfo, PendingLicense]:
        """
        Uploads a DataMasque license.

        Specify the path to a license (.dmlicense) filename,
        or pass a `StringIO` or `BytesIO` containing the license content.

        Returns the installed license as a `LicenseInfo`.
        A license that requires activation does not replace the installed license:
        the server keeps it pending, and this returns it as a `PendingLicense`.
        See `PendingLicense` for how to activate it.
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
        The server answers 204 with no body on success.
        Otherwise this raises `DataMasqueApiError`, whose `response` holds the status and body:

        - 401 when the server rejects the credentials,
          after this client has re-authenticated once;
        - 403 when the caller is not an admin user, or authenticates with an API token,
          with a `detail` message;
        - 404 when no license is pending,
          with the body `{"error": "No license is pending activation."}`,
          or when the server predates pending licenses.
        """

        self.make_request("DELETE", "/api/license/pending/")
        logger.info("Pending license abandoned.")

    def get_license_activation_request(self) -> LicenseActivationRequestCode:
        """
        Returns the activation request code for the license that is pending activation.

        Paste `request_code` into the activation page of the DataMasque Portal.
        See `PendingLicense` for the rest of the activation.
        The server creates the request the first time, then returns the same one
        until the pending license is abandoned or replaced,
        the platform identity of the DataMasque instance changes,
        or the DataMasque services restart.
        Requires a client that logs in with an admin user's `username` and `password`.

        Raises:
            LicenseActivationError: the server cannot create the code,
                for example because no license is pending activation.
                The reason is on `.code`.
            DataMasqueApiError: the request fails, for example because the client authenticates with an API token.
        """

        response = self.make_request("GET", "/api/license/activation/request/", require_status_check=False)
        self._raise_for_error_code(response, LicenseActivationError, LicenseActivationErrorCode)
        return LicenseActivationRequestCode.model_validate(response.json())
