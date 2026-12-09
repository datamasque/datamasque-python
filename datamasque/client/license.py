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
                response_code = input("Paste the response code from the DataMasque Portal: ")
                try:
                    installed = client.activate_license(response_code)
                except LicenseActivationError as error:
                    # Each code on `LicenseActivationErrorCode` says what to do next.
                    print(f"DataMasque refused the response code ({error.code.value}): {error}")
                else:
                    print(f"Activated {installed.name}.")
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
        Does nothing when no license is pending.

        Raises:
            DataMasqueApiError: the request fails, for example because the client authenticates with an API token.
        """

        self.make_request("DELETE", "/api/license/pending/")
        logger.info("Pending license abandoned.")

    def get_license_activation_request(self) -> LicenseActivationRequestCode:
        """
        Returns the activation request code for the license that is pending activation.

        Paste `request_code` into the activation page of the DataMasque Portal,
        then pass the response code that the Portal returns to `activate_license`.
        The server creates the request the first time, then returns the same one
        until the pending license is abandoned or replaced,
        the platform identity of the DataMasque instance changes,
        or DataMasque restarts.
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

    def activate_license(self, response_code: str) -> LicenseInfo:
        """
        Activates the pending license with the response code from the DataMasque Portal.

        `response_code` is the code that the activation page of the DataMasque Portal returns
        for the request code from `get_license_activation_request`.
        The server verifies that the response code was issued for this deployment and this pending license,
        then installs the pending license in place of the previous one.
        Returns the installed license, with `is_activated` `True`.
        Other checks, such as expiry, still apply before it can mask.
        Requires a client that logs in with an admin user's `username` and `password`.

        Raises:
            ValueError: `response_code` is empty.
            LicenseActivationError: the server refuses the response code.
                The reason is on `.code`:
                `no_pending_license` when no license is pending activation,
                including when an earlier call has already activated it, which `get_current_license_info` shows;
                `invalid_pending_license` when the pending license is invalid, so abandon it and upload a valid one;
                `malformed_code` when the code is not a valid response code, so copy it from the Portal again;
                `newer_activation_format` when a newer version of DataMasque created the code, so upgrade DataMasque;
                `wrong_code_kind` when the code is a request code, so pass the response code for it instead;
                `wrong_deployment` when the code was issued for another deployment or an earlier request code,
                so get a new request code and activate it again;
                `bad_signature` when the code was not signed for the pending license, so copy it from the Portal again;
                `environment_unreadable` when the server cannot read the identity of its platform;
                `usage_data_corrupted` when the usage data of the license it replaces is corrupted,
                so contact support.
            DataMasqueApiError: the request fails, for example because the client authenticates with an API token.
        """

        response = self._post_coded_step(
            "/api/license/activation/response/",
            {"response_code": response_code},
            LicenseActivationError,
            LicenseActivationErrorCode,
        )
        logger.info("License activated.")
        return LicenseInfo.model_validate(response.json())
