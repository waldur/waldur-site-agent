"""Nextcloud-specific exceptions."""


class NextcloudError(Exception):
    """Base exception for Nextcloud-related errors."""


class NextcloudAPIError(NextcloudError):
    """Exception raised when a Nextcloud API request fails.

    ``ocs_statuscode`` carries ``ocs.meta.statuscode`` when the response had
    an OCS body.  OCS v2 answers custom codes such as 102 with HTTP 400, so
    callers that treat a specific code as success must read it from here.
    """

    def __init__(self, message: str, ocs_statuscode: int | None = None) -> None:
        """Store the message and the OCS status code, if any."""
        super().__init__(message)
        self.ocs_statuscode = ocs_statuscode


class NextcloudAuthError(NextcloudError):
    """Exception raised when authentication with Nextcloud fails."""


class NextcloudGroupError(NextcloudError):
    """Exception raised when group operations fail."""


class NextcloudGroupFolderError(NextcloudError):
    """Exception raised when group folder operations fail."""
