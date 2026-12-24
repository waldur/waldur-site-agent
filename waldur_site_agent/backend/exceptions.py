"""Generic exceptions and errors for backends."""



class BackendError(Exception):
    """Error happened on the backend."""


class UserNotProvisionedError(BackendError):
    """The user does not exist in the backend's identity provider yet.

    Typical for IdP-backed backends (Keycloak) before the person's first
    sign-in. Adding them is retried on the next pass rather than counted as a
    backend failure -- it is the normal state of a newly invited member.
    """


class ConfigurationError(Exception):
    """Agent configuration is incorrect."""


class OrderRejectedError(Exception):
    """Raised by ``evaluate_pending_order`` to reject an order with a reason.

    The processor rejects the order and passes the message to Waldur as the
    provider's rejection comment, so the consumer sees why. Returning
    ``PendingOrderDecision.REJECT`` still rejects without a comment.
    """


class OfferingUserAccountLinkingRequiredError(Exception):
    """Linking a user to the offering user is required."""

    def __init__(self, message: str, comment_url: str | None = None) -> None:
        """Initialize exception with message and optional comment URL.

        Args:
            message: The error message explaining what is required
            comment_url: Optional URL for additional information or actions
        """
        super().__init__(message)
        self.comment_url = comment_url


class OfferingUserAdditionalValidationRequiredError(Exception):
    """Additional validation for the offering user is required."""

    def __init__(self, message: str, comment_url: str | None = None) -> None:
        """Initialize exception with message and optional comment URL.

        Args:
            message: The error message explaining what validation is required
            comment_url: Optional URL for additional information or actions
        """
        super().__init__(message)
        self.comment_url = comment_url

class BackendNotReadyError(Exception):
    """Backend cannot process the order yet, the PI's offering user is not in OK state."""


class DuplicateResourceError(BackendError):
    """The resource with ID already exists in the cluster."""

    def __init__(self, resource_id: str) -> None:
        """Initialize exception with resource ID.

        Args:
            resource_id: The ID of the resource that already exists
        """
        super().__init__(f"The resource with ID {resource_id} already exists in the cluster")


class MissingApiFieldError(Exception):
    """A Waldur API response lacks a field the agent cannot work without."""

    def __init__(self, name: str) -> None:
        """Initialize exception with the name of the field.

        Args:
            name: The field that is missing, for example ``order.uuid``
        """
        super().__init__(f"The Waldur API response has no value for {name}")
