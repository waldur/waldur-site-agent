"""Read CRD status into Waldur-shaped structures.

Produces a compact ``backend_metadata`` snapshot for the resource detail
page and the terminal error, if any, to surface back to Waldur.
"""

from typing import Any

PHASE_OK = "Ready"
PHASE_PROGRESSING = {"Pending", "Creating", "Updating"}
PHASE_FAILED = "Error"
PHASE_DELETING = "Deleting"

# Conditions can be reported as either Python bool True or the string
# "True" depending on how the operator serializes them — accept both.
_TRUTHY_CONDITION_VALUES = ("True", True)


def build_backend_metadata(status: dict) -> dict[str, Any]:
    """Snapshot the CR status into a flat dict for ``Resource.backend_metadata``.

    Keep it small — this gets stored verbatim and shown on the resource
    detail page in homeport.
    """
    if not status:
        return {}

    # status.namespaceName was removed in operator 0.3.0 (the operator
    # no longer owns namespaces). Don't surface it back to Waldur even
    # if a stale CR happens to still carry the field.
    md: dict[str, Any] = {
        "phase": status.get("phase"),
        "rancher_project_id": status.get("rancherProjectId"),
        "last_reconcile_time": status.get("lastReconcileTime"),
        "observed_generation": status.get("observedGeneration"),
    }

    bad = [
        {
            "type": c.get("type"),
            "status": c.get("status"),
            "reason": c.get("reason"),
            "message": c.get("message"),
        }
        for c in (status.get("conditions") or [])
        if c.get("status") not in _TRUTHY_CONDITION_VALUES
    ]
    if bad:
        md["failing_conditions"] = bad

    bindings_summary = [
        {
            "group_name": rb.get("groupName"),
            "keycloak_group_id": rb.get("keycloakGroupId"),
            "rancher_binding_id": rb.get("rancherBindingId"),
        }
        for rb in (status.get("keycloakRoleBindings") or [])
    ]
    if bindings_summary:
        md["role_bindings"] = bindings_summary

    return {k: v for k, v in md.items() if v is not None}


def is_terminal_failure(status: dict) -> str | None:
    """Return a short error string if the CR is in a terminal failure state.

    Returns ``None`` if the CR isn't failed. Caller surfaces this back
    to Waldur (e.g., via Resource.error_message).
    """
    if not status or status.get("phase") != PHASE_FAILED:
        return None
    msgs = [
        c["message"]
        for c in (status.get("conditions") or [])
        if c.get("status") not in _TRUTHY_CONDITION_VALUES and c.get("message")
    ]
    return "; ".join(msgs) if msgs else "Operator reports Error phase"
