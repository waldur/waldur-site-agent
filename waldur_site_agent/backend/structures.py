"""Common structures shared between different backends."""

from dataclasses import dataclass, field
from uuid import UUID


@dataclass
class ClientResource:
    """Account model for SLURM and MOAB."""

    name: str = ""
    description: str = ""
    organization: str = ""
    backend_id: str = ""


@dataclass
class Association:
    """Association between a user and a resource."""

    account: str = ""
    user: str = ""
    value: int = 0


@dataclass
class BackendResourceInfo:
    """Resource info from a backend."""

    backend_id: str = ""
    parent_id: str = ""
    effective_id: str = ""
    users: list[str] = field(default_factory=list)
    usage: dict = field(default_factory=dict)
    limits: dict = field(default_factory=dict)
    pending_order_id: str = ""
    backend_metadata: dict = field(default_factory=dict)
    # Access endpoints to surface in Waldur, e.g.
    # [{"name": "API", "url": "https://host:port/v1"}].
    endpoints: list = field(default_factory=list)
    # UUID of the resource's project in Waldur, for backends that keep it. An import uses
    # it as is; without it, the project is looked up by the slug in ``parent_id``.
    project_uuid: UUID | None = None
