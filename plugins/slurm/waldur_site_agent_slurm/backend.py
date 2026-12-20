"""SLURM-specific backend classes and functions."""

import datetime
import pprint
from enum import Enum
from typing import cast

import httpx
from waldur_api_client.client import AuthenticatedClient
from waldur_api_client.models.project import Project
from waldur_api_client.models.resource import Resource as WaldurResource
from waldur_api_client.types import UNSET

from waldur_site_agent.backend import (
    BackendType,
    backends,
    logger,
)
from waldur_site_agent.backend import utils as backend_utils
from waldur_site_agent.backend.exceptions import BackendError, BackendNotReadyError
from waldur_site_agent.backend.software_catalog import SETTINGS_KEY, SoftwareCatalogReport
from waldur_site_agent.backend.structures import BackendResourceInfo
from waldur_site_agent.common.component_mapping import ComponentMapper
from waldur_site_agent.common.limit_precision import fit_limit, held_in_waldur_units
from waldur_site_agent_slurm import software_catalog, utils
from waldur_site_agent_slurm.client import SlurmClient
from waldur_site_agent_slurm.interface import SlurmClientInterface
from waldur_site_agent_slurm.schemas import (
    LUSTRE_MAX_PROJECT_ID,
    ExecutionMode,
    SlurmSoftwareCatalogSettings,
    UsageTresSource,
)

# Accepted values for the ``default_account_policy`` backend setting. An
# unrecognized value (e.g. a typo) must fail loudly at construction rather than
# silently resolving to the "common" branch and charging users to the default
# account.
_VALID_DEFAULT_ACCOUNT_POLICIES = frozenset({"common", "individual", "none"})

# Ends the description of every allocation account, followed by the Waldur
# resource's uuid. slurmdbd stores it in the request that creates the account, so
# an allocation account never exists without it.
ACCOUNT_MARKER_PREFIX = "waldur-resource-"


def _get_ldap_client(ldap_settings: dict):  # type: ignore[no-untyped-def]  # noqa: ANN202
    """Lazily import and instantiate the LDAP client if configured.

    Returns an LdapClient instance from waldur-site-agent-ldap-client.
    The return type is not annotated because the client is an optional dependency.
    """
    try:
        from waldur_site_agent_ldap_client import LdapClient  # noqa: PLC0415
    except ImportError as e:
        msg = (
            "LDAP settings are configured in SLURM backend_settings but the "
            "waldur-site-agent-ldap-client package is not installed. "
            "Install it with: pip install 'waldur-site-agent-slurm[ldap]'"
        )
        raise BackendError(msg) from e
    return LdapClient(ldap_settings)


class PeriodicSettingsMode(Enum):
    """Mode in which periodic settings are applied."""

    PRODUCTION = "production"
    EMULATOR = "emulator"


def parse_execution_mode(backend_settings: dict) -> ExecutionMode:
    """The configured ``execution_mode``, rejecting unknown values."""
    raw_execution_mode = backend_settings.get("execution_mode", ExecutionMode.CLI.value)
    try:
        return ExecutionMode(raw_execution_mode)
    except ValueError as e:
        # Fail loudly: silently degrading a typo ("rset") to CLI mode
        # would mask a misconfigured deployment.
        msg = f"Unknown SLURM execution_mode {raw_execution_mode!r} — expected 'cli' or 'rest'"
        raise BackendError(msg) from e


def parse_usage_tres_source(backend_settings: dict) -> UsageTresSource:
    """The configured ``usage_tres_source``, rejecting unknown values."""
    raw_source = backend_settings.get("usage_tres_source", UsageTresSource.REQUESTED.value)
    try:
        return UsageTresSource(raw_source)
    except ValueError as e:
        # A typo must not silently bill a different set of TRES.
        msg = (
            f"Unknown SLURM usage_tres_source {raw_source!r} — expected 'requested' or 'allocated'"
        )
        raise BackendError(msg) from e


def create_slurm_client(backend_settings: dict, slurm_tres: dict) -> SlurmClientInterface:
    """Build the SLURM client an offering's backend_settings describe.

    The one place that turns ``slurm_bin_path``, ``cluster_name``,
    ``command_timeout_seconds``,
    ``execution_mode``, ``rest_api`` and ``usage_tres_source`` into a client,
    shared by the backend and the account diagnostics CLI so both talk to the
    same SLURM.
    """
    slurm_bin_path = backend_settings.get("slurm_bin_path", "/usr/bin")
    cluster_name: str | None = backend_settings.get("cluster_name")
    usage_tres_source = parse_usage_tres_source(backend_settings)
    command_timeout_seconds: float | None = backend_settings.get("command_timeout_seconds")
    if parse_execution_mode(backend_settings) is not ExecutionMode.REST:
        return SlurmClient(
            slurm_tres,
            slurm_bin_path=slurm_bin_path,
            cluster_name=cluster_name,
            usage_tres_source=usage_tres_source,
            command_timeout_seconds=command_timeout_seconds,
        )

    rest_settings = backend_settings.get("rest_api")
    if not rest_settings:
        msg = "execution_mode is 'rest' but rest_api settings are missing"
        raise BackendError(msg)
    if not cluster_name:
        msg = (
            "execution_mode is 'rest' but cluster_name is not set — REST "
            "association payloads require an explicit cluster"
        )
        raise BackendError(msg)
    try:
        from waldur_site_agent_slurm.rest_client import SlurmRestClient  # noqa: PLC0415
    except ImportError as e:
        # httpx is an unconditional base dependency, so a missing httpx is
        # unlikely — surface the actual import error instead of always
        # blaming the optional extra, which would misdirect debugging.
        msg = (
            f"execution_mode is 'rest' but the REST client failed to import: {e}. "
            "If httpx is genuinely missing, install it with: "
            "pip install 'waldur-site-agent-slurm[rest]'"
        )
        raise BackendError(msg) from e
    return SlurmRestClient(
        slurm_tres,
        rest_settings=rest_settings,
        cluster_name=cluster_name,
        slurm_bin_path=slurm_bin_path,
        usage_tres_source=usage_tres_source,
        command_timeout_seconds=command_timeout_seconds,
    )


class SlurmBackend(backends.BaseBackend):
    """Main class for management of SLURM resources."""

    # SLURM runs on the same POSIX hosts as the users' home directories and
    # implements apply_periodic_settings below.
    supports_user_homedirs = True
    supports_periodic_settings = True

    def __init__(self, slurm_settings: dict, slurm_tres: dict[str, dict]) -> None:
        """Init backend data and creates a corresponding client."""
        super().__init__(slurm_settings, slurm_tres)
        self.backend_type = BackendType.SLURM.value
        self.cluster_name: str | None = self.backend_settings.get("cluster_name")
        self.execution_mode = parse_execution_mode(self.backend_settings)
        self.client: SlurmClientInterface = create_slurm_client(self.backend_settings, slurm_tres)

        # Optional LDAP integration for project groups
        self._ldap_client = None
        ldap_settings = self.backend_settings.get("ldap")
        if ldap_settings:
            self._ldap_client = _get_ldap_client(ldap_settings)

        # Optional QoS management. Nested flags default off so existing
        # qos_management.enabled configs keep create-and-attach + account
        # GrpTRESMins + classic qos= restore/pause.
        self._qos_config = self.backend_settings.get("qos_management", {}) or {}
        # Set True in _on_backend_resource_created when a dedicated QoS was freshly
        # created; consumed by _setup_resource_limits so RawUsage=0 runs only
        # then (never on a pre-existing/shared QoS name collision).
        self._qos_created_this_cycle = False
        self._validate_qos_management_runtime_flags()

        # Optional project directory management
        self._project_dir_config = self.backend_settings.get("project_directory", {})
        self._lustre_project_id_offset = self._validated_lustre_project_id_offset()

        # Account under which the top-tier account of the default hierarchy is created.
        # This is the real root of the SLURM account tree and is distinct from
        # ``default_account``, which is only the user's ``DefaultAccount=`` on associations.
        # Falls back to ``default_account`` for backward compatibility, then to "root".
        self._root_account = (
            self.backend_settings.get("root_account")
            or self.backend_settings.get("default_account")
            or "root"
        )

        # Optional partition assignment (agent-wide fallback when offering has no partitions)
        self._default_partition = self.backend_settings.get("default_partition")

        # Opt-in: when False (default), OfferingPartition records on the offering
        # are treated as informational only and never threaded into sacctmgr.
        # Sites that want partition-scoped associations must set this to True
        # explicitly — this preserves back-compat for deployments that populated
        # partitions for tools like Open OnDemand.
        self._enforce_offering_partitions = bool(
            self.backend_settings.get("enforce_offering_partitions", False)
        )
        # Expose enforcement state to the processor so it can warn loudly when
        # partitions are configured but the offering cannot produce usernames.
        self.partition_enforcement_enabled = self._enforce_offering_partitions

        # QoS enforcement is opt-in on the agent: the operator must enable it
        # locally, so a remote plugin_options.enforce_qos flag alone can never
        # make the agent mutate SLURM QoS. Off by default.
        self._qos_enforcement_enabled: bool = bool(
            self.backend_settings.get("qos_enforcement_enabled", False)
        )
        # Three-state override applied only once opted in (None/True/False).
        # None respects the per-offering plugin_options.enforce_qos flag, which
        # the processor resolves and pushes onto ``self.offering_enforce_qos``.
        self._enforce_offering_qos: bool | None = self.backend_settings.get(
            "enforce_offering_qos"
        )
        self.offering_enforce_qos: bool = False
        self._default_account_policy: str = self.backend_settings.get(
            "default_account_policy", "common"
        )
        if self._default_account_policy not in _VALID_DEFAULT_ACCOUNT_POLICIES:
            msg = (
                f"Invalid default_account_policy {self._default_account_policy!r}; "
                f"expected one of {sorted(_VALID_DEFAULT_ACCOUNT_POLICIES)}."
            )
            raise BackendError(msg)

        # Optional component mapping (Waldur components → SLURM TRES)
        self._component_mapper = ComponentMapper(slurm_tres)

    def _pre_create_resource(
        self,
        waldur_resource: WaldurResource,
        user_context: dict | None = None,
    ) -> None:
        """Pre-creation setup: the customer and project parent accounts.

        Runs for every candidate ID the uniqueness retry tries, so nothing named
        after the allocation's own ID belongs here -- see
        ``_on_backend_resource_created``.
        """
        if not waldur_resource.customer_slug or not waldur_resource.project_slug:
            logger.warning(
                "Resource %s has unset or missing slug fields. customer_slug: %s, project_slug: %s",
                waldur_resource.uuid,
                waldur_resource.customer_slug,
                waldur_resource.project_slug,
            )
            msg = (
                f"Resource {waldur_resource.uuid} has unset or missing slug fields. "
                f"customer_slug: {waldur_resource.customer_slug}, "
                f"project_slug: {waldur_resource.project_slug}. "
                "Cannot create backend resources with invalid slug values."
            )
            raise BackendError(msg)

        del user_context

        parent_account = self.backend_settings.get("parent_account")
        if parent_account:
            # Flat hierarchy: create account directly under configured parent
            project_backend_id = self._get_project_backend_id(waldur_resource.project_slug)
            self._create_backend_resource(
                project_backend_id,
                waldur_resource.project_name,
                project_backend_id,
                parent_account,
            )
        else:
            # Default hierarchy: customer -> project -> allocation
            project_backend_id = self._get_project_backend_id(waldur_resource.project_slug)
            customer_backend_id = self._get_customer_backend_id(waldur_resource.customer_slug)
            self._create_backend_resource(
                customer_backend_id,
                waldur_resource.customer_name,
                customer_backend_id,
                self._root_account,
            )
            self._create_backend_resource(
                project_backend_id,
                waldur_resource.project_name,
                project_backend_id,
                customer_backend_id,
            )

    def _on_backend_resource_created(
        self, resource_backend_id: str, waldur_resource: WaldurResource
    ) -> None:
        """Create the LDAP group, project directory and QoS of a new allocation.

        Later operations (add_user, remove_user, delete_resource) address all
        three by the persisted backend_id, so they are named after it, and only
        once SLURM has accepted it as a new account.
        """
        del waldur_resource

        # Optional: create LDAP project group
        if self._ldap_client:
            try:
                self._ldap_client.create_project_group(resource_backend_id)
            except BackendError:
                logger.exception("Failed to create LDAP project group for %s", resource_backend_id)

        # Optional: create project directory and set quota
        if self._project_dir_config.get("enabled"):
            self._setup_project_directory(resource_backend_id)

        # Optional: create QoS for the account. When skip_qos_swap is on,
        # only create here — attach after the allocation account exists
        # (see post_create_resource). The legacy path still creates and
        # attaches in one shot so enabled-only deploys are unchanged.
        if self._qos_config.get("enabled"):
            if self._qos_skip_swap():
                created = self._create_account_qos(resource_backend_id)
                self._qos_created_this_cycle = created
                if not created and self._qos_apply_limits():
                    logger.warning(
                        "QoS %s already existed; GrpTRESMins will be written "
                        "without resetting RawUsage (shared/pre-existing QoS)",
                        resource_backend_id,
                    )
            else:
                self._setup_account_qos(resource_backend_id)

    @staticmethod
    def _account_marker(waldur_resource: WaldurResource) -> str:
        """Text that ties a SLURM account to its Waldur resource."""
        resource_uuid = waldur_resource.uuid
        uuid_hex = getattr(resource_uuid, "hex", None) or str(resource_uuid).replace("-", "")
        return f"{ACCOUNT_MARKER_PREFIX}{uuid_hex}".lower()

    def _get_backend_resource_description(self, waldur_resource: WaldurResource) -> str:
        """The resource's name, then its marker, written as the account is created."""
        return f"{waldur_resource.name} {self._account_marker(waldur_resource)}"

    def _is_created_for(self, resource_backend_id: str, waldur_resource: WaldurResource) -> bool:
        """Whether this is an allocation account of this resource's project, with its marker.

        Users choose the names that descriptions are made of, and could write
        another resource's marker into one. In an allocation's description only the
        end counts, which the agent writes. Customer and project accounts have no
        marker, so they are told apart by their organization: it is their own name,
        while an allocation's is its project account.
        """
        try:
            account = self.client.get_resource(resource_backend_id)
        except BackendError as e:
            msg = f"Cannot read SLURM account {resource_backend_id} to tell whose it is: {e}"
            raise BackendNotReadyError(msg) from e
        if account is None:
            # It existed a moment ago. slurmrestd lookups also answer None on errors.
            msg = f"Cannot read SLURM account {resource_backend_id} to tell whose it is"
            raise BackendNotReadyError(msg)
        project_account = self._get_project_backend_id(waldur_resource.project_slug).lower()
        if (
            resource_backend_id.lower() == project_account
            or (account.organization or "").strip().lower() != project_account
        ):
            return False
        description = (account.description or "").strip().lower()
        return description.endswith(self._account_marker(waldur_resource))

    def _on_backend_resource_adopted(
        self, resource_backend_id: str, waldur_resource: WaldurResource
    ) -> None:
        """Repeat the steps of a new account, and attach its QoS in any case.

        ``_setup_account_qos`` attaches only a QoS it has just created, and the
        earlier attempt may have stopped between the two.
        """
        super()._on_backend_resource_adopted(resource_backend_id, waldur_resource)
        if self._qos_config.get("enabled") and not self._qos_skip_swap():
            self._attach_account_qos(resource_backend_id)

    def _heal_legacy_project_group(self, waldur_resource: WaldurResource) -> None:
        """Rename a project group still named after the slug to the backend ID.

        Before the group was named in ``_on_backend_resource_created`` it was
        named after the resource slug, while every later lookup uses the
        persisted backend_id. The two differ under the ``project_slug`` naming
        policy or after a collision suffix, leaving such resources with a group
        no lookup finds. A rename (modrdn) keeps the gidNumber and members, so
        directory ownership and filesystem quotas keyed by the GID stay valid.
        """
        if not self._ldap_client:
            return
        backend_id = waldur_resource.backend_id
        legacy_name = self._get_resource_backend_id(waldur_resource.slug)
        if not backend_id or legacy_name == backend_id:
            return
        try:
            if self._ldap_client.group_exists(backend_id):
                return
            if not self._ldap_client.group_exists(legacy_name):
                return
            if self.client.get_resource(legacy_name) is not None:
                # The slug-derived name is a live SLURM account (another
                # allocation, or the project account), so the group is its.
                logger.warning(
                    "LDAP project group %s is missing; not renaming %s to it, "
                    "since %s is a SLURM account of its own",
                    backend_id,
                    legacy_name,
                    legacy_name,
                )
                return
            self._ldap_client.rename_group(legacy_name, backend_id)
            logger.info(
                "Renamed LDAP project group %s to the backend ID %s",
                legacy_name,
                backend_id,
            )
        except BackendError:
            logger.exception(
                "Failed to rename LDAP project group %s to %s", legacy_name, backend_id
            )

    def sync_resource_project(
        self,
        waldur_resource: WaldurResource,
        source_project: Project | None = None,  # noqa: ARG002
    ) -> None:
        """Reparent the SLURM project account when a Waldur project moves to a new customer.

        In the default (3-tier) hierarchy the project account's parent must match the
        customer account derived from waldur_resource.customer_slug.  When a project is
        moved between organizations in Waldur the API already reflects the new customer,
        but the SLURM parent is stale.  This method detects that mismatch and corrects it.

        SLURM's account tree is defined by each association's ParentName reference, so
        an allocation account under the project keeps pointing at the (unrenamed)
        project account and moves with it automatically once the project account is
        reparented — reparenting it too is normally a no-op ("Nothing modified",
        sacctmgr exit 1). It's only actually reparented here as a safety net, when its
        own parent turns out to already be wrong.

        Skipped when flat hierarchy is configured (parent_account setting), because in
        that mode no customer tier exists in SLURM.
        """
        if self.backend_settings.get("parent_account"):
            logger.debug(
                "sync_resource_project: skipping %s — flat hierarchy (parent_account is set)",
                waldur_resource.backend_id,
            )
            return

        if not waldur_resource.customer_slug or not waldur_resource.project_slug:
            logger.warning(
                "sync_resource_project: skipping %s — missing slug "
                "(customer_slug=%r, project_slug=%r)",
                waldur_resource.backend_id,
                waldur_resource.customer_slug,
                waldur_resource.project_slug,
            )
            return

        project_backend_id = self._get_project_backend_id(waldur_resource.project_slug)
        expected_customer_backend_id = self._get_customer_backend_id(waldur_resource.customer_slug)

        # Guard: identical IDs (same prefix + colliding slugs) would cause self-parenting.
        if project_backend_id == expected_customer_backend_id:
            logger.warning(
                "sync_resource_project: skipping %s — project and customer backend IDs "
                "are identical (%s); check customer_prefix/project_prefix settings",
                waldur_resource.backend_id,
                project_backend_id,
            )
            return

        current_parent = self.client.get_account_parent(project_backend_id)
        if current_parent == expected_customer_backend_id:
            logger.debug(
                "sync_resource_project: %s parent already correct (%s)",
                project_backend_id,
                current_parent,
            )
            return

        if current_parent is None:
            logger.warning(
                "sync_resource_project: project account %s has no association in SLURM — "
                "creating or restoring customer and project accounts",
                project_backend_id,
            )
        else:
            logger.info(
                "sync_resource_project: project account %s has parent %r but Waldur "
                "expects %s — reparenting",
                project_backend_id,
                current_parent,
                expected_customer_backend_id,
            )

        # Resolve names: fall back to backend ID when the API field is absent (Unset).
        customer_name = (
            waldur_resource.customer_name
            if not isinstance(waldur_resource.customer_name, type(UNSET))
            else expected_customer_backend_id
        )
        project_name = (
            waldur_resource.project_name
            if not isinstance(waldur_resource.project_name, type(UNSET))
            else project_backend_id
        )

        # Wrap in try/except so a transient SLURM error does not propagate and mark
        # the resource ERRED — sync will retry on the next cycle.
        try:
            customer_created = self._create_backend_resource(
                expected_customer_backend_id,
                customer_name,
                expected_customer_backend_id,
                self._root_account,
            )
            if (
                current_parent is None
                and not customer_created
                and self.client.get_account_parent(expected_customer_backend_id) is None
            ):
                # The project account is about to get an association under the
                # customer, which needs the customer's own association on this
                # cluster: restore it too if only the account record survived.
                self._restore_missing_association(
                    expected_customer_backend_id, self._root_account
                )
            project_created = self._create_backend_resource(
                project_backend_id,
                project_name,
                project_backend_id,
                expected_customer_backend_id,
            )
            if current_parent is not None:
                self.client.set_account_parent(project_backend_id, expected_customer_backend_id)
            elif not project_created:
                # `show account` has the record but `show assoc` has no row for
                # it: `modify ... set parent=` would only print "Nothing
                # modified", so add the association back instead.
                self._restore_missing_association(project_backend_id, expected_customer_backend_id)
        except BackendError:
            logger.exception(
                "sync_resource_project: failed to create/reparent project account %s under %s",
                project_backend_id,
                expected_customer_backend_id,
            )
            return

        # Verify the reparent actually took effect (a no-op reparent only
        # prints "Nothing modified", so success can't be read from the output).
        try:
            actual_parent = self.client.get_account_parent(project_backend_id)
        except BackendError:
            logger.warning(
                "sync_resource_project: could not verify parent of %s after reparent attempt",
                project_backend_id,
            )
            return
        if actual_parent != expected_customer_backend_id:
            logger.warning(
                "sync_resource_project: parent of %s is %r after reparent attempt "
                "(expected %s) — reparent may have silently failed",
                project_backend_id,
                actual_parent,
                expected_customer_backend_id,
            )
        else:
            logger.info(
                "sync_resource_project: set parent of %s to %s",
                project_backend_id,
                expected_customer_backend_id,
            )

        self._reparent_resource_account_if_stale(waldur_resource, project_backend_id)

    def _restore_missing_association(self, account: str, parent: str) -> bool:
        """Add back the account-level association of an account record that has none.

        Only for accounts below the cluster root: for them a ``None`` from
        ``get_account_parent`` means ``show assoc`` has no account-level row.

        Without ``cluster_name`` neither the lookup nor ``add account`` is
        scoped to a cluster, so on an accounting database shared by several
        clusters the restore could add associations on the wrong ones: it is
        skipped there. Returns True when the association was added.
        """
        if not getattr(self.client, "cluster_name", None):
            clusters = self.client.list_clusters()
            if len(clusters) > 1:
                logger.warning(
                    "sync_resource_project: account %s has no association, but it is not "
                    "restored: cluster_name is not set and SLURM knows several clusters (%s)",
                    account,
                    ", ".join(clusters),
                )
                return False
        logger.warning(
            "sync_resource_project: account %s exists but has no association on "
            "this cluster — re-adding it under %s",
            account,
            parent,
        )
        self.client.add_account_association(account, parent)
        return True

    def _restore_allocation_settings(self, waldur_resource: WaldurResource) -> None:
        """Re-apply what an allocation account loses together with its association.

        Limits (GrpTRESMins on the account) and the QoS attachment live on the
        association, and nothing else re-applies them: limits are only written
        on create and on limit-change orders. Without this, a restored
        allocation would run with no usage cap. The QoS itself is
        cluster-independent and survives, so it is only re-attached, and its
        RawUsage is never reset here: the consumed budget must be kept.
        """
        resource_backend_id = waldur_resource.backend_id
        if self._qos_config.get("enabled"):
            self._create_account_qos(resource_backend_id)
            self._attach_account_qos(resource_backend_id)
        self._qos_created_this_cycle = False
        self._setup_resource_limits(resource_backend_id, waldur_resource)

    def _reparent_resource_account_if_stale(
        self, waldur_resource: WaldurResource, project_backend_id: str
    ) -> None:
        """Safety net: reparent a resource account only if it's genuinely out of sync.

        An allocation account's ParentName should already point at the (unrenamed)
        project account and move with it for free once the project account is
        reparented, so this checks first rather than reparenting unconditionally —
        sacctmgr treats an already-correct "set parent=" as an error ("Nothing
        modified", exit 1), which would otherwise spam misleading failure logs for
        the common no-op case.
        """
        resource_backend_id = waldur_resource.backend_id
        try:
            resource_parent = self.client.get_account_parent(resource_backend_id)
        except BackendError:
            logger.warning(
                "sync_resource_project: could not read parent of resource account %s",
                resource_backend_id,
            )
            return

        if resource_parent == project_backend_id:
            logger.debug(
                "sync_resource_project: resource account %s parent already correct (%s)",
                resource_backend_id,
                project_backend_id,
            )
            return

        try:
            if resource_parent is None:
                if self.client.get_resource(resource_backend_id) is None:
                    logger.warning(
                        "sync_resource_project: resource account %s not found in SLURM",
                        resource_backend_id,
                    )
                    return
                if self._restore_missing_association(resource_backend_id, project_backend_id):
                    self._restore_allocation_settings(waldur_resource)
            else:
                logger.info(
                    "sync_resource_project: resource account %s has parent %r but expects "
                    "%s — reparenting",
                    resource_backend_id,
                    resource_parent,
                    project_backend_id,
                )
                self.client.set_account_parent(resource_backend_id, project_backend_id)
        except BackendError:
            logger.exception(
                "sync_resource_project: failed to reparent resource account %s under %s",
                resource_backend_id,
                project_backend_id,
            )
            return

        try:
            actual_resource_parent = self.client.get_account_parent(resource_backend_id)
        except BackendError:
            logger.warning(
                "sync_resource_project: could not verify parent of resource account %s "
                "after reparent attempt",
                resource_backend_id,
            )
            return
        if actual_resource_parent != project_backend_id:
            logger.warning(
                "sync_resource_project: parent of resource account %s is %r after reparent "
                "attempt (expected %s) — reparent may have silently failed",
                resource_backend_id,
                actual_resource_parent,
                project_backend_id,
            )
        else:
            logger.info(
                "sync_resource_project: set parent of resource account %s to %s",
                resource_backend_id,
                project_backend_id,
            )

    def diagnostics(self) -> bool:
        """Runs diagnostics for SLURM cluster."""
        default_account_name = self.backend_settings["default_account"]

        format_string = "{:<30} = {:<10}"
        logger.info(
            format_string.format("SLURM customer prefix", self.backend_settings["customer_prefix"])
        )
        logger.info(
            format_string.format("SLURM project prefix", self.backend_settings["project_prefix"])
        )
        logger.info(
            format_string.format(
                "SLURM allocation prefix", self.backend_settings["allocation_prefix"]
            )
        )
        logger.info(format_string.format("SLURM default account", default_account_name))
        logger.info(format_string.format("SLURM root account", self._root_account))
        logger.info("")

        logger.info("SLURM tres components:\n%s\n", pprint.pformat(self.backend_components))

        logger.info("SLURM execution mode: %s", self.execution_mode.value)
        logger.info(
            "SLURM usage TRES source: %s", parse_usage_tres_source(self.backend_settings).value
        )
        try:
            slurm_version_info = self.client.get_version()
            logger.info("Slurm version: %s", slurm_version_info)
        except BackendError as err:
            logger.error("Unable to fetch SLURM info, reason: %s", err)
            return False

        if not self.client.validate_slurm_binary():
            logger.error(
                "SLURM backend validation failed: sacctmgr does not appear to be a real "
                "SLURM binary (or slurmrestd does not respond to ping in REST mode). "
                "Check slurm_bin_path setting (current: '%s').",
                self.client.slurm_bin_path,
            )

        try:
            self.ping(raise_exception=True)
            logger.info("SLURM cluster ping is successful")
        except BackendError as err:
            logger.error("Unable to ping SLURM cluster, reason: %s", err)

        # Validate cluster filtering
        try:
            known_clusters = self.client.list_clusters()
            logger.info("SLURM clusters: %s", ", ".join(known_clusters) or "(none)")
            if self.cluster_name:
                if self.cluster_name in known_clusters:
                    logger.info('Cluster filter "%s" is valid', self.cluster_name)
                else:
                    logger.error(
                        'Configured cluster_name "%s" not found in SLURM. Known clusters: %s',
                        self.cluster_name,
                        ", ".join(known_clusters),
                    )
                    return False
            else:
                logger.warning(
                    "No cluster_name configured in backend_settings. "
                    "sacctmgr commands will not be scoped to a specific cluster. "
                    "Set cluster_name in backend_settings to match the offering backend_id."
                )
        except BackendError as err:
            logger.error("Unable to list SLURM clusters: %s", err)

        tres = self.list_components()
        logger.info("Available tres in the cluster: %s", ",".join(tres))

        if self.client.get_resource(default_account_name) is None:
            logger.error("There is no account %s in the cluster", default_account_name)
            return False
        logger.info('Default user account "%s" is in place', default_account_name)

        if self.client.get_resource(self._root_account) is None:
            logger.error("Root parent account %s does not exist in the cluster", self._root_account)
            return False
        logger.info('Root parent account "%s" is in place', self._root_account)
        logger.info("")

        return True

    def ping(self, raise_exception: bool = False) -> bool:
        """Check if the SLURM cluster is online."""
        try:
            self.client.list_resources()
        except BackendError as err:
            if raise_exception:
                raise
            logger.info("Error: %s", err)
            return False
        else:
            return True

    def list_components(self) -> list[str]:
        """Return a list of TRES on the SLURM cluster."""
        return self.client.list_tres()

    def post_create_resource(
        self,
        resource: BackendResourceInfo,
        waldur_resource: WaldurResource,
        user_context: dict | None = None,
    ) -> None:
        """Post-create actions for SLURM resources."""
        del waldur_resource
        # skip_qos_swap: attach the dedicated QoS now that the account exists.
        # Gated so enabled-only deploys keep the pre-create attach path.
        if self._qos_config.get("enabled") and self._qos_skip_swap():
            self._attach_account_qos(resource.backend_id)
        # If user context is available and homedir creation is enabled, create homedirs proactively
        if user_context and self.backend_settings.get("enable_user_homedir_account_creation", True):
            offering_user_mappings = user_context.get("offering_user_mappings", {})
            if offering_user_mappings:
                # Extract usernames from offering users
                usernames = {
                    offering_user.username
                    for offering_user in offering_user_mappings.values()
                    if offering_user.username
                }

                if usernames:
                    logger.info(
                        "Creating home directories during resource creation for users: %s",
                        ", ".join(usernames),
                    )
                    umask = self.backend_settings.get("default_homedir_umask", "0077")
                    self.create_user_homedirs(usernames, umask)

    def has_prepaid_components(self) -> bool:
        """Return True if any backend component uses ONE_TIME (prepaid) billing."""
        return any(
            data.get("accounting_type") == "one" for data in self.backend_components.values()
        )

    @staticmethod
    def _calculate_duration_months(created: datetime.datetime, end_date: datetime.date) -> int:
        """Calculate the number of whole months between created and end_date.

        Uses the same logic as Waldur backend for consistency.
        """
        created_date = created.date() if isinstance(created, datetime.datetime) else created
        months = (end_date.year - created_date.year) * 12 + (end_date.month - created_date.month)
        if end_date.day > created_date.day:
            months += 1
        return max(1, months)

    def _collect_resource_limits(
        self, waldur_resource: WaldurResource
    ) -> tuple[dict[str, int], dict[str, int]]:
        """Collect SLURM and Waldur limits separately.

        When ``target_components`` are configured on any backend component,
        the ComponentMapper converts Waldur-facing limits to backend-facing
        SLURM TRES limits.  The ``factor`` in ``target_components`` encodes
        the full conversion (including any unit scaling).

        When no ``target_components`` are configured (passthrough mode),
        the standard ``unit_factor`` conversion is used.

        SLURM holds whole TRES-minutes, so each allocation limit is floored to an
        integer, with a warning when that drops part of the order. In passthrough
        mode the Waldur limit written back is what SLURM then holds, in Waldur units
        (``held / unit_factor``): with ``unit_factor`` 60000 an order of 2.75 is held
        whole and stays 2.75; with ``unit_factor`` 1 it is held, and billed, as 2. The
        floor is per month, before a prepaid component is multiplied by its duration,
        so the Waldur limit and the SLURM budget stay the same number of months apart.
        In mapping mode the ordered values are written back unchanged: several sources
        can share a target, so a target value does not convert back to one source.
        """
        allocation_limits: dict[str, int] = {}
        usage_based_limits = backend_utils.get_usage_based_limits(self.backend_components)
        limit_based_components = [
            component
            for component, data in self.backend_components.items()
            if data["accounting_type"] in ("limit", "one")
        ]
        waldur_resource_limits = waldur_resource.limits.to_dict() if waldur_resource.limits else {}

        # Add usage-based limits to allocation limits
        allocation_limits.update(usage_based_limits)

        if not self._component_mapper.is_passthrough:
            # Component mapping mode: convert Waldur limits → SLURM TRES
            limit_values = {
                k: v for k, v in waldur_resource_limits.items() if k in limit_based_components
            }
            converted = self._component_mapper.convert_limits_to_target(limit_values)
            # Whole TRES-minutes, whatever precision a target declares.
            allocation_limits.update({k: fit_limit(k, v) for k, v in converted.items()})
        else:
            # Standard mode: apply unit_factor per component
            for component_key in limit_based_components:
                if component_key in waldur_resource_limits:
                    unit_factor = self.backend_components[component_key]["unit_factor"]
                    held = fit_limit(
                        component_key,
                        waldur_resource_limits[component_key] * unit_factor,
                    )
                    allocation_limits[component_key] = held
                    waldur_resource_limits[component_key] = held_in_waldur_units(held, unit_factor)

        # For prepaid components, multiply allocation limits by subscription duration.
        # GrpTRESMins is a cumulative budget, so limit * months gives the total budget.
        prepaid_components = [
            name
            for name, data in self.backend_components.items()
            if data.get("accounting_type") == "one"
        ]
        if prepaid_components:
            resource_created = getattr(waldur_resource, "created", UNSET)
            resource_end_date = getattr(waldur_resource, "end_date", UNSET)
            if (
                not isinstance(resource_created, type(UNSET))
                and resource_created is not None
                and not isinstance(resource_end_date, type(UNSET))
                and resource_end_date is not None
            ):
                duration_months = self._calculate_duration_months(
                    resource_created, resource_end_date
                )
                logger.info(
                    "Prepaid resource: duration=%d months (created=%s, end_date=%s)",
                    duration_months,
                    resource_created,
                    resource_end_date,
                )
                for comp_key in prepaid_components:
                    if comp_key in allocation_limits:
                        allocation_limits[comp_key] *= duration_months
            else:
                logger.warning(
                    "Prepaid components configured but resource has no created/end_date, "
                    "skipping duration multiplication"
                )

        # Add usage-based limits to Waldur limits
        for component_key in usage_based_limits:
            waldur_resource_limits[component_key] = self.backend_components[component_key]["limit"]

        # Filter out keys that are not known SLURM TRES types to prevent sacctmgr errors.
        # Query SLURM directly; skip filter if unreachable or returns empty.
        try:
            known_tres = set(self.list_components())
        except Exception:
            known_tres = set()
        if known_tres:
            unknown_keys = set(allocation_limits) - known_tres
            if unknown_keys:
                logger.warning(
                    "Dropping unknown TRES keys from allocation limits (not in SLURM config): %s",
                    sorted(unknown_keys),
                )
                allocation_limits = {k: v for k, v in allocation_limits.items() if k in known_tres}

        # SLURM takes whole TRES-minutes. Limit-based values were fitted above (or by
        # the mapper); this covers the configured usage-based limits.
        allocation_limits = {k: fit_limit(k, v) for k, v in allocation_limits.items()}
        # A configured usage-based limit is written back as SLURM holds it, the form
        # get_resource_limits reads it back in, so the next limits sync finds it equal.
        for component_key in usage_based_limits:
            if component_key in allocation_limits:
                waldur_resource_limits[component_key] = held_in_waldur_units(
                    allocation_limits[component_key],
                    self.backend_components[component_key].get("unit_factor", 1),
                )
        # Limit-based and usage-based components carry what was ordered or what SLURM
        # holds (see the docstring); the rest keep their former integer form.
        waldur_resource_limits = {
            k: v if k in limit_based_components or k in usage_based_limits else int(v)
            for k, v in waldur_resource_limits.items()
        }

        logger.info("SLURM allocation limits: %s", allocation_limits)
        logger.info("SLURM Waldur limits: %s", waldur_resource_limits)

        # A limit-based Waldur value may now be a fraction SLURM holds whole (see above);
        # the base signature still says int.
        return allocation_limits, cast("dict[str, int]", waldur_resource_limits)

    def qos_enforced(self) -> bool:
        """Resolve whether QoS is enforced.

        Opt-in on the agent side: enforcement stays off unless the operator
        enables it locally (``qos_enforcement_enabled``). Once opted in, an
        explicit ``enforce_offering_qos`` override wins; otherwise the
        per-offering ``plugin_options.enforce_qos`` flag from Mastermind decides.
        """
        if not self._qos_enforcement_enabled:
            return False
        if self._enforce_offering_qos is not None:
            return self._enforce_offering_qos
        return self.offering_enforce_qos

    @staticmethod
    def _selected_qos(
        waldur_resource: WaldurResource,
    ) -> tuple[str | None, str | None]:
        """Read the QoS and partition the user selected at order time.

        Both are recorded on the resource ``attributes`` (attributes.qos /
        attributes.partition) by the order form. Returns ``(qos, partition)``,
        either of which may be None.
        """
        attributes = getattr(waldur_resource, "attributes", None)
        props = getattr(attributes, "additional_properties", None)
        if not isinstance(props, dict):
            return None, None
        qos = props.get("qos") or None
        partition = props.get("partition") or None
        return qos, partition

    def add_user(self, waldur_resource: WaldurResource, username: str, **kwargs: str) -> bool:
        """Add user to SLURM account, with optional partition and LDAP group.

        A failed ``sacctmgr`` association raises BackendError; a failed LDAP
        group add stays non-fatal (logged), since the SLURM association --
        what grants access to the allocation -- exists.
        """
        del kwargs
        resource_backend_id = waldur_resource.backend_id
        if not resource_backend_id.strip():
            message = "Empty backend ID for resource"
            raise BackendError(message)

        logger.info("Adding user %s to resource %s", username, resource_backend_id)
        if not username:
            logger.warning("Username is blank, skipping creation of association")
            return False

        if not self.client.get_association(username, resource_backend_id):
            logger.info("Creating association between %s and %s", username, resource_backend_id)
            try:
                policy = self._default_account_policy
                if policy == "individual":
                    default_account: str | None = resource_backend_id
                elif policy == "none":
                    default_account = None
                else:  # "common"
                    default_account = self.backend_settings.get("default_account", "root")
                selected_qos, selected_partition = self._selected_qos(waldur_resource)
                if self.qos_enforced() and selected_qos:
                    # Grant the selected QoS on the association (QosLevel/DefaultQOS).
                    # QoS composes with partitions — SLURM stores one association
                    # row per partition, each carrying the grant — so scope to the
                    # user's selected partition when given, otherwise span the
                    # enforced offering partitions rather than silently dropping
                    # them, otherwise fall back to the default partition.
                    if selected_partition:
                        qos_partitions: list[str] | None = [selected_partition]
                    elif self.offering_partitions and self._enforce_offering_partitions:
                        qos_partitions = list(self.offering_partitions)
                    elif self._default_partition:
                        qos_partitions = [self._default_partition]
                    else:
                        qos_partitions = None
                    self.client.create_association_with_qos(
                        username,
                        resource_backend_id,
                        [selected_qos],
                        default_qos=selected_qos,
                        partitions=qos_partitions,
                        default_account=default_account,
                    )
                elif self.offering_partitions and self._enforce_offering_partitions:
                    self.client.create_association_with_partitions(
                        username,
                        resource_backend_id,
                        self.offering_partitions,
                        default_account,
                    )
                elif self._default_partition:
                    self.client.create_association_with_partition(
                        username,
                        resource_backend_id,
                        self._default_partition,
                        default_account,
                    )
                else:
                    self.client.create_association(
                        username,
                        resource_backend_id,
                        default_account,
                    )
                logger.info("Created association between %s and %s", username, resource_backend_id)
            except BackendError as err:
                # Raise rather than return False (see BaseBackend.add_user): the
                # caller has to know this user is still missing on the cluster.
                msg = (
                    f"Unable to create association between {username} and "
                    f"{resource_backend_id}: {err}"
                )
                raise BackendError(msg) from err
        else:
            logger.info("Association already exists, skipping creation")

        # Optional: add user to LDAP project group
        if self._ldap_client:
            self._heal_legacy_project_group(waldur_resource)
            try:
                self._ldap_client.add_user_to_group(resource_backend_id, username)
            except BackendError:
                logger.exception(
                    "Failed to add %s to LDAP project group %s",
                    username,
                    resource_backend_id,
                )

        return True

    def add_users_to_resource(
        self, waldur_resource: WaldurResource, user_ids: set[str], **kwargs: dict
    ) -> set[str]:
        """Add specified users to the allocations on the SLURM cluster."""
        added_users = super().add_users_to_resource(waldur_resource, user_ids)

        if self.backend_settings.get("enable_user_homedir_account_creation", True):
            umask: str = str(kwargs.get("homedir_umask", "0077"))
            self.create_user_homedirs(added_users, umask=umask)

        return added_users

    def remove_user(self, waldur_resource: WaldurResource, username: str, **kwargs: str) -> bool:
        """Remove user from SLURM account, with optional LDAP group cleanup.

        A failed association delete raises (see BaseBackend.remove_user); the
        group cleanup runs whether or not an association was found, since the
        group membership can outlive the association.
        """
        del kwargs
        result = super().remove_user(waldur_resource, username)

        # Optional: remove user from LDAP project group
        if self._ldap_client:
            resource_backend_id = waldur_resource.backend_id
            self._heal_legacy_project_group(waldur_resource)
            try:
                self._ldap_client.remove_user_from_group(resource_backend_id, username)
            except BackendError:
                logger.exception(
                    "Failed to remove %s from LDAP project group %s",
                    username,
                    resource_backend_id,
                )

        return result

    def process_existing_users(self, existing_users: set[str]) -> None:
        """Process existing users on the backend."""
        logger.info(
            "Processing existing users on the backend to ensure home directories exist: %s",
            ", ".join(existing_users),
        )
        if self.backend_settings.get("enable_user_homedir_account_creation", True):
            logger.info(
                "Processing existing users to ensure home directories exist: %s",
                ", ".join(existing_users),
            )
            umask = self.backend_settings.get("default_homedir_umask", "0077")
            self.create_user_homedirs(existing_users, umask=umask)

    # ===== QOS AND FILESYSTEM MANAGEMENT =====

    def _validated_lustre_project_id_offset(self) -> int:
        """Return ``project_directory.lustre_quota.project_id_offset`` (default 0).

        Schema validation only warns, so an unusable offset is refused here:
        quietly falling back to the raw GID would tag project directories with
        exactly the IDs the offset is meant to avoid.
        """
        lustre_config = (self._project_dir_config or {}).get("lustre_quota") or {}
        offset = lustre_config.get("project_id_offset", 0)
        if (
            isinstance(offset, bool)
            or not isinstance(offset, int)
            or not 0 <= offset <= LUSTRE_MAX_PROJECT_ID
        ):
            msg = (
                "project_directory.lustre_quota.project_id_offset must be an integer "
                f"between 0 and {LUSTRE_MAX_PROJECT_ID}, got {offset!r}"
            )
            raise BackendError(msg)
        return offset

    def _validate_qos_management_runtime_flags(self) -> None:
        """Re-assert the QoS management runtime invariants.

        Setting ``apply_limits_to_qos`` without ``enabled`` would write
        GrpTRESMins to a QoS that was never created (SLURM "Nothing modified"
        results in a silently uncapped allocation).
        """
        enabled = bool(self._qos_config.get("enabled"))
        skip = bool(self._qos_config.get("skip_qos_swap"))
        apply = bool(self._qos_config.get("apply_limits_to_qos"))
        if apply and not enabled:
            msg = (
                "qos_management.apply_limits_to_qos requires qos_management.enabled "
                "so a dedicated per-account QoS exists to hold GrpTRESMins"
            )
            raise BackendError(msg)
        if apply and not skip:
            msg = (
                "qos_management.apply_limits_to_qos requires qos_management.skip_qos_swap "
                "— otherwise restore/pause would overwrite the QoS that holds the budget"
            )
            raise BackendError(msg)
        if skip and (
            self.backend_settings.get("qos_paused") or self.backend_settings.get("qos_downscaled")
        ):
            msg = (
                "qos_management.skip_qos_swap is set but qos_paused/qos_downscaled are "
                "also set — the account-QoS-swap pause would never run. Remove "
                "qos_paused/qos_downscaled from this offering."
            )
            raise BackendError(msg)
        if skip and self.backend_settings.get("qos_default"):
            msg = (
                "qos_management.skip_qos_swap is set but qos_default is also set — "
                "restore_resource will not apply qos_default. Remove qos_default "
                "from this offering."
            )
            raise BackendError(msg)

    def _qos_skip_swap(self) -> bool:
        """True when restore/pause/downscale must not overwrite account QoS."""
        return bool(self._qos_config.get("skip_qos_swap"))

    def _qos_apply_limits(self) -> bool:
        """True when GrpTRESMins is stored on the per-account QoS."""
        return bool(self._qos_config.get("apply_limits_to_qos"))

    def _create_account_qos(self, account_name: str) -> bool:
        """Create a per-account QoS if it does not already exist.

        Returns True when a new QoS was created, False when it already existed.
        """
        if self.client.qos_exists(account_name):
            logger.info("QoS %s already exists, skipping creation", account_name)
            return False

        flags = self._qos_config.get("flags", "DenyOnLimit,NoDecay")
        grp_tres = self._qos_config.get("grp_tres")
        max_jobs = self._qos_config.get("max_jobs")
        max_submit = self._qos_config.get("max_submit")
        max_wall = self._qos_config.get("max_wall")
        min_tres_per_job = self._qos_config.get("min_tres_per_job")

        self.client.create_qos(
            name=account_name,
            flags=flags,
            grp_tres=grp_tres,
            max_jobs=max_jobs,
            max_submit=max_submit,
            max_wall=max_wall,
            min_tres_per_job=min_tres_per_job,
        )
        return True

    def _attach_account_qos(self, account_name: str) -> None:
        """Attach the dedicated QoS (and any additional QoSes) to the account."""
        self.client.add_account_qos(account_name, account_name)
        self.client.set_account_default_qos(account_name, account_name)

        additional_qos = self._qos_config.get("additional_qos") or []
        for qos_name in additional_qos:
            self.client.add_account_qos(account_name, qos_name)

    def _setup_account_qos(self, account_name: str) -> None:
        """Create a per-account QoS and attach it to the account.

        Legacy path used when skip_qos_swap is off: create+attach in
        _pre_create_resource. If the QoS already exists, attach is skipped
        too — same as historical qos_management.enabled behaviour.
        """
        if self._create_account_qos(account_name):
            self._attach_account_qos(account_name)

    def _write_allocation_limits(
        self,
        resource_backend_id: str,
        limits: dict[str, int],
        reset_raw_usage: bool = False,
    ) -> None:
        """Write converted GrpTRESMins to the QoS or the account.

        ``reset_raw_usage`` is only for create-time apply_limits_to_qos when
        the QoS was freshly created (template ``mod qos … set RawUsage=0``).
        Limit updates and writes against a pre-existing QoS name must not
        wipe consumed budget.
        """
        if self._qos_apply_limits():
            logger.info(
                "Setting QoS GrpTRESMins for %s to %s",
                resource_backend_id,
                limits,
            )
            self.client.set_qos_grp_tres_mins(resource_backend_id, limits)
            if reset_raw_usage:
                self.client.reset_qos_raw_usage(resource_backend_id)
            return
        self.client.set_resource_limits(resource_backend_id, limits)

    def _setup_project_directory(self, project_id: str) -> None:
        """Create project directory and set filesystem quota."""
        base_path = self._project_dir_config.get("base_path", "/valhalla/projects")
        project_path = f"{base_path}/{project_id}"

        group_owner = self._project_dir_config.get("group_owner_source", "project_id")
        if group_owner == "project_id":
            group_name = project_id
        else:
            group_name = self._project_dir_config.get("group_name", project_id)

        dir_owner = self._project_dir_config.get("owner", "nobody")
        permissions = self._project_dir_config.get("permissions", "770")
        set_gid = self._project_dir_config.get("set_gid", True)
        set_acl = self._project_dir_config.get("set_acl", True)

        try:
            # Create directory
            self.client.execute_command(["mkdir", "-p", project_path])
            self.client.execute_command(["chmod", permissions, project_path])
            if set_gid:
                self.client.execute_command(["chmod", "g+s", project_path])
        except BackendError:
            logger.exception("Failed to create project directory %s", project_path)
            return

        try:
            self.client.execute_command(["chown", f"{dir_owner}:{group_name}", project_path])
        except BackendError:
            logger.exception("Failed to chown project directory %s", project_path)

        if set_acl:
            try:
                self.client.execute_command(
                    [
                        "setfacl",
                        "-R",
                        "-m",
                        f"group:{group_name}:rwx,d:group:{group_name}:rwx",
                        project_path,
                    ]
                )
            except BackendError:
                logger.exception("Failed to set ACL on project directory %s", project_path)

        logger.info("Created project directory %s", project_path)

        # Set Lustre quota if configured
        lustre_config = self._project_dir_config.get("lustre_quota")
        if lustre_config and self._ldap_client:
            gid = self._ldap_client.get_group_gid(group_name)
            if gid is not None:
                lustre_project_id = gid + self._lustre_project_id_offset
                if lustre_project_id > LUSTRE_MAX_PROJECT_ID:
                    logger.error(
                        "Skipping Lustre quota for %s: GID %d + project_id_offset %d "
                        "exceeds the largest Lustre project ID %d",
                        project_path,
                        gid,
                        self._lustre_project_id_offset,
                        LUSTRE_MAX_PROJECT_ID,
                    )
                    return
                self._set_lustre_quota(lustre_project_id, gid, project_path, lustre_config)

    def _set_lustre_quota(
        self, lustre_project_id: int, gid: int, project_path: str, config: dict
    ) -> None:
        """Set Lustre filesystem quota for a project and tag its directory tree."""
        mount_point = config.get("mount_point", "/valhalla")
        block_soft = config.get("block_softlimit")
        block_hard = config.get("block_hardlimit")
        inode_soft = config.get("inode_softlimit")
        inode_hard = config.get("inode_hardlimit")

        try:
            quota_cmd = ["lfs", "setquota", "-p", str(lustre_project_id)]
            if block_soft is not None:
                quota_cmd.extend(["-b", str(block_soft)])
            if block_hard is not None:
                quota_cmd.extend(["-B", str(block_hard)])
            if inode_soft is not None:
                quota_cmd.extend(["-i", str(inode_soft)])
            if inode_hard is not None:
                quota_cmd.extend(["-I", str(inode_hard)])
            quota_cmd.append(mount_point)
            self.client.execute_command(quota_cmd)

            # Set project ID on directory
            self.client.execute_command(
                [
                    "lfs",
                    "project",
                    "-p",
                    str(lustre_project_id),
                    "-r",
                    "-s",
                    project_path,
                ]
            )
            logger.info(
                "Set Lustre quota for project ID %d (GID %d) on %s",
                lustre_project_id,
                gid,
                mount_point,
            )
        except BackendError:
            logger.exception(
                "Failed to set Lustre quota for project ID %d (GID %d)", lustre_project_id, gid
            )

    def _use_grp_submit_jobs_lever(self) -> bool:
        """True when pause/downscale/restore must not overwrite account QoS.

        Shared by QoS enforcement (per-association grants) and
        ``qos_management.skip_qos_swap`` (dedicated per-account QoS). Both
        use ``GrpSubmitJobs`` as an orthogonal lever so ``set qos=`` never
        clobbers the QoS list.
        """
        return self.qos_enforced() or self._qos_skip_swap()

    def _swap_account_qos(self, resource_backend_id: str, qos: str) -> None:
        """Replace the account QoS list with ``qos``, moving the DefaultQOS along if needed.

        slurmdbd rejects a list change that leaves the account's (or any child
        association's) effective DefaultQOS outside the new list, so on
        clusters that set a default the plain ``set qos=`` swap fails and the
        resource flaps to ERRED on every sync. When the account has a default
        that is not in the new list, write ``defaultqos=`` in the same command
        so the request passes the check. Accounts without a default keep the
        historical single-field write.
        """
        new_list = [item.strip() for item in qos.split(",") if item.strip()]
        current_default = self.client.get_current_account_default_qos(resource_backend_id)
        if current_default and new_list and current_default not in new_list:
            logger.info(
                "Account %s default QoS %s is not in the new QoS list %s, moving it to %s",
                resource_backend_id,
                current_default,
                qos,
                new_list[0],
            )
            self.client.set_account_qos(resource_backend_id, qos, default_qos=new_list[0])
            return
        self.client.set_account_qos(resource_backend_id, qos)

    def downscale_resource(self, resource_backend_id: str) -> bool:
        """Downscale the resource QoS respecting the backend settings."""
        if self._use_grp_submit_jobs_lever():
            # Block new submissions without touching the account QoS list.
            # Fine-grained capacity reduction is a follow-up.
            logger.info(
                "Downscaling account %s via GrpSubmitJobs=0 "
                "(skip_qos_swap or QoS enforcement)",
                resource_backend_id,
            )
            self.client.set_account_grp_submit_jobs(resource_backend_id, 0)
            return True
        qos_downscaled = self.backend_settings.get("qos_downscaled")
        if not qos_downscaled:
            logger.error(
                "The QoS for dowscaling has incorrect value %s, skipping operation",
                qos_downscaled,
            )
            return False

        current_qos = self.client.get_current_account_qos(resource_backend_id)

        logger.info("Current QoS: %s", current_qos)

        if current_qos == qos_downscaled:
            logger.info("The account is already downscaled")
            self._last_qos = qos_downscaled
            return True

        logger.info("Setting %s QoS for the SLURM account", qos_downscaled)
        self._swap_account_qos(resource_backend_id, qos_downscaled)
        self._last_qos = qos_downscaled
        logger.info("The new QoS successfully set")
        return True

    def pause_resource(self, resource_backend_id: str) -> bool:
        """Set the resource QoS to a paused one respecting the backend settings."""
        if self._use_grp_submit_jobs_lever():
            # Block new submissions without touching the account QoS list.
            logger.info(
                "Pausing account %s via GrpSubmitJobs=0 "
                "(skip_qos_swap or QoS enforcement)",
                resource_backend_id,
            )
            self.client.set_account_grp_submit_jobs(resource_backend_id, 0)
            return True
        qos_paused = self.backend_settings.get("qos_paused")
        if not qos_paused:
            logger.error(
                "The QoS for pausing has incorrect value %s, skipping operation",
                qos_paused,
            )
            return False

        current_qos = self.client.get_current_account_qos(resource_backend_id)

        logger.info("Current QoS: %s", current_qos)

        if current_qos == qos_paused:
            logger.info("The account is already paused")
            self._last_qos = qos_paused
            return True

        logger.info("Setting %s QoS for the SLURM account", qos_paused)
        self._swap_account_qos(resource_backend_id, qos_paused)
        self._last_qos = qos_paused
        logger.info("The new QoS successfully set")
        return True

    def restore_resource(self, resource_backend_id: str) -> bool:
        """Restore resource QoS to the default one.

        When ``skip_qos_swap`` or QoS enforcement is active, clears the
        ``GrpSubmitJobs`` pause lever and never writes ``set qos=`` — that
        overwrite is the ERRED/OK flap on clusters where DefQOS is not yet
        in the allowed list (slurmdbd 23.11+), and would wipe a dedicated
        per-account QoS.

        Otherwise writes ``qos_default`` to the account unless we can confirm
        the account is already on it. An unknown current QoS (empty read)
        used to skip the reset, but that left accounts stuck in pause
        whenever the QoS query failed to return a row — for example, against
        clusters where ``list associations format=qos`` doesn't surface
        account-level QoS until a user is added. ``sacctmgr modify
        account set qos=`` is idempotent, so the extra write when the
        account happens to already be on default is harmless.
        """
        if self._use_grp_submit_jobs_lever():
            logger.info(
                "Restoring account %s via GrpSubmitJobs=-1 "
                "(skip_qos_swap or QoS enforcement); not setting qos=",
                resource_backend_id,
            )
            self.client.set_account_grp_submit_jobs(resource_backend_id, -1)
            return True
        current_qos = self.client.get_current_account_qos(resource_backend_id)
        default_qos = self.backend_settings.get("qos_default", "normal")

        logger.info("The current QoS is %s", current_qos or "(unknown)")

        if current_qos and current_qos == default_qos:
            logger.info("The account already has the default QoS (%s)", default_qos)
            self._last_qos = current_qos
            return False

        logger.info("Setting %s QoS", default_qos)
        self._swap_account_qos(resource_backend_id, default_qos)
        self._last_qos = default_qos
        logger.info("The new QoS is %s", default_qos)

        return True

    def get_resource_metadata(self, resource_backend_id: str) -> dict:
        """Return backend metadata for the SLURM account (QoS only for now).

        Reuses the QoS value cached by restore/pause/downscale if available,
        avoiding a duplicate sacctmgr query.
        """
        qos = getattr(self, "_last_qos", None)
        if qos is None:
            qos = self.client.get_current_account_qos(resource_backend_id)
        else:
            self._last_qos = None  # consume the cached value
        return {"qos": qos}

    def _get_usage_report(
        self, resource_backend_ids: list[str]
    ) -> dict[str, dict[str, dict[str, int]]]:
        """Example output.

        {
            "account_name": {
                "TOTAL_ACCOUNT_USAGE": {
                    'cpu': 1,
                    'gres/gpu': 2,
                    'mem': 3,
                },
                "user1": {
                    'cpu': 1,
                    'gres/gpu': 2,
                    'mem': 3,
                },
            }
        }
        """
        report: dict[str, dict[str, dict[str, int]]] = {}
        lines = self.client.get_usage_report(resource_backend_ids, timezone=self.timezone)

        for line in lines:
            report.setdefault(line.account, {}).setdefault(line.user, {})
            tres_usage = line.tres_usage
            user_usage_existing = report[line.account][line.user]
            user_usage_new = backend_utils.sum_dicts([user_usage_existing, tres_usage])
            report[line.account][line.user] = user_usage_new

        for account_usage in report.values():
            usages_per_user = list(account_usage.values())
            total = backend_utils.sum_dicts(usages_per_user)
            account_usage["TOTAL_ACCOUNT_USAGE"] = total

        return self._convert_usage_report(report)

    def get_usage_report_for_period(
        self,
        resource_backend_ids: list[str],
        year: int,
        month: int,
        waldur_resource: WaldurResource | None = None,  # noqa: ARG002
    ) -> dict[str, dict[str, dict[str, int]]]:
        """Generate usage report for a specific billing period.

        Args:
            resource_backend_ids: List of SLURM account names to query
            year: Year to query (e.g., 2024)
            month: Month to query (1-12)
            waldur_resource: Optional Waldur resource (unused for SLURM)

        Returns:
            Dictionary with same structure as _get_usage_report() but for historical data
        """
        report: dict[str, dict[str, dict[str, int]]] = {}
        lines = self.client.get_historical_usage_report(resource_backend_ids, year, month)

        for line in lines:
            report.setdefault(line.account, {}).setdefault(line.user, {})
            tres_usage = line.tres_usage
            user_usage_existing = report[line.account][line.user]
            user_usage_new = backend_utils.sum_dicts([user_usage_existing, tres_usage])
            report[line.account][line.user] = user_usage_new

        for account_usage in report.values():
            usages_per_user = list(account_usage.values())
            total = backend_utils.sum_dicts(usages_per_user)
            account_usage["TOTAL_ACCOUNT_USAGE"] = total

        return self._convert_usage_report(report)

    def get_software_catalog(self) -> SoftwareCatalogReport | None:
        """Collect the cluster's software from the sources in ``software_catalog``."""
        section = self.backend_settings.get(SETTINGS_KEY)
        if not section:
            return None
        return software_catalog.collect(SlurmSoftwareCatalogSettings.model_validate(section))

    def _convert_usage_report(
        self, report: dict[str, dict[str, dict[str, int]]]
    ) -> dict[str, dict[str, dict[str, int]]]:
        """Convert SLURM TRES usage to Waldur component units.

        When ``target_components`` are configured, uses the ComponentMapper
        reverse conversion.  Otherwise falls back to standard unit_factor
        division.
        """
        report_converted: dict[str, dict[str, dict[str, int]]] = {}
        for account, account_usage in report.items():
            report_converted[account] = {}
            for username, usage_dict in account_usage.items():
                if not self._component_mapper.is_passthrough:
                    float_usage = {k: float(v) for k, v in usage_dict.items()}
                    source_usage = self._component_mapper.convert_usage_from_target(float_usage)
                    converted = {k: round(v) for k, v in source_usage.items()}
                else:
                    converted = utils.convert_slurm_units_to_waldur_ones(
                        self.backend_components, usage_dict
                    )
                report_converted[account][username] = converted
        return report_converted

    def list_active_user_jobs(self, account: str, user: str) -> list[str]:
        """List active jobs for account and user."""
        logger.info("Listing jobs for account %s and user %s", account, user)
        return self.client.list_active_user_jobs(account, user)

    def cancel_active_jobs_for_account_user(self, account: str, user: str) -> None:
        """Cancel account the active jobs for the specified account and user."""
        logger.info("Cancelling jobs for the account %s and user %s", account, user)
        self.client.cancel_active_user_jobs(account, user)

    def _pre_delete_user_actions(self, resource_backend_id: str, username: str) -> None:
        if not self.client.check_user_exists(username):
            logger.info(
                'The user "%s" does not exist in the cluster, skipping job cancellation', username
            )
            return
        job_ids = self.list_active_user_jobs(resource_backend_id, username)
        if len(job_ids) > 0:
            logger.info(
                "The active jobs for account %s and user %s: %s",
                resource_backend_id,
                username,
                ", ".join(job_ids),
            )
            self.cancel_active_jobs_for_account_user(resource_backend_id, username)

    def _pre_delete_resource(self, waldur_resource: WaldurResource) -> None:
        """Block submissions, cancel jobs, delete associations, and clean up LDAP/QoS."""
        backend_id = waldur_resource.backend_id
        self._block_submissions_before_delete(backend_id)
        if self.client.account_has_users(backend_id):
            logger.info("Cancelling all active jobs for account %s", backend_id)
            self.client.cancel_active_user_jobs(backend_id)
            logger.info("Removing all users from account %s", backend_id)
            self.client.delete_all_users_from_account(backend_id)

        # Clean up per-account QoS
        if self._qos_config.get("enabled") and self.client.qos_exists(backend_id):
            try:
                self.client.delete_qos(backend_id)
                logger.info("Deleted QoS %s", backend_id)
            except BackendError:
                logger.exception("Failed to delete QoS %s", backend_id)

        # Clean up LDAP project group
        if self._ldap_client:
            self._heal_legacy_project_group(waldur_resource)
            try:
                self._ldap_client.delete_group(backend_id)
                logger.info("Deleted LDAP project group %s", backend_id)
            except BackendError:
                logger.exception("Failed to delete LDAP project group %s", backend_id)

    def _block_submissions_before_delete(self, backend_id: str) -> None:
        """Pause the account before it is torn down.

        If the removal that follows fails (slurmdbd answers "Job(s) active,
        cancel job(s) before remove" while it still counts a job as running),
        the account would otherwise stay open and its users could keep
        submitting jobs until a later attempt succeeds. The pause goes through
        the configured lever (``GrpSubmitJobs=0`` or ``qos_paused``), which
        ``restore_resource`` undoes if the resource is kept after all. It is
        best effort: failing to pause must not stop the termination.
        """
        try:
            if not self.pause_resource(backend_id):
                logger.warning(
                    "Account %s was not paused before deletion; new submissions stay "
                    "possible until it is removed",
                    backend_id,
                )
        except BackendError:
            logger.exception("Failed to pause account %s before deletion", backend_id)
        # pause_resource caches the QoS it set for get_resource_metadata; this
        # account is going away, so it must not be reported for the next one.
        self._last_qos = None

    def get_resource_limits(self, resource_backend_id: str) -> dict[str, int]:
        """Get account (or QoS) limits converted to Waldur-readable values.

        Each is what SLURM holds in Waldur units (``held / unit_factor``), a fraction
        included: the limits sync writes these back to Waldur every cycle, so flooring
        here would undo the fraction ``_collect_resource_limits`` wrote at creation.
        """
        if self._qos_apply_limits():
            raw_limits = self.client.get_qos_grp_tres_mins(resource_backend_id)
        else:
            raw_limits = self.client.get_resource_limits(resource_backend_id)
        held = {
            key: held_in_waldur_units(value, self.backend_components[key].get("unit_factor", 1))
            for key, value in raw_limits.items()
            if key in self.backend_components
        }
        # Fractions travel under the int signature, as in ``_collect_resource_limits``.
        return cast("dict[str, int]", held)

    def _setup_resource_limits(
        self, resource_backend_id: str, waldur_resource: WaldurResource
    ) -> dict[str, int]:
        """Set create-time limits on the account or, when opted in, the QoS."""
        if not self._qos_apply_limits():
            self._qos_created_this_cycle = False
            return super()._setup_resource_limits(resource_backend_id, waldur_resource)

        resource_backend_limits, waldur_limits = self._collect_resource_limits(waldur_resource)
        if not resource_backend_limits:
            logger.info("Skipping setting of limits")
            self._qos_created_this_cycle = False
            return {}

        converted_limits = {
            key: value // self.backend_components[key].get("unit_factor", 1)
            for key, value in resource_backend_limits.items()
            if key in self.backend_components
        }
        limits_str = backend_utils.prettify_limits(
            converted_limits or resource_backend_limits, self.backend_components
        )
        logger.info("Setting resource backend limits to: \n%s", limits_str)
        # Only reset RawUsage when _on_backend_resource_created just created this QoS.
        reset_raw_usage = self._qos_created_this_cycle
        self._qos_created_this_cycle = False
        self._write_allocation_limits(
            resource_backend_id, resource_backend_limits, reset_raw_usage=reset_raw_usage
        )
        return waldur_limits

    def set_resource_limits(self, resource_backend_id: str, limits: dict[str, int]) -> None:
        """Set limits using ComponentMapper when target_components are configured.

        The base class only applies unit_factor, which is incorrect when
        ComponentMapper converts Waldur components (e.g. node_hours) to
        SLURM TRES (e.g. cpu, gpu). When apply_limits_to_qos is set, the
        converted values are written to the per-account QoS.

        Every value is floored to whole TRES-minutes, with a warning when that
        drops part of the limit; ``decimal_places`` is not honoured here.
        """
        if not self._component_mapper.is_passthrough:
            limit_based_components = [
                component
                for component, data in self.backend_components.items()
                if data["accounting_type"] in ("limit", "one")
            ]
            limit_values = {k: v for k, v in limits.items() if k in limit_based_components}
            converted = self._component_mapper.convert_limits_to_target(limit_values)
            # SLURM takes whole TRES-minutes, whatever precision a target declares.
            int_limits = {k: fit_limit(k, v) for k, v in converted.items()}
            self._write_allocation_limits(resource_backend_id, int_limits)
            return
        # Not the base's conversion: it honours a declared ``decimal_places``, and
        # sacctmgr refuses a fractional TRES-minute whatever the configuration says.
        converted_limits = {
            key: fit_limit(key, value * self.backend_components.get(key, {}).get("unit_factor", 1))
            for key, value in limits.items()
        }
        if self._qos_apply_limits():
            self._write_allocation_limits(resource_backend_id, converted_limits)
            return
        self.client.set_resource_limits(resource_backend_id, converted_limits)

    def sync_resource_end_date(
        self,
        waldur_resource: WaldurResource,
        waldur_rest_client: AuthenticatedClient,  # noqa: ARG002
    ) -> None:
        """Recalculate SLURM limits when end_date changes (e.g., renewal).

        For prepaid resources, GrpTRESMins = limit * duration_months * unit_factor.
        When end_date is extended via renewal, the total budget must be recalculated.
        """
        if not self.has_prepaid_components():
            return
        backend_id = waldur_resource.backend_id
        if not backend_id:
            return
        backend_limits, _ = self._collect_resource_limits(waldur_resource)
        if backend_limits:
            logger.info(
                "Syncing prepaid limits for %s: %s",
                backend_id,
                backend_limits,
            )
            self._write_allocation_limits(backend_id, backend_limits)

    def set_resource_user_limits(
        self, resource_backend_id: str, username: str, limits: dict[str, int]
    ) -> None:
        """Set limits for a specific user in a resource on the backend."""
        converted_limits = {
            key: value * self.backend_components[key]["unit_factor"]
            for key, value in limits.items()
        }
        super().set_resource_user_limits(resource_backend_id, username, converted_limits)

    # ===== PERIODIC LIMITS EXTENSION =====

    def apply_periodic_settings(
        self,
        resource_id: str,
        settings: dict,
        config: dict | None = None,  # noqa: ARG002
    ) -> dict:
        """Apply periodic settings calculated by Waldur with emulator support."""
        logger.info("Applying periodic settings for resource %s", resource_id)
        logger.debug("Settings: %s", settings)

        # Get periodic limits configuration
        periodic_config = self.backend_settings.get("periodic_limits", {})
        if not periodic_config.get("enabled", False):
            logger.warning("Periodic limits not enabled, skipping apply_periodic_settings")
            return {"success": False, "reason": "periodic_limits_not_enabled"}

        # Check if running in emulator mode
        if periodic_config.get("emulator_mode", False):
            return self._apply_settings_emulator(resource_id, settings, periodic_config)

        return self._apply_settings_production(resource_id, settings, periodic_config)

    def _apply_settings_emulator(self, resource_id: str, settings: dict, config: dict) -> dict:
        """Apply settings to SLURM emulator via API."""
        emulator_url = config.get("emulator_base_url", "http://localhost:8080")
        logger.info("Applying settings to SLURM emulator at %s", emulator_url)

        try:
            # Apply fairshare
            if settings.get("fairshare"):
                logger.debug(
                    "Setting fairshare=%s for account %s", settings["fairshare"], resource_id
                )
                response = httpx.post(
                    f"{emulator_url}/api/apply-periodic-settings",
                    json={"resource_id": resource_id, "fairshare": settings["fairshare"]},
                    timeout=10,
                )
                response.raise_for_status()

            # Apply limits
            if settings.get("grp_tres_mins"):
                logger.debug(
                    "Setting GrpTRESMins=%s for account %s", settings["grp_tres_mins"], resource_id
                )
                response = httpx.post(
                    f"{emulator_url}/api/apply-periodic-settings",
                    json={"resource_id": resource_id, "grp_tres_mins": settings["grp_tres_mins"]},
                    timeout=10,
                )
                response.raise_for_status()

            # Reset raw usage if requested
            if settings.get("reset_raw_usage"):
                logger.debug("Resetting raw usage for account %s", resource_id)
                response = httpx.post(
                    f"{emulator_url}/api/apply-periodic-settings",
                    json={"resource_id": resource_id, "reset_raw_usage": True},
                    timeout=10,
                )
                response.raise_for_status()

            logger.info("Successfully applied settings to emulator")
            return {"success": True, "mode": PeriodicSettingsMode.EMULATOR.value}

        except httpx.HTTPError as e:
            logger.error("Failed to apply settings to emulator: %s", e)
            return {"success": False, "error": str(e), "mode": PeriodicSettingsMode.EMULATOR.value}
        except Exception as e:
            logger.error("Unexpected error applying settings to emulator: %s", e)
            return {"success": False, "error": str(e), "mode": PeriodicSettingsMode.EMULATOR.value}

    def _fairshare_is_current(self, resource_id: str, target: int) -> bool:
        """Return True when SLURM already holds the target fairshare value.

        Reads the account's current fairshare and compares it against the
        target. Any read failure, unknown value, or non-numeric comparison
        returns False so the caller falls back to applying the setting — a
        stale read must never suppress a needed change.
        """
        try:
            current = self.client.get_account_fairshare(resource_id)
        except Exception as e:
            logger.debug(
                "Could not read current fairshare for account %s (%s); applying",
                resource_id,
                e,
            )
            return False
        if current is None:
            return False
        try:
            return int(current) == int(target)
        except (TypeError, ValueError):
            return False

    def _changed_tres_limits(
        self, resource_id: str, limit_type: str, target: dict
    ) -> dict | None:
        """Return only the TRES entries whose value differs from SLURM state.

        An empty dict means every requested TRES already matches (nothing to
        apply). Any read failure or unknown current state returns the full
        target so the caller applies it — a failed read never skips a change.
        """
        try:
            current_all = self.client.get_account_limits(resource_id)
        except Exception as e:
            logger.debug(
                "Could not read current limits for account %s (%s); applying",
                resource_id,
                e,
            )
            return dict(target)
        if current_all is None:
            return dict(target)
        current = current_all.get(limit_type) or {}
        # Current values are strings (see SlurmClient._parse_tres_string); the
        # target may carry ints, so compare on the string form of both.
        return {
            tres: value for tres, value in target.items() if str(current.get(tres)) != str(value)
        }

    def _apply_settings_production(self, resource_id: str, settings: dict, config: dict) -> dict:
        """Apply settings to production SLURM cluster.

        Each setting is diffed against current SLURM state and skipped when
        unchanged, so periodic re-applies with identical values produce no
        ``sacctmgr modify`` calls. Reads are fail-safe: a failed or unknown
        read falls back to applying the setting.
        """
        logger.info("Applying settings to production SLURM cluster")
        self.client.clear_executed_commands()

        try:
            # Apply fairshare only when it differs from current SLURM state.
            if settings.get("fairshare"):
                if self._fairshare_is_current(resource_id, settings["fairshare"]):
                    logger.debug(
                        "Fairshare for account %s already %s; skipping",
                        resource_id,
                        settings["fairshare"],
                    )
                else:
                    logger.debug(
                        "Setting fairshare=%s for account %s", settings["fairshare"], resource_id
                    )
                    self.client.set_account_fairshare(resource_id, settings["fairshare"])

            # Apply only the TRES limits that actually changed.
            if settings.get("grp_tres_mins") or settings.get("max_tres_mins"):
                limit_type = settings.get("limit_type", config.get("limit_type", "GrpTRESMins"))
                limits = settings.get("grp_tres_mins") or settings.get("max_tres_mins") or {}
                changed = self._changed_tres_limits(resource_id, limit_type, limits)
                if changed:
                    logger.debug("Setting %s=%s for account %s", limit_type, changed, resource_id)
                    self.client.set_account_limits(resource_id, limit_type, changed)
                else:
                    logger.debug(
                        "%s for account %s already matches %s; skipping",
                        limit_type,
                        resource_id,
                        limits,
                    )

            # Reset raw usage if requested. This is not gated on a diff: the
            # caller only sets the flag when a reset is due, and the target
            # value (0) is transient by nature.
            if settings.get("reset_raw_usage"):
                logger.debug("Resetting raw usage for account %s", resource_id)
                self.client.reset_raw_usage(resource_id)

            logger.info("Successfully applied settings to production SLURM")
            return {
                "success": True,
                "mode": PeriodicSettingsMode.PRODUCTION.value,
                "commands_executed": list(self.client.executed_commands),
            }

        except Exception as e:
            logger.error("Failed to apply settings to production SLURM: %s", e)
            return {
                "success": False,
                "error": str(e),
                "mode": PeriodicSettingsMode.PRODUCTION.value,
                "commands_executed": list(self.client.executed_commands),
            }
