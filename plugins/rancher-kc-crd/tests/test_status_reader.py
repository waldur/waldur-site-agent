"""Unit tests for status_reader (pure logic, no I/O)."""

from waldur_site_agent_rancher_kc_crd import status_reader as s

# ---------------------------------------------------------------------
# build_backend_metadata
# ---------------------------------------------------------------------


class TestBuildBackendMetadata:
    def test_minimal_status(self):
        status = {
            "phase": "Ready",
            "rancherProjectId": "p-abc",
            # Even when a stale CR carries namespaceName from operator
            # 0.2.x, build_backend_metadata must not surface it.
            "namespaceName": "team-alpha",
        }
        md = s.build_backend_metadata(status)
        assert md["phase"] == "Ready"
        assert md["rancher_project_id"] == "p-abc"
        assert "namespace_name" not in md
        # No noisy nulls.
        assert "failing_conditions" not in md

    def test_failing_conditions_surfaced(self):
        status = {
            "phase": "Error",
            "conditions": [
                {"type": "RancherBindingsReady", "status": "True"},
                {
                    "type": "KeycloakGroupsReady",
                    "status": "False",
                    "reason": "AuthFailed",
                    "message": "401 from Keycloak",
                },
            ],
        }
        md = s.build_backend_metadata(status)
        assert md["failing_conditions"] == [
            {
                "type": "KeycloakGroupsReady",
                "status": "False",
                "reason": "AuthFailed",
                "message": "401 from Keycloak",
            }
        ]

    def test_role_bindings_summary(self):
        status = {
            "keycloakRoleBindings": [
                {
                    "groupName": "c_x_admin",
                    "keycloakGroupId": "kg-1",
                    "rancherBindingId": "rb-1",
                }
            ]
        }
        md = s.build_backend_metadata(status)
        assert md["role_bindings"] == [
            {
                "group_name": "c_x_admin",
                "keycloak_group_id": "kg-1",
                "rancher_binding_id": "rb-1",
            }
        ]

    def test_empty_status_returns_empty_dict(self):
        assert s.build_backend_metadata({}) == {}


# ---------------------------------------------------------------------
# is_terminal_failure
# ---------------------------------------------------------------------


class TestIsTerminalFailure:
    def test_returns_none_when_phase_not_error(self):
        assert s.is_terminal_failure({"phase": "Ready"}) is None
        assert s.is_terminal_failure({"phase": "Pending"}) is None

    def test_returns_aggregated_messages_when_failed(self):
        status = {
            "phase": "Error",
            "conditions": [
                {"status": "False", "message": "Rancher 500"},
                {"status": "False", "message": "Keycloak 401"},
            ],
        }
        assert s.is_terminal_failure(status) == "Rancher 500; Keycloak 401"

    def test_fallback_message_when_no_condition_messages(self):
        assert (
            s.is_terminal_failure({"phase": "Error"})
            == "Operator reports Error phase"
        )
