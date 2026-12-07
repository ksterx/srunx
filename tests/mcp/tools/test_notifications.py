"""Tests for srunx.mcp.tools.notifications (list_endpoints, attach_notification)."""

from __future__ import annotations

import json
from unittest.mock import patch

import pytest

from srunx.mcp.tools.notifications import attach_notification, list_endpoints
from srunx.observability.storage.connection import initialized_connection
from srunx.observability.storage.repositories.endpoints import EndpointRepository

WEBHOOK = "https://hooks.slack.com/services/TSENTINEL/BSENTINEL/XSENTINEL"


def _seed(name="primary", disabled=False) -> int:
    with initialized_connection() as conn:
        repo = EndpointRepository(conn)
        endpoint_id = repo.create(
            kind="slack_webhook", name=name, config={"webhook_url": WEBHOOK}
        )
        if disabled:
            repo.disable(endpoint_id)
        return endpoint_id


def _targets() -> list[str]:
    with initialized_connection() as conn:
        return [r[0] for r in conn.execute("SELECT target_ref FROM watches")]


class TestListEndpoints:
    def test_empty(self):
        result = list_endpoints()
        assert result["success"] is True
        assert result["endpoints"] == []

    def test_name_kind_enabled_only(self):
        _seed("primary")
        _seed("old", disabled=True)
        result = list_endpoints()
        assert result["endpoints"] == [
            {"name": "primary", "kind": "slack_webhook", "enabled": True},
            {"name": "old", "kind": "slack_webhook", "enabled": False},
        ]

    def test_no_url_or_config_in_output(self):
        _seed()
        blob = json.dumps(list_endpoints())
        assert "SENTINEL" not in blob and "hooks.slack.com" not in blob
        assert "webhook_url" not in blob and '"config"' not in blob

    def test_docstring_names_the_delivery_poller(self):
        assert "DeliveryPoller" in (list_endpoints.__doc__ or "")


class TestAttachNotification:
    def test_attaches_watch_and_subscription(self):
        _seed()
        result = attach_notification(
            job_id="123_4", cluster="local", endpoint="primary", preset="terminal"
        )
        assert result["success"] is True, result
        assert isinstance(result["watch_id"], int)
        assert isinstance(result["subscription_id"], int)
        assert "DeliveryPoller" in result["note"]
        assert _targets() == ["job:local:123_4"]

    def test_omitted_preset_uses_the_configured_default(self):
        from tests.conftest import append_user_config

        _seed()
        append_user_config('[notifications]\ndefault_preset = "all"\n')
        result = attach_notification(job_id="5", cluster="local", endpoint="primary")
        assert result["success"] is True, result
        from srunx.observability.storage.connection import initialized_connection

        with initialized_connection() as conn:
            presets = [r[0] for r in conn.execute("SELECT preset FROM subscriptions")]
        assert presets == ["all"]

    def test_scheduler_key_comes_from_the_explicit_cluster(self):
        _seed()
        with patch(
            "srunx.mcp.tools.notifications.peek_scheduler_key", return_value="ssh:dgx"
        ) as peek:
            result = attach_notification(job_id="9", cluster="dgx", endpoint="primary")
        assert result["success"] is True
        assert peek.call_args.kwargs["policy"].allow_implicit is False
        assert _targets() == ["job:ssh:dgx:9"]

    def test_second_attach_reuses(self):
        _seed()
        first = attach_notification(job_id="9", cluster="local", endpoint="primary")
        second = attach_notification(job_id="9", cluster="local", endpoint="primary")
        assert second["watch_id"] == first["watch_id"]
        assert second["subscription_id"] == first["subscription_id"]
        assert "already" in second["note"].lower()

    @pytest.mark.parametrize(
        "kwargs,setup,code",
        [
            ({"endpoint": "missing"}, None, "endpoint_not_found"),
            (
                {"endpoint": "primary"},
                lambda: _seed(disabled=True),
                "endpoint_disabled",
            ),
            (
                {"endpoint": "primary", "preset": "bogus"},
                _seed,
                "invalid_preset",
            ),
            (
                {"endpoint": "primary", "preset": "digest"},
                _seed,
                "unsupported_preset",
            ),
        ],
    )
    def test_typed_errors_have_distinct_codes(self, kwargs, setup, code):
        if setup:
            setup()
        result = attach_notification(job_id="9", cluster="local", **kwargs)
        assert result["success"] is False
        assert result["error_code"] == code
        assert result["error"]
        assert _targets() == []

    def test_error_messages_differ(self):
        _seed()
        messages = {
            attach_notification(job_id="9", cluster="local", endpoint="nope")["error"],
            attach_notification(
                job_id="9", cluster="local", endpoint="primary", preset="bogus"
            )["error"],
            attach_notification(
                job_id="9", cluster="local", endpoint="primary", preset="digest"
            )["error"],
        }
        assert len(messages) == 3

    @pytest.mark.parametrize("bad", ["12a", "", "123+0"])
    def test_bad_job_id_is_usage_error(self, bad):
        _seed()
        result = attach_notification(job_id=bad, cluster="local", endpoint="primary")
        assert result["error_code"] == "usage_error"

    @pytest.mark.parametrize("bad", [None, ""])
    def test_cluster_required(self, bad):
        _seed()
        result = attach_notification(job_id="9", cluster=bad, endpoint="primary")
        assert result["error_code"] == "usage_error"
        assert _targets() == []

    def test_endpoint_required(self):
        result = attach_notification(job_id="9", cluster="local", endpoint="")
        assert result["error_code"] == "usage_error"

    def test_docstring_names_the_delivery_poller(self):
        assert "DeliveryPoller" in (attach_notification.__doc__ or "")

    def test_no_url_in_output(self):
        _seed()
        result = attach_notification(job_id="9", cluster="local", endpoint="primary")
        assert "SENTINEL" not in json.dumps(result)
