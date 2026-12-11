"""Tests for the LiteLLM spend/usage HTTP client."""

from __future__ import annotations

from unittest import mock

import httpx
import pytest
from waldur_site_agent_litellm.usage_client import (
    DEFAULT_TIMEOUT,
    LiteLLMUsageBackendError,
    LiteLLMUsageClient,
    _metric_values,
)

SETTINGS = {"api_url": "http://litellm:4000/", "api_token": "sk-master"}


def _client() -> LiteLLMUsageClient:
    return LiteLLMUsageClient(dict(SETTINGS))


def _ok(json_body: object) -> mock.Mock:
    response = mock.Mock(status_code=200)
    response.raise_for_status = mock.Mock()
    response.json.return_value = json_body
    return response


def _day(date: str, api_keys: dict, extra_breakdown: object = None) -> dict:
    breakdown = {"api_keys": api_keys}
    if extra_breakdown is not None:
        breakdown.update(extra_breakdown)
    return {"date": date, "breakdown": breakdown}


def _entry(alias: str, prompt: int, completion: int, spend: float) -> dict:
    return {
        "metadata": {"key_alias": alias, "team_id": None},
        "metrics": {
            "prompt_tokens": prompt,
            "completion_tokens": completion,
            "spend": spend,
        },
    }


def test_requires_api_url_and_token() -> None:
    with pytest.raises(LiteLLMUsageBackendError):
        LiteLLMUsageClient({"api_token": "sk-master"})
    with pytest.raises(LiteLLMUsageBackendError):
        LiteLLMUsageClient({"api_url": "http://litellm:4000"})


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_ping_requires_a_connected_database(mock_client_cls: mock.Mock) -> None:
    instance = mock_client_cls.return_value
    instance.get.return_value = _ok({"status": "healthy", "db": "connected"})
    assert _client().ping() is True
    # Authenticated, so a proxy that gates /health/readiness is not read as down.
    # The auth header lives on the pooled client, so every call carries it.
    assert mock_client_cls.call_args.kwargs["headers"]["Authorization"] == "Bearer sk-master"

    instance.get.return_value = _ok({"status": "healthy", "db": "Not connected"})
    assert _client().ping() is False


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_ping_survives_a_connection_error(mock_client_cls: mock.Mock) -> None:
    instance = mock_client_cls.return_value
    instance.get.side_effect = httpx.ConnectError("refused")
    assert _client().ping() is False


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_rows_are_keyed_by_alias_not_by_hash(mock_client_cls: mock.Mock) -> None:
    instance = mock_client_cls.return_value
    instance.get.return_value = _ok(
        {
            "results": [_day("2026-08-01", {"hash-a": _entry("res-1", 10, 20, 0.5)})],
            "metadata": {"total_pages": 1, "has_more": False},
        }
    )

    rows = _client().get_usage_rows("2026-08-01", "2026-08-31")

    # A rotation that goes through delete-and-mint changes the hash but keeps the
    # alias, so attributing by hash would split a slot's month in two.
    assert rows == [
        {
            "date": "2026-08-01",
            "key_alias": "res-1",
            "input_tokens": 10,
            "output_tokens": 20,
            "uncached_input_tokens": 10,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "token_cost": 0.5,
        }
    ]


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_only_the_api_keys_breakdown_is_read(mock_client_cls: mock.Mock) -> None:
    instance = mock_client_cls.return_value
    instance.get.return_value = _ok(
        {
            "results": [
                _day(
                    "2026-08-01",
                    {"hash-a": _entry("res-1", 10, 20, 0.5)},
                    # The same spend reappears here, split by model and model group.
                    # Walking these too would bill the tenant two or three times over.
                    {
                        "models": {
                            "gpt-4o": {
                                "api_key_breakdown": {
                                    "hash-a": _entry("res-1", 10, 20, 0.5)
                                }
                            }
                        },
                        "model_groups": {
                            "gpt": {
                                "api_key_breakdown": {
                                    "hash-a": _entry("res-1", 10, 20, 0.5)
                                }
                            }
                        },
                    },
                )
            ],
            "metadata": {"total_pages": 1, "has_more": False},
        }
    )

    assert len(_client().get_usage_rows("2026-08-01", "2026-08-31")) == 1


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_a_key_used_on_several_days_yields_a_row_per_day(mock_client_cls: mock.Mock) -> None:
    instance = mock_client_cls.return_value
    instance.get.return_value = _ok(
        {
            "results": [
                _day("2026-08-01", {"hash-a": _entry("res-1", 10, 20, 0.5)}),
                _day("2026-08-02", {"hash-a": _entry("res-1", 5, 6, 0.25)}),
            ],
            "metadata": {"total_pages": 1, "has_more": False},
        }
    )
    rows = _client().get_usage_rows("2026-08-01", "2026-08-31")
    assert [row["input_tokens"] for row in rows] == [10, 5]


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_rows_carry_the_prompt_cache_figures(mock_client_cls: mock.Mock) -> None:
    # LiteLLM counts both cache figures inside prompt_tokens. They are passed on as they
    # are, input_tokens keeps the whole of it, and uncached_input_tokens is the rest.
    instance = mock_client_cls.return_value
    entry = _entry("res-1", 1000, 20, 0.5)
    entry["metrics"].update(cache_read_input_tokens=600, cache_creation_input_tokens=300)
    entities = {"entities": {"ada@example.com": {"api_key_breakdown": {"hash-a": entry}}}}
    instance.get.return_value = _ok(
        {
            "results": [_day("2026-08-01", {"hash-a": entry}, entities)],
            "metadata": {"total_pages": 1, "has_more": False},
        }
    )
    client = _client()

    (key_row,) = client.get_usage_rows("2026-08-01", "2026-08-31")
    (user_row,) = client.get_user_usage_rows("2026-08-01", "2026-08-31")

    for row in (key_row, user_row):
        assert (
            row["input_tokens"],
            row["uncached_input_tokens"],
            row["cache_read_tokens"],
            row["cache_write_tokens"],
        ) == (1000, 100, 600, 300)


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_a_proxy_without_cache_figures_reports_them_as_zero(mock_client_cls: mock.Mock) -> None:
    # Covers all three row builders: key rows, person rows split by key, and the
    # person total used when a day has no key split.
    instance = mock_client_cls.return_value
    by_key = {
        "entities": {
            "ada@example.com": {"api_key_breakdown": {"hash-a": _entry("res-1", 10, 20, 0.5)}}
        }
    }
    no_key_split = {
        "entities": {
            "ada@example.com": {"metrics": {"prompt_tokens": 5, "completion_tokens": 6}}
        }
    }
    instance.get.return_value = _ok(
        {
            "results": [
                _day("2026-08-01", {"hash-a": _entry("res-1", 10, 20, 0.5)}, by_key),
                _day("2026-08-02", {}, no_key_split),
            ],
            "metadata": {"total_pages": 1, "has_more": False},
        }
    )
    client = _client()

    rows = client.get_usage_rows("2026-08-01", "2026-08-31") + client.get_user_usage_rows(
        "2026-08-01", "2026-08-31"
    )

    assert len(rows) == 3
    for row in rows:
        assert (row["cache_read_tokens"], row["cache_write_tokens"]) == (0, 0)
        # With nothing cached, the whole prompt is uncached.
        assert row["uncached_input_tokens"] == row["input_tokens"]


def test_uncached_input_tokens_never_go_negative() -> None:
    # A provider reporting cache counts outside prompt_tokens must not produce negative
    # usage, which Waldur refuses.
    metrics = _metric_values(
        {"prompt_tokens": 10, "cache_read_input_tokens": 25, "cache_creation_input_tokens": 5}
    )

    assert metrics["uncached_input_tokens"] == 0
    assert (metrics["cache_read_tokens"], metrics["cache_write_tokens"]) == (25, 5)


def test_null_cache_figures_read_as_zero() -> None:
    # A proxy with no cache data for a row may send null rather than omit the field.
    metrics = _metric_values(
        {"prompt_tokens": 7, "cache_read_input_tokens": None, "cache_creation_input_tokens": None}
    )

    assert (metrics["cache_read_tokens"], metrics["cache_write_tokens"]) == (0, 0)
    assert metrics["uncached_input_tokens"] == 7


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_each_person_row_carries_the_day_it_was_recorded_on(mock_client_cls: mock.Mock) -> None:
    # The day is what lets the reporting backend bill a row to whoever owned the address
    # then, rather than to whoever owns it when the report runs.
    instance = mock_client_cls.return_value
    by_key = {
        "entities": {
            "ada@example.com": {"api_key_breakdown": {"hash-s": _entry("shared", 10, 20, 0.5)}}
        }
    }
    no_key_split = {
        "entities": {
            "ada@example.com": {"metrics": {"prompt_tokens": 5, "completion_tokens": 6}}
        }
    }
    instance.get.return_value = _ok(
        {
            "results": [
                _day("2026-08-01", {}, by_key),
                _day("2026-08-02", {}, no_key_split),
            ],
            "metadata": {"total_pages": 1, "has_more": False},
        }
    )

    rows = _client().get_user_usage_rows("2026-08-01", "2026-08-31")

    assert [(row["date"], row["user_id"], row["input_tokens"]) for row in rows] == [
        ("2026-08-01", "ada@example.com", 10),
        ("2026-08-02", "ada@example.com", 5),
    ]


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_a_timestamped_day_is_cut_to_the_date(mock_client_cls: mock.Mock) -> None:
    # Ownership periods compare plain dates; a time tail would put a period's last day
    # outside it.
    instance = mock_client_cls.return_value
    entities = {"entities": {"ada@example.com": {"metrics": {"prompt_tokens": 1}}}}
    instance.get.return_value = _ok(
        {
            "results": [_day("2026-08-01T00:00:00", {}, entities)],
            "metadata": {"total_pages": 1, "has_more": False},
        }
    )

    rows = _client().get_user_usage_rows("2026-08-01", "2026-08-31")

    assert rows[0]["date"] == "2026-08-01"


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_a_key_with_no_alias_is_skipped(mock_client_cls: mock.Mock) -> None:
    instance = mock_client_cls.return_value
    instance.get.return_value = _ok(
        {
            "results": [
                _day(
                    "2026-08-01",
                    {
                        "hash-a": {"metadata": {}, "metrics": {"prompt_tokens": 9}},
                        "hash-b": _entry("res-1", 10, 20, 0.5),
                    },
                )
            ],
            "metadata": {"total_pages": 1, "has_more": False},
        }
    )
    # A key deleted before the sweep, or one minted outside the agent, has no
    # resource to bill.
    rows = _client().get_usage_rows("2026-08-01", "2026-08-31")
    assert [row["key_alias"] for row in rows] == ["res-1"]


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_user_rows_carry_the_key_each_was_served_on(mock_client_cls: mock.Mock) -> None:
    instance = mock_client_cls.return_value
    instance.get.return_value = _ok(
        {
            "results": [
                _day(
                    "2026-08-01",
                    {"h-1": _entry("res-1", 10, 20, 0.5), "h-s": _entry("shared", 1, 2, 0.1)},
                    {
                        "entities": {
                            "ada@example.com": {
                                "metrics": {"prompt_tokens": 11, "completion_tokens": 22},
                                "api_key_breakdown": {
                                    "h-1": _entry("res-1", 10, 20, 0.5),
                                    "h-s": _entry("shared", 1, 2, 0.1),
                                },
                            }
                        }
                    },
                )
            ],
            "metadata": {"total_pages": 1, "has_more": False},
        }
    )

    rows = _client().get_user_usage_rows("2026-08-01", "2026-08-31")

    assert [(row["key_alias"], row["input_tokens"]) for row in rows] == [
        ("res-1", 10),
        ("shared", 1),
    ]
    assert all("day_key_aliases" not in row for row in rows)
    # The hash names a shared key configured without an alias (``openwebui.shared_keys``).
    assert [row["key_hash"] for row in rows] == ["h-1", "h-s"]


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_a_user_row_with_no_key_split_carries_the_days_keys(mock_client_cls: mock.Mock) -> None:
    # An older proxy gives the entity total only. The day's keys go with it, so the
    # caller can tell whether it may hold usage already billed by alias.
    instance = mock_client_cls.return_value
    instance.get.return_value = _ok(
        {
            "results": [
                _day(
                    "2026-08-01",
                    {
                        "h-1": _entry("res-1", 10, 20, 0.5),
                        "h-x": {"metadata": {}, "metrics": {}},
                    },
                    {
                        "entities": {
                            "ada@example.com": {
                                "metrics": {"prompt_tokens": 11, "completion_tokens": 22}
                            }
                        }
                    },
                )
            ],
            "metadata": {"total_pages": 1, "has_more": False},
        }
    )

    (row,) = _client().get_user_usage_rows("2026-08-01", "2026-08-31")

    assert row["key_alias"] is None
    assert row["input_tokens"] == 11
    assert row["day_key_aliases"] == ["res-1", None]
    assert row["day_key_hashes"] == ["h-1", "h-x"]


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_paging_follows_has_more(mock_client_cls: mock.Mock) -> None:
    instance = mock_client_cls.return_value
    instance.get.side_effect = [
        _ok(
            {
                "results": [_day("2026-08-01", {"a": _entry("res-1", 1, 1, 0.1)})],
                "metadata": {"total_pages": 2, "has_more": True},
            }
        ),
        _ok(
            {
                "results": [_day("2026-08-02", {"a": _entry("res-1", 2, 2, 0.2)})],
                "metadata": {"total_pages": 2, "has_more": False},
            }
        ),
    ]

    rows = _client().get_usage_rows("2026-08-01", "2026-08-31")

    assert len(rows) == 2
    assert instance.get.call_args_list[1].kwargs["params"]["page"] == 2


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_an_empty_page_stops_the_walk_despite_a_stuck_has_more(
    mock_client_cls: mock.Mock,
) -> None:
    # A proxy that never clears has_more (or reports it without a total_pages) would
    # otherwise keep the loop going for all MAX_PAGES requests inside one pass.
    instance = mock_client_cls.return_value
    instance.get.side_effect = [
        _ok(
            {
                "results": [_day("2026-08-01", {"h1": _entry("res1-1", 5, 7, 0.5)})],
                "metadata": {"has_more": True},
            }
        ),
        _ok({"results": [], "metadata": {"has_more": True}}),
    ]

    rows = _client().get_usage_rows("2026-08-01", "2026-08-31")

    assert len(rows) == 1
    assert instance.get.call_count == 2


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_the_day_in_progress_is_requested(mock_client_cls: mock.Mock) -> None:
    instance = mock_client_cls.return_value
    instance.get.return_value = _ok({"results": [], "metadata": {"total_pages": 1}})

    _client().get_usage_rows("2026-08-01", "2026-08-31")

    params = instance.get.call_args.kwargs["params"]
    # Without this the proxy can omit today, so every cycle before midnight would
    # report the month as zero.
    assert params["include_current_utc_day"] == "true"
    assert params["start_date"] == "2026-08-01"
    assert params["end_date"] == "2026-08-31"


@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_http_and_json_failures_are_wrapped(mock_client_cls: mock.Mock) -> None:
    instance = mock_client_cls.return_value
    instance.get.side_effect = httpx.ConnectError("refused")
    with pytest.raises(LiteLLMUsageBackendError):
        _client().get_usage_rows("2026-08-01", "2026-08-31")

    response = _ok(None)
    response.json.side_effect = ValueError("not json")
    instance.get.side_effect = None
    instance.get.return_value = response
    with pytest.raises(LiteLLMUsageBackendError):
        _client().get_usage_rows("2026-08-01", "2026-08-31")


def test_the_usage_client_shares_the_settings_defaults() -> None:
    client = LiteLLMUsageClient({**SETTINGS, "verify_ssl": None, "timeout": None})
    assert client.verify_ssl is True
    assert client.timeout == DEFAULT_TIMEOUT


@mock.patch("waldur_site_agent_litellm.usage_client.MAX_PAGES", 2)
@mock.patch("waldur_site_agent_litellm.usage_client.httpx.Client")
def test_a_walk_that_reaches_the_page_cap_fails_instead_of_reporting_part(
    mock_client_cls: mock.Mock,
) -> None:
    # A month is reported whole and may go down, so a truncated one would overwrite a
    # complete one in Waldur.
    page = _ok(
        {
            "results": [_day("2026-08-01", {"h1": _entry("res1-1", 5, 7, 0.5)})],
            "metadata": {"has_more": True, "total_pages": 5},
        }
    )
    mock_client_cls.return_value.get.return_value = page

    with pytest.raises(LiteLLMUsageBackendError, match="more than 2 pages"):
        _client().get_usage_rows("2026-08-01", "2026-08-31")

    assert mock_client_cls.return_value.get.call_count == 2
