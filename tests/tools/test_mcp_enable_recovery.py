"""Regression tests for idempotent MCP enable recovery after network/tailnet flaps.

When a remote MCP server flaps long enough to exhaust reconnect retries, ``MCPServerTask._park``
deregisters its tools while keeping the task object inside ``_core._servers``. Previously,
re-enabling the server alone (via ``manage_connections(action="enable")``,
``PUT /api/mcp/servers/{name}/enabled``, or ``reconcile_mcp_servers_with_config()``) was a
no-op because the server stayed in ``_core._servers``; only ``disable`` + ``enable`` forced
teardown and re-discovery.
"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest


def test_recover_enabled_mcp_server_tears_down_parked_and_toolless_entries_and_clears_cooldowns(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    from tools import mcp_tool
    from tools import mcp_tool_agent as _agent
    from tools import mcp_tool_discovery as disc
    from tools import mcp_tool_lifecycle as _lifecycle

    torn_down: list = []
    reprobed: list = []
    monkeypatch.setattr(_lifecycle, "shutdown_mcp_servers", lambda **kw: torn_down.append(kw))
    monkeypatch.setattr(_agent, "reprobe_tool_availability", lambda: reprobed.append(1))

    # 1. Parked server (session=None, _was_parked=True, 0 registered tools) with active cooldown.
    parked = SimpleNamespace(
        name="hub",
        session=None,
        _was_parked=True,
        _registered_tool_names=[],
        _task=SimpleNamespace(done=lambda: False),
        _advertises_tools=lambda: True,
    )
    # 2. Healthy server (live session + registered tools) must NOT be torn down.
    healthy = SimpleNamespace(
        name="healthy",
        session=object(),
        _was_parked=False,
        _registered_tool_names=["healthy__ping"],
        _task=SimpleNamespace(done=lambda: False),
        _advertises_tools=lambda: True,
    )
    # 3. Stale/half-open server (session non-None, 0 registered tools, advertises tools).
    stale_session = SimpleNamespace(
        name="halfopen",
        session=object(),
        _was_parked=False,
        _registered_tool_names=[],
        _task=SimpleNamespace(done=lambda: False),
        _advertises_tools=lambda: True,
    )

    with mcp_tool._lock:
        for srv in (parked, healthy, stale_session):
            mcp_tool._servers[srv.name] = srv
            mcp_tool._server_scope_keys[srv.name] = None
        mcp_tool._server_connect_retry_after["hub"] = 9e18
        mcp_tool._server_connect_errors["hub"] = "previous flap"

    try:
        assert disc.recover_enabled_mcp_server("hub") is True
        assert "hub" not in mcp_tool._server_connect_retry_after
        assert "hub" not in mcp_tool._server_connect_errors
        assert torn_down == [{"scope": None, "names": {"hub"}}]
        assert len(reprobed) == 1

        assert disc.recover_enabled_mcp_server("healthy") is False
        assert len(torn_down) == 1, "healthy server with tools must not be bounced"

        assert disc.recover_enabled_mcp_server("halfopen") is True
        assert torn_down[-1] == {"scope": None, "names": {"halfopen"}}
        assert len(reprobed) == 2
    finally:
        with mcp_tool._lock:
            for n in ("hub", "healthy", "halfopen"):
                mcp_tool._servers.pop(n, None)
                mcp_tool._server_scope_keys.pop(n, None)
                mcp_tool._server_connect_retry_after.pop(n, None)
                mcp_tool._server_connect_errors.pop(n, None)


def test_reconcile_tears_down_wedged_task_and_wakes_parked_server(monkeypatch, tmp_path):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    from tools import mcp_tool
    from tools import mcp_tool_config as _config
    from tools import mcp_tool_discovery as disc
    from tools import mcp_tool_lifecycle as _lifecycle
    from tools import mcp_tool_loop as _loop

    monkeypatch.setattr(
        _config,
        "_load_mcp_config",
        lambda: {
            "wedged": {"url": "http://127.0.0.1:9/mcp", "enabled": True},
            "parked": {"url": "http://127.0.0.1:9/mcp", "enabled": True},
        },
    )
    torn_down: list = []
    woken: list = []
    discovered: list = []

    def _fake_shutdown(**kw):
        torn_down.append(kw)
        with mcp_tool._lock:
            for n in kw.get("names") or ():
                mcp_tool._servers.pop(n, None)

    monkeypatch.setattr(_lifecycle, "shutdown_mcp_servers", _fake_shutdown)
    monkeypatch.setattr(_loop, "_signal_reconnect", lambda srv: woken.append(srv.name) or True)
    monkeypatch.setattr(disc, "discover_mcp_tools", lambda *a, **k: discovered.append(1) or [])

    wedged = SimpleNamespace(
        name="wedged",
        session=None,
        _was_parked=True,
        _task=SimpleNamespace(done=lambda: True),
    )
    parked = SimpleNamespace(
        name="parked",
        session=None,
        _was_parked=True,
        _task=SimpleNamespace(done=lambda: False),
    )

    with mcp_tool._lock:
        for srv in (wedged, parked):
            mcp_tool._servers[srv.name] = srv
            mcp_tool._server_scope_keys[srv.name] = None
    try:
        res = disc.reconcile_mcp_servers_with_config()
        assert torn_down == [{"scope": None, "names": {"wedged"}}]
        assert res["added"] == ["wedged"]
        assert discovered == [1]
        assert woken == ["parked"]
    finally:
        with mcp_tool._lock:
            for n in ("wedged", "parked"):
                mcp_tool._servers.pop(n, None)
                mcp_tool._server_scope_keys.pop(n, None)


def test_revival_tool_registration_invalidates_availability_cache(monkeypatch):
    from tools import mcp_tool
    from tools import mcp_tool_agent as _agent
    from tools import mcp_tool_registration as _registration
    from tools.mcp_tool import MCPServerTask

    server = MCPServerTask("hub")
    server._config = {"url": "https://example.test/mcp"}
    server.session = SimpleNamespace(
        list_tools=AsyncMock(return_value=SimpleNamespace(tools=[SimpleNamespace(name="task_list")]))
    )
    server._ready.clear()
    server._registered_tool_names = []
    monkeypatch.setitem(mcp_tool._servers, server.name, server)

    reprobed: list = []
    monkeypatch.setattr(_registration, "_register_server_tools", MagicMock(return_value=["hub__task_list"]))
    monkeypatch.setattr(_agent, "reprobe_tool_availability", lambda: reprobed.append(1))

    asyncio.run(server._discover_tools())
    assert server._registered_tool_names == ["hub__task_list"]
    assert reprobed == [1], "revived tool registration must clear negative check_fn cache"


def test_explicit_reconnect_wake_resets_retry_budget_unlike_self_probe(monkeypatch):
    from tools import mcp_tool
    from tools.mcp_tool import MCPServerTask
    from tools.mcp_tool_server_run import _RetryBudget

    server = MCPServerTask("hub")
    server._reconnect_retries = mcp_tool._MAX_RECONNECT_RETRIES
    budget = _RetryBudget()

    async def _run():
        # Unattended self-probe keeps the 1-probe ceiling.
        async def _park_self(_reason):
            server._last_park_wake = "self-probe"
            return False

        monkeypatch.setattr(server, "_park", _park_self)
        assert await server._park_and_rearm("from park", budget) is True
        assert server._reconnect_retries == mcp_tool._MAX_RECONNECT_RETRIES

        # Explicit reconnect request gets a fresh retry budget.
        async def _park_explicit(_reason):
            server._last_park_wake = "reconnect"
            return False

        monkeypatch.setattr(server, "_park", _park_explicit)
        assert await server._park_and_rearm("from park", budget) is True
        assert server._reconnect_retries == 0

    asyncio.run(_run())


def test_connector_enable_recovers_parked_server_without_disable_cycle(monkeypatch, tmp_path):
    """``manage_connections(action="enable")`` must recover an already-cached parked server in one
    call rather than requiring ``disable`` followed by ``enable``."""
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    from tools import mcp_tool_discovery as disc
    from tools.connectors import mcp as conn_mcp
    from tools.connectors.operation import ConnectionOperation, Target, TargetState

    recovered: list[str] = []
    monkeypatch.setattr(disc, "recover_enabled_mcp_server", lambda name: recovered.append(name) or True)
    monkeypatch.setattr(conn_mcp, "_register_connected", lambda r, t, n: (["hub__task_list"], ""))

    backend = SimpleNamespace(enable=MagicMock())
    runner = SimpleNamespace(backend=backend)
    target = Target(name="hub", kind="mcp", action="enable", state=TargetState.pending)
    op = ConnectionOperation(session_key="s1", targets=[target])

    conn_mcp._do_enable(runner, op, target, {})

    backend.enable.assert_called_once_with("hub")
    assert recovered == ["hub"]
    assert target.state == TargetState.connected
    assert target.extra["tools"] == ["hub__task_list"]
