"""Tests for srunx.mcp.app (tool registration helpers)."""

from __future__ import annotations

import inspect
import threading
from typing import Any

import anyio

from srunx.mcp.app import blocking_tool, mcp


def _server() -> Any:
    return type(mcp)("test")


class TestBlockingTool:
    def test_returns_original_sync_function(self):
        def tool_a(x: int = 1) -> dict[str, Any]:
            """Doc A."""
            return {"x": x}

        assert blocking_tool(server=_server())(tool_a) is tool_a
        assert tool_a(3) == {"x": 3}

    def test_registers_async_wrapper_with_signature_and_doc(self):
        def tool_b(x: int, y: str = "s") -> dict[str, Any]:
            """Doc B."""
            return {}

        registered: list[Any] = []

        class Fake:
            def tool(self, **kwargs: Any):
                def deco(fn: Any) -> Any:
                    registered.append(fn)
                    return fn

                return deco

        blocking_tool(server=Fake())(tool_b)
        (wrapper,) = registered
        assert inspect.iscoroutinefunction(wrapper)
        assert wrapper.__doc__ == "Doc B."
        assert wrapper.__name__ == "tool_b"
        assert inspect.signature(wrapper) == inspect.signature(tool_b)

    def test_body_runs_off_the_event_loop_thread(self):
        seen: dict[str, int] = {}

        def tool_c() -> dict[str, Any]:
            """Doc C."""
            seen["tool"] = threading.get_ident()
            return {"ok": True}

        server = _server()
        blocking_tool(server=server)(tool_c)

        async def main() -> None:
            seen["loop"] = threading.get_ident()
            await server.call_tool("tool_c", {})

        anyio.run(main)
        assert seen["tool"] != seen["loop"]
