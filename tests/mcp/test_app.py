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


class TestToolsDoNotBlock:
    """A pending wait must not stop the server answering other tool calls."""

    def test_second_call_returns_while_wait_for_job_is_pending(self):
        import time
        from contextlib import contextmanager
        from unittest.mock import MagicMock, patch

        from srunx.mcp import server  # noqa: F401 - registers every tool
        from srunx.slurm.protocols import JobSnapshot

        wait_rt = MagicMock()
        wait_rt.transport_type = "ssh"
        wait_rt.job_ops.queue_by_ids.side_effect = lambda ids, **_kw: {
            ids[0]: JobSnapshot(status="RUNNING")
        }
        polls = {"n": 0}
        orig = wait_rt.job_ops.queue_by_ids.side_effect

        def counting(ids, **kw):
            polls["n"] += 1
            return orig(ids, **kw)

        wait_rt.job_ops.queue_by_ids.side_effect = counting

        status_rt = MagicMock()
        status_rt.transport_type = "ssh"
        job = MagicMock()
        job.name = "j"
        job.job_id = "5"
        job._status.value = "RUNNING"
        del job.script_path
        del job.command
        for attr in (
            "partition",
            "user",
            "elapsed_time",
            "nodes",
            "nodelist",
            "cpus",
            "gpus",
        ):
            setattr(job, attr, None)
        status_rt.job_ops.status.return_value = job

        @contextmanager
        def fake_transport(cluster, **kw):
            # A slow, blocking cluster call: it must run off the event loop.
            time.sleep(0.2)
            yield status_rt

        finished: dict[str, float] = {}

        async def main() -> None:
            async def wait_call() -> None:
                await mcp.call_tool(
                    "wait_for_job",
                    {
                        "job_id": "5",
                        "cluster": "c",
                        "timeout_seconds": 30,
                        "interval_seconds": 1,
                    },
                )
                finished["wait"] = time.monotonic()

            async with anyio.create_task_group() as tg:
                tg.start_soon(wait_call)
                while polls["n"] == 0:  # the wait is now in flight
                    await anyio.sleep(0.01)
                with anyio.fail_after(5):
                    await mcp.call_tool(
                        "get_job_status", {"job_id": "5", "cluster": "c"}
                    )
                finished["second"] = time.monotonic()
                assert "wait" not in finished
                tg.cancel_scope.cancel()

        with (
            patch(
                "srunx.mcp.tools.jobs.open_mcp_transport",
                lambda cluster: (wait_rt, lambda: None),
            ),
            patch("srunx.mcp.tools.jobs.mcp_transport", fake_transport),
        ):
            anyio.run(main)
        assert "second" in finished and "wait" not in finished
