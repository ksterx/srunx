"""Sweep crash recovery resumes on the recorded cluster, never a default."""

from __future__ import annotations

import pytest

from srunx.common.config import activate_config, load_settings
from srunx.runtime.sweep.context import load_sweep_context, record_sweep_context
from srunx.runtime.sweep.reconciler import SweepReconciler, SweepRecoveryRefused


def test_record_uses_active_cluster(add_clusters):
    add_clusters("gpu")
    assert load_sweep_context(1) is None
    record_sweep_context(1)  # nothing active: nothing recorded
    assert load_sweep_context(1) is None
    with activate_config(load_settings(reload=True).effective("gpu")):
        record_sweep_context(1)
    ctx = load_sweep_context(1)
    assert ctx is not None and ctx.cluster == "gpu"


def _sweep(sweep_id: int, source: str = "web"):
    from datetime import UTC, datetime

    from srunx.observability.storage.models import SweepRun

    return SweepRun(
        id=sweep_id,
        name="s",
        status="running",
        matrix={},
        fail_fast=False,
        max_parallel=1,
        cell_count=1,
        submission_source=source,
        started_at=datetime.now(UTC),
    )


def test_provider_refuses_unknown_context():
    from srunx.web.app import _build_web_executor_factory_provider

    provider = _build_web_executor_factory_provider()
    with pytest.raises(SweepRecoveryRefused):
        provider(_sweep(42))
    assert provider(_sweep(42, "cli")) is None


def test_provider_refuses_local_cluster():
    from srunx.web.app import _build_web_executor_factory_provider

    with activate_config(load_settings(reload=True).effective("local")):
        record_sweep_context(7)
    with pytest.raises(SweepRecoveryRefused):
        _build_web_executor_factory_provider()(_sweep(7))


def test_reconciler_does_not_fall_back_when_refused():
    def provider(_sweep):
        raise SweepRecoveryRefused("no")

    with pytest.raises(SweepRecoveryRefused):
        SweepReconciler._resolve_bundle(_sweep(1), provider)

    def broken(_sweep):
        raise RuntimeError("other")

    assert SweepReconciler._resolve_bundle(_sweep(1), broken) is None


def test_provider_restores_config_and_project(tmp_path):
    from srunx.web.app import _build_web_executor_factory_provider
    from tests.conftest import append_user_config

    append_user_config(
        '[clusters.gpu]\ntransport = "ssh"\nhostname = "gpu.example"\n'
        'username = "u"\n[clusters.gpu.defaults.resources]\npartition = "a100"'
    )
    root = tmp_path / "p"
    (root / ".srunx").mkdir(parents=True)
    (root / ".srunx" / "config.toml").write_text(
        'name = "p"\n[clusters.gpu]\nremote_dir = "/r/p"\n'
    )
    from srunx.common.config import use_project

    with (
        use_project(root),
        activate_config(load_settings(reload=True).effective("gpu")),
    ):
        record_sweep_context(9)
    bundle = _build_web_executor_factory_provider()(_sweep(9))
    try:
        assert bundle.config.resources.partition == "a100"
        assert bundle.project_root == str(root.resolve())
        assert [m.remote for m in bundle.submission_context.mounts] == ["/r/p"]

        from srunx.common.config import active_config
        from srunx.runtime.sweep.reconciler import _bundle_scope

        with _bundle_scope(bundle):
            assert active_config() is bundle.config
            assert load_settings().project_root == root.resolve()
        assert active_config() is None
    finally:
        bundle.cleanup()


@pytest.mark.parametrize(
    ("jobs", "max_parallel", "pool_env", "expected"),
    [
        (2, 3, None, 6),  # same sizing as a new sweep: jobs x parallel cells
        (2, 3, "1", 6),  # SRUNX_SSH_POOL_SIZE no longer decides it
        (20, 8, None, 32),  # capped like executor_pool_size
    ],
)
def test_resumed_sweep_pool_is_sized_like_a_new_sweep(
    tmp_path, monkeypatch, jobs, max_parallel, pool_env, expected
):
    from srunx.runtime.workflow.runner import executor_pool_size
    from srunx.web import app as web_app
    from tests.conftest import append_user_config

    append_user_config(
        '[clusters.gpu]\ntransport = "ssh"\nhostname = "gpu.example"\nusername = "u"\n'
    )
    if pool_env is not None:
        monkeypatch.setenv("SRUNX_SSH_POOL_SIZE", pool_env)
    yaml_path = tmp_path / "w.yaml"
    yaml_path.write_text(
        "name: w\njobs:\n"
        + "".join(f"  - name: j{i}\n    command: ['echo']\n" for i in range(jobs))
    )
    with activate_config(load_settings(reload=True).effective("gpu")):
        record_sweep_context(11)

    sizes: list[int] = []

    class RecordingPool:
        def __init__(self, spec, *, callbacks, size):
            sizes.append(size)

        def lease(self, *a, **k): ...

        def close(self): ...

    monkeypatch.setattr(web_app, "SlurmSSHExecutorPool", RecordingPool)
    sweep = _sweep(11).model_copy(
        update={"workflow_yaml_path": str(yaml_path), "max_parallel": max_parallel}
    )
    bundle = web_app._build_web_executor_factory_provider()(sweep)
    assert bundle is not None
    assert sizes == [expected]
    assert expected == executor_pool_size(jobs, parallel_runs=max_parallel)


def test_resumed_sweep_pool_without_a_readable_workflow_uses_the_job_cap(
    monkeypatch,
):
    from srunx.runtime.workflow.runner import MAX_PARALLEL_JOBS, executor_pool_size
    from srunx.web import app as web_app
    from tests.conftest import append_user_config

    append_user_config(
        '[clusters.gpu]\ntransport = "ssh"\nhostname = "gpu.example"\nusername = "u"\n'
    )
    with activate_config(load_settings(reload=True).effective("gpu")):
        record_sweep_context(12)
    sizes: list[int] = []

    class RecordingPool:
        def __init__(self, spec, *, callbacks, size):
            sizes.append(size)

        def lease(self, *a, **k): ...

        def close(self): ...

    monkeypatch.setattr(web_app, "SlurmSSHExecutorPool", RecordingPool)
    sweep = _sweep(12).model_copy(update={"max_parallel": 2})
    assert web_app._build_web_executor_factory_provider()(sweep) is not None
    assert sizes == [executor_pool_size(MAX_PARALLEL_JOBS, parallel_runs=2)]
