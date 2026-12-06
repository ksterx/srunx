"""Job threads of ``WorkflowRunner`` inherit the caller's ContextVars."""

from __future__ import annotations

from typing import Any
from unittest.mock import Mock, patch

from srunx.common.config import SrunxConfig, activate_config, get_config
from srunx.domain import Job, JobEnvironment, JobStatus, Workflow
from srunx.runtime.workflow.runner import WorkflowRunner


@patch("srunx.runtime.workflow.runner._transition_workflow_run")
@patch("srunx.observability.storage.cli_helpers.create_cli_workflow_run")
@patch("srunx.runtime.workflow.runner.Slurm")
def test_job_thread_sees_active_config(
    mock_slurm_class: Mock, mock_create: Mock, _transition: Mock
) -> None:
    mock_create.return_value = 1
    seen: list[Any] = []

    def run(job: Any, **_kwargs: Any) -> Any:
        seen.append(get_config())
        job.status = JobStatus.COMPLETED
        return job

    mock_slurm_class.return_value.run.side_effect = run

    job = Job(
        name="j",
        command=["echo"],
        environment=JobEnvironment(conda="env"),
    )
    job._status = JobStatus.PENDING
    runner = WorkflowRunner(Workflow(name="w", jobs=[job]))

    config = SrunxConfig(log_dir="sentinel-log-dir")
    with activate_config(config):
        runner.run()

    assert seen == [config]
