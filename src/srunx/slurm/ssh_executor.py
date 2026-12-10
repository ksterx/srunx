"""Bounded connection pool + SSH executor for Web sweep dispatch.

Step 4 of the Phase 2 SSH sweep integration. Provides:

* :class:`SSHWorkflowJobExecutor` — a protocol-conforming executor that
  checks a pooled :class:`~srunx.slurm.clients.ssh.SlurmSSHClient` out
  for each remote operation.
* :class:`SlurmSSHExecutorPool` — a thread-safe bounded pool of pre-built
  clients for concurrent sweep cells, exposing a context-manager factory
  that satisfies :data:`~srunx.slurm.protocols.WorkflowJobExecutorFactory`.

The pool keeps at most ``size`` SSH sessions open to the cluster and
discards clients whose paramiko transport dropped, so a sweep of N
cells never fans out into N bespoke SSH connections.
"""

from __future__ import annotations

import queue
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING

from srunx.common.logging import get_logger
from srunx.slurm.clients.ssh import SlurmSSHClient, SlurmSSHClientSpec
from srunx.slurm.monitor import EndWatch, poll_until_terminal
from srunx.slurm.protocols import WorkflowJobExecutor

if TYPE_CHECKING:
    from srunx.callbacks import Callback
    from srunx.domain import RunnableJobType
    from srunx.runtime.rendering import SubmissionRenderContext
    from srunx.runtime.workflow.control import RunControl
    from srunx.slurm.protocols import QueueAnswer

logger = get_logger(__name__)


class PoolLeaseTimeoutError(TimeoutError):
    """No pooled client became free within the pool's ``lease_timeout``.

    Distinct from a ``TimeoutError`` raised by the SSH operation itself,
    so a status poll can tell "every client is busy" (try again at the
    next poll) from "the cluster did not answer".
    """


class SSHWorkflowJobExecutor:
    """:class:`WorkflowJobExecutor` that checks a client out per operation.

    Yielded by :meth:`SlurmSSHExecutorPool.lease`. Each remote operation
    (``sbatch``, every status poll, ``scancel``, a log read) checks a
    client out of the pool and returns it as soon as the operation ends,
    so a job does not hold an SSH session across the sleeps of its
    monitor loop. The pool's size then bounds the operations in flight,
    not the jobs being monitored, and a ``scancel`` gets a client while
    every job of a wide sweep is still running (#269).
    """

    def __init__(self, pool: SlurmSSHExecutorPool) -> None:
        self._pool = pool

    def run(
        self,
        job: RunnableJobType,
        *,
        workflow_name: str | None = None,
        workflow_run_id: int | None = None,
        submission_context: SubmissionRenderContext | None = None,
        control: RunControl | None = None,
    ) -> RunnableJobType:
        """Submit *job* and poll it to a terminal status.

        Same phases and results as :meth:`SlurmSSHClient.run` (including
        ``submission_context`` path translation and ``control``
        cancellation); only the client checkout is per operation.
        """
        with self._pool._checkout() as client:
            submitted = client._submit_for_run(
                job,
                workflow_name=workflow_name,
                workflow_run_id=workflow_run_id,
                submission_context=submission_context,
                control=control,
            )
        # The callbacks and the terminal bookkeeping below do no SSH I/O,
        # so they may use ``client`` after it went back to the pool.
        client._announce_submitted(submitted.job)
        watch = EndWatch(submitted.job_id)

        def poll(job_id: str) -> str | None:
            answer = self._poll_status(job_id)
            return None if answer is None else watch.judge(answer)

        terminal_status = poll_until_terminal(
            submitted.job_id,
            poll,
            control=control,
            cluster=client._profile_name,
        )
        return client._finish_run(submitted, terminal_status)

    def _poll_status(self, job_id: str) -> QueueAnswer | None:
        """One status poll (the monitors' own-cluster query, #299); ``None``
        when no client became free in time.

        The job is already on the cluster, so failing it because the pool
        was busy would let the runner retry (resubmit) a running job. An SSH
        error (``TransportError``) is no answer too, but
        :func:`~srunx.slurm.monitor.poll_until_terminal` handles it; a
        closed pool still raises, which ends the monitor as a
        ``JobOutcomeUnknownError`` (never resubmitted, #291).
        """
        try:
            with self._pool._checkout() as client:
                return client.query_states([job_id], own_cluster=True)
        except PoolLeaseTimeoutError as exc:
            logger.warning("Skipped a status poll of job {}: {}", job_id, exc)
            return None

    def cancel(self, job_id: str) -> None:
        """``scancel`` *job_id* through a pooled client."""
        with self._pool._checkout() as client:
            client.cancel(job_id)

    def get_job_output_detailed(
        self,
        job_id: int | str,
        job_name: str | None = None,
        skip_content: bool = False,
    ) -> dict[str, str | list[str] | None]:
        """Delegate to :meth:`SlurmSSHClient.get_job_output_detailed`."""
        with self._pool._checkout() as client:
            return client.get_job_output_detailed(
                job_id, job_name=job_name, skip_content=skip_content
            )


class SlurmSSHExecutorPool:
    """Bounded pool of :class:`SlurmSSHClient` clones for concurrent leases.

    :meth:`lease` yields a protocol-conforming executor whose remote
    operations each check a client out (:meth:`_checkout`). On release the
    client is either returned to the free queue (if healthy) or discarded
    (if the transport dropped), so a broken connection never poisons
    subsequent sweep cells.

    Construction is cheap (no SSH I/O); clients are built lazily on first
    checkout. The pool is thread-safe: checkouts beyond ``size`` wait on
    the free queue (up to ``lease_timeout`` seconds) rather than minting
    extra sessions.

    Example::

        pool = SlurmSSHExecutorPool(client.connection_spec, size=8)
        try:
            runner = WorkflowRunner(workflow, executor_factory=pool.lease)
            runner.run()
        finally:
            pool.close()
    """

    def __init__(
        self,
        spec: SlurmSSHClientSpec,
        *,
        callbacks: Sequence[Callback] | None = None,
        size: int = 8,
        submission_source: str = "web",
        lease_timeout: float = 30.0,
    ) -> None:
        if size <= 0:
            raise ValueError(f"Pool size must be positive, got {size}")
        self._spec = spec
        self._lease_timeout = lease_timeout
        self._callbacks: list[Callback] = list(callbacks) if callbacks else []
        self._size = size
        # Propagated into each cloned client's ``submission_source`` so
        # per-cell sweep jobs record the correct transport origin in
        # ``jobs.submission_source`` (see review fix #7).
        self._submission_source = submission_source
        # Unbounded internal queue so release is always non-blocking; we
        # gate creation via ``_created`` so ``_free`` never holds more than
        # ``size`` clients.
        self._free: queue.Queue[SlurmSSHClient] = queue.Queue()
        self._created = 0
        self._closed = False
        self._lock = threading.Lock()

    @property
    def size(self) -> int:
        """Maximum number of concurrent clients."""
        return self._size

    def _build_client(self) -> SlurmSSHClient:
        """Mint a fresh client from the pool's connection spec.

        Does not connect eagerly — :meth:`SlurmSSHClient.run` and sibling
        SSH I/O methods call ``_ensure_connected`` on their first use.
        """
        return SlurmSSHClient.from_spec(
            self._spec,
            callbacks=self._callbacks,
            submission_source=self._submission_source,
        )

    def _acquire(self, timeout: float | None = None) -> SlurmSSHClient:
        """Pop a free client, build a new one, or block up to ``timeout``
        (default: the pool's ``lease_timeout``)."""
        if timeout is None:
            timeout = self._lease_timeout
        if self._closed:
            raise RuntimeError("SlurmSSHExecutorPool is closed")

        # Fast path: pick up a free client.
        try:
            return self._free.get_nowait()
        except queue.Empty:
            pass

        # Slow path: build a new client if under the cap.
        with self._lock:
            if self._closed:
                raise RuntimeError("SlurmSSHExecutorPool is closed")
            if self._created < self._size:
                client = self._build_client()
                self._created += 1
                return client

        # Pool is at capacity — block until a lease is released.
        try:
            return self._free.get(timeout=timeout)
        except queue.Empty as exc:
            raise PoolLeaseTimeoutError(
                f"Timed out after {timeout}s waiting for a pooled SSH client"
            ) from exc

    def _release(self, client: SlurmSSHClient) -> None:
        """Return ``client`` to the pool, or discard it if broken.

        The pool being closed implies the caller should disconnect too —
        drop the client in that case to honour the close contract.
        """
        if self._closed:
            self._disconnect_safely(client)
            with self._lock:
                self._created = max(0, self._created - 1)
            return

        try:
            healthy = client.is_connected
        except Exception:  # noqa: BLE001
            healthy = False

        if healthy:
            self._free.put_nowait(client)
        else:
            self._disconnect_safely(client)
            with self._lock:
                self._created = max(0, self._created - 1)

    @staticmethod
    def _disconnect_safely(client: SlurmSSHClient) -> None:
        """Call ``client.disconnect`` and swallow any errors."""
        try:
            client.disconnect()
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Client disconnect failed: {exc}")

    @contextmanager
    def lease(self) -> Iterator[WorkflowJobExecutor]:
        """Context manager yielding an executor backed by this pool.

        Signature matches :data:`WorkflowJobExecutorFactory`, so this
        method can be passed directly as the runner's factory kwarg::

            runner = WorkflowRunner(workflow, executor_factory=pool.lease)

        Holds no client itself: the executor checks one out per remote
        operation (see :class:`SSHWorkflowJobExecutor`).
        """
        if self._closed:
            raise RuntimeError("SlurmSSHExecutorPool is closed")
        yield SSHWorkflowJobExecutor(self)

    @contextmanager
    def _checkout(self) -> Iterator[SlurmSSHClient]:
        """Hold one pooled client for a single remote operation.

        Waits up to ``lease_timeout`` for a free client, then raises
        :class:`PoolLeaseTimeoutError`.
        """
        client = self._acquire()
        try:
            yield client
        finally:
            self._release(client)

    def close(self) -> None:
        """Drain + disconnect every pooled client. Idempotent."""
        with self._lock:
            if self._closed:
                return
            self._closed = True

        while True:
            try:
                client = self._free.get_nowait()
            except queue.Empty:
                break
            self._disconnect_safely(client)

        with self._lock:
            self._created = 0

    def __enter__(self) -> SlurmSSHExecutorPool:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()
