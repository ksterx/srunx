"""Phase 4: resolve_transport and TransportRegistry tests.

Covers the Phase-4 AC:

* cluster selection order (design §5) and errors for missing / unknown clusters
* AC-8.5: unknown SSH cluster returns ``None`` from the registry (no crash).
* Plus banner emission semantics (REQ-7 / AC-10.2).
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from srunx.common.exceptions import TransportSelectionError
from srunx.transport import (
    ResolvedTransport,
    TransportHandle,
    TransportPolicy,
    TransportRegistry,
    peek_scheduler_key,
    resolve_transport,
    resolve_transport_source,
)
from srunx.transport import registry as _registry


def _write_user(text: str) -> None:
    from srunx.common import paths
    from srunx.common.config import clear_settings_cache

    paths.user_config_path().write_text(text)
    clear_settings_cache()


CLUSTERS = """
default_cluster = "local"

[clusters.local]
transport = "local"

[clusters.foo]
transport = "ssh"
host = "foo"

[clusters.envc]
transport = "ssh"
host = "envc"
"""


def _fake_ssh_handle(name: str) -> TransportHandle:
    return TransportHandle(
        scheduler_key=f"ssh:{name}",
        profile_name=name,
        transport_type="ssh",
        job_ops=MagicMock(),
        queue_client=MagicMock(),
        executor_factory=MagicMock(),
        submission_context=None,
        cluster_name=name,
    )


class TestResolveTransport:
    def test_default_cluster_is_used_and_announced(self, capsys):
        with resolve_transport() as rt:
            assert rt.scheduler_key == "local"
            assert rt.source == "config"
            assert rt.transport_type == "local"
            assert rt.cluster_name == "local"
            assert rt.profile_name is None
            assert rt.executor_factory is not None
            assert rt.submission_context is None
        assert "Local SLURM" in capsys.readouterr().err

    def test_no_cluster_is_an_error(self):
        _write_user('[clusters.local]\ntransport = "local"\n')
        with pytest.raises(TransportSelectionError, match="No cluster selected"):
            with resolve_transport():
                pass

    def test_unknown_cluster_is_an_error(self):
        with pytest.raises(TransportSelectionError, match="Unknown cluster"):
            with resolve_transport(cluster="nope"):
                pass

    def test_empty_cluster_is_an_error(self):
        with pytest.raises(TransportSelectionError):
            with resolve_transport(cluster="  "):
                pass

    def test_env_selects_cluster(self, monkeypatch, capsys):
        _write_user(CLUSTERS)
        monkeypatch.setenv("SRUNX_CLUSTER", "envc")
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(_fake_ssh_handle("envc"), None),
        ):
            with resolve_transport() as rt:
                assert rt.source == "env"
                assert rt.scheduler_key == "ssh:envc"
        assert "via $SRUNX_CLUSTER" in capsys.readouterr().err

    def test_explicit_cluster_beats_env(self, monkeypatch):
        _write_user(CLUSTERS)
        monkeypatch.setenv("SRUNX_CLUSTER", "envc")
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(_fake_ssh_handle("foo"), None),
        ) as build:
            with resolve_transport(cluster="foo") as rt:
                assert rt.source == "--cluster"
                assert rt.scheduler_key == "ssh:foo"
            args, kwargs = build.call_args
            assert args == ("foo",)
            assert kwargs.get("callbacks") is None
            assert kwargs.get("submission_source") == "cli"
            assert kwargs.get("mount_name") is None
            assert kwargs.get("pool_size") == 2

    def test_explicit_local_cluster_beats_env(self, monkeypatch):
        _write_user(CLUSTERS)
        monkeypatch.setenv("SRUNX_CLUSTER", "envc")
        with resolve_transport(cluster="local", banner=False) as rt:
            assert rt.scheduler_key == "local"

    def test_project_cluster(self, tmp_path):
        from srunx.common.config import use_project

        _write_user(CLUSTERS)
        root = tmp_path / "p"
        (root / ".srunx").mkdir(parents=True)
        (root / ".srunx" / "config.toml").write_text('name = "p"\ncluster = "foo"\n')
        with use_project(root):
            assert resolve_transport_source() == "project"
            assert peek_scheduler_key() == "ssh:foo"

    def test_active_config_follows_cluster(self):
        from srunx.common.config import active_config

        _write_user(
            CLUSTERS + '\n[clusters.local.defaults.resources]\npartition = "cpu"\n'
        )
        with resolve_transport(cluster="local", banner=False):
            cfg = active_config()
            assert cfg is not None
            assert cfg.cluster == "local"
            assert cfg.resources.partition == "cpu"
        assert active_config() is None

    def test_quiet_suppresses_banner(self, capsys):
        with resolve_transport(cluster="local", quiet=True) as rt:
            assert rt.scheduler_key == "local"
        assert capsys.readouterr().err == ""

    def test_banner_kwarg_false_suppresses(self, capsys):
        with resolve_transport(cluster="local", banner=False):
            pass
        assert capsys.readouterr().err == ""

    def test_ssh_pool_closed_on_exit(self):
        _write_user(CLUSTERS)
        fake_pool = MagicMock()
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(_fake_ssh_handle("foo"), fake_pool),
        ):
            with resolve_transport(cluster="foo", banner=False):
                pass
        fake_pool.close.assert_called_once()

    def test_ssh_pool_close_failure_is_swallowed(self):
        _write_user(CLUSTERS)
        fake_pool = MagicMock()
        fake_pool.close.side_effect = RuntimeError("boom")
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(_fake_ssh_handle("foo"), fake_pool),
        ):
            with resolve_transport(cluster="foo", banner=False):
                pass
        fake_pool.close.assert_called_once()

    def test_resolved_transport_shortcut_properties(self):
        with resolve_transport(cluster="local", banner=False) as rt:
            assert isinstance(rt, ResolvedTransport)
            assert rt.scheduler_key == rt.handle.scheduler_key
            assert rt.profile_name is rt.handle.profile_name
            assert rt.cluster_name == rt.handle.cluster_name
            assert rt.transport_type == rt.handle.transport_type
            assert rt.job_ops is rt.handle.job_ops
            assert rt.queue_client is rt.handle.queue_client
            assert rt.executor_factory is rt.handle.executor_factory
            assert rt.submission_context is rt.handle.submission_context


class TestTransportRegistry:
    def test_local_always_resolves(self):
        reg = TransportRegistry(profile_loader=lambda name: None)
        handle = reg.resolve("local")
        assert handle is not None
        assert handle.scheduler_key == "local"
        assert handle.transport_type == "local"
        assert handle.profile_name is None
        reg.close()

    def test_local_handle_is_cached(self):
        reg = TransportRegistry(profile_loader=lambda name: None)
        first = reg.resolve("local")
        second = reg.resolve("local")
        assert first is second
        reg.close()

    def test_unknown_ssh_profile_returns_none(self):
        """AC-8.5: unresolvable SSH profile returns None."""
        reg = TransportRegistry(profile_loader=lambda name: None)
        assert reg.resolve("ssh:nonexistent") is None
        reg.close()

    def test_malformed_scheduler_key_returns_none(self):
        reg = TransportRegistry(profile_loader=lambda name: None)
        assert reg.resolve("malformed") is None
        assert reg.resolve("") is None
        assert reg.resolve("ssh:") is None
        reg.close()

    def test_ssh_build_failure_returns_none_and_logs(self):
        """A TransportError while building an SSH handle yields None, not a crash."""
        from srunx.common.exceptions import TransportError

        # Profile loader says the profile exists...
        profile_loader = MagicMock(return_value=MagicMock(mounts=[]))
        reg = TransportRegistry(profile_loader=profile_loader)
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            side_effect=TransportError("forged failure"),
        ):
            assert reg.resolve("ssh:broken") is None
        reg.close()

    def test_close_disposes_pools(self):
        """close() drains every pool accumulated via SSH resolves."""
        fake_handle = TransportHandle(
            scheduler_key="ssh:foo",
            profile_name="foo",
            transport_type="ssh",
            job_ops=MagicMock(),
            queue_client=MagicMock(),
            executor_factory=MagicMock(),
            submission_context=None,
        )
        fake_pool = MagicMock()
        profile_loader = MagicMock(return_value=MagicMock(mounts=[]))
        reg = TransportRegistry(profile_loader=profile_loader)
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(fake_handle, fake_pool),
        ):
            handle = reg.resolve("ssh:foo")
            assert handle is fake_handle

        reg.close()
        fake_pool.close.assert_called_once()

    def test_known_scheduler_keys_reads_jobs_table(self):
        """DISTINCT scheduler_key reader pulls from the jobs table only."""
        conn = MagicMock()
        conn.execute.return_value.fetchall.return_value = [
            ("local",),
            ("ssh:dgx",),
            (None,),  # NULL row — should be filtered out
        ]
        reg = TransportRegistry(profile_loader=lambda name: None)
        keys = reg.known_scheduler_keys(conn)
        assert keys == {"local", "ssh:dgx"}
        # Exact SQL check so we catch accidental JOINs / filter additions.
        conn.execute.assert_called_once_with("SELECT DISTINCT scheduler_key FROM jobs")
        reg.close()


class TestTransportPolicy:
    """Implicit selection (env / project / default_cluster) is policy-gated."""

    def test_default_policy_honours_env(self, monkeypatch):
        _write_user(CLUSTERS)
        monkeypatch.setenv("SRUNX_CLUSTER", "foo")
        assert resolve_transport_source() == "env"
        assert peek_scheduler_key() == "ssh:foo"

    def test_explicit_only_policy_rejects_implicit(self, monkeypatch):
        _write_user(CLUSTERS)
        monkeypatch.setenv("SRUNX_CLUSTER", "foo")
        policy = TransportPolicy(allow_implicit=False)
        with pytest.raises(TransportSelectionError, match="explicitly"):
            peek_scheduler_key(policy=policy)
        assert peek_scheduler_key(cluster="foo", policy=policy) == "ssh:foo"


class TestSSHBannerBody:
    """``_format_ssh_banner_body`` must surface a useful ``user@host``.

    Regression guard: profiles that delegate to a ``Host`` block in
    ``~/.ssh/config`` (``ssh_host`` alias with blank ``username`` /
    ``hostname``) used to render as a literal ``@`` because the banner
    never consulted ssh_config the way the SSH connection layer does.
    """

    def _stub_profile(
        self,
        *,
        username: str = "",
        hostname: str = "",
        port: int = 22,
        ssh_host: str | None = None,
        proxy_jump: str | None = None,
    ):
        """Build a minimal ServerProfile stand-in for the banner formatter.

        The formatter only reads a fixed set of fields; using a
        ``MagicMock`` keeps the test independent of pydantic validation
        rules on ``ServerProfile`` (which require key_filename etc.).
        """
        profile = MagicMock()
        profile.username = username
        profile.hostname = hostname
        profile.port = port
        profile.ssh_host = ssh_host
        profile.proxy_jump = proxy_jump
        return profile

    def test_ssh_host_alias_only_resolves_via_ssh_config(self, monkeypatch):
        profile = self._stub_profile(ssh_host="gpu")
        monkeypatch.setattr(_registry, "_lookup_profile_silently", lambda name: profile)
        resolved = MagicMock(
            user="alice",
            hostname="login.example.org",
            port=8822,
        )
        with patch(
            "srunx.ssh.core.ssh_config.resolve_ssh_host",
            return_value=resolved,
        ) as lookup:
            body = _registry._format_ssh_banner_body(
                profile_name="gpu",
                source_display="via current profile",
            )
        lookup.assert_called_once_with("gpu")
        assert "alice@login.example.org:8822" in body
        assert "(cluster: gpu · via current profile)" in body
        assert "@[/cyan]" not in body  # no empty-target leak

    def test_explicit_hostname_username_skips_ssh_config(self, monkeypatch):
        profile = self._stub_profile(
            username="alice",
            hostname="dgx.example.com",
            ssh_host="dgx",  # ssh_host set, but real fields take precedence
        )
        monkeypatch.setattr(_registry, "_lookup_profile_silently", lambda name: profile)
        with patch(
            "srunx.ssh.core.ssh_config.resolve_ssh_host",
        ) as lookup:
            body = _registry._format_ssh_banner_body(
                profile_name="dgx",
                source_display="via --profile",
            )
        lookup.assert_not_called()
        assert "alice@dgx.example.com" in body

    def test_ssh_host_alias_fallback_when_ssh_config_lookup_fails(self, monkeypatch):
        """``ssh -G`` failing (e.g. ssh missing) → show alias name."""
        from srunx.ssh.core.ssh_config import SSHConfigError

        profile = self._stub_profile(ssh_host="orphan")
        monkeypatch.setattr(_registry, "_lookup_profile_silently", lambda name: profile)
        with patch(
            "srunx.ssh.core.ssh_config.resolve_ssh_host",
            side_effect=SSHConfigError("ssh not found"),
        ):
            body = _registry._format_ssh_banner_body(
                profile_name="orphan",
                source_display="via --profile",
            )
        assert "Connected to" in body
        # The alias itself becomes the target so the banner still has
        # *something* identifiable to show.
        assert "orphan" in body

    def test_ssh_config_lookup_exception_does_not_raise(self, monkeypatch):
        """The banner must never crash from a degraded ssh_config state."""
        profile = self._stub_profile(ssh_host="gpu")
        monkeypatch.setattr(_registry, "_lookup_profile_silently", lambda name: profile)
        with patch(
            "srunx.ssh.core.ssh_config.resolve_ssh_host",
            side_effect=RuntimeError("ssh_config exploded"),
        ):
            body = _registry._format_ssh_banner_body(
                profile_name="gpu",
                source_display="via --profile",
            )
        # Falls back to the alias-name path.
        assert "gpu" in body

    def test_default_port_omitted_for_user_at_host(self, monkeypatch):
        profile = self._stub_profile(username="bob", hostname="example.com", port=22)
        monkeypatch.setattr(_registry, "_lookup_profile_silently", lambda name: profile)
        body = _registry._format_ssh_banner_body(
            profile_name="example",
            source_display="via --profile",
        )
        assert "bob@example.com" in body
        assert ":22" not in body

    def test_no_profile_returns_fallback(self, monkeypatch):
        monkeypatch.setattr(_registry, "_lookup_profile_silently", lambda name: None)
        body = _registry._format_ssh_banner_body(
            profile_name="ghost",
            source_display="via --profile",
        )
        assert "Cluster: ghost" in body


class TestSubmissionContextMountSelection:
    """Mount auto-selection for :func:`_resolve_submission_context`."""

    class _FakeMount:
        def __init__(self, name: str, local: str) -> None:
            self.name = name
            self.local = local
            self.remote = f"/remote/{name}"

    def _resolve(self, mounts, mount_name=None, allow_cwd_mount=True):
        return _registry._resolve_submission_context(
            profile_name="gpu",
            profile_mounts=mounts,
            mount_name=mount_name,
            allow_cwd_mount=allow_cwd_mount,
        )

    def test_no_mounts_returns_none(self):
        assert self._resolve([]) is None

    def test_single_mount_auto_selected_regardless_of_cwd(self, tmp_path, monkeypatch):
        outside = tmp_path / "outside"
        outside.mkdir()
        monkeypatch.chdir(outside)
        mount = self._FakeMount("only", str(tmp_path / "proj"))
        ctx = self._resolve([mount])
        assert ctx is not None
        assert ctx.mount_name == "only"

    def test_explicit_mount_name_wins_over_cwd(self, tmp_path, monkeypatch):
        a = tmp_path / "a"
        b = tmp_path / "b"
        a.mkdir()
        b.mkdir()
        monkeypatch.chdir(a)
        ctx = self._resolve(
            [self._FakeMount("a", str(a)), self._FakeMount("b", str(b))],
            mount_name="b",
        )
        assert ctx is not None
        assert ctx.mount_name == "b"

    def test_cwd_selects_the_owning_mount(self, tmp_path, monkeypatch):
        a = tmp_path / "a"
        b = tmp_path / "b"
        (a / "sub" / "deeper").mkdir(parents=True)
        b.mkdir()
        monkeypatch.chdir(a / "sub" / "deeper")
        ctx = self._resolve(
            [self._FakeMount("a", str(a)), self._FakeMount("b", str(b))]
        )
        assert ctx is not None
        assert ctx.mount_name == "a"

    def test_nested_mounts_resolve_to_the_deepest(self, tmp_path, monkeypatch):
        outer = tmp_path / "outer"
        inner = outer / "inner"
        inner.mkdir(parents=True)
        monkeypatch.chdir(inner)
        ctx = self._resolve(
            [self._FakeMount("outer", str(outer)), self._FakeMount("inner", str(inner))]
        )
        assert ctx is not None
        assert ctx.mount_name == "inner"

    def test_cwd_outside_every_mount_disables_translation_quietly(
        self, tmp_path, monkeypatch, caplog
    ):
        a = tmp_path / "a"
        b = tmp_path / "b"
        outside = tmp_path / "outside"
        for d in (a, b, outside):
            d.mkdir()
        monkeypatch.chdir(outside)
        with caplog.at_level("WARNING"):
            ctx = self._resolve(
                [self._FakeMount("a", str(a)), self._FakeMount("b", str(b))]
            )
        assert ctx is not None
        assert ctx.mount_name is None
        # Read-only commands (squeue / sinfo / tail) build a handle too;
        # the no-translation fallback must not shout at them.
        assert "path translation" not in caplog.text

    def test_cwd_fallback_is_off_by_default(self, tmp_path, monkeypatch):
        """Long-lived callers (Web app, MCP) must not inherit the cwd.

        Their working directory is an accident of how the process was
        launched, so honouring it would make identical requests resolve
        to different remote paths on two machines.
        """
        a = tmp_path / "a"
        b = tmp_path / "b"
        a.mkdir()
        b.mkdir()
        monkeypatch.chdir(a)
        ctx = _registry._resolve_submission_context(
            profile_name="gpu",
            profile_mounts=[self._FakeMount("a", str(a)), self._FakeMount("b", str(b))],
            mount_name=None,
        )
        assert ctx is not None
        assert ctx.mount_name is None


class TestSshBannerProxy:
    """The banner names the proxy that ~/.ssh/config supplies (#260)."""

    def _banner(self, monkeypatch, resolved):
        import getpass

        from srunx.ssh.core import ssh_config
        from srunx.ssh.core.config import ServerProfile
        from srunx.transport import registry

        profile = ServerProfile(
            hostname="", username="", key_filename="", ssh_host="iapvm"
        )
        monkeypatch.setattr(registry, "_lookup_profile_silently", lambda _n: profile)
        monkeypatch.setattr(ssh_config, "resolve_ssh_host", lambda *_a, **_k: resolved)
        body = registry._format_ssh_banner_body(profile_name="gcp", source_display="x")
        return body, getpass.getuser()

    def test_proxycommand_and_local_user(self, monkeypatch):
        from srunx.ssh.core.ssh_config import SSHHost

        body, me = self._banner(
            monkeypatch,
            SSHHost(hostname="instance-1", user="", proxy_command="gcloud ... %h %p"),
        )
        assert f"{me}@instance-1 via ProxyCommand" in body

    def test_ssh_config_proxyjump(self, monkeypatch):
        from srunx.ssh.core.ssh_config import SSHHost

        body, _ = self._banner(
            monkeypatch, SSHHost(hostname="dgx", user="u", proxy_jump="bastion")
        )
        assert "u@dgx via bastion" in body


class TestOpenTransport:
    def test_returns_transport_and_close(self):
        from srunx.transport import open_transport

        _write_user(CLUSTERS)
        rt, close = open_transport(cluster="local", banner=False)
        assert isinstance(rt, ResolvedTransport)
        assert rt.scheduler_key == "local"
        close()

    def test_enters_no_config_scope(self):
        from srunx.common.config import active_config
        from srunx.transport import open_transport

        _write_user(CLUSTERS)
        before = active_config()
        rt, close = open_transport(cluster="local", banner=False)
        try:
            assert active_config() is before
        finally:
            close()

    def test_close_closes_pool_once_and_swallows_errors(self):
        from srunx.transport import open_transport

        _write_user(CLUSTERS)
        pool = MagicMock()
        pool.close.side_effect = RuntimeError("boom")
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(_fake_ssh_handle("foo"), pool),
        ):
            _, close = open_transport(cluster="foo", banner=False)
        close()
        close()
        pool.close.assert_called_once()

    def test_resolve_transport_still_scopes_config(self):
        from srunx.common.config import active_config

        _write_user(CLUSTERS)
        with resolve_transport(cluster="local", banner=False):
            assert active_config() is not None


class TestSlurmRunnerFor:
    def test_ssh_joins_argv_with_quoting(self):
        from srunx.transport import slurm_runner_for

        handle = _fake_ssh_handle("foo")
        handle.job_ops.run_slurm_command.return_value = ("out", "err", 3)
        rt = ResolvedTransport(label="foo", source="--cluster", handle=handle)
        run = slurm_runner_for(rt)
        result = run(["tail", "-c", "5", "--", "/w/a b; $(touch x).out"])
        assert result == ("out", "err", 3)
        (cmd,), _ = handle.job_ops.run_slurm_command.call_args
        assert cmd == "tail -c 5 -- '/w/a b; $(touch x).out'"

    def test_ssh_long_running_runner_gets_the_long_command_timeout(self):
        from srunx.transport import slurm_runner_for

        handle = _fake_ssh_handle("foo")
        handle.job_ops.long_command_timeout = 600.0
        handle.job_ops.run_slurm_command.return_value = ("", "", 0)
        rt = ResolvedTransport(label="foo", source="--cluster", handle=handle)
        slurm_runner_for(rt)(["scontrol", "show", "job", "5"])
        assert handle.job_ops.run_slurm_command.call_args.kwargs == {}
        slurm_runner_for(rt, long_running=True)(["find", "/home/a"])
        assert handle.job_ops.run_slurm_command.call_args.kwargs == {"timeout": 600.0}

    def test_ssh_runner_forwards_unset_env_prefixes(self):
        """srunx's own lookups drop inherited SQUEUE_* / SACCT_* (#296)."""
        from srunx.transport import slurm_runner_for

        handle = _fake_ssh_handle("foo")
        handle.job_ops.long_command_timeout = 600.0
        handle.job_ops.run_slurm_command.return_value = ("", "", 0)
        rt = ResolvedTransport(label="foo", source="--cluster", handle=handle)
        prefixes = ("SQUEUE_", "SACCT_")
        slurm_runner_for(rt, unset_env_prefixes=prefixes)(["squeue", "-h"])
        assert handle.job_ops.run_slurm_command.call_args.kwargs == {
            "unset_env_prefixes": prefixes
        }
        slurm_runner_for(rt, long_running=True, unset_env_prefixes=prefixes)(["x"])
        assert handle.job_ops.run_slurm_command.call_args.kwargs == {
            "timeout": 600.0,
            "unset_env_prefixes": prefixes,
        }

    def test_local_runner_drops_the_prefixed_variables(self, monkeypatch):
        from srunx.transport import slurm_runner_for

        monkeypatch.setenv("SQUEUE_PARTITION", "cpu")
        monkeypatch.setenv("SACCT_LOCAL", "1")
        monkeypatch.setenv("KEEP_ME", "1")
        _write_user(CLUSTERS)
        with resolve_transport(cluster="local", banner=False) as rt:
            dropping = slurm_runner_for(rt, unset_env_prefixes=("SQUEUE_", "SACCT_"))
            plain = slurm_runner_for(rt)

        def names(run) -> set[str]:
            out, _, rc = run(["env"])
            assert rc == 0
            return {line.split("=", 1)[0] for line in out.splitlines()}

        assert not {"SQUEUE_PARTITION", "SACCT_LOCAL"} & names(dropping)
        assert "KEEP_ME" in names(dropping)
        assert {"SQUEUE_PARTITION", "SACCT_LOCAL"} <= names(plain)

    def test_local_long_running_runner_is_the_local_runner(self):
        from srunx.slurm.clients.local import run_local_argv
        from srunx.transport import slurm_runner_for

        _write_user(CLUSTERS)
        with resolve_transport(cluster="local", banner=False) as rt:
            assert slurm_runner_for(rt, long_running=True) is run_local_argv

    def test_ssh_maps_paramiko_errors(self):
        """A raw paramiko error is a transport error, not a failed command (#272)."""
        import paramiko

        from srunx.common.exceptions import TransportConnectionError
        from srunx.slurm.logs import default_search_dirs, resolve_log_paths
        from srunx.transport import slurm_runner_for

        handle = _fake_ssh_handle("foo")
        handle.job_ops.run_slurm_command.side_effect = paramiko.ChannelException(
            2, "Connect failed"
        )
        rt = ResolvedTransport(label="foo", source="--cluster", handle=handle)
        run = slurm_runner_for(rt)
        with pytest.raises(TransportConnectionError):
            resolve_log_paths("55", run, search_dirs=default_search_dirs("ssh"))
        assert handle.job_ops.run_slurm_command.call_count == 1

    def test_ssh_without_runner_is_a_transport_error(self):
        import dataclasses

        from srunx.common.exceptions import TransportError
        from srunx.transport import slurm_runner_for

        handle = dataclasses.replace(
            _fake_ssh_handle("foo"),
            job_ops=object(),  # type: ignore[arg-type]
        )
        rt = ResolvedTransport(label="foo", source="--cluster", handle=handle)
        with pytest.raises(TransportError):
            slurm_runner_for(rt)

    def test_local_runs_without_shell(self, tmp_path):
        from srunx.transport import slurm_runner_for

        _write_user(CLUSTERS)
        with resolve_transport(cluster="local", banner=False) as rt:
            run = slurm_runner_for(rt)
        f = tmp_path / "a.txt"
        f.write_text("hi")
        out, _, rc = run(["cat", str(f)])
        assert (out, rc) == ("hi", 0)

    def test_local_missing_binary_is_a_failed_command(self):
        from srunx.transport import slurm_runner_for

        _write_user(CLUSTERS)
        with resolve_transport(cluster="local", banner=False) as rt:
            run = slurm_runner_for(rt)
        _, err, rc = run(["definitely-not-a-binary-xyz"])
        assert rc != 0
        assert err
