"""Tests for ``~/.ssh/config`` resolution via ``ssh -G`` (issue #265)."""

from __future__ import annotations

import getpass
import shutil
import subprocess
from pathlib import Path

import pytest

from srunx.ssh.core import ssh_config
from srunx.ssh.core.ssh_config import (
    SSHConfigError,
    SSHHost,
    _parse_ssh_g,
    key_files,
    parse_jump,
    resolve_ssh_host,
)

needs_ssh = pytest.mark.skipif(shutil.which("ssh") is None, reason="needs OpenSSH")

# Captured at import, before tests/conftest.py's autouse fixture replaces
# ``subprocess.run`` for every test.
_REAL_RUN = subprocess.run


@pytest.fixture
def real_ssh(monkeypatch):
    """Let ``resolve_ssh_host`` run the installed ``ssh -G``."""
    monkeypatch.setattr(subprocess, "run", _REAL_RUN)


def _cfg(tmp_path: Path, text: str) -> str:
    path = tmp_path / "config"
    path.write_text(text)
    return str(path)


def _key(tmp_path: Path, name: str) -> str:
    path = tmp_path / name
    path.write_text("not a real key")
    return str(path)


@needs_ssh
@pytest.mark.usefixtures("real_ssh")
class TestRealSshG:
    """Resolution by the installed OpenSSH against a temporary config."""

    def test_multi_pattern_host_line_resolves_every_name(self, tmp_path):
        cfg = _cfg(
            tmp_path,
            "Host alpha beta\n  HostName 192.0.2.1\n  User demo\n  Port 2222\n"
            "Host gamma\n  HostName 192.0.2.2\n",
        )
        for alias in ("alpha", "beta"):
            host = resolve_ssh_host(alias, config_path=cfg)
            assert (host.hostname, host.user, host.port) == ("192.0.2.1", "demo", 2222)

    def test_first_value_wins_across_repeated_catch_all_blocks(self, tmp_path):
        cfg = _cfg(
            tmp_path,
            "Host *\n  Port 1111\nHost alpha\n  User u\n  Port 2222\nHost *\n  User z\n",
        )
        host = resolve_ssh_host("alpha", config_path=cfg)
        assert (host.user, host.port) == ("u", 1111)

    def test_negated_pattern(self, tmp_path):
        cfg = _cfg(tmp_path, "Host * !beta\n  User x\n")
        assert resolve_ssh_host("alpha", config_path=cfg).user == "x"
        assert resolve_ssh_host("beta", config_path=cfg).user == getpass.getuser()

    def test_identity_files_keep_order_and_skip_missing(self, tmp_path):
        catch_all = _key(tmp_path, "id_catch_all")
        own = _key(tmp_path, "id_alpha")
        cfg = _cfg(
            tmp_path,
            f"Host *\n  IdentityFile {catch_all}\n"
            f"Host alpha\n  IdentityFile {tmp_path}/missing\n  IdentityFile {own}\n",
        )
        host = resolve_ssh_host("alpha", config_path=cfg)
        assert host.identity_files == (catch_all, own)
        assert host.key_filename == (catch_all, own)

    def test_builtin_default_identity_list_means_no_key(self, tmp_path):
        cfg = _cfg(tmp_path, "Host alpha\n  User u\n")
        assert resolve_ssh_host("alpha", config_path=cfg).identity_files == ()

    def test_proxy_command_first_directive_wins(self, tmp_path):
        cfg = _cfg(tmp_path, "Host alpha\n  ProxyCommand nc %h %p\n  ProxyJump j\n")
        host = resolve_ssh_host("alpha", config_path=cfg)
        assert host.proxy_command == "nc %h %p"
        assert host.proxy_jump is None

    def test_user_and_port_are_passed_to_match(self, tmp_path):
        cfg = _cfg(tmp_path, "Match user bob\n  HostName matched.example\n")
        host = resolve_ssh_host("zzz", user="bob", port=2200, config_path=cfg)
        assert (host.hostname, host.user, host.port) == ("matched.example", "bob", 2200)

    def test_default_known_hosts_is_unset_and_explicit_is_kept(self, tmp_path):
        cfg = _cfg(
            tmp_path,
            "Host alpha\n  UserKnownHostsFile /x/known\n  HostKeyAlias compute.1\n",
        )
        assert resolve_ssh_host("beta", config_path=cfg).user_known_hosts_file is None
        host = resolve_ssh_host("alpha", config_path=cfg)
        assert host.user_known_hosts_file == "/x/known"
        assert host.host_key_alias == "compute.1"

    def test_invalid_config_reports_ssh_error(self, tmp_path):
        cfg = _cfg(tmp_path, "Host other\n  NoSuchOption yes\n")
        with pytest.raises(SSHConfigError, match="exit code"):
            resolve_ssh_host("alpha", config_path=cfg)


class TestParse:
    def test_identity_tokens_and_none(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path))
        (tmp_path / ".ssh").mkdir()
        key = _key(tmp_path / ".ssh", "k_h.example_alias")
        out = (
            "hostname h.example\nuser r\nport 22\n"
            "identityfile none\n"
            "identityfile %d/.ssh/k_%h_%n\n"
        )
        host = _parse_ssh_g(out, alias="alias")
        assert host.identity_files == (key,)

    def test_identity_env_reference(self, tmp_path, monkeypatch):
        key = _key(tmp_path, "envkey")
        monkeypatch.setenv("SRUNX_TEST_KEYDIR", str(tmp_path))
        host = _parse_ssh_g(
            "hostname h\nidentityfile ${SRUNX_TEST_KEYDIR}/envkey\n", alias="a"
        )
        assert host.identity_files == (key,)

    def test_unset_identity_env_reference_is_an_error(self, monkeypatch):
        monkeypatch.delenv("SRUNX_TEST_UNSET", raising=False)
        with pytest.raises(SSHConfigError, match="SRUNX_TEST_UNSET"):
            _parse_ssh_g("hostname h\nidentityfile ${SRUNX_TEST_UNSET}/k\n", alias="a")

    def test_default_identity_list_is_dropped(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path))
        (tmp_path / ".ssh").mkdir()
        _key(tmp_path / ".ssh", "id_ed25519")
        out = "hostname h\n" + "".join(
            f"identityfile ~/.ssh/id_{t}\n"
            for t in ("rsa", "ecdsa", "ecdsa_sk", "ed25519", "ed25519_sk")
        )
        assert _parse_ssh_g(out, alias="a").identity_files == ()
        # Custom keys named id_* are not the built-in list.
        custom = "hostname h\n" + "".join(
            f"identityfile ~/.ssh/id_work{i}\n" for i in range(4)
        )
        for i in range(4):
            _key(tmp_path / ".ssh", f"id_work{i}")
        assert len(_parse_ssh_g(custom, alias="a").identity_files) == 4
        # One explicitly configured default-named key is kept.
        one = _parse_ssh_g("hostname h\nidentityfile ~/.ssh/id_ed25519\n", alias="a")
        assert one.identity_files == (str(tmp_path / ".ssh" / "id_ed25519"),)

    def test_unsupported_identity_token_is_an_error(self):
        with pytest.raises(SSHConfigError, match="%C"):
            _parse_ssh_g("hostname h\nidentityfile ~/.ssh/%C\n", alias="a")

    def test_none_proxy_values_are_unset(self):
        host = _parse_ssh_g(
            "hostname h\nproxycommand none\nproxyjump none\n", alias="a"
        )
        assert host.proxy_command is None and host.proxy_jump is None

    def test_missing_fields_default(self):
        host = _parse_ssh_g("", alias="a")
        assert (host.hostname, host.user, host.port) == ("a", "", 22)
        assert host.key_filename is None and host.identity_file is None


class TestErrors:
    def test_ssh_missing(self, monkeypatch):
        def boom(*_a, **_k):
            raise FileNotFoundError("ssh")

        monkeypatch.setattr(ssh_config.subprocess, "run", boom)
        with pytest.raises(SSHConfigError, match="not found on PATH"):
            resolve_ssh_host("alpha")

    def test_timeout(self, monkeypatch):
        def slow(*_a, **_k):
            raise subprocess.TimeoutExpired("ssh", 10)

        monkeypatch.setattr(ssh_config.subprocess, "run", slow)
        with pytest.raises(SSHConfigError, match="did not finish"):
            resolve_ssh_host("alpha")

    def test_nonzero_exit_includes_stderr(self, monkeypatch):
        monkeypatch.setattr(
            ssh_config.subprocess,
            "run",
            lambda *_a, **_k: subprocess.CompletedProcess([], 255, "", "bad option"),
        )
        with pytest.raises(SSHConfigError, match="255.*bad option"):
            resolve_ssh_host("alpha")

    def test_command_line(self, monkeypatch):
        seen: list[list[str]] = []

        def fake(cmd, **_k):
            seen.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, "hostname h\n", "")

        monkeypatch.setattr(ssh_config.subprocess, "run", fake)
        resolve_ssh_host("alpha", user="u", port=2200, config_path="/cfg")
        resolve_ssh_host("beta", port=22)
        resolve_ssh_host("gamma")
        assert seen == [
            ["ssh", "-G", "-T", "-F", "/cfg", "-l", "u", "-p", "2200", "--", "alpha"],
            ["ssh", "-G", "-T", "-p", "22", "--", "beta"],
            ["ssh", "-G", "-T", "--", "gamma"],
        ]

    @pytest.mark.parametrize("bad", ["", "-oProxyCommand=x"])
    def test_rejects_option_like_host(self, bad):
        with pytest.raises(SSHConfigError, match="Invalid SSH host"):
            resolve_ssh_host(bad)


class TestParseJump:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("bastion", (None, "bastion", None)),
            ("alice@bastion", ("alice", "bastion", None)),
            ("alice@bastion:2222", ("alice", "bastion", 2222)),
            ("[2001:db8::1]:2200", (None, "2001:db8::1", 2200)),
        ],
    )
    def test_single_hop(self, value, expected):
        assert parse_jump(value) == expected

    @pytest.mark.parametrize(
        ("value", "match"),
        [
            ("a@j:2222,j2", "several jump hosts"),
            ("ssh://j", "ssh://"),
            ("j:abc", "invalid port"),
        ],
    )
    def test_rejected(self, value, match):
        with pytest.raises(SSHConfigError, match=match):
            parse_jump(value)


def test_key_files():
    assert key_files(None) == []
    assert key_files("") == []
    assert key_files("/k") == ["/k"]
    assert key_files(("/a", "/b")) == ["/a", "/b"]
    assert SSHHost(hostname="h", identity_files=("/k",)).key_filename == "/k"
