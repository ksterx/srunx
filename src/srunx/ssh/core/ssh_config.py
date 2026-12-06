"""Resolve ``~/.ssh/config`` settings by asking OpenSSH (``ssh -G``).

srunx connects with paramiko, but the settings for a host come from the
user's ``~/.ssh/config``. Rather than re-implementing OpenSSH's config
language (multi-pattern ``Host`` lines, negation, first-value-wins,
``Include``, ``Match``, case rules, ...), srunx runs ``ssh -G <host>``, which
prints the configuration OpenSSH itself would use, and reads that.

Consequences worth knowing:

- The OpenSSH client (``ssh``) must be installed; srunx's rsync sync already
  needs it.
- ``Match exec`` commands run during resolution, exactly as they do for
  ``ssh <host>``.
- ``ssh -G`` prints settings for any name, configured or not, so srunx cannot
  tell a mistyped alias from a real one; the mistake shows up when the
  connection fails, as it does for ``ssh typo``.
"""

from __future__ import annotations

import getpass
import os
import re
import shlex
import subprocess
from pathlib import Path

from pydantic import BaseModel, Field

# What srunx hands paramiko / rsync as identity files: one path, several
# paths in the order OpenSSH would try them, or none.
KeyFilename = str | tuple[str, ...] | None

_SSH_G_TIMEOUT_SECONDS = 10.0
# Tokens srunx expands in IdentityFile (see ssh_config(5) TOKENS).
_IDENTITY_TOKENS = "d, u, h, r, p, n, %"
# ``${NAME}`` environment references in IdentityFile (OpenSSH 8.4+).
_ENV_REF = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
# Shape of OpenSSH's built-in IdentityFile entries (``~/.ssh/id_<type>``);
# only a cheap pre-check before asking ssh for the real list.
_PLAIN_PATH = re.compile(r"^[\w@%+=:,./~-]+$")
_DEFAULT_IDENTITY = re.compile(r"^~/\.ssh/id_[A-Za-z0-9_]+$")


class SSHConfigError(ValueError):
    """``ssh -G`` could not resolve a host, or its settings are unsupported."""


class SSHHost(BaseModel):
    """Connection settings for one host, as resolved by OpenSSH."""

    hostname: str = Field(..., description="HostName to connect to")
    user: str = Field("", description="Remote user ('' = local user)")
    port: int = Field(22, description="Port")
    identity_files: tuple[str, ...] = Field(
        default_factory=tuple,
        description="Existing identity files, expanded, in OpenSSH's order",
    )
    default_identity_files: tuple[str, ...] = Field(
        default_factory=tuple,
        description="OpenSSH's built-in key files that exist, when the config "
        "names no key (identity_files is then empty)",
    )
    proxy_command: str | None = Field(None, description="Raw ProxyCommand")
    proxy_jump: str | None = Field(None, description="Raw ProxyJump")
    host_key_alias: str | None = Field(None, description="HostKeyAlias")
    user_known_hosts_file: str | None = Field(
        None,
        description="UserKnownHostsFile when it differs from OpenSSH's default "
        "(raw, may list several files)",
    )

    @property
    def identity_file(self) -> str | None:
        """The first identity file, for callers that can use only one."""
        return self.identity_files[0] if self.identity_files else None

    @property
    def key_filename(self) -> KeyFilename:
        """Identity files in the form paramiko's ``key_filename`` accepts."""
        if not self.identity_files:
            return None
        if len(self.identity_files) == 1:
            return self.identity_files[0]
        return self.identity_files


def key_files(key_filename: KeyFilename) -> list[str]:
    """Return *key_filename* as a list of paths (empty for ``None``/``""``)."""
    if not key_filename:
        return []
    if isinstance(key_filename, str):
        return [key_filename]
    return [k for k in key_filename if k]


def resolve_ssh_host(
    host: str,
    *,
    user: str | None = None,
    port: int | None = None,
    config_path: str | None = None,
    with_identities: bool = True,
) -> SSHHost:
    """Return the settings OpenSSH would use to connect to *host*.

    *user* and *port* are passed as ``-l`` / ``-p`` so ``Match user`` and
    similar criteria see them, as they would for ``ssh -l user -p port host``.
    ``None`` leaves them to ``~/.ssh/config``; an explicit ``port=22`` is
    passed and overrides a configured Port. ``with_identities=False`` skips
    IdentityFile processing (``identity_files`` stays empty), for callers that
    bring their own key and must not fail on a key they will not use.

    Raises:
        SSHConfigError: ``ssh`` is missing, fails, times out, or the
            configuration uses something srunx cannot honour.
    """
    if not host or host.startswith("-"):
        raise SSHConfigError(f"Invalid SSH host name: {host!r}")
    cmd = ["ssh", "-G", "-T"]
    if config_path:
        cmd += ["-F", config_path]
    if user:
        cmd += ["-l", user]
    if port is not None:
        cmd += ["-p", str(port)]
    cmd += ["--", host]
    return _parse_ssh_g(
        _run_ssh_g(cmd, host), alias=host, with_identities=with_identities
    )


def _run_ssh_g(cmd: list[str], host: str) -> str:
    """Run an ``ssh -G`` command line and return its stdout."""
    try:
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=_SSH_G_TIMEOUT_SECONDS,
        )
    except FileNotFoundError as exc:
        raise SSHConfigError(
            "The OpenSSH client 'ssh' was not found on PATH; srunx runs "
            f"'ssh -G' to read ~/.ssh/config for host {host!r}"
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise SSHConfigError(
            f"'ssh -G {host}' did not finish within "
            f"{_SSH_G_TIMEOUT_SECONDS:.0f}s (a slow 'Match exec' in ~/.ssh/config?)"
        ) from exc
    if proc.returncode != 0:
        detail = proc.stderr.strip() or "no error output"
        raise SSHConfigError(
            f"'ssh -G {host}' failed with exit code {proc.returncode} while "
            f"reading ~/.ssh/config (OpenSSH 6.8 or later is required): {detail}"
        )
    return proc.stdout


def _builtin_identities() -> list[str] | None:
    """OpenSSH's own IdentityFile list (``ssh -G -F none``), or None if unknown.

    ``-F none`` reads no config file, so the list is what this ssh uses when a
    config names no key. It differs between OpenSSH versions, which is why it
    is asked for rather than hard-coded.
    """
    try:
        out = _run_ssh_g(
            ["ssh", "-G", "-T", "-F", "none", "--", "srunx-default-probe"],
            "srunx-default-probe",
        )
    except SSHConfigError:
        return None
    return [
        value.strip()
        for key, _, value in (line.strip().partition(" ") for line in out.splitlines())
        if key.lower() == "identityfile"
    ]


def _parse_ssh_g(output: str, *, alias: str, with_identities: bool = True) -> SSHHost:
    """Build an :class:`SSHHost` from ``ssh -G`` output for *alias*."""
    single: dict[str, str] = {}
    identities: list[str] = []
    for line in output.splitlines():
        key, _, value = line.strip().partition(" ")
        if not key:
            continue
        key = key.lower()
        value = value.strip()
        if key == "identityfile":
            identities.append(value)
        else:
            single.setdefault(key, value)

    hostname = single.get("hostname") or alias
    user = single.get("user", "")
    try:
        port = int(single.get("port", "22"))
    except ValueError as exc:
        raise SSHConfigError(
            f"Unexpected Port {single.get('port')!r} from 'ssh -G {alias}'"
        ) from exc
    defaults: list[str] = []
    if not with_identities:
        identities = []
    elif (
        identities
        and all(_DEFAULT_IDENTITY.match(raw) for raw in identities)
        and identities == _builtin_identities()
    ):
        # The config names no key: ssh -G printed OpenSSH's own list (or an
        # explicit list identical to it, which cannot be told apart). Kept
        # apart so a direct connection leaves key selection to paramiko
        # (agent first, then the default files), as before, while srunx's
        # ProxyJump path, which needs key files, can still use them.
        defaults, identities = identities, []
    expanded = [
        _expand_identity(raw, host=hostname, user=user, port=port, alias=alias)
        for raw in identities
        if raw.strip().lower() != "none"
    ]
    return SSHHost(
        hostname=hostname,
        user=user,
        port=port,
        # OpenSSH skips identity files that do not exist; paramiko would
        # abort the connect with FileNotFoundError instead.
        identity_files=tuple(p for p in expanded if os.path.isfile(p)),
        default_identity_files=tuple(
            p
            for p in (os.path.expanduser(raw) for raw in defaults)
            if os.path.isfile(p)
        ),
        proxy_command=_unless_none(single.get("proxycommand")),
        proxy_jump=_unless_none(single.get("proxyjump")),
        host_key_alias=_unless_none(single.get("hostkeyalias")),
        user_known_hosts_file=_explicit_known_hosts(single.get("userknownhostsfile")),
    )


def _unless_none(value: str | None) -> str | None:
    """*value*, or None when unset or OpenSSH's ``none``."""
    if value is None or value.strip().lower() in ("", "none"):
        return None
    return value


def _explicit_known_hosts(value: str | None) -> str | None:
    """``UserKnownHostsFile`` as ``ssh -G`` printed it, unless it is the default.

    Kept raw: it is only used with a ProxyCommand, where
    :func:`known_hosts_value` checks and quotes it.
    """
    if not value:
        return None
    default = [
        os.path.expanduser("~/.ssh/known_hosts"),
        os.path.expanduser("~/.ssh/known_hosts2"),
    ]
    if [os.path.expanduser(p) for p in value.split()] == default:
        # Indistinguishable from "unset" in ssh -G output, so treated as
        # unset: srunx then loads ~/.ssh/known_hosts (not known_hosts2).
        return None
    return value


def known_hosts_value(raw: str) -> str:
    """Turn a raw ``ssh -G`` UserKnownHostsFile into a shell-quoted file list.

    ``ssh -G`` prints the files separated by spaces without quoting, so where
    one path ends is not in the output; each word is taken as one file. It
    prints ``~`` and tokens expanded to absolute paths, so a word that is not
    absolute means a path containing a space (``/tmp/known hosts`` ->
    ``/tmp/known`` + ``hosts``) or a relative path. Such a value is refused
    before anything is loaded or written: using the pieces could trust or
    modify files the user never named. Boundaries are deliberately not
    guessed from which files exist, since anyone able to create a file could
    then change which keys are trusted. (A path containing `` /`` cannot be
    told apart from two absolute paths and remains unsupported.) The result
    is the form the ssh_config value and ``SSHConnection`` (``shlex.split``)
    expect.

    Raises:
        SSHConfigError: The value contains a word that is not an absolute path.
    """
    files = raw.split()
    if files == ["none"]:
        return raw  # OpenSSH's "no file"; passed through as before
    relative = [f for f in files if not os.path.isabs(os.path.expanduser(f))]
    if relative:
        raise SSHConfigError(
            f"UserKnownHostsFile {raw!r} from 'ssh -G' has the non-absolute "
            f"part(s) {relative}; srunx cannot tell where its paths end. Use "
            "absolute paths without spaces"
        )
    if all(_PLAIN_PATH.match(f) for f in files):
        return " ".join(files)  # nothing to quote (keeps a leading ``~``)
    return shlex.join(files)


def _expand_identity(raw: str, *, host: str, user: str, port: int, alias: str) -> str:
    """Expand ``~``, ``${NAME}`` and the supported ``%`` tokens in a path."""

    def env(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in os.environ:
            raise SSHConfigError(
                f"IdentityFile {raw!r} uses ${{{name}}}, which is not set"
            )
        return os.environ[name]

    raw = _ENV_REF.sub(env, raw)
    local_user = getpass.getuser()
    values = {
        "d": str(Path.home()),
        "u": local_user,
        "h": host,
        "r": user or local_user,
        "p": str(port),
        "n": alias,
        "%": "%",
    }
    out: list[str] = []
    i = 0
    while i < len(raw):
        ch = raw[i]
        if ch != "%":
            out.append(ch)
            i += 1
            continue
        token = raw[i + 1] if i + 1 < len(raw) else ""
        if token not in values:
            raise SSHConfigError(
                f"Unsupported token '%{token}' in IdentityFile {raw!r} "
                f"(srunx expands {_IDENTITY_TOKENS})"
            )
        out.append(values[token])
        i += 2
    return os.path.expanduser("".join(out))


def parse_jump(proxy_jump: str) -> tuple[str | None, str, int | None]:
    """Split a single-hop ProxyJump ``[user@]host[:port]`` into its parts.

    Raises:
        SSHConfigError: *proxy_jump* lists several hops (``a,b``) or uses an
            ``ssh://`` URI, which srunx does not support.
    """
    value = proxy_jump.strip()
    if "," in value:
        raise SSHConfigError(
            f"ProxyJump {proxy_jump!r} lists several jump hosts; srunx supports "
            "a single jump host"
        )
    if value.startswith("ssh://"):
        raise SSHConfigError(
            f"ProxyJump {proxy_jump!r}: ssh:// URIs are not supported by srunx"
        )
    user: str | None = None
    if "@" in value:
        user, _, value = value.rpartition("@")
    port: int | None = None
    # ``host:port``; a bracketed IPv6 address is ``[addr]:port``.
    if value.startswith("["):
        addr, _, rest = value[1:].partition("]")
        value = addr
        if rest.startswith(":"):
            port = _jump_port(rest[1:], proxy_jump)
    elif value.count(":") == 1:
        value, _, port_text = value.partition(":")
        port = _jump_port(port_text, proxy_jump)
    if not value:
        raise SSHConfigError(f"ProxyJump {proxy_jump!r} has no host")
    return user or None, value, port


def _jump_port(text: str, proxy_jump: str) -> int:
    try:
        return int(text)
    except ValueError as exc:
        raise SSHConfigError(f"ProxyJump {proxy_jump!r} has an invalid port") from exc


__all__ = [
    "KeyFilename",
    "SSHConfigError",
    "SSHHost",
    "key_files",
    "known_hosts_value",
    "parse_jump",
    "resolve_ssh_host",
]
