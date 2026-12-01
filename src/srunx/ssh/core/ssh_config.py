import os
import re
from pathlib import Path

from pydantic import BaseModel, Field, field_validator


class SSHHost(BaseModel):
    hostname: str = Field(..., description="The hostname of the SSH host")
    user: str = Field(..., description="The username of the SSH host")
    port: int = Field(22, description="The port of the SSH host")
    identity_file: str | None = Field(
        None, description="The identity file of the SSH host"
    )
    proxy_command: str | None = Field(
        None, description="The proxy command of the SSH host"
    )
    proxy_jump: str | None = Field(None, description="The proxy jump of the SSH host")
    host_key_alias: str | None = Field(
        None, description="HostKeyAlias: name to look the host key up under"
    )
    user_known_hosts_file: str | None = Field(
        None, description="UserKnownHostsFile (raw, may list several files)"
    )
    set_fields: frozenset[str] = Field(
        default_factory=frozenset,
        description="Fields the Host block wrote explicitly (port defaults to "
        "22 either way, so presence is tracked separately)",
    )
    forward_agent: bool | None = Field(
        None, description="The forward agent of the SSH host"
    )

    @field_validator("identity_file")
    @classmethod
    def effective_identity_file(cls, v: str | None) -> str | None:
        if v:
            return os.path.expanduser(v)
        return None


# ssh_config keyword (lower-case) -> SSHHost field it sets.
_OPTION_FIELDS: dict[str, str] = {
    "hostname": "hostname",
    "user": "user",
    "port": "port",
    "identityfile": "identity_file",
    "proxycommand": "proxy_command",
    "proxyjump": "proxy_jump",
    "forwardagent": "forward_agent",
    "hostkeyalias": "host_key_alias",
    "userknownhostsfile": "user_known_hosts_file",
}


_PROXY_FIELDS = frozenset({"proxy_command", "proxy_jump"})


def _is_wildcard(pattern: str) -> bool:
    return "*" in pattern or "?" in pattern


def _merge_blocks(name: str, blocks: list[SSHHost]) -> SSHHost:
    """Merge *blocks* (in precedence order) for host *name*, first value wins."""
    values: dict[str, object] = {}
    for block in blocks:
        # The proxy pair is decided by the first block that sets either one.
        # Within that block both are kept, so select_proxy() still rejects a
        # block that sets both instead of silently picking one.
        proxy_taken = bool(_PROXY_FIELDS & values.keys())
        for field in _OPTION_FIELDS.values():
            if field not in block.set_fields or field in values:
                continue
            if field in _PROXY_FIELDS and proxy_taken:
                continue
            values[field] = getattr(block, field)
    set_fields = frozenset(values)
    hostname = values.pop("hostname", None)
    return SSHHost.model_validate(
        {
            "user": "",
            **values,
            # OpenSSH expands %h in HostName to the name being looked up.
            "hostname": str(hostname).replace("%h", name) if hostname else name,
            "set_fields": set_fields,
        }
    )


class SSHConfigParser:
    def __init__(self, config_path: str | None = None):
        self.config_path = (
            Path(config_path) if config_path else Path.home() / ".ssh" / "config"
        )
        self.hosts: dict[str, SSHHost] = {}
        self._parse_config()

    def _parse_config(self) -> None:
        if not self.config_path.exists():
            return

        with open(self.config_path, encoding="utf-8") as f:
            lines = f.readlines()

        current_host: str | None = None
        current_config: dict[str, str] = {}

        for line in lines:
            line = line.strip()

            # Skip comments and empty lines
            if not line or line.startswith("#"):
                continue

            # Parse key-value pairs
            match = re.match(r"(\w+)\s+(.+)", line, re.IGNORECASE)
            if not match:
                continue

            key = match.group(1).lower()
            value = match.group(2).strip()

            if key == "host":
                # Save previous host config
                if current_host:
                    host = self._create_host(current_host, current_config)
                    if host:
                        self.hosts[current_host] = host

                # Start new host
                current_host = value
                current_config = {}
            elif current_host:
                current_config[key] = value

        # Save last host
        if current_host:
            host = self._create_host(current_host, current_config)
            if host:
                self.hosts[current_host] = host

    def _create_host(self, host_pattern: str, config: dict[str, str]) -> SSHHost | None:
        # For specific hosts, use HostName if specified, otherwise use the host pattern
        # For wildcard patterns (*), always use the provided hostname when querying
        hostname = config.get("hostname", host_pattern)

        # Blocks without User are kept: a concrete alias without User uses
        # the local user (OpenSSH), and a User-less wildcard block still
        # contributes options such as ProxyCommand when blocks are merged in
        # get_host.

        # Parse port
        if config.get("port"):
            port = int(config["port"])
        else:
            port = 22

        # Parse boolean values
        forward_agent = None
        if "forwardagent" in config:
            forward_agent = config["forwardagent"].lower() in ("yes", "true", "1")

        return SSHHost(
            hostname=hostname,
            user=config.get("user", ""),
            port=port,
            identity_file=config.get("identityfile"),
            proxy_command=config.get("proxycommand"),
            proxy_jump=config.get("proxyjump"),
            forward_agent=forward_agent,
            host_key_alias=config.get("hostkeyalias"),
            user_known_hosts_file=config.get("userknownhostsfile"),
            set_fields=frozenset(
                field for key, field in _OPTION_FIELDS.items() if key in config
            ),
        )

    def get_host(self, host_pattern: str, *, alias: bool = False) -> SSHHost | None:
        """Resolve *host_pattern* against the parsed Host blocks, like OpenSSH.

        Every matching block (concrete or wildcard) is read in file order and
        the first value seen for an option wins. ``ProxyCommand`` and
        ``ProxyJump`` count as one option: the first block that sets either
        decides both (a block setting both is left for ``select_proxy`` to
        reject).

        Returns None when no block matches. With ``alias=True`` (the name is
        an ``ssh_host`` alias or a ProxyJump host that must be configured),
        it also returns None when the only match is a catch-all ``Host *``
        without ``User`` (a defaults block, as in most configs), so a
        mistyped alias is still reported as "not found in ~/.ssh/config".
        A plain host name keeps those defaults, as in OpenSSH.
        """
        matches = [
            (pattern, host)
            for pattern, host in self.hosts.items()
            if self._match_pattern(pattern, host_pattern)
        ]
        if not matches:
            return None
        if alias and not any(pattern != "*" or host.user for pattern, host in matches):
            return None
        merged = _merge_blocks(host_pattern, [host for _pattern, host in matches])
        # IdentityFile is cumulative in OpenSSH (every matching block adds a
        # key to try), but srunx passes a single key. Prefer one set by a
        # block more specific than the catch-all ``Host *``, so a defaults
        # block at the top of the file does not replace a host's own key.
        specific_key = next(
            (
                host.identity_file
                for pattern, host in matches
                if pattern != "*" and "identity_file" in host.set_fields
            ),
            None,
        )
        if specific_key is not None and specific_key != merged.identity_file:
            merged = merged.model_copy(update={"identity_file": specific_key})
        elif (
            specific_key is None
            and merged.identity_file
            and not os.path.exists(merged.identity_file)
        ):
            # A key named only by ``Host *`` that does not exist (a leftover
            # ``IdentityFile ~/.ssh/id_rsa``) is skipped, as OpenSSH does;
            # paramiko would instead abort the connect with FileNotFoundError.
            merged = merged.model_copy(update={"identity_file": None})
        return merged

    def _match_pattern(self, pattern: str, hostname: str) -> bool:
        """Simple pattern matching for SSH host patterns"""
        if "*" not in pattern and "?" not in pattern:
            return pattern == hostname

        # Convert SSH pattern to regex
        regex_pattern = pattern.replace(".", r"\.")
        regex_pattern = regex_pattern.replace("*", ".*")
        regex_pattern = regex_pattern.replace("?", ".")
        regex_pattern = f"^{regex_pattern}$"

        return bool(re.match(regex_pattern, hostname, re.IGNORECASE))

    def list_hosts(self) -> dict[str, SSHHost]:
        """List all configured hosts"""
        return self.hosts.copy()

    def find_identity_files(self, hostname: str) -> list[str]:
        """Find all possible identity files for a host"""
        host = self.get_host(hostname)
        files = []

        if host and host.identity_file:
            files.append(host.identity_file)

        # Add default identity files if none specified
        if not files:
            default_keys = [
                "~/.ssh/id_rsa",
                "~/.ssh/id_ed25519",
                "~/.ssh/id_ecdsa",
                "~/.ssh/id_dsa",
            ]
            for key in default_keys:
                key_path = os.path.expanduser(key)
                if os.path.exists(key_path):
                    files.append(str(key_path))

        return files


def get_ssh_config_host(
    hostname: str, config_path: str | None = None, *, alias: bool = False
) -> SSHHost | None:
    """Convenience function to get host configuration (see ``get_host``)."""
    parser = SSHConfigParser(config_path)
    return parser.get_host(hostname, alias=alias)
