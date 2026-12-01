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
    "user": "user",
    "port": "port",
    "identityfile": "identity_file",
    "proxycommand": "proxy_command",
    "proxyjump": "proxy_jump",
    "forwardagent": "forward_agent",
    "hostkeyalias": "host_key_alias",
    "userknownhostsfile": "user_known_hosts_file",
}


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

        if "user" not in config:
            # A wildcard block without User (``Host *`` holding only defaults)
            # is not a usable host on its own. A concrete alias without User
            # is — OpenSSH falls back to the local user — and is the usual
            # shape of an IAP / ProxyCommand block.
            if "*" in host_pattern or "?" in host_pattern:
                return None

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

    def get_host(self, host_pattern: str) -> SSHHost | None:
        """Get host configuration by exact match or pattern matching"""
        # First try exact match
        if host_pattern in self.hosts:
            exact = self.hosts[host_pattern]
            if exact.user:
                return exact
            # A User-less concrete block (kept so ProxyCommand/IAP blocks work)
            # must not hide a wildcard block that supplies User and friends:
            # before such blocks were kept, lookup fell through to that
            # wildcard. Fill the exact block's unset fields from it; values in
            # the exact block win, as when OpenSSH reads it first.
            wildcard = self._match_wildcard(host_pattern)
            if wildcard is None:
                return exact
            inherited = {
                field
                for field in _OPTION_FIELDS.values()
                if field not in exact.set_fields and field in wildcard.set_fields
            }
            return exact.model_copy(
                update={
                    **{field: getattr(wildcard, field) for field in inherited},
                    "set_fields": exact.set_fields | inherited,
                }
            )

        return self._match_wildcard(host_pattern)

    def _match_wildcard(self, host_pattern: str) -> SSHHost | None:
        """Return a copy of the first wildcard block matching *host_pattern*.

        Concrete names are handled by the exact lookup in :meth:`get_host`.
        """
        for pattern, host in self.hosts.items():
            if "*" not in pattern and "?" not in pattern:
                continue
            if self._match_pattern(pattern, host_pattern):
                # Create a copy with the actual hostname
                return SSHHost(
                    hostname=host.hostname
                    if host.hostname != pattern
                    else host_pattern,
                    user=host.user,
                    port=host.port,
                    identity_file=host.identity_file,
                    proxy_command=host.proxy_command,
                    proxy_jump=host.proxy_jump,
                    forward_agent=host.forward_agent,
                    host_key_alias=host.host_key_alias,
                    user_known_hosts_file=host.user_known_hosts_file,
                    set_fields=host.set_fields,
                )

        return None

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
    hostname: str, config_path: str | None = None
) -> SSHHost | None:
    """Convenience function to get host configuration"""
    parser = SSHConfigParser(config_path)
    return parser.get_host(hostname)
