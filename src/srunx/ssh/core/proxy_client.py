import getpass
from typing import Any

import paramiko

from srunx.common.logging import get_logger

from .ssh_config import (
    KeyFilename,
    SSHHost,
    key_files,
    parse_jump,
    resolve_ssh_host,
)
from .utils import configure_host_key_verification

_logger = get_logger(__name__)


class ProxySSHClient:
    """SSH Client with ProxyJump support using Paramiko"""

    def __init__(self, logger: Any | None = None):
        self.logger = logger or _logger
        self.proxy_client: paramiko.SSHClient | None = None
        self.proxy_transport: paramiko.Transport | None = None

    def create_proxy_connection(
        self, proxy_host_config: SSHHost, target_host: str, target_port: int
    ) -> paramiko.Channel:
        """Create a proxy connection through a jump host"""
        try:
            # Connect to proxy host
            self.proxy_client = paramiko.SSHClient()
            configure_host_key_verification(self.proxy_client)

            proxy_connect_kwargs = {
                "hostname": proxy_host_config.hostname,
                # A Host block without User means the local user (OpenSSH).
                "username": proxy_host_config.user or getpass.getuser(),
                "port": proxy_host_config.port,
            }

            if proxy_host_config.key_filename:
                proxy_connect_kwargs["key_filename"] = proxy_host_config.key_filename

            self.logger.info(f"Connecting to proxy host: {proxy_host_config.hostname}")
            self.proxy_client.connect(**proxy_connect_kwargs)

            # Create a channel through the proxy to the target host
            self.proxy_transport = self.proxy_client.get_transport()
            proxy_channel = self.proxy_transport.open_channel(
                "direct-tcpip", (target_host, target_port), ("", 0)
            )

            self.logger.info(f"Created proxy channel to {target_host}:{target_port}")
            return proxy_channel

        except Exception as e:
            self.logger.error(f"Failed to create proxy connection: {e}")
            self.close_proxy()
            raise

    def close_proxy(self):
        """Close proxy connections"""
        if self.proxy_transport:
            self.proxy_transport.close()
            self.proxy_transport = None
        if self.proxy_client:
            self.proxy_client.close()
            self.proxy_client = None

    def connect_through_proxy(
        self,
        target_host_config: SSHHost,
        proxy_host_name: str,
        ssh_config_path: str | None = None,
    ) -> tuple[paramiko.SSHClient, paramiko.Channel]:
        """Connect to target host through proxy"""

        # A single hop ``[user@]host[:port]``: the host part is resolved by
        # OpenSSH, and an explicit user / port in the spec wins, as in ssh.
        jump_user, jump_host, jump_port = parse_jump(proxy_host_name)
        proxy_host_config = resolve_ssh_host(
            jump_host, user=jump_user, port=jump_port, config_path=ssh_config_path
        )

        # Check for nested ProxyJump (not supported yet)
        if proxy_host_config.proxy_jump:
            raise NotImplementedError(
                f"Nested ProxyJump not supported. Proxy host '{proxy_host_name}' also uses ProxyJump."
            )

        # Create proxy connection
        proxy_channel = self.create_proxy_connection(
            proxy_host_config,
            target_host_config.hostname,
            target_host_config.port,
        )

        # Connect to target through proxy
        target_client = paramiko.SSHClient()
        configure_host_key_verification(target_client)

        # Create transport over proxy channel
        target_transport = paramiko.Transport(proxy_channel)
        target_transport.start_client()

        # Authenticate with target host: try each identity file in order, as
        # OpenSSH tries its IdentityFile entries.
        # OpenSSH's built-in key files when the config names none: this path
        # has no agent fallback.
        keys = (
            target_host_config.identity_files
            or target_host_config.default_identity_files
        )
        if not keys:
            self.close_proxy()
            raise ValueError("No identity file specified for target host")
        last_error: Exception | None = None
        for path in keys:
            try:
                key = paramiko.PKey.from_path(path)
                target_transport.auth_publickey(target_host_config.user, key)
                break
            # Any load or auth failure moves on to the next key, as OpenSSH
            # does: paramiko raises non-SSHException errors for encrypted keys
            # without a passphrase (TypeError), FIDO keys
            # (UnsupportedAlgorithm) and unknown key types (UnknownKeyType).
            except Exception as e:  # noqa: BLE001
                last_error = e
        if not target_transport.is_authenticated():
            self.close_proxy()
            raise Exception(
                f"Failed to authenticate with any identity file: {last_error}"
            ) from last_error

        # Create SSH client over the transport
        target_client._transport = target_transport

        self.logger.info(
            f"Successfully connected to {target_host_config.hostname} through {proxy_host_name}"
        )
        return target_client, proxy_channel


def create_proxy_aware_connection(
    hostname: str,
    username: str,
    key_filename: KeyFilename,
    port: int = 22,
    proxy_jump: str | None = None,
    ssh_config_path: str | None = None,
    logger: Any | None = None,
) -> tuple[paramiko.SSHClient, ProxySSHClient | None]:
    """Create SSH connection with optional ProxyJump support"""

    if not proxy_jump:
        # Direct connection
        client = paramiko.SSHClient()
        configure_host_key_verification(client)
        client.connect(
            hostname=hostname, username=username, key_filename=key_filename, port=port
        )
        return client, None

    # ProxyJump connection
    target_host_config = SSHHost(
        hostname=hostname,
        user=username,
        port=port,
        identity_files=tuple(key_files(key_filename)),
    )

    proxy_client = ProxySSHClient(logger)
    ssh_client, _ = proxy_client.connect_through_proxy(
        target_host_config, proxy_jump, ssh_config_path
    )

    return ssh_client, proxy_client
