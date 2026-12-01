import os
import tempfile
from pathlib import Path

import pytest

from srunx.ssh.core.ssh_config import SSHConfigParser, SSHHost


class TestSSHHost:
    def test_create_basic_host(self):
        host = SSHHost(hostname="example.com", user="testuser")

        assert host.hostname == "example.com"
        assert host.user == "testuser"
        assert host.port == 22
        assert host.identity_file is None
        assert host.proxy_command is None
        assert host.proxy_jump is None
        assert host.forward_agent is None

    def test_create_full_host(self):
        host = SSHHost(
            hostname="dgx.example.com",
            user="researcher",
            port=2222,
            identity_file="~/.ssh/dgx_key",
            proxy_command="ssh proxy-host nc %h %p",
            proxy_jump="bastion.example.com",
            forward_agent=True,
        )

        assert host.hostname == "dgx.example.com"
        assert host.user == "researcher"
        assert host.port == 2222
        assert host.identity_file == os.path.expanduser("~/.ssh/dgx_key")
        assert host.proxy_command == "ssh proxy-host nc %h %p"
        assert host.proxy_jump == "bastion.example.com"
        assert host.forward_agent is True


class TestSSHConfigParser:
    @pytest.fixture
    def temp_ssh_config(self):
        """Create a temporary SSH config file for testing"""
        with tempfile.NamedTemporaryFile(
            mode="w", delete=False, suffix=".ssh_config"
        ) as f:
            temp_path = f.name
        yield temp_path
        # Cleanup
        if os.path.exists(temp_path):
            os.unlink(temp_path)

    @pytest.fixture
    def sample_ssh_config(self):
        return """# Sample SSH config
Host dgx1
    HostName dgx1.example.com
    User researcher
    Port 2222
    IdentityFile ~/.ssh/dgx_key
    ForwardAgent yes

Host bastion
    HostName bastion.company.com
    User admin
    IdentityFile ~/.ssh/company_key

Host dgx-*
    HostName %h.example.com
    User researcher
    ProxyJump bastion
    IdentityFile ~/.ssh/dgx_wildcard_key

Host proxy-test
    HostName internal.example.com
    User internaluser
    ProxyCommand ssh bastion nc %h %p

Host *
    User defaultuser
    Port 22
    IdentityFile ~/.ssh/id_rsa

# Comment at the end
"""

    def test_init_with_existing_config(self, temp_ssh_config, sample_ssh_config):
        with open(temp_ssh_config, "w") as f:
            f.write(sample_ssh_config)

        parser = SSHConfigParser(temp_ssh_config)

        assert parser.config_path == Path(temp_ssh_config)
        assert len(parser.hosts) == 5  # dgx1, bastion, dgx-*, proxy-test, *

    def test_init_with_nonexistent_config(self, temp_ssh_config):
        # Don't create the file, just use the path
        parser = SSHConfigParser(temp_ssh_config)

        assert parser.config_path == Path(temp_ssh_config)
        # Should parse as empty without raising
        assert isinstance(parser.list_hosts(), dict)


class TestUserlessAndHostKeyOptions:
    def test_concrete_alias_without_user_is_kept(self, tmp_path):
        cfg = tmp_path / "config"
        cfg.write_text(
            "Host my-vm\n"
            "    HostName instance-1\n"
            "    ProxyCommand gcloud compute start-iap-tunnel %h %p --listen-on-stdin\n"
            "    HostKeyAlias compute.123\n"
            "    UserKnownHostsFile ~/.ssh/google_compute_known_hosts\n"
        )
        host = SSHConfigParser(str(cfg)).get_host("my-vm")
        assert host is not None
        assert host.user == ""
        assert host.hostname == "instance-1"
        assert host.proxy_command.startswith("gcloud compute start-iap-tunnel")
        assert host.host_key_alias == "compute.123"
        assert host.user_known_hosts_file == "~/.ssh/google_compute_known_hosts"

    def test_catch_all_defaults_block_alone_is_not_a_match(self, tmp_path):
        """A mistyped alias still reports "not found" with a ``Host *`` block."""
        cfg = tmp_path / "config"
        key = tmp_path / "k"
        key.write_text("")
        cfg.write_text(f"Host *\n    AddKeysToAgent yes\n    IdentityFile {key}\n")
        parser = SSHConfigParser(str(cfg))
        assert parser.get_host("clustr-typo", alias=True) is None
        # A plain host name still gets the defaults, as in OpenSSH.
        plain = parser.get_host("dgx.example.org")
        assert plain is not None
        assert plain.identity_file == str(key)

    def test_catch_all_with_user_still_matches(self, tmp_path):
        cfg = tmp_path / "config"
        cfg.write_text("Host *\n    User u\n")
        host = SSHConfigParser(str(cfg)).get_host("anything")
        assert (host.hostname, host.user) == ("anything", "u")

    def test_exact_block_with_user_inherits_wildcard_proxycommand(self, tmp_path):
        cfg = tmp_path / "config"
        cfg.write_text(
            "Host gcp-*\n"
            "    ProxyCommand gcloud compute start-iap-tunnel %h 22 --listen-on-stdin\n"
            "Host gcp-a\n"
            "    User alice\n"
        )
        host = SSHConfigParser(str(cfg)).get_host("gcp-a")
        assert host.user == "alice"
        assert host.proxy_command is not None

    def test_blocks_are_read_in_file_order(self, tmp_path):
        cfg = tmp_path / "config"
        cfg.write_text(
            "Host *.corp\n"
            "    ProxyJump bastion\n"
            "Host db.corp\n"
            "    User u\n"
            "    ProxyJump none\n"
        )
        host = SSHConfigParser(str(cfg)).get_host("db.corp")
        assert host.proxy_jump == "bastion"  # first in the file wins, as in ssh

    def test_no_matching_block(self, tmp_path):
        cfg = tmp_path / "config"
        cfg.write_text("Host other\n    User u\n")
        assert SSHConfigParser(str(cfg)).get_host("anything") is None

    def test_userless_wildcard_proxycommand_applies(self, tmp_path):
        """C1: ``Host gcp-*`` with ProxyCommand and no User."""
        cfg = tmp_path / "config"
        cfg.write_text(
            "Host gcp-*\n"
            "    ProxyCommand gcloud compute start-iap-tunnel %h %p --listen-on-stdin\n"
            "    HostKeyAlias compute.1\n"
        )
        host = SSHConfigParser(str(cfg)).get_host("gcp-login")
        assert host is not None
        assert host.hostname == "gcp-login"
        assert host.proxy_command.startswith("gcloud compute start-iap-tunnel")
        assert host.host_key_alias == "compute.1"

    def test_proxy_options_are_one_setting_when_merging(self, tmp_path):
        """C2: exact ProxyCommand is not joined by a wildcard ProxyJump."""
        cfg = tmp_path / "config"
        cfg.write_text(
            "Host iapvm\n"
            "    ProxyCommand gcloud compute start-iap-tunnel %h %p --listen-on-stdin\n"
            "Host *\n"
            "    User alice\n"
            "    ProxyJump bastion\n"
        )
        host = SSHConfigParser(str(cfg)).get_host("iapvm")
        assert host.user == "alice"
        assert host.proxy_command is not None
        assert host.proxy_jump is None

    def test_userless_exact_block_inherits_wildcard_hostname(self, tmp_path):
        """Codex: HostName from the wildcard block, with %h expanded."""
        cfg = tmp_path / "config"
        cfg.write_text(
            "Host alias\n"
            "    IdentityFile ~/.ssh/k\n"
            "Host *\n"
            "    User alice\n"
            "    HostName %h.example.org\n"
        )
        host = SSHConfigParser(str(cfg)).get_host("alias")
        assert (host.hostname, host.user) == ("alias.example.org", "alice")

    def test_wildcard_blocks_merge_first_value_wins(self, tmp_path):
        cfg = tmp_path / "config"
        cfg.write_text(
            "Host *.hpc\n"
            "    IdentityFile ~/.ssh/first\n"
            "Host *\n"
            "    User bob\n"
            "    IdentityFile ~/.ssh/second\n"
            "    Port 2200\n"
        )
        host = SSHConfigParser(str(cfg)).get_host("n1.hpc")
        assert host.user == "bob"
        assert host.identity_file == os.path.expanduser("~/.ssh/first")
        assert host.port == 2200

    def test_userless_exact_block_inherits_wildcard_user(self, tmp_path):
        cfg = tmp_path / "config"
        cfg.write_text(
            "Host login1.hpc.example.org\n"
            "    IdentityFile ~/.ssh/id_hpc\n"
            "Host *.hpc.example.org\n"
            "    User bob\n"
            "    IdentityFile ~/.ssh/other\n"
            "    ProxyJump bastion\n"
        )
        host = SSHConfigParser(str(cfg)).get_host("login1.hpc.example.org")
        assert host is not None
        assert host.user == "bob"
        assert host.identity_file == os.path.expanduser("~/.ssh/id_hpc")  # exact wins
        assert host.proxy_jump == "bastion"

    def test_userless_exact_block_inherits_wildcard_port_only_if_unset(self, tmp_path):
        cfg = tmp_path / "config"
        cfg.write_text(
            "Host login1.hpc.example.org\n"
            "    IdentityFile ~/.ssh/id_hpc\n"
            "    ForwardAgent no\n"
            "Host login2.hpc.example.org\n"
            "    Port 22\n"
            "Host *.hpc.example.org\n"
            "    User bob\n"
            "    Port 2222\n"
            "    ForwardAgent yes\n"
        )
        parser = SSHConfigParser(str(cfg))
        login1 = parser.get_host("login1.hpc.example.org")
        assert login1.user == "bob"
        assert login1.port == 2222
        assert login1.forward_agent is False  # explicit "no" is kept
        login2 = parser.get_host("login2.hpc.example.org")
        assert login2.port == 22  # explicit Port 22 is kept

    def test_conflict_within_one_block_is_kept_for_select_proxy(self, tmp_path):
        from srunx.ssh.core.config import select_proxy

        cfg = tmp_path / "config"
        cfg.write_text("Host gcp-*\n    ProxyCommand nc %h %p\n    ProxyJump bastion\n")
        host = SSHConfigParser(str(cfg)).get_host("gcp-1")
        assert host.proxy_command and host.proxy_jump
        with pytest.raises(ValueError, match="both ProxyJump and ProxyCommand"):
            select_proxy(None, host)

    def test_host_key_file_beats_catch_all_identity_file(self, tmp_path):
        """macOS-style ``Host *`` defaults above the host's own block."""
        cfg = tmp_path / "config"
        cfg.write_text(
            "Host *\n"
            "    AddKeysToAgent yes\n"
            "    IdentityFile ~/.ssh/id_ed25519\n"
            "Host cluster\n"
            "    HostName cluster.example.com\n"
            "    User me\n"
            "    IdentityFile ~/.ssh/cluster_key\n"
        )
        host = SSHConfigParser(str(cfg)).get_host("cluster")
        assert host.identity_file == os.path.expanduser("~/.ssh/cluster_key")

    def test_catch_all_identity_file_used_when_host_sets_none(self, tmp_path):
        key = tmp_path / "id_ed25519"
        key.write_text("")
        cfg = tmp_path / "config"
        cfg.write_text(f"Host *\n    IdentityFile {key}\nHost c\n    User me\n")
        host = SSHConfigParser(str(cfg)).get_host("c")
        assert host.identity_file == str(key)

    def test_missing_catch_all_identity_file_is_skipped(self, tmp_path):
        cfg = tmp_path / "config"
        cfg.write_text(
            f"Host *\n    IdentityFile {tmp_path / 'gone'}\nHost c\n    User me\n"
        )
        assert SSHConfigParser(str(cfg)).get_host("c").identity_file is None
