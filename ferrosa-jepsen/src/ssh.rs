// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::path::Path;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use std::future::Future;

use russh::client;
use russh::{ChannelMsg, Disconnect};
use tracing::{debug, info};

/// Output from a remote command execution.
#[derive(Debug, Clone)]
pub struct CommandOutput {
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
}

impl CommandOutput {
    /// This output, or an error naming `command` if it exited non-zero.
    pub fn required(self, command: &str) -> Result<Self> {
        if self.exit_code != 0 {
            bail!(
                "`{command}` failed with {}: {}",
                self.exit_code,
                self.stderr.trim()
            );
        }
        Ok(self)
    }
}

/// Minimal russh client handler that accepts all server keys.
///
/// In a Jepsen harness the VMs are ephemeral and we control the rootfs,
/// so strict host-key checking is unnecessary.
struct ClientHandler;

impl client::Handler for ClientHandler {
    type Error = anyhow::Error;

    fn check_server_key(
        &mut self,
        _server_public_key: &russh::keys::PublicKeyOrCertificate,
    ) -> impl Future<Output = std::result::Result<bool, Self::Error>> + Send {
        // Accept all keys — VMs are ephemeral and we built the rootfs.
        std::future::ready(Ok(true))
    }
}

/// SSH client wrapping a russh session handle.
///
/// Provides `exec` for running commands and `upload` for copying files
/// to the remote host.
pub struct SshClient {
    handle: client::Handle<ClientHandler>,
}

impl SshClient {
    /// Connect to a remote host via SSH using public-key authentication.
    ///
    /// `key_path` should point to an unencrypted private key (e.g., Ed25519).
    pub async fn connect(host: &str, port: u16, user: &str, key_path: &Path) -> Result<Self> {
        info!(host = %host, port = port, user = %user, "SSH connecting");

        let key_pair = russh::keys::load_secret_key(key_path, None)
            .with_context(|| format!("loading SSH key from {}", key_path.display()))?;

        let config = client::Config::default();

        let mut handle = client::connect(Arc::new(config), (host, port), ClientHandler)
            .await
            .context("SSH TCP connect")?;

        let auth_result = handle
            .authenticate_publickey(
                user,
                russh::keys::PrivateKeyWithHashAlg::new(Arc::new(key_pair), None),
            )
            .await
            .context("SSH public-key authentication")?;

        if !auth_result.success() {
            bail!("SSH authentication rejected for user {user}");
        }

        info!("SSH connected and authenticated");
        Ok(Self { handle })
    }

    /// Execute a command on the remote host and collect its output.
    pub async fn exec(&self, command: &str) -> Result<CommandOutput> {
        debug!(command = %command, "SSH exec");

        let mut channel = self
            .handle
            .channel_open_session()
            .await
            .context("open SSH session channel")?;

        channel
            .exec(true, command)
            .await
            .context("send exec request")?;

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut exit_code: Option<u32> = None;

        loop {
            match channel.wait().await {
                Some(ChannelMsg::Data { data }) => {
                    stdout.extend_from_slice(&data);
                }
                Some(ChannelMsg::ExtendedData { data, ext: 1 }) => {
                    // ext=1 is stderr per RFC 4254.
                    stderr.extend_from_slice(&data);
                }
                Some(ChannelMsg::ExitStatus { exit_status }) => {
                    exit_code = Some(exit_status);
                }
                Some(ChannelMsg::Eof | ChannelMsg::Close) => {
                    // The channel may send Eof then Close. Keep draining
                    // until the receiver yields None.
                }
                None => break,
                Some(_) => {
                    // Ignore other messages (WindowAdjusted, etc.).
                }
            }
        }

        let code = exit_code.unwrap_or(255) as i32;

        Ok(CommandOutput {
            stdout: String::from_utf8_lossy(&stdout).to_string(),
            stderr: String::from_utf8_lossy(&stderr).to_string(),
            exit_code: code,
        })
    }

    /// [`Self::exec`], failing when the command exits non-zero. Faults use
    /// this: one that was not applied must not be reported as applied.
    pub async fn exec_required(&self, command: &str) -> Result<CommandOutput> {
        self.exec(command).await?.required(command)
    }

    /// Upload a local file to a remote path using a shell-based approach.
    ///
    /// This uses `cat > remote_path` over an exec channel, which avoids
    /// requiring a full SFTP subsystem in the guest.
    pub async fn upload(&self, local_path: &Path, remote_path: &str) -> Result<()> {
        let contents = tokio::fs::read(local_path)
            .await
            .with_context(|| format!("reading local file {}", local_path.display()))?;

        debug!(
            local = %local_path.display(),
            remote = %remote_path,
            bytes = contents.len(),
            "SSH upload"
        );

        let mut channel = self
            .handle
            .channel_open_session()
            .await
            .context("open SSH session channel for upload")?;

        let cmd = format!("cat > '{remote_path}'");
        channel
            .exec(true, cmd.as_bytes())
            .await
            .context("send upload exec")?;

        channel
            .data(&contents[..])
            .await
            .context("send file data")?;

        channel.eof().await.context("send EOF after upload")?;

        // Drain until channel closes.
        let mut exit_code: Option<u32> = None;
        loop {
            match channel.wait().await {
                Some(ChannelMsg::ExitStatus { exit_status }) => {
                    exit_code = Some(exit_status);
                }
                Some(ChannelMsg::Eof | ChannelMsg::Close) => {}
                None => break,
                Some(_) => {}
            }
        }

        let code = exit_code.unwrap_or(255);
        if code != 0 {
            bail!("upload to {remote_path} failed with exit code {code}");
        }

        Ok(())
    }

    /// Disconnect the SSH session gracefully.
    pub async fn close(self) -> Result<()> {
        self.handle
            .disconnect(Disconnect::ByApplication, "", "en")
            .await
            .context("SSH disconnect")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Read VM connection settings from env vars, falling back to defaults for
    /// a Firecracker VM behind Lima port-forwarding.
    ///
    /// Set up with: `scripts/lima-fc-setup.sh`
    /// Env vars:
    ///   FERROSA_TEST_VM_HOST  — defaults to 127.0.0.1 (Lima-forwarded)
    ///   FERROSA_TEST_VM_PORT  — defaults to 2022 (Lima-forwarded SSH)
    ///   FERROSA_TEST_VM_KEY   — defaults to rootfs/test_key (Ed25519)
    fn vm_host() -> String {
        std::env::var("FERROSA_TEST_VM_HOST").unwrap_or_else(|_| "127.0.0.1".to_string())
    }
    fn vm_port() -> u16 {
        std::env::var("FERROSA_TEST_VM_PORT")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(2022)
    }
    fn vm_key() -> std::path::PathBuf {
        std::env::var("FERROSA_TEST_VM_KEY")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|_| std::path::PathBuf::from("rootfs/test_key"))
    }

    #[test]
    fn command_output_default_values() {
        let output = CommandOutput {
            stdout: "hello\n".to_string(),
            stderr: String::new(),
            exit_code: 0,
        };
        assert_eq!(output.exit_code, 0);
        assert_eq!(output.stdout.trim(), "hello");
    }

    /// Requires a pre-provisioned VM with SSH running and the test key.
    /// Run scripts/lima-fc-setup.sh first, then set FERROSA_TEST_FIRECRACKER=1.
    #[cfg(feature = "live-infra-tests")]
    #[tokio::test]
    async fn ssh_execute_command() {
        if std::env::var("FERROSA_TEST_CLUSTER_NODES").is_err()
            && std::env::var("FERROSA_TEST_FIRECRACKER").is_err()
        {
            panic!(
                "Firecracker VM not available — run scripts/lima-fc-setup.sh, \
                 then re-run with FERROSA_TEST_FIRECRACKER=1"
            );
        }

        let key = vm_key();
        if !key.exists() {
            panic!(
                "SSH key {} not found — run scripts/lima-fc-setup.sh first, \
                 then re-run with FERROSA_TEST_FIRECRACKER=1",
                key.display()
            );
        }

        let ssh = SshClient::connect(&vm_host(), vm_port(), "root", &key)
            .await
            .expect("SSH connect failed — is the Lima VM running? Run scripts/lima-fc-setup.sh");

        let output = ssh.exec("echo hello").await.unwrap();
        assert_eq!(output.stdout.trim(), "hello");
        assert_eq!(output.exit_code, 0);
    }

    /// Requires a pre-provisioned VM with SSH running and the test key.
    /// Run scripts/lima-fc-setup.sh first, then set FERROSA_TEST_FIRECRACKER=1.
    #[cfg(feature = "live-infra-tests")]
    #[tokio::test]
    async fn ssh_upload_file() {
        if std::env::var("FERROSA_TEST_CLUSTER_NODES").is_err()
            && std::env::var("FERROSA_TEST_FIRECRACKER").is_err()
        {
            panic!(
                "Firecracker VM not available — run scripts/lima-fc-setup.sh, \
                 then re-run with FERROSA_TEST_FIRECRACKER=1"
            );
        }

        let key = vm_key();
        if !key.exists() {
            panic!(
                "SSH key {} not found — run scripts/lima-fc-setup.sh first, \
                 then re-run with FERROSA_TEST_FIRECRACKER=1",
                key.display()
            );
        }

        let ssh = SshClient::connect(&vm_host(), vm_port(), "root", &key)
            .await
            .expect("SSH connect failed — is the Lima VM running? Run scripts/lima-fc-setup.sh");

        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), b"test content").unwrap();

        ssh.upload(tmp.path(), "/tmp/uploaded_test").await.unwrap();

        let output = ssh.exec("cat /tmp/uploaded_test").await.unwrap();
        assert_eq!(output.stdout, "test content");
        assert_eq!(output.exit_code, 0);
    }
}
