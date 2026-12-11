//! Launch an application's real CLI and wait for its structured readiness event.
use crate::{McpClient, RestClient};
use serde_json::Value;
use std::io::{self, BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// A test-owned child process. Dropping it kills and reaps the child, including on panic.
pub struct BinaryTestServer {
    child: Child,
    base_url: String,
}

impl BinaryTestServer {
    /// Run a configured EMCP command. Use a test-owned working directory, a loopback
    /// bind address with port zero, and JSON logging at info level (the default).
    pub fn start(command: &mut Command, timeout: Duration) -> io::Result<Self> {
        let mut child = command.stderr(Stdio::piped()).spawn()?;
        let stderr = child.stderr.take().expect("piped stderr");
        let mut server = Self {
            child,
            base_url: String::new(),
        };
        let (send, recv) = mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("emcp-test-stderr".into())
            .spawn(move || {
                let mut ready = Some(send);
                for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                    let _ = writeln!(io::stderr().lock(), "{line}");
                    if ready.is_none() {
                        continue;
                    }
                    let Ok(record) = serde_json::from_str::<Value>(&line) else {
                        continue;
                    };
                    if record.pointer("/fields/event").and_then(Value::as_str) == Some("ready") {
                        if let Some(addr) = record
                            .pointer("/fields/addr")
                            .and_then(Value::as_str)
                            .and_then(|addr| addr.parse::<SocketAddr>().ok())
                        {
                            if let Some(sender) = ready.take() {
                                let _ = sender.send(addr);
                            }
                        }
                    }
                }
            })?;
        let addr = match recv.recv_timeout(timeout) {
            Ok(addr) => addr,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out waiting for EMCP ready event",
                ));
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                let status = server.child.try_wait()?;
                return Err(io::Error::other(format!(
                    "stderr closed before EMCP ready event (exit status {status:?})"
                )));
            }
        };
        server.base_url = format!("http://{addr}");
        Ok(server)
    }

    pub fn rest(&self) -> RestClient {
        RestClient::for_url(&self.base_url)
    }

    pub async fn mcp(&self, session: Option<&str>) -> McpClient {
        McpClient::connect_url(&format!("{}/mcp", self.base_url), session).await
    }

    /// Send SIGTERM on Unix and wait for the server's shutdown hooks. On other
    /// platforms terminate the process. A timeout triggers cleanup on drop.
    pub fn stop(mut self, timeout: Duration) -> io::Result<ExitStatus> {
        if let Some(status) = self.child.try_wait()? {
            return Ok(status);
        }
        #[cfg(unix)]
        {
            // SAFETY: we own the unreaped child. Its PID cannot be recycled here.
            if unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM) } < 0 {
                return Err(io::Error::last_os_error());
            }
        }
        #[cfg(not(unix))]
        self.child.kill()?;
        let start = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }
            if start.elapsed() >= timeout {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out stopping EMCP server",
                ));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for BinaryTestServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
