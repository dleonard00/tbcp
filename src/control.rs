use std::io::{BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::FromRawFd;
use std::process::{Child, Command, Stdio};

use anyhow::{Context, Result, bail};

use crate::protocol::{CtrlMsg, Frame, read_ctrl, read_frame, read_magic, write_ctrl, write_frame, write_magic};

pub struct ControlReader {
    inner: BufReader<Box<dyn Read + Send>>,
}

impl ControlReader {
    pub fn new(r: Box<dyn Read + Send>) -> Self {
        Self {
            inner: BufReader::with_capacity(64 * 1024, r),
        }
    }

    pub fn read_magic(&mut self) -> Result<()> {
        read_magic(&mut self.inner)
    }

    pub fn read_frame(&mut self) -> Result<Frame> {
        read_frame(&mut self.inner)
    }

    pub fn read_ctrl(&mut self) -> Result<CtrlMsg> {
        read_ctrl(&mut self.inner)
    }
}

pub struct ControlWriter {
    inner: BufWriter<Box<dyn Write + Send>>,
}

impl ControlWriter {
    pub fn new(w: Box<dyn Write + Send>) -> Self {
        Self {
            inner: BufWriter::with_capacity(64 * 1024, w),
        }
    }

    pub fn write_magic(&mut self) -> Result<()> {
        write_magic(&mut self.inner)
    }

    pub fn write_frame(&mut self, frame: &Frame) -> Result<()> {
        write_frame(&mut self.inner, frame)
    }

    pub fn write_ctrl(&mut self, msg: &CtrlMsg) -> Result<()> {
        write_ctrl(&mut self.inner, msg)
    }
}

pub struct ControlChannel {
    pub reader: ControlReader,
    pub writer: ControlWriter,
    child: Option<Child>,
}

impl ControlChannel {
    pub fn from_rw(r: Box<dyn Read + Send>, w: Box<dyn Write + Send>) -> Self {
        Self {
            reader: ControlReader::new(r),
            writer: ControlWriter::new(w),
            child: None,
        }
    }

    pub fn from_tcp(stream: TcpStream) -> Result<Self> {
        configure_tcp(&stream);
        let r = stream.try_clone().context("failed to clone TCP control stream")?;
        Ok(Self {
            reader: ControlReader::new(Box::new(r)),
            writer: ControlWriter::new(Box::new(stream)),
            child: None,
        })
    }

    pub fn connect_tcp(addr: &str) -> Result<Self> {
        let stream = TcpStream::connect(addr)
            .with_context(|| format!("failed to connect to tbcp server at {addr}"))?;
        let mut ch = Self::from_tcp(stream)?;
        ch.writer.write_magic()?;
        ch.reader.read_magic()?;
        Ok(ch)
    }

    pub fn accept_tcp(listener: &TcpListener) -> Result<(Self, std::net::SocketAddr)> {
        let (stream, peer) = listener.accept().context("accept failed")?;
        let mut ch = Self::from_tcp(stream)?;
        ch.reader.read_magic()?;
        ch.writer.write_magic()?;
        Ok((ch, peer))
    }

    /// Creates a stdio control channel for `tbcp serve --stdio`, duplicating stdout
    /// and redirecting fd 1 -> fd 2 so stray prints can never corrupt the binary stream.
    pub fn from_stdio_server() -> Result<Self> {
        let (r, w) = unsafe {
            let in_fd = libc::dup(libc::STDIN_FILENO);
            if in_fd < 0 {
                bail!("dup(stdin) failed: {}", std::io::Error::last_os_error());
            }
            let out_fd = libc::dup(libc::STDOUT_FILENO);
            if out_fd < 0 {
                libc::close(in_fd);
                bail!("dup(stdout) failed: {}", std::io::Error::last_os_error());
            }
            // Redirect fd 1 to stderr so accidental writes don't corrupt control framing.
            let _ = libc::dup2(libc::STDERR_FILENO, libc::STDOUT_FILENO);
            (
                std::fs::File::from_raw_fd(in_fd),
                std::fs::File::from_raw_fd(out_fd),
            )
        };
        let mut ch = Self::from_rw(Box::new(r), Box::new(w));
        ch.reader.read_magic()?;
        ch.writer.write_magic()?;
        Ok(ch)
    }

    /// Launches `tbcp serve --stdio` on `host` over SSH.
    pub fn connect_ssh(
        host: &str,
        remote_bin: &str,
        ssh_opts: &[String],
        verbose: bool,
    ) -> Result<Self> {
        let mut cmd = Command::new("ssh");
        cmd.arg("-T")
            .arg("-o")
            .arg("ClearAllForwardings=yes")
            .arg("-o")
            .arg("Compression=no");
        for opt in ssh_opts {
            cmd.arg("-o").arg(opt);
        }
        cmd.arg(host);

        let escaped_bin = shell_escape(remote_bin);
        let verbose_flag = if verbose { " -v" } else { "" };
        let remote_cmd = format!(
            "PATH=\"$PATH:$HOME/.local/bin:$HOME/.cargo/bin:/opt/homebrew/bin:/usr/local/bin\" exec {escaped_bin} serve --stdio{verbose_flag}"
        );
        cmd.arg(remote_cmd);
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());

        let mut child = cmd
            .spawn()
            .with_context(|| format!("failed to spawn ssh to {host}"))?;
        let stdin = child.stdin.take().context("missing ssh stdin")?;
        let stdout = child.stdout.take().context("missing ssh stdout")?;

        let mut ch = Self {
            reader: ControlReader::new(Box::new(stdout)),
            writer: ControlWriter::new(Box::new(stdin)),
            child: Some(child),
        };
        ch.writer.write_magic()?;
        ch.reader.read_magic()?;
        Ok(ch)
    }

    pub fn split(self) -> (ControlReader, ControlWriter, ChildGuard) {
        (
            self.reader,
            self.writer,
            ChildGuard { child: self.child },
        )
    }

    pub fn send_ctrl(&mut self, msg: &CtrlMsg) -> Result<()> {
        self.writer.write_ctrl(msg)
    }

    pub fn recv_ctrl(&mut self) -> Result<CtrlMsg> {
        self.reader.read_ctrl()
    }
}

pub struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    pub fn finish(mut self) -> Result<()> {
        if let Some(mut c) = self.child.take() {
            let status = c.wait().context("failed waiting for ssh child")?;
            if !status.success() {
                bail!("remote ssh process exited with {status}");
            }
        }
        Ok(())
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.wait();
        }
    }
}

fn configure_tcp(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    #[cfg(target_os = "macos")]
    unsafe {
        use std::os::fd::AsRawFd;
        let fd = stream.as_raw_fd();
        let yes: libc::c_int = 1;
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_NOSIGPIPE,
            &yes as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
        let buf: libc::c_int = 4 * 1024 * 1024;
        let _ = libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_SNDBUF,
            &buf as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
        let _ = libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            &buf as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

fn shell_escape(s: &str) -> String {
    if s.chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | '+' | ':'))
    {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        if ch == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}
