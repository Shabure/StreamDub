use anyhow::{bail, Context, Result};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

#[cfg(windows)]
use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
#[cfg(windows)]
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
    SetInformationJobObject, TerminateJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
};

#[cfg(windows)]
pub const CREATE_NO_WINDOW: u32 = 0x0800_0000;
#[cfg(windows)]
pub const BELOW_NORMAL_PRIORITY_CLASS: u32 = 0x0000_4000;

/// Win32 Job Object guard so spawned tool trees terminate cleanly on cancel/drop.
pub struct JobGuard {
    #[cfg(windows)]
    handle: HANDLE,
}

#[cfg(windows)]
unsafe impl Send for JobGuard {}
#[cfg(windows)]
unsafe impl Sync for JobGuard {}

impl JobGuard {
    #[cfg(windows)]
    pub fn new() -> Option<Self> {
        unsafe {
            let h = CreateJobObjectW(std::ptr::null(), std::ptr::null());
            if h.is_null() {
                return None;
            }
            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            let ok = SetInformationJobObject(
                h,
                JobObjectExtendedLimitInformation,
                &info as *const _ as *const _,
                std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            );
            if ok == 0 {
                CloseHandle(h);
                return None;
            }
            Some(Self { handle: h })
        }
    }

    #[cfg(not(windows))]
    pub fn new() -> Option<Self> {
        Some(Self {})
    }

    #[cfg(windows)]
    pub fn assign_child(&self, child: &Child) {
        if let Some(raw_handle) = child.raw_handle() {
            unsafe {
                let _ = AssignProcessToJobObject(self.handle, raw_handle as HANDLE);
            }
        }
    }

    #[cfg(not(windows))]
    pub fn assign_child(&self, _child: &Child) {}

    #[cfg(windows)]
    pub fn terminate(&self) {
        unsafe {
            let _ = TerminateJobObject(self.handle, 1);
        }
    }

    #[cfg(not(windows))]
    pub fn terminate(&self) {}
}

#[cfg(windows)]
impl Drop for JobGuard {
    fn drop(&mut self) {
        unsafe {
            let _ = TerminateJobObject(self.handle, 1);
            CloseHandle(self.handle);
        }
    }
}

pub fn new_hidden_command(program: &std::path::Path, below_normal: bool) -> Command {
    let mut cmd = Command::new(program);
    #[cfg(windows)]
    {
        let mut flags = CREATE_NO_WINDOW;
        if below_normal {
            flags |= BELOW_NORMAL_PRIORITY_CLASS;
        }
        cmd.creation_flags(flags);
    }
    let _ = below_normal;
    cmd
}

pub struct CmdOutput {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
}

pub async fn run_cmd_capture(
    program: &std::path::Path,
    args: &[String],
    timeout_dur: Duration,
    cancel: Option<&AtomicBool>,
    below_normal: bool,
) -> Result<CmdOutput> {
    let mut cmd = new_hidden_command(program, below_normal);
    cmd.args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(Stdio::null())
        .kill_on_drop(true);

    let mut child = cmd
        .spawn()
        .with_context(|| format!("spawn {}", program.display()))?;
    let job = JobGuard::new();
    if let Some(ref j) = job {
        j.assign_child(&child);
    }

    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();

    let out_task = tokio::spawn(async move {
        let mut buf = String::new();
        if let Some(s) = stdout_pipe {
            let mut lines = BufReader::new(s).lines();
            while let Ok(Some(ln)) = lines.next_line().await {
                buf.push_str(&ln);
                buf.push('\n');
            }
        }
        buf
    });
    let err_task = tokio::spawn(async move {
        let mut buf = String::new();
        if let Some(s) = stderr_pipe {
            let mut lines = BufReader::new(s).lines();
            while let Ok(Some(ln)) = lines.next_line().await {
                buf.push_str(&ln);
                buf.push('\n');
            }
        }
        buf
    });

    let start = Instant::now();
    let status = loop {
        if let Some(flag) = cancel {
            if flag.load(Ordering::Relaxed) {
                if let Some(ref j) = job {
                    j.terminate();
                }
                let _ = child.kill().await;
                let _ = child.wait().await;
                bail!("Cancelled by user");
            }
        }
        if start.elapsed() > timeout_dur {
            if let Some(ref j) = job {
                j.terminate();
            }
            let _ = child.kill().await;
            let _ = child.wait().await;
            bail!("Command timed out after {}s: {}", timeout_dur.as_secs(), program.display());
        }
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) => tokio::time::sleep(Duration::from_millis(80)).await,
            Err(err) => return Err(err).context("wait child"),
        }
    };

    let stdout = out_task.await.unwrap_or_default();
    let stderr = err_task.await.unwrap_or_default();
    Ok(CmdOutput {
        code: status.code().unwrap_or(-1),
        stdout,
        stderr,
    })
}

pub async fn run_cmd_checked(
    program: &std::path::Path,
    args: &[String],
    timeout_dur: Duration,
    cancel: Option<&AtomicBool>,
    below_normal: bool,
) -> Result<CmdOutput> {
    let out = run_cmd_capture(program, args, timeout_dur, cancel, below_normal).await?;
    if out.code != 0 {
        let tail = if !out.stderr.trim().is_empty() {
            out.stderr.trim()
        } else {
            out.stdout.trim()
        };
        let snippet: String = tail.chars().rev().take(600).collect::<String>().chars().rev().collect();
        bail!(
            "{} exited with code {}: {}",
            program.file_name().and_then(|n| n.to_str()).unwrap_or("cmd"),
            out.code,
            snippet
        );
    }
    Ok(out)
}
