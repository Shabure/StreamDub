use anyhow::{bail, Context, Result};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

#[cfg(not(windows))]
use std::process::Stdio;
#[cfg(not(windows))]
use tokio::io::{AsyncBufReadExt, BufReader};
#[cfg(not(windows))]
use tokio::process::{Child, Command};

#[cfg(windows)]
use windows_sys::Win32::Foundation::{
    CloseHandle, SetHandleInformation, GENERIC_READ, HANDLE, HANDLE_FLAG_INHERIT,
    INVALID_HANDLE_VALUE,
};
#[cfg(windows)]
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
#[cfg(windows)]
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
};
#[cfg(windows)]
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
    SetInformationJobObject, TerminateJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
};
#[cfg(windows)]
use windows_sys::Win32::System::Threading::{
    CreateProcessW, GetExitCodeProcess, ResumeThread, TerminateProcess, WaitForSingleObject,
    CREATE_NO_WINDOW, CREATE_SUSPENDED, PROCESS_INFORMATION, STARTF_USESTDHANDLES, STARTUPINFOW,
};

#[cfg(windows)]
pub const BELOW_NORMAL_PRIORITY_CLASS: u32 = 0x0000_4000;
#[cfg(windows)]
const WAIT_OBJECT_0: u32 = 0;

#[cfg(windows)]
#[link(name = "kernel32")]
extern "system" {
    fn CreatePipe(
        h_read_pipe: *mut HANDLE,
        h_write_pipe: *mut HANDLE,
        lp_pipe_attributes: *const SECURITY_ATTRIBUTES,
        n_size: u32,
    ) -> i32;
}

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
    pub fn assign_raw_handle(&self, raw_handle: HANDLE) -> bool {
        if raw_handle.is_null() {
            return false;
        }
        unsafe { AssignProcessToJobObject(self.handle, raw_handle) != 0 }
    }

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

#[cfg(windows)]
fn quote_win_arg(arg: &str) -> String {
    if !arg.is_empty() && !arg.chars().any(|c| c == ' ' || c == '\t' || c == '"') {
        return arg.to_string();
    }
    let mut out = String::from("\"");
    let mut bs = 0usize;
    for ch in arg.chars() {
        if ch == '\\' {
            bs += 1;
        } else if ch == '"' {
            out.extend(std::iter::repeat('\\').take(bs * 2 + 1));
            out.push('"');
            bs = 0;
        } else {
            out.extend(std::iter::repeat('\\').take(bs));
            out.push(ch);
            bs = 0;
        }
    }
    out.extend(std::iter::repeat('\\').take(bs * 2));
    out.push('"');
    out
}

#[cfg(windows)]
pub fn build_win_cmdline(program: &Path, args: &[String]) -> String {
    let mut parts = Vec::with_capacity(args.len() + 1);
    parts.push(quote_win_arg(&program.to_string_lossy()));
    for a in args {
        parts.push(quote_win_arg(a));
    }
    parts.join(" ")
}

#[cfg(windows)]
struct WinSuspendedProc {
    h_process: HANDLE,
    job: Option<JobGuard>,
    out_read: HANDLE,
    err_read: HANDLE,
}

#[cfg(windows)]
unsafe impl Send for WinSuspendedProc {}

#[cfg(windows)]
impl Drop for WinSuspendedProc {
    fn drop(&mut self) {
        if !self.h_process.is_null() {
            unsafe {
                let _ = TerminateProcess(self.h_process, 1);
                let _ = CloseHandle(self.h_process);
            }
            self.h_process = std::ptr::null_mut();
        }
        if !self.out_read.is_null() {
            unsafe { CloseHandle(self.out_read) };
            self.out_read = std::ptr::null_mut();
        }
        if !self.err_read.is_null() {
            unsafe { CloseHandle(self.err_read) };
            self.err_read = std::ptr::null_mut();
        }
    }
}

#[cfg(windows)]
fn spawn_suspended_in_job(program: &Path, args: &[String], below_normal: bool) -> Result<WinSuspendedProc> {
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    unsafe {
        let sa = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: std::ptr::null_mut(),
            bInheritHandle: 1,
        };
        let (mut out_r, mut out_w): (HANDLE, HANDLE) = (std::ptr::null_mut(), std::ptr::null_mut());
        let (mut err_r, mut err_w): (HANDLE, HANDLE) = (std::ptr::null_mut(), std::ptr::null_mut());
        if CreatePipe(&mut out_r, &mut out_w, &sa, 0) == 0 {
            bail!("CreatePipe stdout failed");
        }
        if CreatePipe(&mut err_r, &mut err_w, &sa, 0) == 0 {
            CloseHandle(out_r);
            CloseHandle(out_w);
            bail!("CreatePipe stderr failed");
        }
        let _ = SetHandleInformation(out_r, HANDLE_FLAG_INHERIT, 0);
        let _ = SetHandleInformation(err_r, HANDLE_FLAG_INHERIT, 0);

        let nul_w: Vec<u16> = "NUL\0".encode_utf16().collect();
        let nul_in = CreateFileW(
            nul_w.as_ptr(),
            GENERIC_READ,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            &sa,
            OPEN_EXISTING,
            0,
            std::ptr::null_mut(),
        );
        let h_stdin = if nul_in == INVALID_HANDLE_VALUE || nul_in.is_null() {
            std::ptr::null_mut()
        } else {
            nul_in
        };

        let mut si: STARTUPINFOW = std::mem::zeroed();
        si.cb = std::mem::size_of::<STARTUPINFOW>() as u32;
        si.dwFlags = STARTF_USESTDHANDLES;
        si.hStdInput = h_stdin;
        si.hStdOutput = out_w;
        si.hStdError = err_w;

        let mut pi: PROCESS_INFORMATION = std::mem::zeroed();
        let app_w: Vec<u16> = program
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let cmdline = build_win_cmdline(program, args);
        let mut cmd_w: Vec<u16> = OsStr::new(&cmdline)
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let mut flags = CREATE_NO_WINDOW | CREATE_SUSPENDED;
        if below_normal {
            flags |= BELOW_NORMAL_PRIORITY_CLASS;
        }
        let ok = CreateProcessW(
            app_w.as_ptr(),
            cmd_w.as_mut_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            1,
            flags,
            std::ptr::null(),
            std::ptr::null(),
            &si,
            &mut pi,
        );
        if !h_stdin.is_null() {
            CloseHandle(h_stdin);
        }
        CloseHandle(out_w);
        CloseHandle(err_w);
        if ok == 0 {
            let err = std::io::Error::last_os_error();
            CloseHandle(out_r);
            CloseHandle(err_r);
            return Err(err).with_context(|| format!("CreateProcessW {}", program.display()));
        }

        // Race-free: assign to JobObject BEFORE resuming the primary thread.
        let job = JobGuard::new();
        if let Some(ref j) = job {
            if !j.assign_raw_handle(pi.hProcess) {
                let err = std::io::Error::last_os_error();
                let _ = TerminateProcess(pi.hProcess, 1);
                let _ = WaitForSingleObject(pi.hProcess, 2000);
                CloseHandle(pi.hThread);
                CloseHandle(pi.hProcess);
                CloseHandle(out_r);
                CloseHandle(err_r);
                return Err(err).with_context(|| format!("AssignProcessToJobObject {}", program.display()));
            }
        }
        let resume_rc = ResumeThread(pi.hThread);
        CloseHandle(pi.hThread);
        if resume_rc == u32::MAX {
            let err = std::io::Error::last_os_error();
            let _ = TerminateProcess(pi.hProcess, 1);
            let _ = WaitForSingleObject(pi.hProcess, 2000);
            CloseHandle(pi.hProcess);
            CloseHandle(out_r);
            CloseHandle(err_r);
            return Err(err).with_context(|| format!("ResumeThread {}", program.display()));
        }

        Ok(WinSuspendedProc {
            h_process: pi.hProcess,
            job,
            out_read: out_r,
            err_read: err_r,
        })
    }
}

#[cfg(windows)]
fn spawn_line_reader(h: HANDLE) -> mpsc::UnboundedReceiver<String> {
    use std::io::{BufRead, BufReader};
    use std::os::windows::io::FromRawHandle;
    let (tx, rx) = mpsc::unbounded_channel();
    let raw = h as usize;
    let _ = std::thread::Builder::new()
        .name("sd-pipe-rdr".to_string())
        .spawn(move || {
            let file = unsafe { std::fs::File::from_raw_handle((raw as HANDLE) as _) };
            let mut reader = BufReader::new(file);
            let mut buf = Vec::with_capacity(512);
            loop {
                buf.clear();
                match reader.read_until(b'\n', &mut buf) {
                    Ok(0) => break,
                    Ok(_) => {
                        while matches!(buf.last(), Some(b'\n' | b'\r')) {
                            buf.pop();
                        }
                        let line = String::from_utf8_lossy(&buf).into_owned();
                        if tx.send(line).is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        });
    rx
}

pub struct StreamingJobChild {
    #[cfg(windows)]
    proc_h: Option<WinSuspendedProc>,
    #[cfg(not(windows))]
    child: Option<Child>,
    #[cfg(not(windows))]
    job: Option<JobGuard>,
    exit_code: Option<i32>,
}

impl StreamingJobChild {
    pub fn try_wait(&mut self) -> Result<Option<i32>> {
        if let Some(ec) = self.exit_code {
            return Ok(Some(ec));
        }
        #[cfg(windows)]
        {
            let Some(ref mut p) = self.proc_h else {
                return Ok(Some(-1));
            };
            let wait_rc = unsafe { WaitForSingleObject(p.h_process, 0) };
            if wait_rc == WAIT_OBJECT_0 {
                let mut ec: u32 = 0;
                unsafe { GetExitCodeProcess(p.h_process, &mut ec) };
                unsafe { CloseHandle(p.h_process) };
                p.h_process = std::ptr::null_mut();
                self.proc_h = None;
                self.exit_code = Some(ec as i32);
                return Ok(Some(ec as i32));
            }
            Ok(None)
        }
        #[cfg(not(windows))]
        {
            let Some(ref mut ch) = self.child else {
                return Ok(Some(-1));
            };
            match ch.try_wait()? {
                Some(st) => {
                    let ec = st.code().unwrap_or(-1);
                    self.child = None;
                    self.exit_code = Some(ec);
                    Ok(Some(ec))
                }
                None => Ok(None),
            }
        }
    }

    pub async fn wait(&mut self) -> Result<i32> {
        loop {
            if let Some(ec) = self.try_wait()? {
                return Ok(ec);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub fn terminate(&mut self) {
        #[cfg(windows)]
        {
            if let Some(ref mut p) = self.proc_h {
                if let Some(ref j) = p.job {
                    j.terminate();
                }
                if !p.h_process.is_null() {
                    unsafe {
                        let _ = TerminateProcess(p.h_process, 1);
                        let _ = WaitForSingleObject(p.h_process, 2000);
                        let _ = CloseHandle(p.h_process);
                    }
                    p.h_process = std::ptr::null_mut();
                }
            }
            self.proc_h = None;
        }
        #[cfg(not(windows))]
        {
            if let Some(ref j) = self.job {
                j.terminate();
            }
            if let Some(ref mut ch) = self.child {
                let _ = ch.start_kill();
            }
            self.child = None;
        }
        if self.exit_code.is_none() {
            self.exit_code = Some(-1);
        }
    }
}

pub fn spawn_streaming_in_job(
    program: &Path,
    args: &[String],
    below_normal: bool,
) -> Result<(
    StreamingJobChild,
    mpsc::UnboundedReceiver<String>,
    mpsc::UnboundedReceiver<String>,
)> {
    #[cfg(windows)]
    {
        let mut p = spawn_suspended_in_job(program, args, below_normal)?;
        let out_h = p.out_read;
        let err_h = p.err_read;
        p.out_read = std::ptr::null_mut();
        p.err_read = std::ptr::null_mut();
        let out_rx = spawn_line_reader(out_h);
        let err_rx = spawn_line_reader(err_h);
        Ok((
            StreamingJobChild {
                proc_h: Some(p),
                exit_code: None,
            },
            out_rx,
            err_rx,
        ))
    }
    #[cfg(not(windows))]
    {
        let _ = below_normal;
        let mut cmd = Command::new(program);
        cmd.args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .stdin(Stdio::null())
            .kill_on_drop(true);
        let mut child = cmd
            .spawn()
            .with_context(|| format!("spawn {}", program.display()))?;
        let job = JobGuard::new();
        let stdout_pipe = child.stdout.take();
        let stderr_pipe = child.stderr.take();
        let (out_tx, out_rx) = mpsc::unbounded_channel();
        let (err_tx, err_rx) = mpsc::unbounded_channel();
        if let Some(s) = stdout_pipe {
            tokio::spawn(async move {
                let mut lines = BufReader::new(s).lines();
                while let Ok(Some(ln)) = lines.next_line().await {
                    if out_tx.send(ln).is_err() {
                        break;
                    }
                }
            });
        }
        if let Some(s) = stderr_pipe {
            tokio::spawn(async move {
                let mut lines = BufReader::new(s).lines();
                while let Ok(Some(ln)) = lines.next_line().await {
                    if err_tx.send(ln).is_err() {
                        break;
                    }
                }
            });
        }
        Ok((
            StreamingJobChild {
                child: Some(child),
                job,
                exit_code: None,
            },
            out_rx,
            err_rx,
        ))
    }
}

pub struct CmdOutput {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
}

pub async fn run_cmd_capture(
    program: &Path,
    args: &[String],
    timeout_dur: Duration,
    cancel: Option<&AtomicBool>,
    below_normal: bool,
) -> Result<CmdOutput> {
    let (mut child, mut out_rx, mut err_rx) = spawn_streaming_in_job(program, args, below_normal)?;
    let out_task = tokio::spawn(async move {
        let mut buf = String::new();
        while let Some(ln) = out_rx.recv().await {
            buf.push_str(&ln);
            buf.push('\n');
        }
        buf
    });
    let err_task = tokio::spawn(async move {
        let mut buf = String::new();
        while let Some(ln) = err_rx.recv().await {
            buf.push_str(&ln);
            buf.push('\n');
        }
        buf
    });

    let start = Instant::now();
    let exit_code = loop {
        if let Some(flag) = cancel {
            if flag.load(Ordering::Relaxed) {
                child.terminate();
                out_task.abort();
                err_task.abort();
                bail!("Cancelled by user");
            }
        }
        if start.elapsed() > timeout_dur {
            child.terminate();
            out_task.abort();
            err_task.abort();
            bail!(
                "Command timed out after {}s: {}",
                timeout_dur.as_secs(),
                program.display()
            );
        }
        if let Some(ec) = child.try_wait()? {
            break ec;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    };

    let stdout = out_task.await.unwrap_or_default();
    let stderr = err_task.await.unwrap_or_default();
    Ok(CmdOutput {
        code: exit_code,
        stdout,
        stderr,
    })
}

pub async fn run_cmd_checked(
    program: &Path,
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
        let snippet: String = tail
            .chars()
            .rev()
            .take(600)
            .collect::<String>()
            .chars()
            .rev()
            .collect();
        bail!(
            "{} exited with code {}: {}",
            program.file_name().and_then(|n| n.to_str()).unwrap_or("cmd"),
            out.code,
            snippet
        );
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn win_cmdline_quoting_handles_spaces_and_quotes() {
        let s = build_win_cmdline(
            Path::new(r"C:\Program Files\App\tool.exe"),
            &[
                "--arg=a b".to_string(),
                "say \"hi\"".to_string(),
                r"C:\dir\".to_string(),
                r"C:\my dir\".to_string(),
            ],
        );
        assert!(s.starts_with(r#""C:\Program Files\App\tool.exe" "#));
        assert!(s.contains(r#""--arg=a b""#));
        assert!(s.contains(r#""say \"hi\"""#));
        assert!(s.contains(r"C:\dir\"));
        assert!(s.contains(r#""C:\my dir\\""#));
    }
}
