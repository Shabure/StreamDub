use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub ffmpeg: String,
    pub ffprobe: String,
    pub yt_dlp: String,
    pub node: String,
    pub vot_cli: String,
    pub vlc: String,
    pub downloads_dir: String,
    pub default_quality: u32,
    pub cloud_chunk_sec: u32,
    pub workers: u32,
    pub source_lang: String,
    pub target_lang: String,
    pub yandex_oauth_token: String,
    pub yt_cookies_mode: String,
    pub yt_cookies_file: String,
    pub yt_cookies_browser: String,
    pub route_mode: String,
    pub direct_raw_mode: bool,
    pub theme_mode: String,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            ffmpeg: String::new(),
            ffprobe: String::new(),
            yt_dlp: String::new(),
            node: String::new(),
            vot_cli: String::new(),
            vlc: String::new(),
            downloads_dir: "downloads".to_string(),
            default_quality: 1440,
            cloud_chunk_sec: 14400,
            workers: 12,
            source_lang: "en".to_string(),
            target_lang: "ru".to_string(),
            yandex_oauth_token: String::new(),
            yt_cookies_mode: "auto".to_string(),
            yt_cookies_file: "cookies.txt".to_string(),
            yt_cookies_browser: String::new(),
            route_mode: "auto".to_string(),
            direct_raw_mode: true,
            theme_mode: "auto".to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedRuntime {
    pub base_dir: PathBuf,
    pub config_path: PathBuf,
    pub downloads_dir: PathBuf,
    pub ffmpeg: Option<PathBuf>,
    pub ffprobe: Option<PathBuf>,
    pub yt_dlp: Option<PathBuf>,
    pub js_runtime: Option<String>,
    #[allow(dead_code)]
    pub node: Option<PathBuf>,
    pub vot_cli: Option<PathBuf>,
    pub vlc: Option<PathBuf>,
    pub yt_cookies_args: Vec<String>,
    pub yt_cookies_label: String,
    pub cfg: AppConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolDiagnostic {
    pub required: bool,
    pub ok: bool,
    pub path: String,
    pub hint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Diagnostics {
    pub version: String,
    pub base_dir: String,
    pub config_path: String,
    pub downloads_dir: String,
    pub free_disk_gb: f64,
    pub tools: BTreeMap<String, ToolDiagnostic>,
    pub missing_required: Vec<String>,
    pub ready: bool,
    pub yt_cookies_active: bool,
    pub yt_cookies_label: String,
}

pub fn base_dir() -> PathBuf {
    if let Ok(exe) = env::current_exe() {
        if let Some(parent) = exe.parent() {
            // If running from target/release or target/debug during dev, check repo root
            let is_target_sub = parent
                .file_name()
                .and_then(|n| n.to_str())
                .map(|n| n == "release" || n == "debug")
                .unwrap_or(false)
                && parent
                    .parent()
                    .and_then(|p| p.file_name())
                    .and_then(|n| n.to_str())
                    .map(|n| n == "target")
                    .unwrap_or(false);
            if is_target_sub {
                if let Some(repo_root) = parent.parent().and_then(|p| p.parent()) {
                    return repo_root.to_path_buf();
                }
            }
            return parent.to_path_buf();
        }
    }
    env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

pub fn config_path(base: &Path) -> PathBuf {
    base.join("config.json")
}

pub fn bin_dir(base: &Path) -> PathBuf {
    base.join("bin")
}

pub fn exe_name(stem: &str) -> String {
    if cfg!(windows) {
        format!("{stem}.exe")
    } else {
        stem.to_string()
    }
}

pub fn platform_vot_names() -> Vec<&'static str> {
    if cfg!(windows) {
        vec!["vot-windows-x64.exe", "vot-cli.exe", "vot-cli"]
    } else if cfg!(target_os = "macos") {
        if cfg!(target_arch = "aarch64") {
            vec!["vot-darwin-arm64", "vot-darwin-x64", "vot-cli"]
        } else {
            vec!["vot-darwin-x64", "vot-darwin-arm64", "vot-cli"]
        }
    } else if cfg!(target_arch = "aarch64") {
        vec!["vot-linux-arm64", "vot-linux-x64", "vot-cli"]
    } else {
        vec!["vot-linux-x64", "vot-linux-arm64", "vot-cli"]
    }
}

pub fn normalize_route_mode(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "proxy" => "proxy".to_string(),
        "direct" => "direct".to_string(),
        _ => "auto".to_string(),
    }
}

pub fn load_config(base: &Path) -> AppConfig {
    let p = config_path(base);
    if !p.is_file() {
        return AppConfig::default();
    }
    match fs::read_to_string(&p) {
        Ok(raw) => match serde_json::from_str::<AppConfig>(&raw) {
            Ok(cfg) => cfg,
            Err(err) => {
                let bak = base.join("config.json.corrupt");
                let _ = fs::copy(&p, &bak);
                eprintln!(
                    "[WARN] config.json corrupted ({err}); backup saved to {}",
                    bak.display()
                );
                AppConfig::default()
            }
        },
        Err(_) => AppConfig::default(),
    }
}

struct ConfigLockGuard {
    file: Option<fs::File>,
    path: PathBuf,
}

impl Drop for ConfigLockGuard {
    fn drop(&mut self) {
        let _ = self.file.take();
        let _ = fs::remove_file(&self.path);
    }
}

fn acquire_config_lock(lock_path: &Path) -> Result<ConfigLockGuard> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        match fs::OpenOptions::new().write(true).create_new(true).open(lock_path) {
            Ok(f) => {
                return Ok(ConfigLockGuard {
                    file: Some(f),
                    path: lock_path.to_path_buf(),
                });
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                if let Ok(meta) = fs::metadata(lock_path) {
                    if let Ok(mod_t) = meta.modified() {
                        if mod_t.elapsed().map(|d| d.as_secs() > 15).unwrap_or(false) {
                            let _ = fs::remove_file(lock_path);
                            continue;
                        }
                    }
                }
                if std::time::Instant::now() >= deadline {
                    bail!("Timed out waiting for config lock: {}", lock_path.display());
                }
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            Err(err) => return Err(err).with_context(|| format!("lock {}", lock_path.display())),
        }
    }
}

pub fn atomic_replace_file(src: &Path, dst: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{
            MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
        };
        let sw: Vec<u16> = src.as_os_str().encode_wide().chain(std::iter::once(0)).collect();
        let dw: Vec<u16> = dst.as_os_str().encode_wide().chain(std::iter::once(0)).collect();
        let ok = unsafe {
            MoveFileExW(
                sw.as_ptr(),
                dw.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        };
        if ok == 0 {
            let err = std::io::Error::last_os_error();
            let _ = fs::remove_file(src);
            return Err(err).with_context(|| format!("MoveFileExW {} -> {}", src.display(), dst.display()));
        }
        Ok(())
    }
    #[cfg(not(windows))]
    {
        if let Err(err) = fs::rename(src, dst) {
            let _ = fs::remove_file(src);
            return Err(err).with_context(|| format!("replace {}", dst.display()));
        }
        Ok(())
    }
}

pub fn save_config(base: &Path, cfg: &AppConfig) -> Result<()> {
    use std::io::Write;
    let p = config_path(base);
    fs::create_dir_all(base)?;
    let lock_path = base.join(".config.json.lock");
    let _lock = acquire_config_lock(&lock_path)?;
    if p.is_file() {
        if let Ok(raw) = fs::read_to_string(&p) {
            if !serde_json::from_str::<serde_json::Value>(&raw)
                .map(|v| v.is_object())
                .unwrap_or(false)
            {
                bail!("Refusing to overwrite corrupted config.json; inspect config.json.corrupt");
            }
        }
    }
    let payload = serde_json::to_string_pretty(cfg)? + "\n";
    let ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp = base.join(format!(".config.json.{}.{ns}.tmp", std::process::id()));
    let write_res = (|| -> Result<()> {
        let mut f = fs::File::create(&tmp).with_context(|| format!("write {}", tmp.display()))?;
        f.write_all(payload.as_bytes())?;
        f.flush()?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    atomic_replace_file(&tmp, &p)
}

pub fn redact_secret(text: &str, secret: &str) -> String {
    let s = secret.trim();
    if s.is_empty() {
        return text.to_string();
    }
    text.replace(s, "[REDACTED]")
}

pub fn redact_args_for_log(args: &[String]) -> String {
    let mut out = Vec::with_capacity(args.len());
    let mut hide_next = false;
    for a in args {
        if hide_next {
            out.push("[REDACTED]".to_string());
            hide_next = false;
            continue;
        }
        if a == "--token" || a == "--api-token" {
            out.push(a.clone());
            hide_next = true;
        } else if let Some(idx) = a.find('=') {
            let key = &a[..idx];
            if key == "--token" || key == "--api-token" {
                out.push(format!("{key}=[REDACTED]"));
            } else {
                out.push(a.clone());
            }
        } else {
            out.push(a.clone());
        }
    }
    out.join(" ")
}

fn expand_env_vars(raw: &str) -> String {
    let mut s = raw.trim().to_string();
    if cfg!(windows) {
        // Basic %VAR% expansion
        let mut out = String::with_capacity(s.len());
        let mut rest = s.as_str();
        while let Some(start) = rest.find('%') {
            out.push_str(&rest[..start]);
            let after = &rest[start + 1..];
            if let Some(end) = after.find('%') {
                let var = &after[..end];
                if let Ok(val) = env::var(var) {
                    out.push_str(&val);
                } else {
                    out.push('%');
                    out.push_str(var);
                    out.push('%');
                }
                rest = &after[end + 1..];
            } else {
                out.push('%');
                rest = after;
            }
        }
        out.push_str(rest);
        s = out;
    }
    if s == "~" || s.starts_with("~/") || s.starts_with("~\\") {
        let home = env::var("USERPROFILE")
            .or_else(|_| env::var("HOME"))
            .unwrap_or_default();
        if !home.is_empty() {
            s = format!("{home}{}", &s[1..]);
        }
    }
    s
}

fn resolve_configured_file(base: &Path, raw: &str) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("auto") {
        return None;
    }
    let exp = expand_env_vars(trimmed);
    let mut p = PathBuf::from(&exp);
    if !p.is_absolute() {
        p = base.join(p);
    }
    if p.is_file() {
        Some(p.canonicalize().unwrap_or(p))
    } else {
        None
    }
}

fn first_existing_file(cands: Vec<PathBuf>) -> Option<PathBuf> {
    for c in cands {
        if c.is_file() {
            return Some(c.canonicalize().unwrap_or(c));
        }
    }
    None
}

fn which_exe(stem: &str) -> Option<PathBuf> {
    let path_var = env::var_os("PATH")?;
    let names: Vec<String> = if cfg!(windows) {
        if stem.to_ascii_lowercase().ends_with(".exe") {
            vec![stem.to_string()]
        } else {
            vec![format!("{stem}.exe"), format!("{stem}.cmd"), format!("{stem}.bat")]
        }
    } else {
        vec![stem.to_string()]
    };
    for dir in env::split_paths(&path_var) {
        for n in &names {
            let cand = dir.join(n);
            if cand.is_file() {
                return Some(cand.canonicalize().unwrap_or(cand));
            }
        }
    }
    None
}

fn winget_ffmpeg_candidates(exe: &str) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if !cfg!(windows) {
        return out;
    }
    let Ok(local_app) = env::var("LOCALAPPDATA") else {
        return out;
    };
    let la = PathBuf::from(local_app);
    out.push(la.join("Microsoft").join("WinGet").join("Links").join(exe));
    let pkgs = la.join("Microsoft").join("WinGet").join("Packages");
    if let Ok(entries) = fs::read_dir(&pkgs) {
        let mut dirs: Vec<PathBuf> = entries
            .filter_map(|e| e.ok().map(|x| x.path()))
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .map(|n| n.starts_with("Gyan.FFmpeg"))
                    .unwrap_or(false)
            })
            .collect();
        dirs.sort();
        dirs.reverse();
        for d in dirs {
            out.push(d.join("bin").join(exe));
            if let Ok(sub) = fs::read_dir(&d) {
                for s in sub.filter_map(|e| e.ok().map(|x| x.path())) {
                    if s.is_dir() {
                        out.push(s.join("bin").join(exe));
                    }
                }
            }
        }
    }
    out
}

fn common_ffmpeg_candidates(exe: &str) -> Vec<PathBuf> {
    if cfg!(windows) {
        let mut cands = winget_ffmpeg_candidates(exe);
        cands.push(PathBuf::from(r"C:\ffmpeg\bin").join(exe));
        for var in ["ProgramFiles", "ProgramFiles(x86)"] {
            if let Ok(val) = env::var(var) {
                cands.push(PathBuf::from(val).join("ffmpeg").join("bin").join(exe));
            }
        }
        cands
    } else {
        let mut cands = vec![
            PathBuf::from("/opt/homebrew/bin").join(exe),
            PathBuf::from("/usr/local/bin").join(exe),
            PathBuf::from("/usr/bin").join(exe),
        ];
        if let Ok(home) = env::var("HOME") {
            cands.push(PathBuf::from(home).join(".local").join("bin").join(exe));
        }
        cands
    }
}

pub fn resolve_downloads_dir(base: &Path, raw: &str) -> PathBuf {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("auto") {
        return base.join("downloads");
    }
    let exp = expand_env_vars(trimmed);
    let p = PathBuf::from(&exp);
    if !p.is_absolute() {
        return base.join(p);
    }
    // Check root/anchor exists
    if let Some(prefix) = p.components().next() {
        let root = PathBuf::from(prefix.as_os_str());
        if root.exists() || p.exists() {
            return p;
        }
    }
    base.join("downloads")
}

pub fn apply_downloads_dir_override(base: &Path, raw_override: &str) -> Result<PathBuf> {
    let trimmed = raw_override.trim();
    let target = if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("auto") {
        base.join("downloads")
    } else {
        let exp = expand_env_vars(trimmed);
        let p = PathBuf::from(&exp);
        if !p.is_absolute() {
            base.join(p)
        } else {
            p
        }
    };
    if target.exists() && !target.is_dir() {
        bail!("downloads_dir points to a file, not a directory: {}", target.display());
    }
    fs::create_dir_all(&target)
        .with_context(|| format!("create downloads_dir {}", target.display()))?;
    Ok(target)
}

pub fn resolve_runtime(base: &Path, cfg: &AppConfig) -> ResolvedRuntime {
    let bdir = bin_dir(base);
    let ffmpeg = resolve_configured_file(base, &cfg.ffmpeg)
        .or_else(|| {
            let e = exe_name("ffmpeg");
            first_existing_file(vec![
                bdir.join(&e),
                bdir.join("ffmpeg").join(&e),
                bdir.join("ffmpeg").join("bin").join(&e),
            ])
        })
        .or_else(|| which_exe("ffmpeg"))
        .or_else(|| first_existing_file(common_ffmpeg_candidates(&exe_name("ffmpeg"))));

    let ffprobe = resolve_configured_file(base, &cfg.ffprobe)
        .or_else(|| {
            let e = exe_name("ffprobe");
            ffmpeg.as_ref().and_then(|ff| {
                ff.parent()
                    .map(|p| p.join(&e))
                    .filter(|cand| cand.is_file())
            })
        })
        .or_else(|| {
            let e = exe_name("ffprobe");
            first_existing_file(vec![
                bdir.join(&e),
                bdir.join("ffmpeg").join(&e),
                bdir.join("ffmpeg").join("bin").join(&e),
            ])
        })
        .or_else(|| which_exe("ffprobe"))
        .or_else(|| first_existing_file(common_ffmpeg_candidates(&exe_name("ffprobe"))));

    let yt_dlp = resolve_configured_file(base, &cfg.yt_dlp)
        .or_else(|| first_existing_file(vec![bdir.join(exe_name("yt-dlp"))]))
        .or_else(|| which_exe("yt-dlp"));

    let (js_runtime, node) = resolve_js_runtime(base, cfg);

    let vot_cli = resolve_configured_file(base, &cfg.vot_cli)
        .or_else(|| {
            first_existing_file(
                platform_vot_names()
                    .into_iter()
                    .map(|n| bdir.join(n))
                    .collect(),
            )
        })
        .or_else(|| {
            let mut hit = None;
            for name in ["vot-cli", "vot-cli-live"]
                .into_iter()
                .chain(platform_vot_names())
            {
                if let Some(p) = which_exe(name) {
                    hit = Some(p);
                    break;
                }
            }
            hit
        });

#[cfg(windows)]
fn read_vlc_registry_dir() -> Option<PathBuf> {
    use std::ffi::c_void;
    const HKEY_LOCAL_MACHINE: isize = -2147483646;
    const HKEY_CURRENT_USER: isize = -2147483647;
    const KEY_READ: u32 = 0x20019;
    #[link(name = "advapi32")]
    extern "system" {
        fn RegOpenKeyExW(hkey: isize, sub: *const u16, opts: u32, sam: u32, out: *mut isize) -> i32;
        fn RegQueryValueExW(
            hkey: isize,
            val: *const u16,
            res: *mut c_void,
            ty: *mut u32,
            data: *mut u8,
            cb: *mut u32,
        ) -> i32;
        fn RegCloseKey(hkey: isize) -> i32;
    }
    let sub: Vec<u16> = "SOFTWARE\\VideoLAN\\VLC\0".encode_utf16().collect();
    let val: Vec<u16> = "InstallDir\0".encode_utf16().collect();
    for root in [HKEY_LOCAL_MACHINE, HKEY_CURRENT_USER] {
        let mut hk: isize = 0;
        let rc = unsafe { RegOpenKeyExW(root, sub.as_ptr(), 0, KEY_READ, &mut hk) };
        if rc == 0 && hk != 0 {
            let mut buf = [0u16; 520];
            let mut cb = (buf.len() * 2) as u32;
            let mut ty = 0u32;
            let qrc = unsafe {
                RegQueryValueExW(
                    hk,
                    val.as_ptr(),
                    std::ptr::null_mut(),
                    &mut ty,
                    buf.as_mut_ptr() as *mut u8,
                    &mut cb,
                )
            };
            unsafe { RegCloseKey(hk) };
            if qrc == 0 && (ty == 1 || ty == 2) && cb >= 2 {
                let len = (cb as usize / 2).min(buf.len());
                let end = buf[..len].iter().position(|&c| c == 0).unwrap_or(len);
                let dir = String::from_utf16_lossy(&buf[..end]);
                let p = PathBuf::from(dir).join("vlc.exe");
                if p.is_file() {
                    return Some(p.canonicalize().unwrap_or(p));
                }
            }
        }
    }
    None
}

    let vlc = resolve_configured_file(base, &cfg.vlc)
        .or_else(|| which_exe("vlc"))
        .or_else(|| {
            if cfg!(windows) {
                let mut cands = Vec::new();
                for var in ["ProgramFiles", "ProgramFiles(x86)"] {
                    if let Ok(val) = env::var(var) {
                        cands.push(PathBuf::from(val).join("VideoLAN").join("VLC").join("vlc.exe"));
                    }
                }
                first_existing_file(cands).or_else(|| {
                    #[cfg(windows)]
                    {
                        read_vlc_registry_dir()
                    }
                    #[cfg(not(windows))]
                    {
                        None
                    }
                })
            } else if cfg!(target_os = "macos") {
                first_existing_file(vec![PathBuf::from(
                    "/Applications/VLC.app/Contents/MacOS/VLC",
                )])
            } else {
                first_existing_file(vec![
                    PathBuf::from("/usr/bin/vlc"),
                    PathBuf::from("/snap/bin/vlc"),
                ])
            }
        });

    let (yt_cookies_args, yt_cookies_label) = resolve_yt_cookies_args(base, cfg);
    let downloads_dir = resolve_downloads_dir(base, &cfg.downloads_dir);

    ResolvedRuntime {
        base_dir: base.to_path_buf(),
        config_path: config_path(base),
        downloads_dir,
        ffmpeg,
        ffprobe,
        yt_dlp,
        js_runtime,
        node,
        vot_cli,
        vlc,
        yt_cookies_args,
        yt_cookies_label,
        cfg: cfg.clone(),
    }
}

fn resolve_js_runtime(base: &Path, cfg: &AppConfig) -> (Option<String>, Option<PathBuf>) {
    if let Some(p) = resolve_configured_file(base, &cfg.node) {
        return (Some(format!("node:{}", p.display())), Some(p));
    }
    let bdir = bin_dir(base);
    let node_bin = exe_name("node");
    if let Some(p) = first_existing_file(vec![bdir.join(&node_bin)]) {
        return (Some(format!("node:{}", p.display())), Some(p));
    }
    if let Some(p) = which_exe("node") {
        return (Some(format!("node:{}", p.display())), Some(p));
    }
    if cfg!(windows) {
        let mut node_cands = Vec::new();
        for var in ["ProgramFiles", "ProgramFiles(x86)"] {
            if let Ok(val) = env::var(var) {
                node_cands.push(PathBuf::from(val).join("nodejs").join("node.exe"));
            }
        }
        if let Ok(la) = env::var("LOCALAPPDATA") {
            node_cands.push(PathBuf::from(la).join("Programs").join("nodejs").join("node.exe"));
        }
        if let Some(p) = first_existing_file(node_cands) {
            return (Some(format!("node:{}", p.display())), Some(p));
        }
    }
    for rt in ["deno", "bun"] {
        if let Some(p) = first_existing_file(vec![bdir.join(exe_name(rt))]) {
            return (Some(format!("{rt}:{}", p.display())), None);
        }
        if let Some(p) = which_exe(rt) {
            return (Some(format!("{rt}:{}", p.display())), None);
        }
    }
    (None, None)
}

fn resolve_yt_cookies_args(base: &Path, cfg: &AppConfig) -> (Vec<String>, String) {
    let mode = cfg.yt_cookies_mode.trim().to_ascii_lowercase();
    let browser = cfg.yt_cookies_browser.trim();
    let raw_file = if cfg.yt_cookies_file.trim().is_empty() {
        "cookies.txt"
    } else {
        cfg.yt_cookies_file.trim()
    };

    match mode.as_str() {
        "none" => (vec![], "off (anonymous)".to_string()),
        "browser" => {
            if !browser.is_empty() {
                (
                    vec!["--cookies-from-browser".to_string(), browser.to_string()],
                    format!("browser ({browser})"),
                )
            } else {
                (vec![], "browser not set (anonymous)".to_string())
            }
        }
        "file" => {
            if let Some(p) = resolve_configured_file(base, raw_file) {
                let name = p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("cookies.txt")
                    .to_string();
                (vec!["--cookies".to_string(), p.to_string_lossy().to_string()], format!("file ({name})"))
            } else {
                (vec![], format!("file {raw_file} missing (anonymous)"))
            }
        }
        _ => {
            if let Some(p) = resolve_configured_file(base, raw_file) {
                let name = p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("cookies.txt")
                    .to_string();
                (
                    vec!["--cookies".to_string(), p.to_string_lossy().to_string()],
                    format!("auto: file ({name})"),
                )
            } else if !browser.is_empty() {
                (
                    vec!["--cookies-from-browser".to_string(), browser.to_string()],
                    format!("auto: browser ({browser})"),
                )
            } else {
                (vec![], "anonymous (place cookies.txt next to executable)".to_string())
            }
        }
    }
}

pub fn require_tools(rt: &ResolvedRuntime, names: &[&str]) -> Result<()> {
    let mut missing = Vec::new();
    for &name in names {
        let ok = match name {
            "ffmpeg" => rt.ffmpeg.is_some(),
            "ffprobe" => rt.ffprobe.is_some(),
            "yt_dlp" => rt.yt_dlp.is_some(),
            "vot_cli" => rt.vot_cli.is_some(),
            _ => true,
        };
        if !ok {
            missing.push(name);
        }
    }
    if missing.is_empty() {
        return Ok(());
    }
    bail!(
        "Missing required tools: {}. Run 'streamdub setup' (or click Install in GUI) to download them into bin/.",
        missing.join(", ")
    );
}

#[cfg(windows)]
pub fn free_disk_gb(path: &Path) -> f64 {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

    let mut probe = path.to_path_buf();
    while !probe.exists() {
        if let Some(parent) = probe.parent() {
            probe = parent.to_path_buf();
        } else {
            break;
        }
    }
    let wide: Vec<u16> = probe
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let mut free_avail: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut total_free: u64 = 0;
    let ok = unsafe {
        GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &mut free_avail,
            &mut total_bytes,
            &mut total_free,
        )
    };
    if ok != 0 {
        ((free_avail as f64) / (1024.0 * 1024.0 * 1024.0) * 100.0).round() / 100.0
    } else {
        0.0
    }
}

#[cfg(not(windows))]
pub fn free_disk_gb(path: &Path) -> f64 {
    let mut probe = path.to_path_buf();
    while !probe.exists() {
        if let Some(parent) = probe.parent() {
            probe = parent.to_path_buf();
        } else {
            break;
        }
    }
    let Ok(out) = std::process::Command::new("df")
        .args(["-Pk", &probe.to_string_lossy()])
        .output()
    else {
        return 0.0;
    };
    if !out.status.success() {
        return 0.0;
    }
    let txt = String::from_utf8_lossy(&out.stdout);
    let kb = txt
        .lines()
        .nth(1)
        .and_then(|l| l.split_whitespace().nth(3))
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);
    ((kb / (1024.0 * 1024.0)) * 100.0).round() / 100.0
}

pub fn collect_diagnostics(rt: &ResolvedRuntime) -> Diagnostics {
    let mut tools = BTreeMap::new();
    let path_str = |p: &Option<PathBuf>| p.as_ref().map(|x| x.to_string_lossy().to_string()).unwrap_or_default();

    tools.insert(
        "ffmpeg".to_string(),
        ToolDiagnostic {
            required: true,
            ok: rt.ffmpeg.is_some(),
            path: path_str(&rt.ffmpeg),
            hint: "Run 'streamdub setup --only ffmpeg' or install FFmpeg in PATH".to_string(),
        },
    );
    tools.insert(
        "ffprobe".to_string(),
        ToolDiagnostic {
            required: true,
            ok: rt.ffprobe.is_some(),
            path: path_str(&rt.ffprobe),
            hint: "Installed alongside FFmpeg (run 'streamdub setup --only ffmpeg')".to_string(),
        },
    );
    tools.insert(
        "yt_dlp".to_string(),
        ToolDiagnostic {
            required: true,
            ok: rt.yt_dlp.is_some(),
            path: path_str(&rt.yt_dlp),
            hint: "Run 'streamdub setup --only ytdlp' or put yt-dlp in bin/".to_string(),
        },
    );
    tools.insert(
        "vot_cli".to_string(),
        ToolDiagnostic {
            required: true,
            ok: rt.vot_cli.is_some(),
            path: path_str(&rt.vot_cli),
            hint: "Run 'streamdub setup --only vot' or put vot-windows-x64.exe in bin/".to_string(),
        },
    );
    tools.insert(
        "js_runtime".to_string(),
        ToolDiagnostic {
            required: false,
            ok: rt.js_runtime.is_some(),
            path: rt.js_runtime.clone().unwrap_or_default(),
            hint: "Optional for YouTube EJS challenges: install Node.js, Deno, or Bun".to_string(),
        },
    );
    tools.insert(
        "vlc".to_string(),
        ToolDiagnostic {
            required: false,
            ok: rt.vlc.is_some(),
            path: path_str(&rt.vlc),
            hint: "Optional: install VLC to open dual-track MKV directly".to_string(),
        },
    );

    let missing_required: Vec<String> = tools
        .iter()
        .filter(|(_, v)| v.required && !v.ok)
        .map(|(k, _)| k.clone())
        .collect();
    let ready = missing_required.is_empty();

    Diagnostics {
        version: env!("CARGO_PKG_VERSION").to_string(),
        base_dir: rt.base_dir.to_string_lossy().to_string(),
        config_path: rt.config_path.to_string_lossy().to_string(),
        downloads_dir: rt.downloads_dir.to_string_lossy().to_string(),
        free_disk_gb: free_disk_gb(&rt.downloads_dir),
        tools,
        missing_required,
        ready,
        yt_cookies_active: !rt.yt_cookies_args.is_empty(),
        yt_cookies_label: rt.yt_cookies_label.clone(),
    }
}

pub fn format_diagnostics_text(diag: &Diagnostics) -> String {
    let mut lines = vec![
        format!("StreamDub v{}", diag.version),
        format!("Base dir: {}", diag.base_dir),
        format!("Downloads dir: {} ({:.2} GB free)", diag.downloads_dir, diag.free_disk_gb),
    ];
    for (name, info) in &diag.tools {
        if info.ok {
            lines.push(format!("[OK] {name}: {}", info.path));
        } else {
            let tag = if info.required { "MISSING" } else { "WARN" };
            lines.push(format!("[{tag}] {name}: not found. {}", info.hint));
        }
    }
    lines.push(format!(
        "[{}] YouTube cookies: {}",
        if diag.yt_cookies_active { "OK" } else { "INFO" },
        diag.yt_cookies_label
    ));
    lines.join("\n")
}

/// Prevent path traversal when resolving relative filenames from manifests.
pub fn resolve_safe_child(parent: &Path, raw: &str, fallback: &str) -> Result<PathBuf> {
    let trimmed = raw.trim();
    let use_raw = if trimmed.is_empty() { fallback } else { trimmed };
    let norm = use_raw.replace('\\', "/");
    if norm.starts_with('/') || norm.contains(':') {
        bail!("Unsafe path or NTFS ADS rejected in manifest: {use_raw}");
    }
    let p = Path::new(&norm);
    for comp in p.components() {
        if matches!(comp, std::path::Component::ParentDir | std::path::Component::Prefix(_)) {
            bail!("Path traversal rejected in manifest: {use_raw}");
        }
    }
    Ok(parent.join(p))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn app_config_roundtrip() {
        let cfg = AppConfig {
            default_quality: 1080,
            cloud_chunk_sec: 7200,
            workers: 8,
            source_lang: "en".to_string(),
            target_lang: "ru".to_string(),
            route_mode: "direct".to_string(),
            ..AppConfig::default()
        };
        let s = serde_json::to_string_pretty(&cfg).unwrap();
        let parsed: AppConfig = serde_json::from_str(&s).unwrap();
        assert_eq!(parsed.default_quality, 1080);
        assert_eq!(parsed.cloud_chunk_sec, 7200);
        assert_eq!(parsed.workers, 8);
        assert_eq!(parsed.route_mode, "direct");
        assert_eq!(parsed.yt_cookies_file, "cookies.txt");
    }

    #[test]
    fn redact_secret_masks_tokens() {
        let msg = "failed with token=abc123XYZ and again abc123XYZ";
        assert_eq!(
            redact_secret(msg, "abc123XYZ"),
            "failed with token=[REDACTED] and again [REDACTED]"
        );
        assert_eq!(redact_secret(msg, ""), msg);
        let args = vec![
            "vot-cli".to_string(),
            "--api-token=secret1".to_string(),
            "--token".to_string(),
            "secret2".to_string(),
            "https://example.com".to_string(),
        ];
        assert_eq!(
            redact_args_for_log(&args),
            "vot-cli --api-token=[REDACTED] --token [REDACTED] https://example.com"
        );
    }

    #[test]
    fn safe_child_rejects_traversal() {
        let base = Path::new("M:/tmp");
        assert!(resolve_safe_child(base, "upload_to_cloud/dub_src_01.mp4", "x").is_ok());
        assert!(resolve_safe_child(base, "../secret.txt", "x").is_err());
        assert!(resolve_safe_child(base, "C:/Windows/System32/cmd.exe", "x").is_err());
        assert!(resolve_safe_child(base, "video.mkv:evil_stream", "x").is_err());
        assert!(resolve_safe_child(base, "C:relative.mkv", "x").is_err());
    }

    #[test]
    fn save_config_back_to_back_releases_lock_immediately() {
        let tmp = std::env::temp_dir().join(format!(
            "sd_cfg_lock_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let lock_path = tmp.join(".config.json.lock");
        let t0 = std::time::Instant::now();
        let cfg1 = AppConfig { default_quality: 720, ..AppConfig::default() };
        save_config(&tmp, &cfg1).unwrap();
        assert!(!lock_path.exists(), "lock file leaked after first save_config");
        let cfg2 = AppConfig { default_quality: 1080, ..AppConfig::default() };
        save_config(&tmp, &cfg2).unwrap();
        assert!(!lock_path.exists(), "lock file leaked after second save_config");
        assert!(t0.elapsed() < std::time::Duration::from_secs(2));
        assert_eq!(load_config(&tmp).default_quality, 1080);
        let _ = fs::remove_dir_all(&tmp);
    }
}
