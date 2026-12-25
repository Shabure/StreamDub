use crate::config::{bin_dir, platform_vot_names};
use crate::events::EventSink;
use anyhow::{bail, Context, Result};
use flate2::read::GzDecoder;
use futures_util::StreamExt;
use serde::Deserialize;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tar::Archive;
use zip::ZipArchive;

#[derive(Deserialize)]
struct GhRelease {
    tag_name: Option<String>,
    assets: Option<Vec<GhAsset>>,
}

#[derive(Deserialize)]
struct GhAsset {
    name: String,
    browser_download_url: String,
}

pub fn is_safe_archive_member(name: &str) -> bool {
    let norm = name.replace('\\', "/");
    if norm.is_empty() || norm.starts_with('/') || norm.ends_with('/') {
        return false;
    }
    let parts: Vec<&str> = norm.split('/').filter(|p| !p.is_empty()).collect();
    if parts.is_empty() {
        return false;
    }
    if parts.iter().any(|p| *p == ".." || *p == ".") {
        return false;
    }
    if parts[0].len() >= 2 && parts[0].as_bytes()[1] == b':' {
        return false;
    }
    true
}

fn target_vot_asset() -> Result<(&'static str, &'static str)> {
    if cfg!(windows) {
        Ok(("vot-windows-x64.exe.zip", "vot-windows-x64.exe"))
    } else if cfg!(target_os = "macos") {
        if cfg!(target_arch = "aarch64") {
            Ok(("vot-darwin-arm64.tar.gz", "vot-darwin-arm64"))
        } else {
            Ok(("vot-darwin-x64.tar.gz", "vot-darwin-x64"))
        }
    } else if cfg!(target_os = "linux") {
        if cfg!(target_arch = "aarch64") {
            Ok(("vot-linux-arm64.tar.gz", "vot-linux-arm64"))
        } else {
            Ok(("vot-linux-x64.tar.gz", "vot-linux-x64"))
        }
    } else {
        bail!("Auto-install of vot-cli is not supported on this OS/arch")
    }
}

fn target_ytdlp_asset() -> (&'static str, &'static str) {
    if cfg!(windows) {
        ("yt-dlp.exe", "yt-dlp.exe")
    } else if cfg!(target_os = "macos") {
        ("yt-dlp_macos", "yt-dlp")
    } else {
        ("yt-dlp_linux", "yt-dlp")
    }
}

fn build_http_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .user_agent("StreamDub-Setup/2.0")
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(300))
        .build()
        .context("build HTTP client")
}

async fn download_to_file(
    client: &reqwest::Client,
    url: &str,
    dest: &Path,
    label: &str,
    sink: &EventSink,
) -> Result<()> {
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("GET {url}"))?
        .error_for_status()
        .with_context(|| format!("HTTP status for {url}"))?;
    let total = resp.content_length().unwrap_or(0);
    let mut file = File::create(dest).with_context(|| format!("create {}", dest.display()))?;
    let mut stream = resp.bytes_stream();
    let mut got: u64 = 0;
    let mut last_pct: i32 = -1;
    while let Some(chunk) = stream.next().await {
        let bytes = chunk.context("download chunk")?;
        file.write_all(&bytes).context("write download chunk")?;
        got += bytes.len() as u64;
        if total > 0 {
            let pct = ((got as f64) * 100.0 / (total as f64)).min(100.0);
            let pct_i = (pct / 2.0) as i32;
            if pct_i != last_pct || got == total {
                last_pct = pct_i;
                sink.progress(
                    "setup",
                    pct,
                    format!(
                        "{label}: {:.1}/{:.1} MB",
                        (got as f64) / (1024.0 * 1024.0),
                        (total as f64) / (1024.0 * 1024.0)
                    ),
                    None,
                    None,
                );
            }
        }
    }
    file.flush()?;
    Ok(())
}

#[cfg(unix)]
fn make_executable(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mut perms = fs::metadata(path)?.permissions();
    perms.set_mode(perms.mode() | 0o755);
    fs::set_permissions(path, perms)?;
    Ok(())
}

#[cfg(not(unix))]
fn make_executable(_path: &Path) -> Result<()> {
    Ok(())
}

fn extract_matching_from_zip(
    archive_path: &Path,
    dest_dir: &Path,
    expected_names: &[&str],
) -> Result<Vec<PathBuf>> {
    let f = File::open(archive_path)?;
    let mut zip = ZipArchive::new(f).context("open zip archive")?;
    let mut extracted = Vec::new();
    for i in 0..zip.len() {
        let mut entry = zip.by_index(i)?;
        if entry.is_dir() {
            continue;
        }
        let raw_name = entry.name().to_string();
        if !is_safe_archive_member(&raw_name) {
            continue;
        }
        let norm_name = raw_name.replace('\\', "/");
        let base = Path::new(&norm_name)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("");
        if base.ends_with(".map") {
            continue;
        }
        if expected_names.iter().any(|e| e.eq_ignore_ascii_case(base)) {
            let final_path = dest_dir.join(base);
            let tmp_path = dest_dir.join(format!(".{base}.{}.tmp", std::process::id()));
            {
                let mut out = File::create(&tmp_path)?;
                io::copy(&mut entry, &mut out)?;
                out.flush()?;
            }
            if fs::metadata(&tmp_path)?.len() == 0 {
                let _ = fs::remove_file(&tmp_path);
                bail!("Extracted file {base} is empty");
            }
            if final_path.exists() {
                let _ = fs::remove_file(&final_path);
            }
            fs::rename(&tmp_path, &final_path)?;
            make_executable(&final_path)?;
            extracted.push(final_path);
        }
    }
    Ok(extracted)
}

fn extract_matching_from_targz(
    archive_path: &Path,
    dest_dir: &Path,
    expected_name: &str,
) -> Result<PathBuf> {
    let f = File::open(archive_path)?;
    let dec = GzDecoder::new(f);
    let mut tar = Archive::new(dec);
    for entry_res in tar.entries()? {
        let mut entry = entry_res?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let raw_path = entry.path()?.to_string_lossy().to_string();
        if !is_safe_archive_member(&raw_path) {
            continue;
        }
        let norm_path = raw_path.replace('\\', "/");
        let base = Path::new(&norm_path)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("");
        if base == expected_name {
            let final_path = dest_dir.join(expected_name);
            let tmp_path = dest_dir.join(format!(".{expected_name}.{}.tmp", std::process::id()));
            {
                let mut out = File::create(&tmp_path)?;
                io::copy(&mut entry, &mut out)?;
                out.flush()?;
            }
            if fs::metadata(&tmp_path)?.len() == 0 {
                let _ = fs::remove_file(&tmp_path);
                bail!("Extracted file {expected_name} is empty");
            }
            if final_path.exists() {
                let _ = fs::remove_file(&final_path);
            }
            fs::rename(&tmp_path, &final_path)?;
            make_executable(&final_path)?;
            return Ok(final_path);
        }
    }
    bail!("Binary {expected_name} not found inside archive {}", archive_path.display())
}

pub async fn install_vot_cli(base: &Path, force: bool, sink: &EventSink) -> Result<PathBuf> {
    let (asset_name, bin_name) = target_vot_asset()?;
    let dest_dir = bin_dir(base);
    fs::create_dir_all(&dest_dir)?;
    let target = dest_dir.join(bin_name);
    if !force {
        for cand in platform_vot_names() {
            let p = dest_dir.join(cand);
            if p.is_file() {
                sink.info(format!("[OK] vot-cli already installed: {}", p.display()));
                return Ok(p);
            }
        }
    }

    let client = build_http_client()?;
    sink.info(format!("Fetching latest FOSWLY/vot-cli release ({asset_name})..."));
    let release: GhRelease = client
        .get("https://api.github.com/repos/FOSWLY/vot-cli/releases/latest")
        .header("Accept", "application/vnd.github+json")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    let assets = release.assets.unwrap_or_default();
    let asset = assets
        .iter()
        .find(|a| a.name == asset_name)
        .with_context(|| format!("Asset {asset_name} not found in release {:?}", release.tag_name))?;

    let tmp_archive = dest_dir.join(format!(".tmp_{}_{asset_name}", std::process::id()));
    let tag = release.tag_name.as_deref().unwrap_or("latest");
    sink.info(format!("Downloading vot-cli {tag}: {asset_name}..."));
    let res = download_to_file(&client, &asset.browser_download_url, &tmp_archive, "vot-cli", sink).await;
    if let Err(err) = res {
        let _ = fs::remove_file(&tmp_archive);
        return Err(err);
    }

    let extracted = if asset_name.ends_with(".zip") {
        let hits = extract_matching_from_zip(&tmp_archive, &dest_dir, &[bin_name])?;
        hits.into_iter().next().with_context(|| format!("{bin_name} missing in zip"))
    } else {
        extract_matching_from_targz(&tmp_archive, &dest_dir, bin_name)
    };
    let _ = fs::remove_file(&tmp_archive);
    let installed = extracted?;
    sink.info(format!("[OK] Installed vot-cli: {}", installed.display()));
    let _ = target;
    Ok(installed)
}

pub async fn install_yt_dlp(base: &Path, force: bool, sink: &EventSink) -> Result<PathBuf> {
    let (asset_name, bin_name) = target_ytdlp_asset();
    let dest_dir = bin_dir(base);
    fs::create_dir_all(&dest_dir)?;
    let target = dest_dir.join(bin_name);
    if target.is_file() && !force {
        sink.info(format!("[OK] yt-dlp already installed: {}", target.display()));
        return Ok(target);
    }
    let client = build_http_client()?;
    let url = format!("https://github.com/yt-dlp/yt-dlp/releases/latest/download/{asset_name}");
    let tmp = dest_dir.join(format!(".{bin_name}.{}.tmp", std::process::id()));
    sink.info(format!("Downloading yt-dlp ({asset_name})..."));
    if let Err(err) = download_to_file(&client, &url, &tmp, "yt-dlp", sink).await {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    if target.exists() {
        let _ = fs::remove_file(&target);
    }
    fs::rename(&tmp, &target)?;
    make_executable(&target)?;
    sink.info(format!("[OK] Installed yt-dlp: {}", target.display()));
    Ok(target)
}

pub async fn install_ffmpeg(base: &Path, force: bool, sink: &EventSink) -> Result<PathBuf> {
    let dest_dir = bin_dir(base);
    fs::create_dir_all(&dest_dir)?;
    if !cfg!(windows) {
        bail!("Auto-install of FFmpeg is built for Windows; on Linux/macOS run 'apt install ffmpeg' or 'brew install ffmpeg'.");
    }
    let ff = dest_dir.join("ffmpeg.exe");
    let fp = dest_dir.join("ffprobe.exe");
    if ff.is_file() && fp.is_file() && !force {
        sink.info(format!("[OK] ffmpeg/ffprobe already installed in {}", dest_dir.display()));
        return Ok(ff);
    }

    let client = build_http_client()?;
    let urls = [
        "https://www.gyan.dev/ffmpeg/builds/ffmpeg-release-essentials.zip",
        "https://github.com/BtbN/FFmpeg-Builds/releases/download/latest/ffmpeg-master-latest-win64-gpl.zip",
    ];
    let tmp_zip = dest_dir.join(format!(".tmp_{}_ffmpeg.zip", std::process::id()));
    let mut last_err = None;
    let mut ok_dl = false;
    for url in urls {
        sink.info(format!("Downloading FFmpeg archive from {url}..."));
        match download_to_file(&client, url, &tmp_zip, "ffmpeg", sink).await {
            Ok(()) => {
                ok_dl = true;
                break;
            }
            Err(err) => {
                sink.warn(format!("FFmpeg download failed ({err}), trying fallback..."));
                last_err = Some(err);
                let _ = fs::remove_file(&tmp_zip);
            }
        }
    }
    if !ok_dl {
        return Err(last_err.unwrap_or_else(|| anyhow::anyhow!("FFmpeg download failed")));
    }
    let extracted = extract_matching_from_zip(&tmp_zip, &dest_dir, &["ffmpeg.exe", "ffprobe.exe"])?;
    let _ = fs::remove_file(&tmp_zip);
    if extracted.len() < 2 {
        bail!("Archive did not contain both ffmpeg.exe and ffprobe.exe");
    }
    sink.info(format!("[OK] Installed ffmpeg.exe and ffprobe.exe into {}", dest_dir.display()));
    Ok(ff)
}

pub async fn run_setup(base: &Path, only: &str, force: bool, sink: &EventSink) -> Result<()> {
    let mode = only.trim().to_ascii_lowercase();
    match mode.as_str() {
        "vot" | "vot-cli" | "vot_cli" => {
            install_vot_cli(base, force, sink).await?;
        }
        "ytdlp" | "yt-dlp" | "yt_dlp" => {
            install_yt_dlp(base, force, sink).await?;
        }
        "ffmpeg" => {
            install_ffmpeg(base, force, sink).await?;
        }
        "all" | "" => {
            let cfg = crate::config::load_config(base);
            let rt = crate::config::resolve_runtime(base, &cfg);
            if force || rt.vot_cli.is_none() {
                install_vot_cli(base, force, sink).await?;
            } else {
                sink.info(format!("[OK] vot-cli already available: {}", rt.vot_cli.unwrap().display()));
            }
            if force || rt.yt_dlp.is_none() {
                install_yt_dlp(base, force, sink).await?;
            } else {
                sink.info(format!("[OK] yt-dlp already available: {}", rt.yt_dlp.unwrap().display()));
            }
            if force || rt.ffmpeg.is_none() || rt.ffprobe.is_none() {
                install_ffmpeg(base, force, sink).await?;
            } else {
                sink.info(format!("[OK] ffmpeg already available: {}", rt.ffmpeg.unwrap().display()));
            }
        }
        other => bail!("Unknown setup target '{other}'. Expected: vot, ytdlp, ffmpeg, all"),
    }
    sink.setup_done(true, format!("Setup completed ({mode})"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zip_slip_guard_works() {
        assert!(is_safe_archive_member("bin/ffmpeg.exe"));
        assert!(is_safe_archive_member("vot-windows-x64.exe"));
        assert!(!is_safe_archive_member("../evil.exe"));
        assert!(!is_safe_archive_member("a/../../evil.exe"));
        assert!(!is_safe_archive_member("/etc/passwd"));
        assert!(!is_safe_archive_member("C:\\Windows\\system32\\evil.dll"));
        assert!(!is_safe_archive_member("dir/"));
        assert!(!is_safe_archive_member(""));
    }
}
