use crate::config::{bin_dir, platform_vot_names};
use crate::events::EventSink;
use anyhow::{bail, Context, Result};
use flate2::read::GzDecoder;
use futures_util::StreamExt;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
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
    digest: Option<String>,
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

fn build_http_client(direct: bool) -> Result<reqwest::Client> {
    let mut b = reqwest::Client::builder()
        .user_agent("StreamDub-Setup/2.0")
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(300));
    if direct {
        b = b.no_proxy();
    }
    b.build().context("build HTTP client")
}

fn verify_file_magic(path: &Path, kind: &str) -> Result<()> {
    let mut f = File::open(path)?;
    let len = f.metadata()?.len();
    if len < 16 {
        bail!("Downloaded/extracted file is too small ({len} B): {}", path.display());
    }
    let mut head = [0u8; 4];
    f.read_exact(&mut head)?;
    match kind {
        "zip" => {
            if &head[..2] != b"PK" {
                bail!("Invalid ZIP magic in {}", path.display());
            }
        }
        "gz" => {
            if &head[..2] != [0x1F, 0x8B] {
                bail!("Invalid gzip magic in {}", path.display());
            }
        }
        "exe" => {
            if cfg!(windows) {
                if &head[..2] != b"MZ" {
                    bail!("Invalid Windows PE magic in {}", path.display());
                }
            } else if !(&head == b"\x7fELF"
                || &head[..2] == b"#!"
                || matches!(head, [0xFE, 0xED, 0xFA, _] | [0xCF, 0xFA, 0xED, 0xFE] | [0xCA, 0xFE, 0xBA, 0xBE]))
            {
                bail!("Unexpected executable magic in {}", path.display());
            }
        }
        _ => {}
    }
    Ok(())
}

fn verify_sha256_digest(path: &Path, digest_opt: Option<&str>) -> Result<()> {
    let Some(raw) = digest_opt else {
        bail!(
            "Missing required SHA-256 digest for {}; refusing unverified install",
            path.display()
        );
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("Empty SHA-256 digest provided for {}", path.display());
    }
    let expected = trimmed
        .strip_prefix("sha256:")
        .or_else(|| trimmed.strip_prefix("SHA256:"))
        .unwrap_or(trimmed)
        .to_ascii_lowercase();
    if expected.len() != 64 || !expected.chars().all(|c| c.is_ascii_hexdigit()) {
        bail!("Invalid SHA-256 digest format for {}: {trimmed}", path.display());
    }
    let mut f = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 65536];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let actual = hex::encode(hasher.finalize());
    if actual != expected {
        bail!("SHA-256 mismatch for {}: got {actual}, expected {expected}", path.display());
    }
    Ok(())
}

struct TempFileGuard(PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn parse_single_sha256_text(text: &str) -> Option<String> {
    for raw in text.lines() {
        let t = raw.trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        let tok = t.split_whitespace().next()?;
        let cleaned = tok
            .strip_prefix("sha256:")
            .or_else(|| tok.strip_prefix("SHA256:"))
            .unwrap_or(tok);
        if cleaned.len() == 64 && cleaned.chars().all(|c| c.is_ascii_hexdigit()) {
            return Some(cleaned.to_ascii_lowercase());
        }
    }
    None
}

fn parse_sha256sums_for_asset(sums_text: &str, asset_name: &str) -> Option<String> {
    for line in sums_text.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        let mut parts = t.split_whitespace();
        let hash = parts.next()?;
        let raw_name = parts.next()?;
        let name = raw_name.trim_start_matches('*');
        if name.eq_ignore_ascii_case(asset_name) {
            return Some(hash.to_string());
        }
    }
    None
}

async fn fetch_text_with_fallback(url: &str) -> Result<String> {
    match build_http_client(false)?
        .get(url)
        .send()
        .await
    {
        Ok(r) => Ok(r.error_for_status()?.text().await?),
        Err(_) => Ok(build_http_client(true)?
            .get(url)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?),
    }
}

async fn download_to_file_with_fallback(
    url: &str,
    dest: &Path,
    label: &str,
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Result<()> {
    let primary = build_http_client(false)?;
    match download_to_file(&primary, url, dest, label, sink, cancel).await {
        Ok(()) => Ok(()),
        Err(err) => {
            if err.to_string().contains("cancelled") {
                return Err(err);
            }
            let _ = fs::remove_file(dest);
            sink.warn(format!("{label}: proxy download failed ({err}), retrying direct no-proxy..."));
            let direct = build_http_client(true)?;
            download_to_file(&direct, url, dest, label, sink, cancel).await
        }
    }
}

async fn download_to_file(
    client: &reqwest::Client,
    url: &str,
    dest: &Path,
    label: &str,
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Result<()> {
    if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
        bail!("Setup cancelled by user");
    }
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
        if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
            drop(file);
            let _ = fs::remove_file(dest);
            bail!("Setup cancelled by user");
        }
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
            let _tmp_guard = TempFileGuard(tmp_path.clone());
            {
                let mut out = File::create(&tmp_path)?;
                io::copy(&mut entry, &mut out)?;
                out.flush()?;
            }
            if fs::metadata(&tmp_path)?.len() == 0 {
                bail!("Extracted file {base} is empty");
            }
            verify_file_magic(&tmp_path, "exe")?;
            crate::config::atomic_replace_file(&tmp_path, &final_path)?;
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
            let _tmp_guard = TempFileGuard(tmp_path.clone());
            {
                let mut out = File::create(&tmp_path)?;
                io::copy(&mut entry, &mut out)?;
                out.flush()?;
            }
            if fs::metadata(&tmp_path)?.len() == 0 {
                bail!("Extracted file {expected_name} is empty");
            }
            verify_file_magic(&tmp_path, "exe")?;
            crate::config::atomic_replace_file(&tmp_path, &final_path)?;
            make_executable(&final_path)?;
            return Ok(final_path);
        }
    }
    bail!("Binary {expected_name} not found inside archive {}", archive_path.display())
}

pub async fn install_vot_cli(
    base: &Path,
    force: bool,
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Result<PathBuf> {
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

    let api_url = "https://api.github.com/repos/FOSWLY/vot-cli/releases/latest";
    sink.info(format!("Fetching latest FOSWLY/vot-cli release ({asset_name})..."));
    let release: GhRelease = match build_http_client(false)?
        .get(api_url)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
    {
        Ok(r) => r.error_for_status()?.json().await?,
        Err(err) => {
            sink.warn(format!("GitHub API via proxy failed ({err}), trying direct..."));
            build_http_client(true)?
                .get(api_url)
                .header("Accept", "application/vnd.github+json")
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?
        }
    };

    let assets = release.assets.unwrap_or_default();
    let asset = assets
        .iter()
        .find(|a| a.name == asset_name)
        .with_context(|| format!("Asset {asset_name} not found in release {:?}", release.tag_name))?;

    let tmp_archive = dest_dir.join(format!(".tmp_{}_{asset_name}", std::process::id()));
    let _tmp_guard = TempFileGuard(tmp_archive.clone());
    let tag = release.tag_name.as_deref().unwrap_or("latest");
    sink.info(format!("Downloading vot-cli {tag}: {asset_name}..."));
    download_to_file_with_fallback(&asset.browser_download_url, &tmp_archive, "vot-cli", sink, cancel).await?;
    let kind = if asset_name.ends_with(".zip") { "zip" } else { "gz" };
    verify_file_magic(&tmp_archive, kind)
        .and_then(|_| verify_sha256_digest(&tmp_archive, asset.digest.as_deref()))?;

    let installed = if asset_name.ends_with(".zip") {
        let hits = extract_matching_from_zip(&tmp_archive, &dest_dir, &[bin_name])?;
        hits.into_iter().next().with_context(|| format!("{bin_name} missing in zip"))?
    } else {
        extract_matching_from_targz(&tmp_archive, &dest_dir, bin_name)?
    };
    sink.info(format!("[OK] Installed vot-cli: {}", installed.display()));
    let _ = target;
    Ok(installed)
}

pub async fn install_yt_dlp(
    base: &Path,
    force: bool,
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Result<PathBuf> {
    let (asset_name, bin_name) = target_ytdlp_asset();
    let dest_dir = bin_dir(base);
    fs::create_dir_all(&dest_dir)?;
    let target = dest_dir.join(bin_name);
    if target.is_file() && !force {
        sink.info(format!("[OK] yt-dlp already installed: {}", target.display()));
        return Ok(target);
    }
    let url = format!("https://github.com/yt-dlp/yt-dlp/releases/latest/download/{asset_name}");
    let tmp = dest_dir.join(format!(".{bin_name}.{}.tmp", std::process::id()));
    let _tmp_guard = TempFileGuard(tmp.clone());
    sink.info(format!("Downloading yt-dlp ({asset_name})..."));
    download_to_file_with_fallback(&url, &tmp, "yt-dlp", sink, cancel).await?;
    verify_file_magic(&tmp, "exe")?;
    let sums_url = "https://github.com/yt-dlp/yt-dlp/releases/latest/download/SHA2-256SUMS";
    let sums_text = fetch_text_with_fallback(sums_url)
        .await
        .with_context(|| format!("Failed to fetch mandatory yt-dlp SHA2-256SUMS from {sums_url}"))?;
    let expected_hash = parse_sha256sums_for_asset(&sums_text, asset_name)
        .with_context(|| format!("No SHA2-256SUMS entry for {asset_name}; refusing unverified install"))?;
    verify_sha256_digest(&tmp, Some(&expected_hash))?;
    sink.info(format!("[OK] yt-dlp SHA-256 verified for {asset_name}"));
    crate::config::atomic_replace_file(&tmp, &target)?;
    make_executable(&target)?;
    sink.info(format!("[OK] Installed yt-dlp: {}", target.display()));
    Ok(target)
}

pub async fn install_ffmpeg(
    base: &Path,
    force: bool,
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Result<PathBuf> {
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

    let urls: [(&str, &str, Option<&str>); 2] = [
        (
            "https://www.gyan.dev/ffmpeg/builds/ffmpeg-release-essentials.zip",
            "https://www.gyan.dev/ffmpeg/builds/ffmpeg-release-essentials.zip.sha256",
            None,
        ),
        (
            "https://github.com/BtbN/FFmpeg-Builds/releases/download/latest/ffmpeg-master-latest-win64-gpl.zip",
            "https://github.com/BtbN/FFmpeg-Builds/releases/download/latest/checksums.sha256",
            Some("ffmpeg-master-latest-win64-gpl.zip"),
        ),
    ];
    let tmp_zip = dest_dir.join(format!(".tmp_{}_ffmpeg.zip", std::process::id()));
    let _tmp_zip_guard = TempFileGuard(tmp_zip.clone());
    let mut last_err = None;
    let mut ok_dl = false;
    for (url, sha_url, sha_asset_opt) in urls {
        sink.info(format!("Downloading FFmpeg archive from {url}..."));
        match download_to_file_with_fallback(url, &tmp_zip, "ffmpeg", sink, cancel).await {
            Ok(()) => {
                if let Err(e) = verify_file_magic(&tmp_zip, "zip") {
                    last_err = Some(e);
                    let _ = fs::remove_file(&tmp_zip);
                    continue;
                }
                let sha_res = match fetch_text_with_fallback(sha_url).await {
                    Ok(txt) => {
                        let parsed = match sha_asset_opt {
                            Some(aname) => parse_sha256sums_for_asset(&txt, aname),
                            None => parse_single_sha256_text(&txt),
                        };
                        match parsed {
                            Some(h) => verify_sha256_digest(&tmp_zip, Some(&h)),
                            None => Err(anyhow::anyhow!("Missing checksum entry in {sha_url}")),
                        }
                    }
                    Err(e) => Err(anyhow::anyhow!("Could not fetch checksums from {sha_url}: {e}")),
                };
                if let Err(e) = sha_res {
                    sink.warn(format!("[WARN] FFmpeg SHA-256 verification failed ({e}); trying fallback..."));
                    last_err = Some(e);
                    let _ = fs::remove_file(&tmp_zip);
                    continue;
                }
                sink.info("[OK] FFmpeg archive SHA-256 verified");
                ok_dl = true;
                break;
            }
            Err(err) => {
                if err.to_string().contains("cancelled") {
                    return Err(err);
                }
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
    if extracted.len() < 2 {
        bail!("Archive did not contain both ffmpeg.exe and ffprobe.exe");
    }
    sink.info(format!("[OK] Installed ffmpeg.exe and ffprobe.exe into {}", dest_dir.display()));
    Ok(ff)
}

pub async fn run_setup(
    base: &Path,
    only: &str,
    force: bool,
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Result<()> {
    let mode = only.trim().to_ascii_lowercase();
    match mode.as_str() {
        "vot" | "vot-cli" | "vot_cli" => {
            install_vot_cli(base, force, sink, cancel).await?;
        }
        "ytdlp" | "yt-dlp" | "yt_dlp" => {
            install_yt_dlp(base, force, sink, cancel).await?;
        }
        "ffmpeg" => {
            install_ffmpeg(base, force, sink, cancel).await?;
        }
        "all" | "" => {
            let cfg = crate::config::load_config(base);
            let rt = crate::config::resolve_runtime(base, &cfg);
            if force || rt.vot_cli.is_none() {
                install_vot_cli(base, force, sink, cancel).await?;
            } else {
                sink.info(format!("[OK] vot-cli already available: {}", rt.vot_cli.unwrap().display()));
            }
            if force || rt.yt_dlp.is_none() {
                install_yt_dlp(base, force, sink, cancel).await?;
            } else {
                sink.info(format!("[OK] yt-dlp already available: {}", rt.yt_dlp.unwrap().display()));
            }
            if force || rt.ffmpeg.is_none() || rt.ffprobe.is_none() {
                install_ffmpeg(base, force, sink, cancel).await?;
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

    #[test]
    fn sha256_digest_is_fail_closed_and_parses_sums() {
        let tmp = std::env::temp_dir().join(format!("sd_sha_test_{}.bin", std::process::id()));
        fs::write(&tmp, b"hello").unwrap();
        let good = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";
        assert!(verify_sha256_digest(&tmp, None).is_err());
        assert!(verify_sha256_digest(&tmp, Some(good)).is_ok());
        assert!(verify_sha256_digest(&tmp, Some(&format!("sha256:{good}"))).is_ok());
        assert!(verify_sha256_digest(&tmp, Some("not-a-valid-hex")).is_err());
        assert!(verify_sha256_digest(&tmp, Some("")).is_err());
        assert!(verify_sha256_digest(&tmp, Some(&"0".repeat(64))).is_err());
        let _ = fs::remove_file(&tmp);

        let sums = format!(
            "# comment\n{good}  yt-dlp.exe\n{} *yt-dlp_linux\n{}  ffmpeg-master-latest-win64-gpl.zip\n",
            "a".repeat(64),
            "b".repeat(64)
        );
        assert_eq!(parse_sha256sums_for_asset(&sums, "yt-dlp.exe").as_deref(), Some(good));
        assert_eq!(parse_sha256sums_for_asset(&sums, "yt-dlp_linux").as_deref(), Some("a".repeat(64).as_str()));
        assert_eq!(
            parse_sha256sums_for_asset(&sums, "ffmpeg-master-latest-win64-gpl.zip").as_deref(),
            Some("b".repeat(64).as_str())
        );
        assert!(parse_sha256sums_for_asset(&sums, "missing.exe").is_none());
    }

    #[test]
    fn parse_single_sha256_text_handles_bare_and_named() {
        let h = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";
        assert_eq!(parse_single_sha256_text(h).as_deref(), Some(h));
        assert_eq!(
            parse_single_sha256_text(&format!("# header\n{h} *ffmpeg-release-essentials.zip\n")).as_deref(),
            Some(h)
        );
        assert_eq!(
            parse_single_sha256_text(&format!("SHA256:{}", h.to_ascii_uppercase())).as_deref(),
            Some(h)
        );
        assert!(parse_single_sha256_text("invalid-hash").is_none());
    }
}
