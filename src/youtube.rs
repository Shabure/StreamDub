use crate::config::{normalize_route_mode, ResolvedRuntime};
use crate::events::EventSink;
use crate::media::{extract_video_id, ffprobe_info, fmt_hms, sanitize_filename, temp_output_path};
use crate::proc_job::{run_cmd_capture, run_cmd_checked, spawn_streaming_in_job};
use crate::vod_engine::{
    content_length_matches, try_download_vod_dash_range, try_download_vod_hls_range,
    RefreshRateGuard, DEFAULT_MAX_WORKERS,
};
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Local};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader as StdBufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Semaphore;

const META_CACHE_TTL: Duration = Duration::from_secs(300);

fn meta_cache() -> &'static Mutex<HashMap<String, (Instant, Value)>> {
    static CACHE: OnceLock<Mutex<HashMap<String, (Instant, Value)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

pub const VOD_CLIENT_ROTATION: &[&str] = &[
    "",
    "youtube:player_client=tv_samsung",
    "youtube:player_client=web_embedded",
    "youtube:player_client=android_vr",
    "youtube:player_client=tv_simply;formats=missing_pot",
];

pub const VOD_COOKIE_CLIENT_ROTATION: &[&str] = &[
    "",
    "youtube:player_client=tv_samsung",
    "youtube:player_client=tv",
    "youtube:player_client=web_safari;formats=missing_pot",
    "youtube:player_client=web_embedded",
    "youtube:player_client=tv_downgraded",
];

pub const LIVE_CLIENT_ROTATION: &[&str] = &[
    "",
    "youtube:player_client=tv_samsung;formats=missing_pot",
    "youtube:player_client=ios,web_safari,android_vr;formats=missing_pot",
    "youtube:player_client=web_embedded,ios;formats=missing_pot",
];

pub const LIVE_COOKIE_CLIENT_ROTATION: &[&str] = &[
    "",
    "youtube:player_client=tv_samsung;formats=missing_pot",
    "youtube:player_client=tv;formats=missing_pot",
    "youtube:player_client=web_safari;formats=missing_pot",
    "youtube:player_client=web_embedded;formats=missing_pot",
];

pub fn classify_ytdlp_error(combined: &str, has_cookies: bool) -> (&'static str, String) {
    let lines: Vec<&str> = combined
        .lines()
        .map(|l| l.trim())
        .filter(|l| !l.is_empty())
        .collect();
    let detail: String = lines
        .iter()
        .rev()
        .find(|l| l.contains("ERROR:"))
        .or_else(|| lines.last())
        .copied()
        .unwrap_or(combined)
        .chars()
        .take(220)
        .collect();
    let low = combined.to_ascii_lowercase();

    if ["sign in to confirm", "not a bot", "too many requests", "http error 429", "confirm you"]
        .iter()
        .any(|k| low.contains(k))
    {
        let base = if has_cookies {
            "YouTube rejected cookies (antibot / 429 / Sign in). Stopping yt-dlp requests. Export fresh cookies.txt from an incognito window or pause."
        } else {
            "YouTube antibot limit (Sign in / 429). Stopping yt-dlp requests to protect IP. Provide cookies.txt or pause."
        };
        return ("antibot", if detail.is_empty() { base.to_string() } else { format!("{base} [{detail}]") });
    }
    if ["could not copy", "dpapi", "failed to decrypt", "cookie database"]
        .iter()
        .any(|k| low.contains(k))
        || (low.contains("permission denied") && low.contains("cookie"))
    {
        return (
            "cookie_err",
            "Cannot read browser cookies (DPAPI / locked DB on Windows). Export cookies.txt instead.".to_string(),
        );
    }
    if [
        "requested format is not available",
        "no video formats found",
        "only images are available",
        "n challenge solving failed",
        "signature solving failed",
        "addondisposecallback",
    ]
    .iter()
    .any(|k| low.contains(k))
    {
        let base = "YouTube returned no playable formats (try updating yt-dlp).";
        return ("format_err", if detail.is_empty() { base.to_string() } else { format!("{base} [{detail}]") });
    }
    if [
        "getaddrinfo failed",
        "failed to resolve",
        "unable to download webpage",
        "connection refused",
        "connection reset",
        "network is unreachable",
        "timed out",
        "proxyerror",
        "name or service not known",
        "temporary failure in name resolution",
    ]
    .iter()
    .any(|k| low.contains(k))
    {
        return ("offline", detail);
    }
    ("other", detail)
}

pub fn extract_stream_date(meta: &Value) -> String {
    for key in ["release_timestamp", "timestamp"] {
        if let Some(ts) = meta.get(key).and_then(|v| v.as_f64()) {
            if ts > 0.0 {
                if let Some(dt) = DateTime::from_timestamp(ts as i64, 0) {
                    return dt.with_timezone(&Local).format("%Y-%m-%d").to_string();
                }
            }
        }
        if key == "release_timestamp" {
            if let Some(ud) = meta.get("upload_date").and_then(|v| v.as_str()) {
                let s = ud.trim();
                if s.len() == 8 && s.chars().all(|c| c.is_ascii_digit()) {
                    return format!("{}-{}-{}", &s[0..4], &s[4..6], &s[6..8]);
                }
            }
        }
    }
    Local::now().format("%Y-%m-%d").to_string()
}

pub fn is_valid_segment_bytes(data: &[u8], expect_webm: Option<bool>) -> bool {
    if data.len() < 32 {
        return false;
    }
    let is_webm = data.starts_with(&[0x1a, 0x45, 0xdf, 0xa3]);
    let head32 = &data[..32.min(data.len())];
    let head64 = &data[..64.min(data.len())];
    let is_mp4 = head32.windows(4).any(|w| w == b"ftyp" || w == b"styp")
        || head64.windows(4).any(|w| w == b"moof" || w == b"sidx");
    match expect_webm {
        Some(true) => is_webm,
        Some(false) => is_mp4,
        None => is_webm || is_mp4,
    }
}

pub struct ChunkLedger {
    path: PathBuf,
    entries: Mutex<HashMap<String, (u64, String)>>,
}

impl ChunkLedger {
    pub fn open(cache_dir: &Path) -> Self {
        let path = cache_dir.join("_ledger.jsonl");
        let mut map = HashMap::new();
        if let Ok(f) = File::open(&path) {
            for line in StdBufReader::new(f).lines().flatten() {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if let Ok(v) = serde_json::from_str::<Value>(trimmed) {
                    if let (Some(k), Some(sz), Some(sha)) = (
                        v.get("k").and_then(|x| x.as_str()),
                        v.get("sz").and_then(|x| x.as_u64()),
                        v.get("sha").and_then(|x| x.as_str()),
                    ) {
                        map.insert(k.to_string(), (sz, sha.to_string()));
                    }
                }
            }
        }
        Self {
            path,
            entries: Mutex::new(map),
        }
    }

    pub fn verify_file(&self, key: &str, file_path: &Path) -> bool {
        let Some((expected_sz, expected_sha)) = self.entries.lock().ok().and_then(|m| m.get(key).cloned()) else {
            return false;
        };
        let Ok(meta) = fs::metadata(file_path) else {
            return false;
        };
        if meta.len() != expected_sz || expected_sz < 32 {
            return false;
        }
        let Ok(bytes) = fs::read(file_path) else {
            return false;
        };
        let sha = hex::encode(Sha256::digest(&bytes));
        sha == expected_sha
    }

    pub fn record(&self, key: &str, data: &[u8]) {
        let sha = hex::encode(Sha256::digest(data));
        let sz = data.len() as u64;
        if let Ok(mut map) = self.entries.lock() {
            map.insert(key.to_string(), (sz, sha.clone()));
            if let Some(parent) = self.path.parent() {
                let _ = fs::create_dir_all(parent);
            }
            if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(&self.path) {
                let line = json!({"k": key, "sz": sz, "sha": sha}).to_string();
                let _ = writeln!(f, "{line}");
                let _ = f.flush();
            }
        }
    }
}

async fn get_ytdlp_metadata_once(
    rt: &ResolvedRuntime,
    url: &str,
    client_args: &str,
    live_from_start: bool,
    route_mode: &str,
    player_js_variant_tv: bool,
    cancel: Option<&AtomicBool>,
) -> Result<Value> {
    let yt_bin = rt.yt_dlp.as_ref().context("yt-dlp not found")?;
    let eff_route = normalize_route_mode(route_mode);
    let mut args = vec![
        "--dump-single-json".to_string(),
        "--no-playlist".to_string(),
        "--no-warnings".to_string(),
        "--socket-timeout".to_string(),
        "15".to_string(),
    ];
    if eff_route == "direct" {
        args.push("--proxy".to_string());
        args.push(String::new());
    }
    if live_from_start {
        args.push("--live-from-start".to_string());
    }
    if !client_args.trim().is_empty() {
        args.push("--extractor-args".to_string());
        args.push(client_args.to_string());
    }
    if player_js_variant_tv {
        args.push("--extractor-args".to_string());
        args.push("youtube:player_js_variant=tv".to_string());
    }
    if let Some(ref js) = rt.js_runtime {
        args.push("--js-runtimes".to_string());
        args.push(js.clone());
        args.push("--remote-components".to_string());
        args.push("ejs:github".to_string());
    }
    if !rt.yt_cookies_args.is_empty() {
        args.extend(rt.yt_cookies_args.clone());
    }
    args.push("--".to_string());
    args.push(url.to_string());

    let out = run_cmd_capture(yt_bin, &args, Duration::from_secs(90), cancel, false).await?;
    if out.code != 0 {
        let combined = format!("{}\n{}", out.stderr, out.stdout);
        let (kind, msg) = classify_ytdlp_error(&combined, !rt.yt_cookies_args.is_empty());
        bail!("[{kind}] {msg}");
    }
    let val: Value = serde_json::from_str(out.stdout.trim())
        .with_context(|| "parse yt-dlp metadata JSON")?;
    Ok(val)
}

pub fn invalidate_meta_cache(url: &str) {
    let prefix = format!("{}|", url.trim());
    if let Ok(mut guard) = meta_cache().lock() {
        guard.retain(|k, _| !k.starts_with(&prefix));
    }
}

pub async fn get_ytdlp_metadata(
    rt: &ResolvedRuntime,
    url: &str,
    client_args: &str,
    live_from_start: bool,
    route_mode: &str,
    cancel: Option<&AtomicBool>,
) -> Result<Value> {
    get_ytdlp_metadata_inner(rt, url, client_args, live_from_start, route_mode, cancel, false).await
}

pub async fn get_ytdlp_metadata_fresh(
    rt: &ResolvedRuntime,
    url: &str,
    client_args: &str,
    live_from_start: bool,
    route_mode: &str,
    cancel: Option<&AtomicBool>,
) -> Result<Value> {
    get_ytdlp_metadata_inner(rt, url, client_args, live_from_start, route_mode, cancel, true).await
}

async fn get_ytdlp_metadata_inner(
    rt: &ResolvedRuntime,
    url: &str,
    client_args: &str,
    live_from_start: bool,
    route_mode: &str,
    cancel: Option<&AtomicBool>,
    bypass_cache: bool,
) -> Result<Value> {
    let eff_route = normalize_route_mode(route_mode);
    let cache_key = format!(
        "{}|{}|{}|{}|{}",
        url.trim(),
        client_args.trim(),
        live_from_start,
        eff_route,
        !rt.yt_cookies_args.is_empty()
    );
    if !bypass_cache {
        if let Ok(guard) = meta_cache().lock() {
            if let Some((ts, val)) = guard.get(&cache_key) {
                if ts.elapsed() < META_CACHE_TTL {
                    return Ok(val.clone());
                }
            }
        }
    }

    let res = match get_ytdlp_metadata_once(rt, url, client_args, live_from_start, &eff_route, false, cancel).await {
        Ok(v) => Ok(v),
        Err(err) => {
            let es = err.to_string();
            if es.contains("[format_err]") {
                // Retry with player_js_variant=tv fallback before giving up
                get_ytdlp_metadata_once(rt, url, client_args, live_from_start, &eff_route, true, cancel).await
            } else {
                Err(err)
            }
        }
    }?;

    if let Ok(mut guard) = meta_cache().lock() {
        if guard.len() > 64 {
            guard.retain(|_, (ts, _)| ts.elapsed() < META_CACHE_TTL);
        }
        guard.insert(cache_key, (Instant::now(), res.clone()));
    }
    Ok(res)
}

pub async fn probe_head_seq(url_base: &str, sample_sq: u64, direct: bool) -> i64 {
    let mut b = reqwest::Client::builder()
        .user_agent("Mozilla/5.0")
        .connect_timeout(Duration::from_secs(8))
        .timeout(Duration::from_secs(10));
    if direct {
        b = b.no_proxy();
    }
    let Ok(client) = b.build() else {
        return -1;
    };
    let sep = if url_base.contains('?') { '&' } else { '?' };
    let target = format!("{url_base}{sep}sq={sample_sq}");
    for attempt in 0..4 {
        if let Ok(resp) = client.get(&target).send().await {
            if let Some(h) = resp.headers().get("x-head-seqnum").and_then(|v| v.to_str().ok()) {
                if let Ok(n) = h.trim().parse::<i64>() {
                    return n;
                }
            }
        }
        if attempt < 3 {
            tokio::time::sleep(Duration::from_millis(500 * (attempt + 1))).await;
        }
    }
    -1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityOption {
    pub height: u32,
    pub label: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SuggestedRange {
    pub part_num: Option<u32>,
    pub label: String,
    pub start: String,
    pub end: String,
    pub range_label: String,
    pub expected_dur_sec: f64,
    pub default_checked: bool,
    pub existing_ru_mkv: Option<String>,
    pub existing_workdir: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeResult {
    pub kind: String,
    pub source: String,
    pub id: String,
    pub title: String,
    pub stream_date: String,
    pub is_live: bool,
    pub duration_sec: f64,
    pub head_sq: i64,
    pub qualities: Vec<QualityOption>,
    pub suggested_ranges: Vec<SuggestedRange>,
}

pub fn find_existing_for_id(downloads_dir: &Path, video_id: &str) -> Vec<(PathBuf, Option<PathBuf>)> {
    let mut out = Vec::new();
    let needle_bracket = format!("[{video_id}]");
    let needle_under = format!("_{video_id}_");
    let Ok(entries) = fs::read_dir(downloads_dir) else {
        return out;
    };
    for ent in entries.flatten() {
        let p = ent.path();
        if !p.is_dir() {
            continue;
        }
        let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
        let matches = name.contains(&needle_bracket)
            || name.contains(&needle_under)
            || name.ends_with(&format!("_{video_id}"))
            || {
                p.join("manifest.json").is_file()
                    && fs::read_to_string(p.join("manifest.json"))
                        .ok()
                        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
                        .and_then(|v| v.get("video_id").and_then(|x| x.as_str()).map(|id| id == video_id))
                        .unwrap_or(false)
            };
        if matches {
            let ru = fs::read_dir(&p).ok().and_then(|rd| {
                rd.flatten()
                    .map(|e| e.path())
                    .find(|fp| {
                        fp.is_file()
                            && fp
                                .file_name()
                                .and_then(|n| n.to_str())
                                .map(|n| n.ends_with("_RU.mkv") && !n.ends_with("_FULL_RU.mkv"))
                                .unwrap_or(false)
                    })
            });
            out.push((p, ru));
        }
    }
    out
}

pub fn existing_covers_block(existing_dir: &Path, start_sec: f64, end_sec: Option<f64>) -> bool {
    let mp = existing_dir.join("manifest.json");
    let Ok(raw) = fs::read_to_string(&mp) else {
        return false;
    };
    let Ok(v) = serde_json::from_str::<Value>(&raw) else {
        return false;
    };
    let m_s = v.get("range_start_sec").and_then(|x| x.as_f64()).unwrap_or(0.0);
    let m_e = v.get("range_end_sec").and_then(|x| x.as_f64());
    let start_ok = m_s <= start_sec + 5.0;
    let end_ok = match (m_e, end_sec) {
        (None, _) => true,
        (Some(me), Some(ee)) => me >= ee - 5.0,
        (Some(_), None) => false,
    };
    start_ok && end_ok
}

pub fn build_suggested_ranges(
    total_dur: f64,
    is_live: bool,
    existing: &[(PathBuf, Option<PathBuf>)],
    chunk_sec: u32,
) -> Vec<SuggestedRange> {
    let block_sec = chunk_sec.max(60).min(14400) as f64;
    let find_ru = |rlabel: &str| -> (Option<String>, Option<String>) {
        for (dir, ru) in existing {
            let dname = dir.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if dname.ends_with(&format!("_{rlabel}")) || (rlabel == "full" && dname.ends_with("_full")) {
                return (
                    ru.as_ref().map(|x| x.to_string_lossy().to_string()),
                    Some(dir.to_string_lossy().to_string()),
                );
            }
        }
        (None, None)
    };

    if total_dur <= 0.0 || (total_dur <= block_sec && !is_live) {
        let (ex_ru, ex_dir) = find_ru("full");
        return vec![SuggestedRange {
            part_num: None,
            label: format!("Full video ({})", fmt_hms(total_dur, ":")),
            start: "00:00:00".to_string(),
            end: "end".to_string(),
            range_label: "full".to_string(),
            expected_dur_sec: (total_dur * 10.0).round() / 10.0,
            default_checked: true,
            existing_ru_mkv: ex_ru,
            existing_workdir: ex_dir,
        }];
    }

    let num_blocks = (total_dur / block_sec).ceil().max(1.0) as u32;
    let mut ranges = Vec::with_capacity(num_blocks as usize);
    for i in 0..num_blocks {
        let part_num = i + 1;
        let s_sec = (i as f64) * block_sec;
        let e_sec = total_dur.min(((i + 1) as f64) * block_sec);
        let exp_dur = (e_sec - s_sec).max(0.0);
        let is_tail = (i == num_blocks - 1) && (exp_dur < block_sec - 120.0);
        let s_hms = fmt_hms(s_sec, ":");
        let e_hms = if !is_live && i == num_blocks - 1 {
            "end".to_string()
        } else if is_live && i == num_blocks - 1 && is_tail {
            fmt_hms(total_dur, ":")
        } else {
            fmt_hms(((i + 1) as f64) * block_sec, ":")
        };
        let rlabel = format!("part{part_num}");
        let (ex_ru, ex_dir) = find_ru(&rlabel);
        let hours_s = (s_sec / 3600.0) as u32;
        let label = if e_hms == "end" {
            format!("Part {part_num} ({hours_s}h - end {})", fmt_hms(total_dur, ":"))
        } else if is_tail {
            format!("Part {part_num} ({hours_s}h - live edge {})", fmt_hms(total_dur, ":"))
        } else {
            format!("Part {part_num} ({hours_s} - {}h)", hours_s + (block_sec / 3600.0).round() as u32)
        };
        let is_finished = ex_ru.is_some();
        ranges.push(SuggestedRange {
            part_num: Some(part_num),
            label,
            start: s_hms,
            end: e_hms,
            range_label: rlabel,
            expected_dur_sec: (exp_dur * 10.0).round() / 10.0,
            default_checked: !is_finished && (!is_live || !is_tail || num_blocks == 1),
            existing_ru_mkv: ex_ru,
            existing_workdir: ex_dir,
        });
    }
    if ranges.iter().all(|r| r.existing_ru_mkv.is_some()) {
        for r in &mut ranges {
            r.default_checked = true;
        }
    }
    ranges
}

pub async fn probe_source(
    rt: &ResolvedRuntime,
    source: &str,
    route_mode: &str,
    cancel: Option<&AtomicBool>,
) -> Result<ProbeResult> {
    let trimmed = source.trim();
    let local_p = Path::new(trimmed);
    if local_p.is_file() {
        let info = ffprobe_info(rt, local_p).await?;
        let dur = info
            .get("format")
            .and_then(|f| f.get("duration"))
            .and_then(|d| d.as_f64().or_else(|| d.as_str().and_then(|s| s.parse::<f64>().ok())))
            .unwrap_or(0.0);
        let h = info
            .get("streams")
            .and_then(|s| s.as_array())
            .and_then(|arr| arr.iter().find(|x| x.get("codec_type").and_then(|t| t.as_str()) == Some("video")))
            .and_then(|v| v.get("height"))
            .and_then(|x| x.as_u64())
            .unwrap_or(1080) as u32;
        let stem = local_p.file_stem().and_then(|n| n.to_str()).unwrap_or("local").to_string();
        return Ok(ProbeResult {
            kind: "local".to_string(),
            source: local_p.to_string_lossy().to_string(),
            id: stem.clone(),
            title: stem,
            stream_date: Local::now().format("%Y-%m-%d").to_string(),
            is_live: false,
            duration_sec: (dur * 10.0).round() / 10.0,
            head_sq: -1,
            qualities: vec![QualityOption {
                height: h,
                label: format!("{h}p"),
            }],
            suggested_ranges: vec![SuggestedRange {
                part_num: None,
                label: format!("Full file ({})", fmt_hms(dur, ":")),
                start: "00:00:00".to_string(),
                end: "end".to_string(),
                range_label: "local".to_string(),
                expected_dur_sec: (dur * 10.0).round() / 10.0,
                default_checked: true,
                existing_ru_mkv: None,
                existing_workdir: None,
            }],
        });
    }

    let eff_route = normalize_route_mode(route_mode);
    let has_cookies = !rt.yt_cookies_args.is_empty();
    let probe_client = if has_cookies {
        ""
    } else {
        "youtube:player_client=ios,web_safari,android_vr;formats=missing_pot"
    };
    let meta = get_ytdlp_metadata(rt, trimmed, probe_client, false, &eff_route, cancel).await?;
    let vid = meta
        .get("id")
        .and_then(|x| x.as_str())
        .map(|s| s.to_string())
        .or_else(|| extract_video_id(trimmed))
        .unwrap_or_else(|| "video".to_string());
    let title = meta
        .get("title")
        .and_then(|x| x.as_str())
        .unwrap_or(&vid)
        .to_string();
    let is_live = meta.get("is_live").and_then(|x| x.as_bool()).unwrap_or(false);
    let stream_date = extract_stream_date(&meta);
    let mut dur = meta.get("duration").and_then(|x| x.as_f64()).unwrap_or(0.0);
    let mut head_sq = -1i64;
    let mut q_map: BTreeMap<u32, String> = BTreeMap::new();

    if is_live {
        if let Ok((live_meta, v_fmt, a_fmt)) =
            pick_live_dash_formats(rt, trimmed, 4320, &eff_route, cancel).await
        {
            let v_url = v_fmt.get("url").and_then(|x| x.as_str()).unwrap_or("");
            let a_url = a_fmt.get("url").and_then(|x| x.as_str()).unwrap_or("");
            head_sq = probe_head_seq(v_url, 0, eff_route == "direct").await;
            if head_sq < 0 {
                head_sq = probe_head_seq(a_url, 0, eff_route == "direct").await;
            }
            if head_sq > 0 {
                dur = (head_sq as f64) * 5.0;
            } else if let Some(rel) = meta.get("release_timestamp").and_then(|x| x.as_f64()) {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs_f64();
                dur = (now - rel).max(0.0);
            }
            if let Some(fmts) = live_meta.get("formats").and_then(|x| x.as_array()) {
                for f in fmts {
                    if f.get("protocol").and_then(|x| x.as_str()) == Some("http_dash_segments_generator")
                        && f.get("vcodec").and_then(|x| x.as_str()).unwrap_or("none") != "none"
                    {
                        if let Some(h) = f.get("height").and_then(|x| x.as_u64()) {
                            let hu = h as u32;
                            if hu >= 360 {
                                let fps = f.get("fps").and_then(|x| x.as_f64()).unwrap_or(30.0).round() as u32;
                                let lbl = if fps >= 50 { format!("{hu}p{fps}") } else { format!("{hu}p") };
                                if !q_map.contains_key(&hu) || fps >= 50 {
                                    q_map.insert(hu, lbl);
                                }
                            }
                        }
                    }
                }
            }
        }
    } else if let Some(fmts) = meta.get("formats").and_then(|x| x.as_array()) {
        for f in fmts {
            if f.get("vcodec").and_then(|x| x.as_str()).unwrap_or("none") != "none" {
                if let Some(h) = f.get("height").and_then(|x| x.as_u64()) {
                    let hu = h as u32;
                    if hu >= 360 {
                        let fps = f.get("fps").and_then(|x| x.as_f64()).unwrap_or(30.0).round() as u32;
                        let lbl = if fps >= 50 { format!("{hu}p{fps}") } else { format!("{hu}p") };
                        if !q_map.contains_key(&hu) || fps >= 50 {
                            q_map.insert(hu, lbl);
                        }
                    }
                }
            }
        }
    }

    let mut qualities: Vec<QualityOption> = q_map
        .into_iter()
        .rev()
        .map(|(height, label)| QualityOption { height, label })
        .collect();
    if qualities.is_empty() {
        qualities = vec![
            QualityOption { height: 1440, label: "1440p60".to_string() },
            QualityOption { height: 1080, label: "1080p60".to_string() },
            QualityOption { height: 720, label: "720p60".to_string() },
        ];
    }

    let existing = find_existing_for_id(&rt.downloads_dir, &vid);
    let suggested = build_suggested_ranges(dur, is_live, &existing, rt.cfg.cloud_chunk_sec);
    Ok(ProbeResult {
        kind: "youtube".to_string(),
        source: trimmed.to_string(),
        id: vid,
        title,
        stream_date,
        is_live,
        duration_sec: (dur * 10.0).round() / 10.0,
        head_sq,
        qualities,
        suggested_ranges: suggested,
    })
}

pub async fn pick_live_dash_formats(
    rt: &ResolvedRuntime,
    url: &str,
    max_height: u32,
    route_mode: &str,
    cancel: Option<&AtomicBool>,
) -> Result<(Value, Value, Value)> {
    pick_live_dash_formats_inner(rt, url, max_height, route_mode, cancel, false).await
}

async fn pick_live_dash_formats_inner(
    rt: &ResolvedRuntime,
    url: &str,
    max_height: u32,
    route_mode: &str,
    cancel: Option<&AtomicBool>,
    bypass_cache: bool,
) -> Result<(Value, Value, Value)> {
    let clients = if !rt.yt_cookies_args.is_empty() {
        LIVE_COOKIE_CLIENT_ROTATION
    } else {
        LIVE_CLIENT_ROTATION
    };
    let mut last_err = None;
    for &c_arg in clients {
        let meta_res = if bypass_cache {
            get_ytdlp_metadata_fresh(rt, url, c_arg, true, route_mode, cancel).await
        } else {
            get_ytdlp_metadata(rt, url, c_arg, true, route_mode, cancel).await
        };
        match meta_res {
            Ok(meta) => {
                let fmts = meta.get("formats").and_then(|x| x.as_array()).cloned().unwrap_or_default();
                let mut vs: Vec<Value> = fmts
                    .iter()
                    .filter(|f| {
                        f.get("protocol").and_then(|x| x.as_str()) == Some("http_dash_segments_generator")
                            && f.get("vcodec").and_then(|x| x.as_str()).unwrap_or("none") != "none"
                            && f.get("height").and_then(|x| x.as_u64()).unwrap_or(99999) as u32 <= max_height
                            && f.get("url").and_then(|x| x.as_str()).is_some()
                    })
                    .cloned()
                    .collect();
                let mut aus: Vec<Value> = fmts
                    .iter()
                    .filter(|f| {
                        f.get("protocol").and_then(|x| x.as_str()) == Some("http_dash_segments_generator")
                            && f.get("acodec").and_then(|x| x.as_str()).unwrap_or("none") != "none"
                            && f.get("vcodec").and_then(|x| x.as_str()).unwrap_or("none") == "none"
                            && f.get("url").and_then(|x| x.as_str()).is_some()
                    })
                    .cloned()
                    .collect();
                if !vs.is_empty() && !aus.is_empty() {
                    vs.sort_by_key(|f| {
                        let h = f.get("height").and_then(|x| x.as_u64()).unwrap_or(0);
                        let fps = f.get("fps").and_then(|x| x.as_f64()).unwrap_or(0.0).round() as u64;
                        let tbr = f.get("tbr").and_then(|x| x.as_f64()).unwrap_or(0.0).round() as u64;
                        let vc = f.get("vcodec").and_then(|x| x.as_str()).unwrap_or("");
                        let pref = if vc.starts_with("vp9") { 2 } else if vc.starts_with("avc") { 1 } else { 0 };
                        (h, fps, pref, tbr)
                    });
                    aus.sort_by_key(|f| f.get("abr").or_else(|| f.get("tbr")).and_then(|x| x.as_f64()).unwrap_or(0.0).round() as u64);
                    return Ok((meta, vs.pop().unwrap(), aus.pop().unwrap()));
                }
            }
            Err(err) => {
                if err.to_string().contains("[antibot]") {
                    return Err(err);
                }
                last_err = Some(err);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("No LIVE DASH segment formats found")))
}

async fn download_segment_with_retry(
    client: &reqwest::Client,
    url_base: &str,
    sq: u64,
    expect_webm: Option<bool>,
    dest: &Path,
    ledger: &ChunkLedger,
    ledger_key: &str,
    cancel: Option<&AtomicBool>,
) -> Result<(u64, bool)> {
    if dest.is_file() && ledger.verify_file(ledger_key, dest) {
        return Ok((fs::metadata(dest).map(|m| m.len()).unwrap_or(0), false));
    }
    let sep = if url_base.contains('?') { '&' } else { '?' };
    let target = format!("{url_base}{sep}sq={sq}");
    let mut last_err = String::new();
    for attempt in 0..5 {
        if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
            bail!("Download cancelled");
        }
        match client.get(&target).send().await {
            Ok(resp) => {
                let st = resp.status().as_u16();
                if st == 403 || st == 429 {
                    return Ok((0, true));
                }
                if st == 200 {
                    let cl_hdr = resp
                        .headers()
                        .get("content-length")
                        .and_then(|v| v.to_str().ok())
                        .map(|s| s.to_string());
                    if let Ok(bytes) = resp.bytes().await {
                        if !content_length_matches(cl_hdr.as_deref(), bytes.len()) {
                            last_err = format!(
                                "truncated segment (len={} != content-length={})",
                                bytes.len(),
                                cl_hdr.unwrap_or_default()
                            );
                        } else if is_valid_segment_bytes(&bytes, expect_webm) {
                            let tmp = temp_output_path(dest);
                            fs::write(&tmp, &bytes)?;
                            crate::config::atomic_replace_file(&tmp, dest)?;
                            ledger.record(ledger_key, &bytes);
                            return Ok((bytes.len() as u64, false));
                        } else {
                            last_err = format!("invalid segment bytes (len={})", bytes.len());
                        }
                    } else {
                        last_err = "body read error".to_string();
                    }
                } else {
                    last_err = format!("HTTP {st}");
                }
            }
            Err(err) => {
                last_err = err.to_string();
            }
        }
        tokio::time::sleep(Duration::from_millis(400 * (attempt + 1) as u64)).await;
    }
    bail!("Segment sq={sq} failed: {last_err}")
}

pub async fn download_live_dash_range(
    rt: &ResolvedRuntime,
    url: &str,
    max_height: u32,
    start_sec: f64,
    end_sec: Option<f64>,
    orig_mkv: &Path,
    cache_dir: &Path,
    workers: u32,
    keep_cache: bool,
    force: bool,
    route_mode: &str,
    sink: &EventSink,
    cancel: Option<Arc<AtomicBool>>,
) -> Result<()> {
    let eff_route = normalize_route_mode(route_mode);
    let (_meta, v_fmt, a_fmt) =
        pick_live_dash_formats(rt, url, max_height, &eff_route, cancel.as_deref()).await?;
    let v_url = v_fmt.get("url").and_then(|x| x.as_str()).context("video url missing")?.to_string();
    let a_url = a_fmt.get("url").and_then(|x| x.as_str()).context("audio url missing")?.to_string();
    let v_id = v_fmt.get("format_id").and_then(|x| x.as_str()).unwrap_or("v");
    let a_id = a_fmt.get("format_id").and_then(|x| x.as_str()).unwrap_or("a");
    let v_ext = v_fmt.get("ext").and_then(|x| x.as_str()).unwrap_or("mp4");
    let a_ext = a_fmt.get("ext").and_then(|x| x.as_str()).unwrap_or("m4a");
    let v_expect_webm = match v_ext {
        "webm" => Some(true),
        "mp4" | "m4v" => Some(false),
        _ => None,
    };
    let a_expect_webm = match a_ext {
        "webm" => Some(true),
        "m4a" | "mp4" => Some(false),
        _ => None,
    };

    let head_sq = probe_head_seq(&v_url, 0, eff_route == "direct").await;
    if head_sq <= 0 {
        bail!("Cannot determine LIVE X-Head-Seqnum");
    }
    let sq_start = (start_sec / 5.0).floor().max(0.0) as u64;
    let sq_end = match end_sec {
        Some(e) => ((e / 5.0).ceil() as u64).min(head_sq as u64),
        None => head_sq as u64,
    };
    if sq_end < sq_start {
        bail!("Invalid LIVE segment range sq={sq_start}..={sq_end}");
    }

    let v_dir = cache_dir.join(format!("v_{v_id}"));
    let a_dir = cache_dir.join(format!("a_{a_id}"));
    if force {
        let _ = fs::remove_dir_all(&v_dir);
        let _ = fs::remove_dir_all(&a_dir);
        let _ = fs::remove_file(cache_dir.join("_ledger.jsonl"));
    }
    fs::create_dir_all(&v_dir)?;
    fs::create_dir_all(&a_dir)?;

    let ledger = Arc::new(ChunkLedger::open(cache_dir));
    let mut b = reqwest::Client::builder()
        .user_agent("Mozilla/5.0")
        .connect_timeout(Duration::from_secs(12))
        .timeout(Duration::from_secs(30));
    if eff_route == "direct" {
        b = b.no_proxy();
    }
    let client = b.build()?;
    let total_segs = (sq_end - sq_start + 1) * 2;
    let done_segs = Arc::new(AtomicU64::new(0));
    let eff_workers = workers.clamp(1, DEFAULT_MAX_WORKERS as u32) as usize;
    let sem = Arc::new(Semaphore::new(eff_workers));
    let aborted = Arc::new(AtomicBool::new(false));
    let refresh_guard = Arc::new(RefreshRateGuard::default_guard());
    let shared_urls = Arc::new(crate::vod_engine::SharedRefreshUrls::new(v_url, a_url));

    if cancel.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
        bail!("Download cancelled");
    }

    sink.info(format!(
        "Downloading LIVE DASH segments sq={sq_start}..={sq_end} ({total_segs} total, workers={eff_workers})"
    ));

    let mut handles = Vec::with_capacity(total_segs as usize);
    for sq in sq_start..=sq_end {
        for (is_video, dir, exp_w, ext) in [
            (true, &v_dir, v_expect_webm, v_ext),
            (false, &a_dir, a_expect_webm, a_ext),
        ] {
            let sem_c = sem.clone();
            let cli = client.clone();
            let urls_c = shared_urls.clone();
            let dest = dir.join(format!("seg_{sq:06}.{ext}"));
            let ldg = ledger.clone();
            let key = format!("{}_{sq}", if is_video { "v" } else { "a" });
            let done_c = done_segs.clone();
            let sink_c = sink.clone();
            let cancel_c = cancel.clone();
            let ab_c = aborted.clone();
            let rg_c = refresh_guard.clone();
            let rt_c = rt.clone();
            let url_src = url.to_string();
            let route_c = eff_route.clone();

            handles.push(tokio::spawn(async move {
                let _permit = sem_c.acquire().await.map_err(|_| anyhow::anyhow!("semaphore closed"))?;
                if ab_c.load(Ordering::Relaxed)
                    || cancel_c.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false)
                {
                    bail!("Download cancelled");
                }
                let mut refreshed_once = false;
                loop {
                    let (base_u, seen_gen) = urls_c.read_url(is_video).await;
                    let (sz, need_refresh) = download_segment_with_retry(
                        &cli,
                        &base_u,
                        sq,
                        exp_w,
                        &dest,
                        &ldg,
                        &key,
                        cancel_c.as_deref(),
                    )
                    .await?;
                    if need_refresh && !refreshed_once {
                        refreshed_once = true;
                        let refreshed = urls_c
                            .refresh_single_flight(seen_gen, || async {
                                if !rg_c.try_acquire() {
                                    return None;
                                }
                                sink_c.warn(format!("[LIVE][403/429] Refreshing DASH URLs at sq={sq}..."));
                                invalidate_meta_cache(&url_src);
                                if let Ok((_m, nv, na)) = pick_live_dash_formats_inner(
                                    &rt_c,
                                    &url_src,
                                    max_height,
                                    &route_c,
                                    cancel_c.as_deref(),
                                    true,
                                )
                                .await
                                {
                                    if let (Some(nvu), Some(nau)) = (
                                        nv.get("url").and_then(|x| x.as_str()),
                                        na.get("url").and_then(|x| x.as_str()),
                                    ) {
                                        return Some((nvu.to_string(), nau.to_string()));
                                    }
                                }
                                None
                            })
                            .await;
                        if refreshed {
                            continue;
                        }
                    }
                    if need_refresh {
                        ab_c.store(true, Ordering::Relaxed);
                        bail!("LIVE segment sq={sq} rejected with HTTP 403/429");
                    }
                    let d = done_c.fetch_add(1, Ordering::Relaxed) + 1;
                    if d % 10 == 0 || d == total_segs {
                        let pct = (d as f64 * 100.0) / (total_segs.max(1) as f64);
                        sink_c.progress("download", pct, format!("LIVE DASH {d}/{total_segs} segments"), None, None);
                    }
                    return Ok::<u64, anyhow::Error>(sz);
                }
            }));
        }
    }

    let mut first_err: Option<anyhow::Error> = None;
    let mut abort_handles: Vec<tokio::task::AbortHandle> = handles.iter().map(|h| h.abort_handle()).collect();
    for h in handles {
        match h.await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                if first_err.is_none() {
                    first_err = Some(e);
                    aborted.store(true, Ordering::Relaxed);
                    for ah in abort_handles.drain(..) {
                        ah.abort();
                    }
                }
            }
            Err(je) => {
                if !je.is_cancelled() && first_err.is_none() {
                    first_err = Some(je.into());
                    aborted.store(true, Ordering::Relaxed);
                    for ah in abort_handles.drain(..) {
                        ah.abort();
                    }
                }
            }
        }
    }
    if let Some(err) = first_err {
        return Err(err);
    }

    // Stream-join segments while retaining seg_* until after ffmpeg mux and atomic_replace_file (prevents data loss on mux failure; peak disk up to ~3x segment payload until cache_dir cleanup).
    let v_raw = cache_dir.join(format!("joined_v.{v_ext}"));
    let a_raw = cache_dir.join(format!("joined_a.{a_ext}"));
    {
        let mut vf = File::create(&v_raw)?;
        let mut af = File::create(&a_raw)?;
        for sq in sq_start..=sq_end {
            if cancel.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                bail!("Download cancelled");
            }
            let vp = v_dir.join(format!("seg_{sq:06}.{v_ext}"));
            let ap = a_dir.join(format!("seg_{sq:06}.{a_ext}"));
            let mut pf_v = File::open(&vp)?;
            std::io::copy(&mut pf_v, &mut vf)?;
            drop(pf_v);
            let mut pf_a = File::open(&ap)?;
            std::io::copy(&mut pf_a, &mut af)?;
            drop(pf_a);
        }
        vf.flush()?;
        af.flush()?;
    }

    let ffmpeg = rt.ffmpeg.as_ref().context("ffmpeg not found")?;
    let tmp_mkv = temp_output_path(orig_mkv);
    let mux_args = vec![
        "-y".to_string(),
        "-hide_banner".to_string(),
        "-loglevel".to_string(),
        "warning".to_string(),
        "-i".to_string(),
        v_raw.to_string_lossy().to_string(),
        "-i".to_string(),
        a_raw.to_string_lossy().to_string(),
        "-c".to_string(),
        "copy".to_string(),
        "-avoid_negative_ts".to_string(),
        "make_zero".to_string(),
        tmp_mkv.to_string_lossy().to_string(),
    ];
    if let Err(err) = run_cmd_checked(ffmpeg, &mux_args, Duration::from_secs(3600), cancel.as_deref(), false).await {
        let _ = fs::remove_file(&tmp_mkv);
        return Err(err);
    }
    let info = ffprobe_info(rt, &tmp_mkv).await?;
    let streams = info.get("streams").and_then(|s| s.as_array()).map(|a| a.len()).unwrap_or(0);
    let dur = info
        .get("format")
        .and_then(|f| f.get("duration"))
        .and_then(|d| d.as_f64().or_else(|| d.as_str().and_then(|s| s.parse::<f64>().ok())))
        .unwrap_or(0.0);
    if streams < 2 || dur <= 1.0 {
        let _ = fs::remove_file(&tmp_mkv);
        bail!("Invalid LIVE MKV after mux: streams={streams}, dur={dur:.2}s");
    }
    crate::config::atomic_replace_file(&tmp_mkv, orig_mkv)?;
    if !keep_cache {
        let _ = fs::remove_dir_all(cache_dir);
    }
    Ok(())
}

fn cleanup_tmp_dl_variants(parent: &Path, stem_prefix: &str) {
    if let Ok(rd) = fs::read_dir(parent) {
        for ent in rd.flatten() {
            let p = ent.path();
            if let Some(name) = p.file_name().and_then(|n| n.to_str()) {
                if name.starts_with(stem_prefix)
                    && (name.ends_with(".part") || name.ends_with(".ytdl") || name.contains(".part-Frag"))
                {
                    let _ = fs::remove_file(p);
                }
            }
        }
    }
}

pub type AsyncDashFallbackFn = Arc<
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync,
>;

/// Downloads a VOD or range using compact VOD DASH -> HLS -> yt-dlp fallback.
/// Returns `Ok(true)` if O2 `direct_raw_mode` streams were stored in `work_dir` instead of `orig_mkv`.
pub async fn download_vod_to_orig(
    rt: &ResolvedRuntime,
    url: &str,
    meta_opt: Option<&Value>,
    max_height: u32,
    start_sec: f64,
    end_sec: Option<f64>,
    work_dir: &Path,
    orig_mkv: &Path,
    direct_raw_mode: bool,
    force: bool,
    workers: u32,
    route_mode: &str,
    sink: &EventSink,
    stage_base_pct: f64,
    stage_span_pct: f64,
    overall_label: &str,
    cancel: Option<Arc<AtomicBool>>,
    on_audio_ready: Option<Arc<dyn Fn(PathBuf, f64, f64, f64) + Send + Sync>>,
    on_video_90pct: Option<Arc<dyn Fn() + Send + Sync>>,
    on_dash_fallback: Option<AsyncDashFallbackFn>,
) -> Result<bool> {
    if let Some(e) = end_sec {
        if e <= start_sec {
            bail!("Invalid VOD range: end ({e:.1}s) <= start ({start_sec:.1}s)");
        }
    }
    let eff_route = normalize_route_mode(route_mode);

    // 1. Compact VOD DASH engine (parallel AIMD byte-range + optional O2 direct_raw_mode)
    if let Some(meta) = meta_opt {
        match try_download_vod_dash_range(
            rt,
            url,
            meta,
            max_height,
            start_sec,
            end_sec,
            work_dir,
            orig_mkv,
            direct_raw_mode,
            force,
            workers.clamp(1, DEFAULT_MAX_WORKERS as u32) as usize,
            &eff_route,
            sink,
            stage_base_pct,
            stage_span_pct,
            overall_label,
            cancel.clone(),
            on_audio_ready,
            on_video_90pct,
        )
        .await
        {
            Ok(true) => {
                let raw_used = direct_raw_mode && work_dir.join("raw_meta.json").is_file();
                return Ok(raw_used);
            }
            Ok(false) => {
                if cancel.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                    bail!("Download cancelled");
                }
                if let Some(ref cb) = on_dash_fallback {
                    cb().await;
                }
            }
            Err(err) => {
                if is_cancel_error(&err, cancel.as_ref()) {
                    return Err(err);
                }
                sink.warn(format!("[VOD-DASH] Falling back to HLS/yt-dlp: {err}"));
                if let Some(ref cb) = on_dash_fallback {
                    cb().await;
                }
            }
        }

        // 2. Parallel VOD HLS fallback
        match try_download_vod_hls_range(
            rt,
            meta,
            max_height,
            start_sec,
            end_sec,
            work_dir,
            orig_mkv,
            workers.clamp(1, 12) as usize,
            &eff_route,
            sink,
            cancel.clone(),
        )
        .await
        {
            Ok(true) => return Ok(false),
            Ok(false) => {
                if cancel.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                    bail!("Download cancelled");
                }
            }
            Err(err) => {
                if is_cancel_error(&err, cancel.as_ref()) {
                    return Err(err);
                }
                sink.warn(format!("[VOD-HLS] Falling back to yt-dlp: {err}"));
            }
        }
    }

    // 3. Final fallback: yt-dlp with client rotation, -- separator, timeout & .part cleanup
    let yt_bin = rt.yt_dlp.as_ref().context("yt-dlp not found")?;
    let need_trim = start_sec > 0.5 || end_sec.is_some();
    let fmt_sel = format!(
        "bv*[height<={max_height}][vcodec^=vp9]+ba/bv*[height<={max_height}][vcodec^=avc]+ba/bv*[height<={max_height}]+ba/b[height<={max_height}]/bv*+ba/b"
    );
    let clients = if !rt.yt_cookies_args.is_empty() {
        VOD_COOKIE_CLIENT_ROTATION
    } else {
        VOD_CLIENT_ROTATION
    };

    static DL_RE: OnceLock<Regex> = OnceLock::new();
    let dl_re = DL_RE.get_or_init(|| {
        Regex::new(r"\[download\]\s+(\d+(?:\.\d+)?)%\s+of\s+([^\s]+)(?:\s+at\s+([^\s]+))?(?:\s+ETA\s+([^\s]+))?")
            .unwrap()
    });

    let tmp_stem = format!("_dl_{}", sanitize_filename(orig_mkv.file_stem().and_then(|n| n.to_str()).unwrap_or("orig"), 32));
    let tmp_out = orig_mkv.with_file_name(format!("{tmp_stem}.mkv"));
    let parent_dir = orig_mkv.parent().unwrap_or(work_dir);
    let mut last_err = None;

    for yt_client in clients {
        cleanup_tmp_dl_variants(parent_dir, &tmp_stem);
        let mut args = vec![
            "--newline".to_string(),
            "--no-warnings".to_string(),
            "--no-playlist".to_string(),
            "-c".to_string(),
            "--http-chunk-size".to_string(),
            "256K".to_string(),
            "--retries".to_string(),
            "25".to_string(),
            "--fragment-retries".to_string(),
            "25".to_string(),
            "--retry-sleep".to_string(),
            "http:exp=1:10".to_string(),
            "--retry-sleep".to_string(),
            "fragment:exp=1:10".to_string(),
            "--socket-timeout".to_string(),
            "15".to_string(),
        ];
        if eff_route == "direct" {
            args.push("--proxy".to_string());
            args.push(String::new());
        }
        if !yt_client.is_empty() {
            args.push("--extractor-args".to_string());
            args.push(yt_client.to_string());
        }
        if let Some(ref js) = rt.js_runtime {
            args.push("--js-runtimes".to_string());
            args.push(js.clone());
            args.push("--remote-components".to_string());
            args.push("ejs:github".to_string());
        }
        if let Some(ref ff) = rt.ffmpeg {
            if let Some(parent) = ff.parent() {
                args.push("--ffmpeg-location".to_string());
                args.push(parent.to_string_lossy().to_string());
            }
        }
        if !rt.yt_cookies_args.is_empty() {
            args.extend(rt.yt_cookies_args.clone());
        }
        if need_trim {
            let s_str = fmt_hms(start_sec, ":");
            let e_str = end_sec.map(|e| fmt_hms(e, ":")).unwrap_or_else(|| "inf".to_string());
            args.push("--download-sections".to_string());
            args.push(format!("*{s_str}-{e_str}"));
        }
        args.extend([
            "-f".to_string(),
            fmt_sel.clone(),
            "--merge-output-format".to_string(),
            "mkv".to_string(),
            "-o".to_string(),
            tmp_out.to_string_lossy().to_string(),
            "--".to_string(),
            url.to_string(),
        ]);

        sink.info(format!(
            "Running yt-dlp (quality<={max_height}p, client={})",
            if yt_client.is_empty() { "default" } else { yt_client }
        ));
        let (mut child, mut out_rx, mut err_rx) = spawn_streaming_in_job(yt_bin, &args, false)
            .with_context(|| format!("spawn {}", yt_bin.display()))?;
        let err_task = tokio::spawn(async move {
            let mut out = String::new();
            while let Some(ln) = err_rx.recv().await {
                out.push_str(&ln);
                out.push('\n');
            }
            out
        });

        let mut last_emit = Instant::now() - Duration::from_secs(2);
        let mut out_tail = String::new();
        let dl_deadline = Instant::now() + Duration::from_secs(4 * 3600);
        let mut tick = tokio::time::interval(Duration::from_millis(150));
        loop {
            tokio::select! {
                _ = tick.tick() => {
                    if cancel.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                        child.terminate();
                        err_task.abort();
                        cleanup_tmp_dl_variants(parent_dir, &tmp_stem);
                        let _ = fs::remove_file(&tmp_out);
                        bail!("Download cancelled");
                    }
                    if Instant::now() > dl_deadline {
                        child.terminate();
                        err_task.abort();
                        bail!("yt-dlp timed out after 4 hours");
                    }
                }
                line_opt = out_rx.recv() => {
                    match line_opt {
                        Some(ln) => {
                            if let Some(c) = dl_re.captures(&ln) {
                                let pct: f64 = c[1].parse().unwrap_or(0.0);
                                let sz = &c[2];
                                let spd = c.get(3).map(|m| m.as_str()).unwrap_or("");
                                let eta = c.get(4).map(|m| m.as_str()).unwrap_or("");
                                if last_emit.elapsed() >= Duration::from_millis(450) || pct >= 99.9 {
                                    last_emit = Instant::now();
                                    let ov = stage_base_pct + stage_span_pct * (pct / 100.0);
                                    sink.progress(
                                        "download",
                                        pct,
                                        format!("{pct:.1}% of {sz} {spd} ETA {eta}"),
                                        Some(ov),
                                        Some(format!("{overall_label}Downloading {pct:.0}%")),
                                    );
                                }
                            } else if ln.contains("ERROR:") {
                                out_tail.push_str(&ln);
                                out_tail.push('\n');
                            }
                        }
                        None => break,
                    }
                }
            }
        }
        let exit_code = child.wait().await?;
        let stderr = err_task.await.unwrap_or_default();
        if exit_code == 0 && tmp_out.is_file() {
            if let Ok(info) = ffprobe_info(rt, &tmp_out).await {
                let streams = info.get("streams").and_then(|s| s.as_array()).map(|a| a.len()).unwrap_or(0);
                let dur = info
                    .get("format")
                    .and_then(|f| f.get("duration"))
                    .and_then(|d| d.as_f64().or_else(|| d.as_str().and_then(|s| s.parse::<f64>().ok())))
                    .unwrap_or(0.0);
                if streams >= 2 && dur > 1.0 {
                    crate::config::atomic_replace_file(&tmp_out, orig_mkv)?;
                    cleanup_tmp_dl_variants(parent_dir, &tmp_stem);
                    return Ok(false);
                }
            }
            let _ = fs::remove_file(&tmp_out);
            last_err = Some(anyhow::anyhow!("yt-dlp output failed ffprobe validation"));
            continue;
        }
        let combined = format!("{stderr}\n{out_tail}");
        let (kind, msg) = classify_ytdlp_error(&combined, !rt.yt_cookies_args.is_empty());
        if kind == "antibot" || kind == "cookie_err" {
            let _ = fs::remove_file(&tmp_out);
            cleanup_tmp_dl_variants(parent_dir, &tmp_stem);
            bail!("[{kind}] {msg}");
        }
        sink.warn(format!("yt-dlp attempt failed ([{kind}] {msg}), trying next client..."));
        last_err = Some(anyhow::anyhow!("[{kind}] {msg}"));
    }
    cleanup_tmp_dl_variants(parent_dir, &tmp_stem);
    let _ = fs::remove_file(&tmp_out);
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("yt-dlp failed for all clients")))
}

fn is_cancel_error(err: &anyhow::Error, cancel: Option<&Arc<AtomicBool>>) -> bool {
    cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false)
        || err.to_string().to_ascii_lowercase().contains("cancel")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_cancel_error_handles_case_and_flag() {
        let cap_err = anyhow::anyhow!("Cancelled by user");
        let low_err = anyhow::anyhow!("Download cancelled");
        let other_err = anyhow::anyhow!("network timeout");
        let flag_off = Arc::new(AtomicBool::new(false));
        let flag_on = Arc::new(AtomicBool::new(true));
        assert!(is_cancel_error(&cap_err, Some(&flag_off)));
        assert!(is_cancel_error(&low_err, None));
        assert!(!is_cancel_error(&other_err, Some(&flag_off)));
        assert!(is_cancel_error(&other_err, Some(&flag_on)));
    }

    #[test]
    fn classify_ytdlp_error_detects_kinds() {
        let (k1, _) = classify_ytdlp_error("ERROR: Sign in to confirm you're not a bot", false);
        assert_eq!(k1, "antibot");
        let (k2, _) = classify_ytdlp_error("ERROR: Could not copy Chrome cookie database", true);
        assert_eq!(k2, "cookie_err");
        let (k3, _) = classify_ytdlp_error("ERROR: Requested format is not available", false);
        assert_eq!(k3, "format_err");
        let (k4, _) = classify_ytdlp_error("ERROR: Temporary failure in name resolution", false);
        assert_eq!(k4, "offline");
        let (k5, _) = classify_ytdlp_error("ERROR: Something completely weird", false);
        assert_eq!(k5, "other");
    }

    #[test]
    fn valid_segment_magic_bytes() {
        let mut webm = vec![0x1a, 0x45, 0xdf, 0xa3];
        webm.resize(64, 0);
        assert!(is_valid_segment_bytes(&webm, Some(true)));
        assert!(!is_valid_segment_bytes(&webm, Some(false)));

        let mut mp4 = vec![0u8; 64];
        mp4[4..8].copy_from_slice(b"ftyp");
        assert!(is_valid_segment_bytes(&mp4, Some(false)));
        assert!(!is_valid_segment_bytes(&mp4, Some(true)));

        assert!(!is_valid_segment_bytes(&[0u8; 10], None));
    }
}
