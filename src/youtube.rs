use crate::config::{normalize_route_mode, ResolvedRuntime};
use crate::events::EventSink;
use crate::media::{extract_video_id, ffprobe_info, fmt_hms, sanitize_filename, temp_output_path};
use crate::proc_job::{new_hidden_command, run_cmd_capture, run_cmd_checked, JobGuard};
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
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::Semaphore;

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

pub async fn get_ytdlp_metadata(
    rt: &ResolvedRuntime,
    url: &str,
    client_args: &str,
    live_from_start: bool,
    route_mode: &str,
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
    if let Some(ref js) = rt.js_runtime {
        args.push("--js-runtimes".to_string());
        args.push(js.clone());
        args.push("--remote-components".to_string());
        args.push("ejs:github".to_string());
    }
    if !rt.yt_cookies_args.is_empty() {
        args.extend(rt.yt_cookies_args.clone());
    }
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
    let needle = format!("[{video_id}]");
    let Ok(entries) = fs::read_dir(downloads_dir) else {
        return out;
    };
    for ent in entries.flatten() {
        let p = ent.path();
        if !p.is_dir() {
            continue;
        }
        let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
        let matches = name.contains(&needle) || {
            p.join("manifest.json")
                .is_file()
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
    let clients = if !rt.yt_cookies_args.is_empty() {
        LIVE_COOKIE_CLIENT_ROTATION
    } else {
        LIVE_CLIENT_ROTATION
    };
    let mut last_err = None;
    for &c_arg in clients {
        match get_ytdlp_metadata(rt, url, c_arg, true, route_mode, cancel).await {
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
) -> Result<u64> {
    if dest.is_file() && ledger.verify_file(ledger_key, dest) {
        return Ok(fs::metadata(dest).map(|m| m.len()).unwrap_or(0));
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
                if st == 200 {
                    if let Ok(bytes) = resp.bytes().await {
                        if is_valid_segment_bytes(&bytes, expect_webm) {
                            let tmp = temp_output_path(dest);
                            fs::write(&tmp, &bytes)?;
                            if dest.exists() {
                                let _ = fs::remove_file(dest);
                            }
                            fs::rename(&tmp, dest)?;
                            ledger.record(ledger_key, &bytes);
                            return Ok(bytes.len() as u64);
                        }
                        last_err = format!("invalid segment bytes (len={})", bytes.len());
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
    cancel: Option<&AtomicBool>,
) -> Result<()> {
    let eff_route = normalize_route_mode(route_mode);
    let (_meta, v_fmt, a_fmt) = pick_live_dash_formats(rt, url, max_height, &eff_route, cancel).await?;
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
    if sq_end <= sq_start {
        bail!("Invalid LIVE segment range sq={sq_start}..{sq_end}");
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
    let total_segs = (sq_end - sq_start) * 2;
    let done_segs = Arc::new(AtomicU64::new(0));
    let sem = Arc::new(Semaphore::new(workers.max(1).min(24) as usize));
    let cancel_arc = cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false);
    if cancel_arc {
        bail!("Download cancelled");
    }

    sink.info(format!(
        "Downloading LIVE DASH segments sq={sq_start}..{sq_end} ({} total, workers={})",
        total_segs,
        workers.max(1).min(24)
    ));
    let mut tasks = Vec::with_capacity(total_segs as usize);
    for sq in sq_start..sq_end {
        for (is_video, dir, u, exp_w, ext) in [
            (true, &v_dir, &v_url, v_expect_webm, v_ext),
            (false, &a_dir, &a_url, a_expect_webm, a_ext),
        ] {
            let sem_c = sem.clone();
            let cli = client.clone();
            let base_u = u.clone();
            let dest = dir.join(format!("seg_{sq:06}.{ext}"));
            let ldg = ledger.clone();
            let key = format!("{}_{sq}", if is_video { "v" } else { "a" });
            let done_c = done_segs.clone();
            let sink_c = sink.clone();
            tasks.push(tokio::spawn(async move {
                let _permit = sem_c.acquire().await.unwrap();
                let res = download_segment_with_retry(&cli, &base_u, sq, exp_w, &dest, &ldg, &key, None).await?;
                let d = done_c.fetch_add(1, Ordering::Relaxed) + 1;
                if d % 10 == 0 || d == total_segs {
                    let pct = (d as f64 * 100.0) / (total_segs.max(1) as f64);
                    sink_c.progress("download", pct, format!("LIVE DASH {d}/{total_segs} segments"), None, None);
                }
                Ok::<u64, anyhow::Error>(res)
            }));
        }
    }
    for t in tasks {
        t.await??;
    }

    let v_raw = cache_dir.join(format!("joined_v.{v_ext}"));
    let a_raw = cache_dir.join(format!("joined_a.{a_ext}"));
    {
        let mut vf = File::create(&v_raw)?;
        let mut af = File::create(&a_raw)?;
        for sq in sq_start..sq_end {
            let vp = v_dir.join(format!("seg_{sq:06}.{v_ext}"));
            let ap = a_dir.join(format!("seg_{sq:06}.{a_ext}"));
            vf.write_all(&fs::read(vp)?)?;
            af.write_all(&fs::read(ap)?)?;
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
        "-movflags".to_string(),
        "+faststart".to_string(),
        tmp_mkv.to_string_lossy().to_string(),
    ];
    if let Err(err) = run_cmd_checked(ffmpeg, &mux_args, Duration::from_secs(3600), cancel, false).await {
        let _ = fs::remove_file(&tmp_mkv);
        return Err(err);
    }
    if orig_mkv.exists() {
        let _ = fs::remove_file(orig_mkv);
    }
    fs::rename(&tmp_mkv, orig_mkv)?;
    if !keep_cache {
        let _ = fs::remove_dir_all(cache_dir);
    }
    Ok(())
}

pub async fn download_vod_to_orig(
    rt: &ResolvedRuntime,
    url: &str,
    max_height: u32,
    start_sec: f64,
    end_sec: Option<f64>,
    orig_mkv: &Path,
    route_mode: &str,
    sink: &EventSink,
    stage_base_pct: f64,
    stage_span_pct: f64,
    overall_label: &str,
    cancel: Option<&AtomicBool>,
) -> Result<()> {
    if let Some(e) = end_sec {
        if e <= start_sec {
            bail!("Invalid VOD range: end ({e:.1}s) <= start ({start_sec:.1}s)");
        }
    }
    let yt_bin = rt.yt_dlp.as_ref().context("yt-dlp not found")?;
    let eff_route = normalize_route_mode(route_mode);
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

    let tmp_out = orig_mkv.with_file_name(format!("_dl_{}.mkv", sanitize_filename(orig_mkv.file_stem().and_then(|n| n.to_str()).unwrap_or("orig"), 32)));
    let mut last_err = None;

    for yt_client in clients {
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
            url.to_string(),
        ]);

        sink.info(format!(
            "Running yt-dlp (quality<={max_height}p, client={})",
            if yt_client.is_empty() { "default" } else { yt_client }
        ));
        let mut cmd = new_hidden_command(yt_bin, false);
        cmd.args(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .stdin(Stdio::null())
            .kill_on_drop(true);
        let mut child = cmd.spawn().with_context(|| format!("spawn {}", yt_bin.display()))?;
        let job = JobGuard::new();
        if let Some(ref j) = job {
            j.assign_child(&child);
        }
        let stdout_pipe = child.stdout.take().context("yt-dlp stdout")?;
        let stderr_pipe = child.stderr.take().context("yt-dlp stderr")?;

        let err_task = tokio::spawn(async move {
            let mut r = BufReader::new(stderr_pipe).lines();
            let mut out = String::new();
            while let Ok(Some(ln)) = r.next_line().await {
                out.push_str(&ln);
                out.push('\n');
            }
            out
        });

        let mut reader = BufReader::new(stdout_pipe).lines();
        let mut last_emit = Instant::now() - Duration::from_secs(2);
        let mut out_tail = String::new();
        while let Ok(Some(ln)) = reader.next_line().await {
            if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                if let Some(ref j) = job {
                    j.terminate();
                }
                let _ = child.kill().await;
                bail!("Download cancelled");
            }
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
        let status = child.wait().await?;
        let stderr = err_task.await.unwrap_or_default();
        if status.success() && tmp_out.is_file() {
            if orig_mkv.exists() {
                let _ = fs::remove_file(orig_mkv);
            }
            fs::rename(&tmp_out, orig_mkv)?;
            return Ok(());
        }
        let combined = format!("{stderr}\n{out_tail}");
        let (kind, msg) = classify_ytdlp_error(&combined, !rt.yt_cookies_args.is_empty());
        if kind == "antibot" || kind == "cookie_err" {
            let _ = fs::remove_file(&tmp_out);
            bail!("[{kind}] {msg}");
        }
        sink.warn(format!("yt-dlp attempt failed ([{kind}] {msg}), trying next client..."));
        last_err = Some(anyhow::anyhow!("[{kind}] {msg}"));
    }
    let _ = fs::remove_file(&tmp_out);
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("yt-dlp failed for all clients")))
}

#[cfg(test)]
mod tests {
    use super::*;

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
