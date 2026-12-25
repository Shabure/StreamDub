use crate::config::{
    free_disk_gb, require_tools, resolve_safe_child, ResolvedRuntime,
};
use crate::events::EventSink;
use crate::media::{
    compute_chunk_spans, extract_video_id, format_date_prefix, format_part_label, get_duration,
    merge_mkvs, mix_adaptive_audio, mux_dual_track_mkv, parse_time_sec,
    probe_media_valid, probe_merge_signatures, sanitize_filename, slice_audio_stub,
    strip_part_suffix, validate_mp3_file, write_xspf_playlist, ChunkSpan,
};
use crate::proc_job::run_cmd_checked;
use crate::upload_vot::{run_vot_download, upload_stub_auto};
use crate::vod_engine::{
    cleanup_raw_av_files, compute_disk_plan, compute_disk_plan_live,
    compute_effective_raw_duration, compute_raw_audio_sync, evaluate_merge_readiness,
    load_raw_meta, orig_sources_mtime, pick_compact_vod_formats, preload_vod_dash_audio,
    resolve_pipeline_route_mode, resolve_workdir_media, validate_raw_av_workdir, RawAudioSync,
    TailPreloadHandle,
};
use crate::youtube::{
    download_live_dash_range, download_vod_to_orig, existing_covers_block, extract_stream_date,
    get_ytdlp_metadata, probe_source,
};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

fn normalize_path_key(p: &Path) -> String {
    let s = p.to_string_lossy().replace('\\', "/");
    s.trim_end_matches('/').to_ascii_lowercase()
}

fn predub_urls_path(work_dir: &Path) -> PathBuf {
    work_dir.join("upload_to_cloud").join("_predub_urls.json")
}

fn load_predub_urls(work_dir: &Path) -> BTreeMap<u32, String> {
    let p = predub_urls_path(work_dir);
    fs::read_to_string(&p)
        .ok()
        .and_then(|s| serde_json::from_str::<BTreeMap<u32, String>>(&s).ok())
        .unwrap_or_default()
}

fn save_predub_url(work_dir: &Path, chunk_idx: u32, url: &str) {
    let mut map = load_predub_urls(work_dir);
    map.insert(chunk_idx, url.to_string());
    let p = predub_urls_path(work_dir);
    if let Some(parent) = p.parent() {
        let _ = fs::create_dir_all(parent);
    }
    if let Ok(raw) = serde_json::to_string_pretty(&map) {
        let tmp = crate::media::temp_output_path(&p);
        if fs::write(&tmp, raw.as_bytes()).is_ok() {
            let _ = crate::config::atomic_replace_file(&tmp, &p);
        }
    }
}

struct PreDubAudioCleanup(Option<PathBuf>);

impl Drop for PreDubAudioCleanup {
    fn drop(&mut self) {
        if let Some(ref p) = self.0 {
            if p.file_name().and_then(|n| n.to_str()) == Some("_predub_audio.m4a") {
                let _ = fs::remove_file(p);
            }
        }
    }
}

struct PreDubHandleGuard(
    Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<HashSet<u32>>>>>,
    bool,
);

impl Drop for PreDubHandleGuard {
    fn drop(&mut self) {
        if !self.1 {
            if let Ok(mut slot) = self.0.lock() {
                if let Some(h) = slot.take() {
                    h.abort();
                }
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestChunk {
    pub index: u32,
    pub stub_file: String,
    pub start_sec: f64,
    pub stub_duration_sec: f64,
    pub duration_sec: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uploaded_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub manifest_version: u32,
    pub video_url: String,
    pub video_id: String,
    pub title: String,
    #[serde(default)]
    pub stream_date: String,
    #[serde(default)]
    pub range_label: String,
    #[serde(default)]
    pub range_start_sec: f64,
    #[serde(default)]
    pub range_end_sec: Option<f64>,
    #[serde(default)]
    pub is_full: bool,
    #[serde(default)]
    pub max_height: Option<u32>,
    pub chunk_sec: u32,
    pub orig_duration_sec: f64,
    #[serde(default)]
    pub raw_mode: bool,
    pub orig_file: String,
    #[serde(default)]
    pub orig_abs_path: Option<String>,
    pub chunks: Vec<ManifestChunk>,
}

pub fn save_manifest_atomic(work_dir: &Path, manifest: &Manifest) -> Result<PathBuf> {
    let manifest_path = work_dir.join("manifest.json");
    let ns = std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp = work_dir.join(format!(".manifest.{}.{ns}.tmp", std::process::id()));
    let payload = serde_json::to_string_pretty(manifest)? + "\n";
    fs::write(&tmp, payload.as_bytes())?;
    crate::config::atomic_replace_file(&tmp, &manifest_path)?;
    Ok(manifest_path)
}

pub fn load_manifest(work_dir: &Path) -> Result<Manifest> {
    let p = work_dir.join("manifest.json");
    let raw = fs::read_to_string(&p).with_context(|| format!("read {}", p.display()))?;
    let m: Manifest = serde_json::from_str(&raw).with_context(|| format!("parse {}", p.display()))?;
    Ok(m)
}

fn file_mtime_sec(path: &Path) -> u64 {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|mt| mt.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub async fn create_cloud_stubs_and_manifest(
    rt: &ResolvedRuntime,
    work_dir: &Path,
    orig_audio_media: &Path,
    orig_file_name: &str,
    raw_mode: bool,
    video_url: &str,
    video_id: &str,
    title: &str,
    range_label: &str,
    stream_date: &str,
    range_start_sec: f64,
    range_end_sec: Option<f64>,
    is_full: bool,
    max_height: Option<u32>,
    chunk_sec: u32,
    orig_abs_path: Option<String>,
    force: bool,
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Result<PathBuf> {
    let sync = if raw_mode {
        load_raw_meta(work_dir).as_ref().map(compute_raw_audio_sync).unwrap_or_default()
    } else {
        RawAudioSync::default()
    };
    let raw_dur = get_duration(rt, orig_audio_media).await?;
    let total_dur = if raw_mode {
        compute_effective_raw_duration(raw_dur, sync)
    } else {
        raw_dur
    };
    let spans = compute_chunk_spans(total_dur, chunk_sec);
    if spans.is_empty() {
        bail!("Zero media duration ({total_dur:.2}s) for {}", orig_audio_media.display());
    }

    let cloud_dir = work_dir.join("upload_to_cloud");
    fs::create_dir_all(&cloud_dir)?;

    let manifest_path = work_dir.join("manifest.json");
    if !force && manifest_path.is_file() {
        if let Ok(old) = load_manifest(work_dir) {
            if old.chunk_sec == chunk_sec
                && old.raw_mode == raw_mode
                && (old.orig_duration_sec - total_dur).abs() < 5.0
                && old.chunks.len() == spans.len()
                && old.chunks.iter().zip(spans.iter()).all(|(ch, sp)| {
                    (ch.start_sec - sp.start_sec).abs() < 0.5
                        && resolve_safe_child(work_dir, &ch.stub_file, "stub.mp4")
                            .ok()
                            .and_then(|p| fs::metadata(p).ok())
                            .map(|m| m.len() > 10_000)
                            .unwrap_or(false)
                })
            {
                sink.info(format!("[Reuse] Found {} valid cloud stubs in upload_to_cloud/", old.chunks.len()));
                sink.progress("slice", 100.0, format!("Reused {} cloud stubs", old.chunks.len()), None, None);
                return Ok(manifest_path);
            }
        }
    }

    let mut chunks = Vec::with_capacity(spans.len());
    sink.info(format!("[Slice] Creating {} stub(s) (chunk_sec={chunk_sec})...", spans.len()));
    for (i, sp) in spans.iter().enumerate() {
        if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
            bail!("Slicing cancelled");
        }
        let stub_name = format!("dub_src_{:02}.mp4", sp.index);
        let stub_path = cloud_dir.join(&stub_name);
        sink.progress(
            "slice",
            (100.0 * i as f64) / (spans.len() as f64),
            format!("Encoding stub {}/{} ({:.1}s)...", i + 1, spans.len(), sp.stub_duration_sec),
            None,
            None,
        );
        slice_audio_stub(
            rt,
            orig_audio_media,
            sync.a_seek + sp.start_sec,
            sp.stub_duration_sec,
            sync.a_delay,
            &stub_path,
            cancel,
        )
        .await?;
        let mb = fs::metadata(&stub_path).map(|m| m.len() as f64 / (1024.0 * 1024.0)).unwrap_or(0.0);
        sink.info(format!("  -> {stub_name}: {:.1}s (align {:.1}s, {mb:.1} MB)", sp.stub_duration_sec, sp.duration_sec));
        chunks.push(ManifestChunk {
            index: sp.index,
            stub_file: format!("upload_to_cloud/{stub_name}"),
            start_sec: sp.start_sec,
            stub_duration_sec: sp.stub_duration_sec,
            duration_sec: sp.duration_sec,
            uploaded_url: None,
        });
    }

    let manifest = Manifest {
        manifest_version: 2,
        video_url: video_url.to_string(),
        video_id: video_id.to_string(),
        title: title.to_string(),
        stream_date: stream_date.to_string(),
        range_label: range_label.to_string(),
        range_start_sec,
        range_end_sec,
        is_full,
        max_height,
        chunk_sec,
        orig_duration_sec: total_dur,
        raw_mode,
        orig_file: orig_file_name.to_string(),
        orig_abs_path,
        chunks,
    };
    let saved = save_manifest_atomic(work_dir, &manifest)?;
    sink.progress("slice", 100.0, format!("Created {} cloud stub(s)", manifest.chunks.len()), None, None);
    Ok(saved)
}

pub async fn prep_local_workdir(
    rt: &ResolvedRuntime,
    src_file: &Path,
    chunk_sec: u32,
    explicit_workdir: Option<&Path>,
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Result<PathBuf> {
    prep_local_workdir_range(rt, src_file, 0.0, None, chunk_sec, explicit_workdir, sink, cancel).await
}

pub async fn prep_local_workdir_range(
    rt: &ResolvedRuntime,
    src_file: &Path,
    start_sec: f64,
    end_sec: Option<f64>,
    chunk_sec: u32,
    explicit_workdir: Option<&Path>,
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Result<PathBuf> {
    require_tools(rt, &["ffmpeg", "ffprobe"])?;
    let src = src_file
        .canonicalize()
        .with_context(|| format!("file not found: {}", src_file.display()))?;
    let stem = src.file_stem().and_then(|n| n.to_str()).unwrap_or("local");
    let safe_stem = sanitize_filename(stem, 64);
    let need_trim = start_sec > 0.5 || end_sec.is_some();
    let range_label = if need_trim {
        format_part_label(start_sec, end_sec, chunk_sec, false, None, 0.0)
    } else {
        "local".to_string()
    };
    let work_dir = match explicit_workdir {
        Some(w) => w.to_path_buf(),
        None if need_trim => rt.downloads_dir.join(format!("local_{safe_stem}_{range_label}")),
        None => rt.downloads_dir.join(format!("local_{safe_stem}")),
    };
    fs::create_dir_all(&work_dir)?;

    let (orig_media, orig_file_name, orig_abs) = if need_trim {
        let trimmed_mkv = work_dir.join("orig.mkv");
        if probe_media_valid(rt, &trimmed_mkv, 2).await <= 1.0 {
            let ffmpeg = rt.ffmpeg.as_ref().context("ffmpeg not found")?;
            let tmp = crate::media::temp_output_path(&trimmed_mkv);
            let mut args = vec![
                "-y".to_string(),
                "-hide_banner".to_string(),
                "-loglevel".to_string(),
                "warning".to_string(),
            ];
            if start_sec > 0.5 {
                args.push("-ss".to_string());
                args.push(format!("{start_sec:.3}"));
            }
            args.push("-i".to_string());
            args.push(src.to_string_lossy().to_string());
            if let Some(e) = end_sec {
                let d = (e - start_sec).max(0.5);
                args.push("-t".to_string());
                args.push(format!("{d:.3}"));
            }
            args.extend([
                "-c".to_string(),
                "copy".to_string(),
                "-avoid_negative_ts".to_string(),
                "make_zero".to_string(),
                tmp.to_string_lossy().to_string(),
            ]);
            if let Err(err) = run_cmd_checked(ffmpeg, &args, Duration::from_secs(3600), cancel, false).await {
                let _ = fs::remove_file(&tmp);
                return Err(err);
            }
            crate::config::atomic_replace_file(&tmp, &trimmed_mkv)?;
        }
        (trimmed_mkv, "orig.mkv".to_string(), None)
    } else {
        let fname = src.file_name().and_then(|n| n.to_str()).unwrap_or("video.mkv").to_string();
        let dest_orig = work_dir.join(&fname);
        let chosen = if dest_orig.exists() {
            dest_orig
        } else if fs::hard_link(&src, &dest_orig).is_ok() {
            dest_orig
        } else {
            src.clone()
        };
        (chosen, fname, Some(src.to_string_lossy().to_string()))
    };

    create_cloud_stubs_and_manifest(
        rt,
        &work_dir,
        &orig_media,
        &orig_file_name,
        false,
        "local",
        stem,
        stem,
        &range_label,
        "",
        start_sec,
        end_sec,
        !need_trim,
        None,
        chunk_sec,
        orig_abs,
        false,
        sink,
        cancel,
    )
    .await?;

    Ok(work_dir)
}

struct TaskAbortGuard {
    handles: Vec<tokio::task::JoinHandle<Result<PathBuf>>>,
    preloads: Arc<std::sync::Mutex<HashMap<String, TailPreloadHandle>>>,
    predubs: Vec<tokio::task::JoinHandle<HashSet<u32>>>,
}

impl TaskAbortGuard {
    fn new() -> Self {
        Self {
            handles: Vec::new(),
            preloads: Arc::new(std::sync::Mutex::new(HashMap::new())),
            predubs: Vec::new(),
        }
    }
}

impl Drop for TaskAbortGuard {
    fn drop(&mut self) {
        for h in self.handles.drain(..) {
            h.abort();
        }
        if let Ok(mut map) = self.preloads.lock() {
            for (_, p) in map.drain() {
                p.handle.abort();
            }
        }
        for d in self.predubs.drain(..) {
            d.abort();
        }
    }
}

#[derive(Clone)]
struct PreDubContext {
    token: String,
    src_lang: String,
    dst_lang: String,
    retranslate: bool,
    vot_sem: Arc<Semaphore>,
}

fn should_reuse_dub_chunk(
    retranslate: bool,
    freshly_dubbed: Option<&HashSet<u32>>,
    ch_index: u32,
    mp3_valid: bool,
) -> bool {
    mp3_valid && (!retranslate || freshly_dubbed.map(|s| s.contains(&ch_index)).unwrap_or(false))
}

fn should_schedule_tail_preload(
    is_local: bool,
    force_redownload: bool,
    has_next_part: bool,
    next_reusable: bool,
) -> bool {
    !is_local && !force_redownload && has_next_part && !next_reusable
}

async fn run_intrapart_predub(
    rt: ResolvedRuntime,
    work_dir: PathBuf,
    audio_path: PathBuf,
    a_seek: f64,
    a_delay: f64,
    trim_dur: f64,
    chunk_sec: u32,
    pctx: PreDubContext,
    sink: EventSink,
    cancel: Option<Arc<AtomicBool>>,
    local_cancel: Arc<AtomicBool>,
) -> HashSet<u32> {
    let mut translated = HashSet::new();
    let _cleanup = PreDubAudioCleanup(Some(audio_path.clone()));
    let is_cancelled = || {
        local_cancel.load(Ordering::Relaxed)
            || cancel.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false)
    };
    let raw_dur = match get_duration(&rt, &audio_path).await {
        Ok(d) if d > 1.0 => d,
        _ => return translated,
    };
    let sync = RawAudioSync {
        a_seek,
        a_delay,
        trim_dur: if trim_dur > 0.5 { Some(trim_dur) } else { None },
    };
    let total_dur = compute_effective_raw_duration(raw_dur, sync);
    let spans = compute_chunk_spans(total_dur, chunk_sec);
    if spans.is_empty() {
        return translated;
    }
    let cloud_dir = work_dir.join("upload_to_cloud");
    let dub_dir = work_dir.join("dub_parts");
    let _ = fs::create_dir_all(&cloud_dir);
    let _ = fs::create_dir_all(&dub_dir);
    let cached_urls = load_predub_urls(&work_dir);
    for sp in spans {
        if is_cancelled() {
            return translated;
        }
        let mp3_out = dub_dir.join(format!("dub_part_{:02}.mp3", sp.index));
        if !pctx.retranslate && validate_mp3_file(&rt, &mp3_out).await {
            continue;
        }
        let stub = cloud_dir.join(format!("dub_src_{:02}.mp4", sp.index));
        let stub_ok = stub.is_file() && fs::metadata(&stub).map(|m| m.len() > 10_000).unwrap_or(false);
        if !stub_ok {
            if let Err(e) = slice_audio_stub(
                &rt,
                &audio_path,
                a_seek + sp.start_sec,
                sp.stub_duration_sec,
                a_delay,
                &stub,
                cancel.as_deref(),
            )
            .await
            {
                sink.warn(format!("[O3 PreDub] slice failed: {e}"));
                return translated;
            }
        }
        if is_cancelled() {
            return translated;
        }
        let existing_url = cached_urls.get(&sp.index).map(|s| s.as_str()).unwrap_or("");
        let url = match upload_stub_auto(
            &stub,
            existing_url,
            &sink,
            &format!("[O3 PreDub] Chunk {}: ", sp.index),
            0.0,
            0.0,
            cancel.clone(),
        )
        .await
        {
            Ok(u) => u,
            Err(e) => {
                sink.warn(format!("[O3 PreDub] upload chunk {} failed (will retry in dub phase): {e}", sp.index));
                continue;
            }
        };
        if is_cancelled() {
            return translated;
        }
        save_predub_url(&work_dir, sp.index, &url);
        let Ok(_permit) = pctx.vot_sem.acquire().await else {
            break;
        };
        if is_cancelled() {
            return translated;
        }
        let stem = format!("dub_part_{:02}", sp.index);
        if run_vot_download(
            &rt,
            &url,
            &dub_dir,
            &stem,
            pctx.token.trim(),
            &pctx.src_lang,
            &pctx.dst_lang,
            &sink,
            None,
            &format!("[O3 PreDub] VOT chunk {}", sp.index),
            cancel.as_deref(),
        )
        .await
        .is_ok()
        {
            translated.insert(sp.index);
        }
    }
    translated
}

async fn check_reuse_valid(
    rt: &ResolvedRuntime,
    work_dir: &Path,
    max_height: u32,
    start_sec: f64,
    end_sec: Option<f64>,
    expected_dur: f64,
) -> Option<(bool, PathBuf, String)> {
    let min_dur = if expected_dur > 5.0 { expected_dur * 0.85 } else { 1.0 };
    let manifest_path = work_dir.join("manifest.json");
    if manifest_path.is_file() {
        if !existing_covers_block(work_dir, start_sec, end_sec) {
            return None;
        }
        if let Some((_vp, ap, _dur)) = validate_raw_av_workdir(rt, work_dir, min_dur, max_height).await {
            return Some((true, ap, "raw_video".to_string()));
        }
        let orig_mkv = work_dir.join("orig.mkv");
        let dur = probe_media_valid(rt, &orig_mkv, 2).await;
        if dur <= min_dur {
            return None;
        }
        if max_height > 0 {
            if let Ok(m) = load_manifest(work_dir) {
                if let Some(mh) = m.max_height {
                    if mh > 0 && mh < max_height.saturating_sub(80) {
                        return None;
                    }
                }
            }
        }
        return Some((false, orig_mkv, "orig.mkv".to_string()));
    }
    // No manifest.json: only reuse orig.mkv for full downloads after probing duration + video height.
    if start_sec <= 0.5 && end_sec.is_none() {
        let orig_mkv = work_dir.join("orig.mkv");
        if orig_mkv.is_file() {
            if let Ok(info) = crate::media::ffprobe_info(rt, &orig_mkv).await {
                let dur = info
                    .get("format")
                    .and_then(|f| f.get("duration"))
                    .and_then(|d| d.as_f64().or_else(|| d.as_str().and_then(|s| s.parse::<f64>().ok())))
                    .unwrap_or(0.0);
                let vh = info
                    .get("streams")
                    .and_then(|s| s.as_array())
                    .and_then(|arr| {
                        arr.iter()
                            .find(|x| x.get("codec_type").and_then(|t| t.as_str()) == Some("video"))
                            .and_then(|v| v.get("height").and_then(|h| h.as_u64()))
                    })
                    .unwrap_or(0) as u32;
                let height_ok = max_height == 0 || vh == 0 || vh >= max_height.saturating_sub(80);
                if dur > min_dur && height_ok {
                    return Some((false, orig_mkv, "orig.mkv".to_string()));
                }
            }
        }
    }
    None
}

pub async fn download_range_workdir(
    rt: &ResolvedRuntime,
    url: &str,
    max_height: u32,
    start_sec: f64,
    end_sec: Option<f64>,
    chunk_sec: u32,
    workers: u32,
    explicit_workdir: Option<&Path>,
    keep_cache: bool,
    force: bool,
    route_mode: &str,
    direct_raw_mode: bool,
    part_num: Option<u32>,
    sink: &EventSink,
    stage_base_pct: f64,
    stage_span_pct: f64,
    overall_label: &str,
    cancel: Option<Arc<AtomicBool>>,
) -> Result<PathBuf> {
    let (wd, predub_opt) = download_range_workdir_o3(
        rt,
        url,
        None,
        max_height,
        start_sec,
        end_sec,
        chunk_sec,
        workers,
        explicit_workdir,
        keep_cache,
        force,
        route_mode,
        direct_raw_mode,
        part_num,
        sink,
        stage_base_pct,
        stage_span_pct,
        overall_label,
        cancel,
        None,
        None,
    )
    .await?;
    if let Some(h) = predub_opt {
        let _ = h.await;
    }
    Ok(wd)
}

async fn download_range_workdir_o3(
    rt: &ResolvedRuntime,
    url: &str,
    meta_hint: Option<Value>,
    max_height: u32,
    start_sec: f64,
    end_sec: Option<f64>,
    chunk_sec: u32,
    workers: u32,
    explicit_workdir: Option<&Path>,
    keep_cache: bool,
    force: bool,
    route_mode: &str,
    direct_raw_mode: bool,
    part_num: Option<u32>,
    sink: &EventSink,
    stage_base_pct: f64,
    stage_span_pct: f64,
    overall_label: &str,
    cancel: Option<Arc<AtomicBool>>,
    predub_ctx: Option<PreDubContext>,
    on_video_90pct: Option<Arc<dyn Fn() + Send + Sync>>,
) -> Result<(PathBuf, Option<tokio::task::JoinHandle<HashSet<u32>>>)> {
    require_tools(rt, &["yt_dlp", "ffmpeg", "ffprobe"])?;
    let meta = match meta_hint {
        Some(m) => m,
        None => {
            let has_cookies = !rt.yt_cookies_args.is_empty();
            let probe_client = if has_cookies {
                ""
            } else {
                "youtube:player_client=ios,web_safari,android_vr;formats=missing_pot"
            };
            get_ytdlp_metadata(rt, url, probe_client, false, route_mode, cancel.as_deref()).await?
        }
    };
    let vid = meta
        .get("id")
        .and_then(|x| x.as_str())
        .map(|s| s.to_string())
        .or_else(|| extract_video_id(url))
        .unwrap_or_else(|| "video".to_string());
    let title = meta.get("title").and_then(|x| x.as_str()).unwrap_or(&vid).to_string();
    let is_live = meta.get("is_live").and_then(|x| x.as_bool()).unwrap_or(false);
    let stream_date = extract_stream_date(&meta);
    let total_dur = meta.get("duration").and_then(|x| x.as_f64()).unwrap_or(0.0);
    let is_full = start_sec <= 0.5 && end_sec.is_none() && !is_live;
    let range_label = format_part_label(start_sec, end_sec, chunk_sec, is_full, part_num, total_dur);

    let eff_route = if route_mode.eq_ignore_ascii_case("auto") {
        let probe_url = pick_compact_vod_formats(&meta, max_height)
            .and_then(|(v, _)| v.get("url").and_then(|x| x.as_str()).map(|s| s.to_string()));
        resolve_pipeline_route_mode(route_mode, probe_url.as_deref(), sink).await
    } else {
        route_mode.to_string()
    };

    let work_dir = match explicit_workdir {
        Some(w) => w.to_path_buf(),
        None => {
            let folder_name = format!(
                "{}{} [{}]_{}",
                format_date_prefix(&stream_date),
                sanitize_filename(&title, 60),
                sanitize_filename(&vid, 32),
                sanitize_filename(&range_label, 32)
            );
            rt.downloads_dir.join(folder_name)
        }
    };
    fs::create_dir_all(&work_dir)?;
    let orig_mkv = work_dir.join("orig.mkv");

    let est_bytes: u64 = pick_compact_vod_formats(&meta, max_height)
        .map(|(v, a)| {
            v.get("filesize").and_then(|x| x.as_u64()).unwrap_or(0)
                + a.get("filesize").and_then(|x| x.as_u64()).unwrap_or(0)
        })
        .unwrap_or(0);
    if est_bytes > 0 {
        let free_gb = free_disk_gb(&work_dir);
        let dp = if is_live {
            compute_disk_plan_live(est_bytes, free_gb)
        } else {
            compute_disk_plan(est_bytes, direct_raw_mode, false, free_gb)
        };
        if let Some(ref w) = dp.warning {
            sink.warn(format!("[O6 DiskPlan] {w}"));
        } else {
            sink.info(format!(
                "[O6 DiskPlan] est={:.1} GB, need={:.1} GB, free={:.1} GB (raw={direct_raw_mode}, live={is_live})",
                dp.estimated_download_gb, dp.required_gb, dp.free_gb
            ));
        }
    }

    let expected_dur = match end_sec {
        Some(e) => (e - start_sec).max(0.0),
        None if total_dur > 0.0 => (total_dur - start_sec).max(0.0),
        None => 0.0,
    };

    let reuse = if force {
        None
    } else {
        check_reuse_valid(rt, &work_dir, max_height, start_sec, end_sec, expected_dur).await
    };

    let predub_handle: Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<HashSet<u32>>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let mut predub_guard = PreDubHandleGuard(predub_handle.clone(), false);
    let predub_cancel = Arc::new(AtomicBool::new(false));
    let predub_started = Arc::new(AtomicBool::new(false));

    let (raw_mode_used, audio_for_stubs, orig_file_name) = if let Some((rm, ap, ofn)) = reuse {
        sink.info(format!("[Reuse] Valid existing media in {} (raw_mode={rm})", work_dir.display()));
        (rm, ap, ofn)
    } else if is_live {
        if force {
            let _ = fs::remove_file(predub_urls_path(&work_dir));
        }
        let cache_dir = work_dir.join("_dash_cache");
        download_live_dash_range(
            rt,
            url,
            max_height,
            start_sec,
            end_sec,
            &orig_mkv,
            &cache_dir,
            workers,
            keep_cache,
            force,
            &eff_route,
            sink,
            cancel.clone(),
        )
        .await?;
        (false, orig_mkv.clone(), "orig.mkv".to_string())
    } else {
        if force {
            let _ = fs::remove_file(predub_urls_path(&work_dir));
        }
        let on_audio_cb: Option<Arc<dyn Fn(PathBuf, f64, f64, f64) + Send + Sync>> = predub_ctx.map(|pctx| {
            let rt_c = rt.clone();
            let wd_c = work_dir.clone();
            let sink_c = sink.clone();
            let cancel_c = cancel.clone();
            let ph_c = predub_handle.clone();
            let pc_c = predub_cancel.clone();
            let ps_c = predub_started.clone();
            Arc::new(move |ap: PathBuf, a_seek: f64, a_delay: f64, trim_dur: f64| {
                if pc_c.load(Ordering::Acquire) {
                    return;
                }
                if let Ok(mut slot) = ph_c.lock() {
                    if slot.is_none() {
                        ps_c.store(true, Ordering::Release);
                        let h = tokio::spawn(run_intrapart_predub(
                            rt_c.clone(),
                            wd_c.clone(),
                            ap,
                            a_seek,
                            a_delay,
                            trim_dur,
                            chunk_sec,
                            pctx.clone(),
                            sink_c.clone(),
                            cancel_c.clone(),
                            pc_c.clone(),
                        ));
                        *slot = Some(h);
                    }
                }
            }) as Arc<dyn Fn(PathBuf, f64, f64, f64) + Send + Sync>
        });

        let on_dash_fallback: crate::youtube::AsyncDashFallbackFn = {
            let pc_c = predub_cancel.clone();
            let ph_c = predub_handle.clone();
            let ps_c = predub_started.clone();
            let wd_c = work_dir.clone();
            let sink_c = sink.clone();
            Arc::new(move || {
                let pc_c = pc_c.clone();
                let ph_c = ph_c.clone();
                let ps_c = ps_c.clone();
                let wd_c = wd_c.clone();
                let sink_c = sink_c.clone();
                Box::pin(async move {
                    pc_c.store(true, Ordering::SeqCst);
                    let taken = ph_c.lock().ok().and_then(|mut s| s.take());
                    if let Some(h) = taken {
                        h.abort();
                        let _ = h.await;
                    }
                    if ps_c.swap(false, Ordering::AcqRel) {
                        sink_c.info("[O3 PreDub] Aborting partial pre-dub artifacts after DASH fallback");
                        let remove_retry = |p: PathBuf| async move {
                            for attempt in 0..5 {
                                if !p.exists() {
                                    return;
                                }
                                if fs::remove_file(&p).is_ok() || !p.exists() {
                                    return;
                                }
                                if attempt < 4 {
                                    tokio::time::sleep(Duration::from_millis(50)).await;
                                }
                            }
                        };
                        remove_retry(wd_c.join("_predub_audio.m4a")).await;
                        remove_retry(predub_urls_path(&wd_c)).await;
                        for sub in ["upload_to_cloud", "dub_parts"] {
                            let d = wd_c.join(sub);
                            if let Ok(rd) = fs::read_dir(&d) {
                                let paths: Vec<PathBuf> = rd
                                    .flatten()
                                    .filter(|ent| {
                                        let name = ent.file_name().to_string_lossy().to_string();
                                        (sub == "upload_to_cloud" && name.starts_with("dub_src_"))
                                            || (sub == "dub_parts" && name.starts_with("dub_part_"))
                                    })
                                    .map(|ent| ent.path())
                                    .collect();
                                for p in paths {
                                    remove_retry(p).await;
                                }
                            }
                        }
                    }
                })
            })
        };

        let raw_used = download_vod_to_orig(
            rt,
            url,
            Some(&meta),
            max_height,
            start_sec,
            end_sec,
            &work_dir,
            &orig_mkv,
            direct_raw_mode,
            force,
            workers,
            &eff_route,
            sink,
            stage_base_pct,
            stage_span_pct * 0.85,
            overall_label,
            cancel.clone(),
            on_audio_cb,
            on_video_90pct,
            Some(on_dash_fallback),
        )
        .await?;
        if raw_used {
            let (_vp, ap) = resolve_workdir_media(&work_dir, true, "orig.mkv");
            (true, ap, "raw_video".to_string())
        } else {
            (false, orig_mkv.clone(), "orig.mkv".to_string())
        }
    };

    let has_predub = predub_handle.lock().ok().map(|s| s.is_some()).unwrap_or(false);
    // Keep predub_guard armed until manifest persistence succeeds so errors abort instead of detaching.
    if !has_predub {
        create_cloud_stubs_and_manifest(
            rt,
            &work_dir,
            &audio_for_stubs,
            &orig_file_name,
            raw_mode_used,
            url,
            &vid,
            &title,
            &range_label,
            &stream_date,
            start_sec,
            end_sec,
            is_full,
            Some(max_height),
            chunk_sec,
            None,
            force,
            sink,
            cancel.as_deref(),
        )
        .await?;
    } else {
        // Save manifest with exact post-sync duration so dub_workdir_with_locks matches run_intrapart_predub.
        let raw_dur_m = get_duration(rt, &audio_for_stubs).await.unwrap_or(expected_dur);
        let total_dur_m = if raw_mode_used {
            let sync = load_raw_meta(&work_dir).as_ref().map(compute_raw_audio_sync).unwrap_or_default();
            compute_effective_raw_duration(raw_dur_m, sync)
        } else {
            raw_dur_m
        };
        let spans = compute_chunk_spans(total_dur_m, chunk_sec);
        let chunks: Vec<ManifestChunk> = spans
            .iter()
            .map(|sp| ManifestChunk {
                index: sp.index,
                stub_file: format!("upload_to_cloud/dub_src_{:02}.mp4", sp.index),
                start_sec: sp.start_sec,
                stub_duration_sec: sp.stub_duration_sec,
                duration_sec: sp.duration_sec,
                uploaded_url: None,
            })
            .collect();
        let manifest = Manifest {
            manifest_version: 2,
            video_url: url.to_string(),
            video_id: vid,
            title,
            stream_date,
            range_label,
            range_start_sec: start_sec,
            range_end_sec: end_sec,
            is_full,
            max_height: Some(max_height),
            chunk_sec,
            orig_duration_sec: total_dur_m,
            raw_mode: raw_mode_used,
            orig_file: orig_file_name,
            orig_abs_path: None,
            chunks,
        };
        let _ = save_manifest_atomic(&work_dir, &manifest)?;
    }

    let pending_predub = predub_handle.lock().ok().and_then(|mut s| s.take());
    predub_guard.1 = true;
    Ok((work_dir, pending_predub))
}

#[derive(Debug, Clone)]
pub struct DubOptions {
    pub urls: Option<Vec<String>>,
    pub local_mp3s: Option<Vec<PathBuf>>,
    pub token: String,
    pub src_lang: String,
    pub dst_lang: String,
    pub no_lively: bool,
    pub retranslate: bool,
    pub delete_orig: bool,
    pub auto_upload: bool,
}

pub async fn dub_workdir(
    rt: &ResolvedRuntime,
    work_dir: &Path,
    opts: &DubOptions,
    sink: &EventSink,
    stage_base_pct: f64,
    stage_span_pct: f64,
    overall_label: &str,
    cancel: Option<Arc<AtomicBool>>,
) -> Result<PathBuf> {
    dub_workdir_with_locks(
        rt,
        work_dir,
        opts,
        sink,
        stage_base_pct,
        stage_span_pct,
        overall_label,
        cancel,
        None,
        None,
        None,
    )
    .await
}

pub async fn dub_workdir_with_locks(
    rt: &ResolvedRuntime,
    work_dir: &Path,
    opts: &DubOptions,
    sink: &EventSink,
    stage_base_pct: f64,
    stage_span_pct: f64,
    overall_label: &str,
    cancel: Option<Arc<AtomicBool>>,
    vot_sem: Option<Arc<Semaphore>>,
    nvme_lock: Option<Arc<AsyncMutex<()>>>,
    freshly_dubbed: Option<&HashSet<u32>>,
) -> Result<PathBuf> {
    if opts.local_mp3s.is_some() {
        require_tools(rt, &["ffmpeg", "ffprobe"])?;
    } else {
        require_tools(rt, &["ffmpeg", "ffprobe", "vot_cli"])?;
    }

    let mut manifest = load_manifest(work_dir)?;
    let (video_media, audio_media) = if manifest.raw_mode {
        resolve_workdir_media(work_dir, true, &manifest.orig_file)
    } else {
        let local_cand = resolve_safe_child(work_dir, &manifest.orig_file, "orig.mkv")?;
        if local_cand.is_file() {
            (local_cand.clone(), local_cand)
        } else if let Some(ref abs_p) = manifest.orig_abs_path {
            let p = PathBuf::from(abs_p);
            if p.is_file() {
                (p.clone(), p)
            } else {
                bail!("Original media file not found: {}", local_cand.display());
            }
        } else {
            bail!("Original media file not found: {}", local_cand.display());
        }
    };

    let dub_parts_dir = work_dir.join("dub_parts");
    fs::create_dir_all(&dub_parts_dir)?;
    let _ = fs::remove_file(work_dir.join("_predub_audio.m4a"));
    let predub_urls = load_predub_urls(work_dir);
    let effective_token = if opts.no_lively { "" } else { opts.token.trim() };

    let raw_sync = if manifest.raw_mode {
        load_raw_meta(work_dir)
            .as_ref()
            .map(compute_raw_audio_sync)
            .unwrap_or_default()
    } else {
        RawAudioSync::default()
    };

    let mut dub_pairs: Vec<(ChunkSpan, PathBuf)> = Vec::with_capacity(manifest.chunks.len());
    if let Some(ref mp3s) = opts.local_mp3s {
        if mp3s.len() != manifest.chunks.len() {
            bail!("Expected {} local mp3 file(s), got {}", manifest.chunks.len(), mp3s.len());
        }
        for (ch, mp3) in manifest.chunks.iter().zip(mp3s.iter()) {
            let sp = ChunkSpan {
                index: ch.index,
                start_sec: ch.start_sec,
                stub_duration_sec: ch.stub_duration_sec,
                duration_sec: ch.duration_sec,
            };
            let abs = mp3.canonicalize().unwrap_or_else(|_| mp3.clone());
            if !abs.is_file() {
                bail!("MP3 file not found: {}", mp3.display());
            }
            dub_pairs.push((sp, abs));
        }
    } else {
        let total_chunks = manifest.chunks.len();
        let mut resolved_urls: Vec<String> = opts.urls.clone().unwrap_or_default();
        if opts.auto_upload {
            resolved_urls.clear();
            for i in 0..total_chunks {
                if cancel.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                    bail!("Dub cancelled");
                }
                let ch_index = manifest.chunks[i].index;
                let cached_mp3 = dub_parts_dir.join(format!("dub_part_{ch_index:02}.mp3"));
                let mp3_valid = validate_mp3_file(rt, &cached_mp3).await;
                if should_reuse_dub_chunk(opts.retranslate, freshly_dubbed, ch_index, mp3_valid) {
                    resolved_urls.push(
                        manifest.chunks[i]
                            .uploaded_url
                            .clone()
                            .unwrap_or_else(|| "cached".to_string()),
                    );
                    continue;
                }
                let stub_path = resolve_safe_child(
                    work_dir,
                    &manifest.chunks[i].stub_file,
                    &format!("upload_to_cloud/dub_src_{ch_index:02}.mp4"),
                )?;
                let stub_ok = stub_path.is_file()
                    && fs::metadata(&stub_path).map(|m| m.len() > 10_000).unwrap_or(false);
                if !stub_ok {
                    if let Some(parent) = stub_path.parent() {
                        fs::create_dir_all(parent)?;
                    }
                    sink.info(format!(
                        "{overall_label}[Stub] Missing/incomplete {}, slicing on demand...",
                        stub_path.display()
                    ));
                    slice_audio_stub(
                        rt,
                        &audio_media,
                        raw_sync.a_seek + manifest.chunks[i].start_sec,
                        manifest.chunks[i].stub_duration_sec,
                        raw_sync.a_delay,
                        &stub_path,
                        cancel.as_deref(),
                    )
                    .await?;
                }
                let cached_u = manifest.chunks[i]
                    .uploaded_url
                    .clone()
                    .or_else(|| predub_urls.get(&ch_index).cloned())
                    .unwrap_or_default();
                let u_base = stage_base_pct + stage_span_pct * 0.30 * (i as f64 / total_chunks.max(1) as f64);
                let u_span = stage_span_pct * 0.30 / total_chunks.max(1) as f64;
                let uploaded = upload_stub_auto(
                    &stub_path,
                    &cached_u,
                    sink,
                    &format!("{overall_label}Chunk {}/{total_chunks}: ", i + 1),
                    u_base,
                    u_span,
                    cancel.clone(),
                )
                .await?;
                manifest.chunks[i].uploaded_url = Some(uploaded.clone());
                save_manifest_atomic(work_dir, &manifest)?;
                resolved_urls.push(uploaded);
            }
        }
        if resolved_urls.len() != total_chunks {
            bail!("Expected {total_chunks} cloud URL(s), got {}", resolved_urls.len());
        }
        for (i, (ch, url)) in manifest.chunks.iter().zip(resolved_urls.iter()).enumerate() {
            if cancel.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                bail!("Dub cancelled");
            }
            let stem = format!("dub_part_{:02}", ch.index);
            let cached_mp3 = dub_parts_dir.join(format!("{stem}.mp3"));
            let mp3_valid = validate_mp3_file(rt, &cached_mp3).await;
            let mp3_path = if should_reuse_dub_chunk(opts.retranslate, freshly_dubbed, ch.index, mp3_valid) {
                sink.info(format!("[Skip] Reusing existing {}", cached_mp3.display()));
                cached_mp3
            } else {
                let _vp = match vot_sem {
                    Some(ref s) => Some(s.acquire().await.map_err(|_| anyhow::anyhow!("vot semaphore closed"))?),
                    None => None,
                };
                let ov = stage_base_pct + stage_span_pct * (0.30 + 0.40 * ((i as f64 + 0.5) / total_chunks.max(1) as f64));
                run_vot_download(
                    rt,
                    url,
                    &dub_parts_dir,
                    &stem,
                    effective_token,
                    &opts.src_lang,
                    &opts.dst_lang,
                    sink,
                    Some(ov),
                    &format!("{overall_label}Yandex VOT {}/{total_chunks}", i + 1),
                    cancel.as_deref(),
                )
                .await?
            };
            dub_pairs.push((
                ChunkSpan {
                    index: ch.index,
                    start_sec: ch.start_sec,
                    stub_duration_sec: ch.stub_duration_sec,
                    duration_sec: ch.duration_sec,
                },
                mp3_path,
            ));
        }
    }

    let total_orig_dur = if manifest.orig_duration_sec > 1.0 {
        manifest.orig_duration_sec
    } else {
        get_duration(rt, &audio_media).await?
    };

    let _nvme_guard = match nvme_lock {
        Some(ref m) => Some(m.lock().await),
        None => None,
    };

    let mixed_m4a = work_dir.join("dub_adaptive.m4a");
    let mp3_max_mtime = dub_pairs.iter().map(|(_, p)| file_mtime_sec(p)).max().unwrap_or(0);
    let src_mtime = orig_sources_mtime(work_dir, &manifest.orig_file)
        .max(file_mtime_sec(&audio_media))
        .max(mp3_max_mtime);
    let mix_mtime = file_mtime_sec(&mixed_m4a);
    let reuse_mixed = !opts.retranslate
        && mix_mtime > 0
        && mix_mtime >= src_mtime
        && probe_media_valid(rt, &mixed_m4a, 1).await >= (total_orig_dur * 0.90).max(1.0);
    let rm_opt = if manifest.raw_mode { load_raw_meta(work_dir) } else { None };
    let bg_sync = rm_opt.as_ref().map(compute_raw_audio_sync);

    if !reuse_mixed {
        mix_adaptive_audio(
            rt,
            &audio_media,
            bg_sync,
            &dub_pairs,
            total_orig_dur,
            &mixed_m4a,
            work_dir,
            sink,
            stage_base_pct,
            stage_span_pct,
            overall_label,
            cancel.as_deref(),
        )
        .await?;
    } else {
        sink.info(format!("[Reuse] Existing {}", mixed_m4a.display()));
    }

    let date_pfx = format_date_prefix(&manifest.stream_date);
    let safe_title = sanitize_filename(&manifest.title, 70);
    let safe_vid = sanitize_filename(&manifest.video_id, 64);
    let rlabel = sanitize_filename(&manifest.range_label, 40);
    let is_full = manifest.is_full
        || matches!(manifest.range_label.as_str(), "" | "full" | "00-00-00_end" | "local");
    let final_name = if is_full {
        format!("{date_pfx}{safe_title} [{safe_vid}]_RU.mkv")
    } else {
        format!("{date_pfx}{safe_title} [{safe_vid}]_{rlabel}_RU.mkv")
    };
    let final_mkv = resolve_safe_child(work_dir, &final_name, &format!("{safe_vid}_RU.mkv"))?;

    sink.progress(
        "mux",
        90.0,
        format!("Muxing dual-track MKV {}...", final_name),
        Some(stage_base_pct + stage_span_pct * 0.95),
        Some(format!("{overall_label}Muxing MKV")),
    );

    let (dur, streams) = if manifest.raw_mode && video_media != audio_media {
        // O2 direct_raw_mode mux: preserve A/V sync using v_start_t / a_start_t delta_sync + trim_end_sec.
        let ffmpeg = rt.ffmpeg.as_ref().context("ffmpeg not found")?;
        let tmp_final = crate::media::temp_output_path(&final_mkv);
        let dst_iso = crate::media::iso639_2(&opts.dst_lang, "rus");
        let src_iso = crate::media::iso639_2(&opts.src_lang, "und");
        let sync = bg_sync.unwrap_or_default();
        let mut args = vec![
            "-y".to_string(),
            "-hide_banner".to_string(),
            "-loglevel".to_string(),
            "warning".to_string(),
            "-i".to_string(),
            video_media.to_string_lossy().to_string(),
            "-i".to_string(),
            mixed_m4a.to_string_lossy().to_string(),
        ];
        if sync.a_seek >= 0.05 {
            args.push("-ss".to_string());
            args.push(format!("{:.3}", sync.a_seek));
        } else if sync.a_delay >= 0.05 {
            args.push("-itsoffset".to_string());
            args.push(format!("{:.3}", sync.a_delay));
        }
        args.push("-i".to_string());
        args.push(audio_media.to_string_lossy().to_string());
        if let Some(span) = sync.trim_dur {
            args.push("-t".to_string());
            args.push(format!("{span:.3}"));
        }
        args.extend([
            "-map".to_string(),
            "0:v:0".to_string(),
            "-map".to_string(),
            "1:a:0".to_string(),
            "-map".to_string(),
            "2:a:0".to_string(),
            "-c:v".to_string(),
            "copy".to_string(),
            "-c:a:0".to_string(),
            "copy".to_string(),
            "-c:a:1".to_string(),
            "copy".to_string(),
            "-disposition:a:0".to_string(),
            "default".to_string(),
            "-disposition:a:1".to_string(),
            "0".to_string(),
            "-metadata:s:a:0".to_string(),
            format!("language={dst_iso}"),
            "-metadata:s:a:0".to_string(),
            "title=RU Dub (Adaptive 30/100)".to_string(),
            "-metadata:s:a:1".to_string(),
            format!("language={src_iso}"),
            "-metadata:s:a:1".to_string(),
            "title=Original 100%".to_string(),
            tmp_final.to_string_lossy().to_string(),
        ]);
        if let Err(err) = run_cmd_checked(ffmpeg, &args, Duration::from_secs(7200), cancel.as_deref(), false).await {
            let _ = fs::remove_file(&tmp_final);
            return Err(err);
        }
        let info = crate::media::ffprobe_info(rt, &tmp_final).await?;
        let st = info.get("streams").and_then(|s| s.as_array()).map(|a| a.len()).unwrap_or(0);
        let d = info
            .get("format")
            .and_then(|f| f.get("duration"))
            .and_then(|x| x.as_f64().or_else(|| x.as_str().and_then(|s| s.parse::<f64>().ok())))
            .unwrap_or(0.0);
        if d <= 1.0 || st < 3 || (total_orig_dur > 5.0 && d < total_orig_dur * 0.85) {
            let _ = fs::remove_file(&tmp_final);
            bail!("Invalid O2 raw-mode output MKV: dur={d:.2}s, streams={st}");
        }
        crate::config::atomic_replace_file(&tmp_final, &final_mkv)?;
        (d, st)
    } else {
        mux_dual_track_mkv(
            rt,
            &video_media,
            &mixed_m4a,
            &final_mkv,
            &opts.src_lang,
            &opts.dst_lang,
            total_orig_dur,
            cancel.as_deref(),
        )
        .await?
    };

    if let Ok(rd) = fs::read_dir(&dub_parts_dir) {
        for ent in rd.flatten() {
            let p = ent.path();
            if p.extension().and_then(|e| e.to_str()) == Some("wav") {
                let _ = fs::remove_file(p);
            }
        }
    }
    let _ = fs::remove_file(dub_parts_dir.join("concat_wavs.txt"));
    let _ = fs::remove_file(&mixed_m4a);

    if opts.delete_orig {
        if manifest.raw_mode {
            cleanup_raw_av_files(work_dir);
            sink.info("[Cleanup] Removed temporary raw_video/raw_audio after verifying _RU.mkv");
        } else if video_media.file_name().and_then(|n| n.to_str()) == Some("orig.mkv")
            && video_media.parent() == Some(work_dir)
        {
            let _ = fs::remove_file(&video_media);
            sink.info("[Cleanup] Removed temporary orig.mkv after verifying _RU.mkv");
        }
    }

    sink.info(format!(
        "[DONE] Ready: {} ({dur:.2}s | {streams} streams)",
        final_mkv.display()
    ));
    Ok(final_mkv)
}

#[derive(Debug, Clone)]
pub struct RangeSpec {
    pub start: String,
    pub end: String,
    pub part_num: Option<u32>,
    pub existing_workdir: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct AutoRequest {
    pub url: String,
    pub quality: u32,
    pub start: Option<String>,
    pub end: Option<String>,
    pub chunk_sec: u32,
    pub workers: u32,
    pub src_lang: String,
    pub dst_lang: String,
    pub token: String,
    pub no_lively: bool,
    pub delete_orig: bool,
    pub merge: bool,
    pub download_only: bool,
    pub force_redownload: bool,
    pub force_redub: bool,
    pub direct_raw_mode: bool,
    pub route_mode: String,
    pub selected_ranges: Option<Vec<RangeSpec>>,
}

pub async fn run_auto(
    rt: &ResolvedRuntime,
    req: &AutoRequest,
    sink: &EventSink,
    cancel: Option<Arc<AtomicBool>>,
) -> Result<Value> {
    let source = req.url.trim();
    let is_local = Path::new(source).is_file();

    let mut ranges: Vec<RangeSpec> = if let Some(ref sel) = req.selected_ranges {
        sel.clone()
    } else if req.start.is_some() || req.end.is_some() {
        vec![RangeSpec {
            start: req.start.clone().unwrap_or_else(|| "00:00:00".to_string()),
            end: req.end.clone().unwrap_or_else(|| "end".to_string()),
            part_num: None,
            existing_workdir: None,
        }]
    } else {
        let probe = probe_source(rt, source, &req.route_mode, cancel.as_deref()).await?;
        probe
            .suggested_ranges
            .into_iter()
            .filter(|r| r.default_checked)
            .map(|r| RangeSpec {
                start: r.start,
                end: r.end,
                part_num: r.part_num,
                existing_workdir: r.existing_workdir.map(PathBuf::from),
            })
            .collect()
    };

    if ranges.is_empty() {
        ranges.push(RangeSpec {
            start: "00:00:00".to_string(),
            end: "end".to_string(),
            part_num: None,
            existing_workdir: None,
        });
    }

    let n = ranges.len();
    let mut ready_mkvs = Vec::with_capacity(n);
    let mut workdirs = Vec::with_capacity(n);
    let dub_opts = DubOptions {
        urls: None,
        local_mp3s: None,
        token: req.token.clone(),
        src_lang: req.src_lang.clone(),
        dst_lang: req.dst_lang.clone(),
        no_lively: req.no_lively,
        retranslate: req.force_redub,
        delete_orig: req.delete_orig,
        auto_upload: true,
    };

    // Resolve metadata + 4 MB A/B route ONCE at start of run_auto for non-local sources.
    let shared_meta: Option<Value> = if !is_local {
        let has_cookies = !rt.yt_cookies_args.is_empty();
        let pc = if has_cookies {
            ""
        } else {
            "youtube:player_client=ios,web_safari,android_vr;formats=missing_pot"
        };
        get_ytdlp_metadata(rt, source, pc, false, &req.route_mode, cancel.as_deref()).await.ok()
    } else {
        None
    };
    let eff_route = if !is_local && req.route_mode.eq_ignore_ascii_case("auto") {
        let probe_url = shared_meta
            .as_ref()
            .and_then(|m| pick_compact_vod_formats(m, req.quality))
            .and_then(|(v, _)| v.get("url").and_then(|x| x.as_str()).map(|s| s.to_string()));
        resolve_pipeline_route_mode(&req.route_mode, probe_url.as_deref(), sink).await
    } else {
        req.route_mode.clone()
    };

    // Compute canonical workdir paths upfront so O3 inter-part TailPreloadHandle targets the real _vod_cache.
    let precomputed_workdirs: Vec<Option<PathBuf>> = ranges
        .iter()
        .map(|rs| {
            if rs.existing_workdir.is_some() {
                return rs.existing_workdir.clone();
            }
            if is_local {
                return None;
            }
            let meta = shared_meta.as_ref()?;
            let vid = meta
                .get("id")
                .and_then(|x| x.as_str())
                .map(|s| s.to_string())
                .or_else(|| extract_video_id(source))
                .unwrap_or_else(|| "video".to_string());
            let title = meta.get("title").and_then(|x| x.as_str()).unwrap_or(&vid);
            let is_live = meta.get("is_live").and_then(|x| x.as_bool()).unwrap_or(false);
            let stream_date = extract_stream_date(meta);
            let total_dur = meta.get("duration").and_then(|x| x.as_f64()).unwrap_or(0.0);
            let s_sec = parse_time_sec(&rs.start).ok().flatten().unwrap_or(0.0);
            let e_sec = parse_time_sec(&rs.end).ok().flatten();
            let is_full = s_sec <= 0.5 && e_sec.is_none() && !is_live;
            let rl = format_part_label(s_sec, e_sec, req.chunk_sec, is_full, rs.part_num, total_dur);
            Some(rt.downloads_dir.join(format!(
                "{}{} [{}]_{}",
                format_date_prefix(&stream_date),
                sanitize_filename(title, 60),
                sanitize_filename(&vid, 32),
                sanitize_filename(&rl, 32)
            )))
        })
        .collect();

    // O3 Overlap: intra-part AudioPreDub + inter-part TailPreloadHandle + background dubbing, all abort-on-drop.
    let vot_sem = Arc::new(Semaphore::new(1));
    let nvme_lock = Arc::new(AsyncMutex::new(()));
    let mut guard = TaskAbortGuard::new();
    let predub_ctx_opt = if !req.download_only && rt.vot_cli.is_some() {
        Some(PreDubContext {
            token: if req.no_lively { String::new() } else { req.token.clone() },
            src_lang: req.src_lang.clone(),
            dst_lang: req.dst_lang.clone(),
            retranslate: req.force_redub,
            vot_sem: vot_sem.clone(),
        })
    } else {
        None
    };

    for (i, rspec) in ranges.iter().enumerate() {
        if cancel.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
            bail!("Pipeline cancelled");
        }
        let base_pct = (100.0 * i as f64) / (n as f64 + if req.merge && n > 1 && !req.download_only { 0.25 } else { 0.0 });
        let span_pct = 100.0 / (n as f64 + if req.merge && n > 1 && !req.download_only { 0.25 } else { 0.0 });
        let lbl = if n > 1 { format!("Part {}/{n}: ", i + 1) } else { String::new() };

        let target_wd = precomputed_workdirs.get(i).and_then(|o| o.clone());
        // Wait for any inter-part tail preload targeting this exact work_dir before reading/writing _vod_cache.
        let wait_wd_opt = rspec.existing_workdir.as_ref().or(target_wd.as_ref());
        if let Some(wait_wd) = wait_wd_opt {
            let cur_key = normalize_path_key(wait_wd);
            let pending_pl = guard
                .preloads
                .lock()
                .ok()
                .and_then(|mut m| m.remove(&cur_key));
            if let Some(pl) = pending_pl {
                if cancel.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                    pl.handle.abort();
                    bail!("Pipeline cancelled");
                }
                sink.info(format!("[O3 TailPreload] Waiting for preloaded audio in {}...", wait_wd.display()));
                let _ = pl.handle.await;
            }
        }
        let shared_total_dur = shared_meta
            .as_ref()
            .and_then(|m| m.get("duration"))
            .and_then(|d| d.as_f64())
            .unwrap_or(0.0);
        let on_90_cb: Option<Arc<dyn Fn() + Send + Sync>> = if !is_local && !req.force_redownload && i + 1 < n {
            if let (Some(ref meta_v), Some(Some(ref next_wd))) = (&shared_meta, precomputed_workdirs.get(i + 1)) {
                let eff_next_wd = ranges[i + 1].existing_workdir.clone().unwrap_or_else(|| next_wd.clone());
                let next_s = parse_time_sec(&ranges[i + 1].start).ok().flatten().unwrap_or(0.0);
                let next_e = parse_time_sec(&ranges[i + 1].end).ok().flatten();
                let next_exp_dur = match next_e {
                    Some(e) => (e - next_s).max(0.0),
                    None if shared_total_dur > 0.0 => (shared_total_dur - next_s).max(0.0),
                    None => 0.0,
                };
                let next_reusable = eff_next_wd.join("manifest.json").is_file()
                    && check_reuse_valid(rt, &eff_next_wd, req.quality, next_s, next_e, next_exp_dur)
                        .await
                        .is_some();
                if !should_schedule_tail_preload(is_local, req.force_redownload, i + 1 < n, next_reusable) {
                    None
                } else {
                    let next_key = normalize_path_key(&eff_next_wd);
                    let rt_c = rt.clone();
                    let src_c = source.to_string();
                    let meta_c = meta_v.clone();
                    let q = req.quality;
                    let nwd = eff_next_wd;
                    let rm_c = eff_route.clone();
                    let sk_c = sink.clone();
                    let cc_c = cancel.clone();
                    let preloads_map = guard.preloads.clone();
                    let fired = Arc::new(AtomicBool::new(false));
                    Some(Arc::new(move || {
                        if !fired.swap(true, Ordering::AcqRel) {
                            if let Ok(mut map) = preloads_map.lock() {
                                if !map.contains_key(&next_key) {
                                    let th = preload_vod_dash_audio(
                                        rt_c.clone(),
                                        src_c.clone(),
                                        meta_c.clone(),
                                        q,
                                        next_s,
                                        next_e,
                                        nwd.clone(),
                                        rm_c.clone(),
                                        sk_c.clone(),
                                        cc_c.clone(),
                                    );
                                    map.insert(next_key.clone(), th);
                                }
                            }
                        }
                    }) as Arc<dyn Fn() + Send + Sync>)
                }
            } else {
                None
            }
        } else {
            None
        };

        let (work_dir, pending_predub): (PathBuf, Option<tokio::task::JoinHandle<HashSet<u32>>>) =
            if let Some(ref ex_wd) = rspec.existing_workdir {
                let s_sec = parse_time_sec(&rspec.start)?.unwrap_or(0.0);
                let e_sec = parse_time_sec(&rspec.end)?;
                let exp_dur = match e_sec {
                    Some(e) => (e - s_sec).max(0.0),
                    None if shared_total_dur > 0.0 => (shared_total_dur - s_sec).max(0.0),
                    None => 0.0,
                };
                let ex_valid = !req.force_redownload
                    && ex_wd.join("manifest.json").is_file()
                    && check_reuse_valid(rt, ex_wd, req.quality, s_sec, e_sec, exp_dur)
                        .await
                        .is_some();
                if ex_valid {
                    sink.info(format!("[Reuse] Validated existing_workdir from spec: {}", ex_wd.display()));
                    (ex_wd.clone(), None)
                } else if is_local {
                    (
                        prep_local_workdir_range(rt, Path::new(source), s_sec, e_sec, req.chunk_sec, Some(ex_wd), sink, cancel.as_deref()).await?,
                        None,
                    )
                } else {
                    download_range_workdir_o3(
                        rt,
                        source,
                        shared_meta.clone(),
                        req.quality,
                        s_sec,
                        e_sec,
                        req.chunk_sec,
                        req.workers,
                        Some(ex_wd),
                        false,
                        req.force_redownload,
                        &eff_route,
                        req.direct_raw_mode,
                        rspec.part_num,
                        sink,
                        base_pct,
                        span_pct * 0.45,
                        &lbl,
                        cancel.clone(),
                        predub_ctx_opt.clone(),
                        on_90_cb,
                    )
                    .await?
                }
            } else if is_local {
                let s_sec = parse_time_sec(&rspec.start)?.unwrap_or(0.0);
                let e_sec = parse_time_sec(&rspec.end)?;
                (
                    prep_local_workdir_range(rt, Path::new(source), s_sec, e_sec, req.chunk_sec, None, sink, cancel.as_deref()).await?,
                    None,
                )
            } else {
                let s_sec = parse_time_sec(&rspec.start)?.unwrap_or(0.0);
                let e_sec = parse_time_sec(&rspec.end)?;
                download_range_workdir_o3(
                    rt,
                    source,
                    shared_meta.clone(),
                    req.quality,
                    s_sec,
                    e_sec,
                    req.chunk_sec,
                    req.workers,
                    target_wd.as_deref(),
                    false,
                    req.force_redownload,
                    &eff_route,
                    req.direct_raw_mode,
                    rspec.part_num,
                    sink,
                    base_pct,
                    span_pct * 0.45,
                    &lbl,
                    cancel.clone(),
                    predub_ctx_opt.clone(),
                    on_90_cb,
                )
                .await?
            };
        workdirs.push(work_dir.clone());

        if !req.download_only {
            let rt_c = rt.clone();
            let opts_c = dub_opts.clone();
            let sink_c = sink.clone();
            let cancel_c = cancel.clone();
            let vs = vot_sem.clone();
            let nl = nvme_lock.clone();
            let d_base = base_pct + span_pct * 0.45;
            let d_span = span_pct * 0.55;
            let d_lbl = lbl.clone();
            guard.handles.push(tokio::spawn(async move {
                let freshly_dubbed: HashSet<u32> = match pending_predub {
                    Some(pdh) => pdh.await.unwrap_or_default(),
                    None => HashSet::new(),
                };
                dub_workdir_with_locks(
                    &rt_c,
                    &work_dir,
                    &opts_c,
                    &sink_c,
                    d_base,
                    d_span,
                    &d_lbl,
                    cancel_c,
                    Some(vs),
                    Some(nl),
                    Some(&freshly_dubbed),
                )
                .await
            }));
        } else if let Some(pdh) = pending_predub {
            guard.predubs.push(pdh);
        }
    }

    let dub_tasks: Vec<_> = guard.handles.drain(..).collect();
    let mut dub_abort: Vec<tokio::task::AbortHandle> =
        dub_tasks.iter().map(|h| h.abort_handle()).collect();
    for dt in dub_tasks {
        match dt.await {
            Ok(Ok(mkv)) => ready_mkvs.push(mkv),
            Ok(Err(e)) => {
                for ah in dub_abort.drain(..) {
                    ah.abort();
                }
                return Err(e);
            }
            Err(je) => {
                for ah in dub_abort.drain(..) {
                    ah.abort();
                }
                return Err(je.into());
            }
        }
    }

    let mut final_output = ready_mkvs.last().cloned();
    let mut playlist_output = None;
    if !req.download_only && ready_mkvs.len() >= 2 {
        let sig = probe_merge_signatures(rt, &ready_mkvs).await?;
        let free_gb = free_disk_gb(&rt.downloads_dir);
        let readiness = evaluate_merge_readiness(&ready_mkvs, sig.need_reencode, free_gb);
        sink.merge_ready(serde_json::to_value(&readiness)?);
        if req.merge {
            let raw_stem = ready_mkvs[0]
                .file_stem()
                .and_then(|n| n.to_str())
                .unwrap_or("StreamDub");
            let stem = strip_part_suffix(raw_stem);
            if readiness.can_merge_on_disk {
                let out_full = rt.downloads_dir.join(format!("{stem}_FULL_RU.mkv"));
                let merged = merge_mkvs(
                    rt,
                    &ready_mkvs,
                    &out_full,
                    &req.src_lang,
                    &req.dst_lang,
                    sink,
                    cancel.as_deref(),
                )
                .await?;
                final_output = Some(merged);
            } else {
                let out_xspf = rt.downloads_dir.join(format!("{stem}_FULL_RU.xspf"));
                sink.warn(format!(
                    "Low disk space ({free_gb:.1} GB free < {:.1} GB needed, reencode={}); writing VLC playlist instead.",
                    readiness.required_gb,
                    readiness.need_reencode
                ));
                let xspf = write_xspf_playlist(&ready_mkvs, &out_xspf, &stem)?;
                playlist_output = Some(xspf);
            }
        }
    }

    let payload = json!({
        "message": if req.download_only { "Download & stub prep completed" } else { "All selected tasks completed" },
        "workdirs": workdirs.iter().map(|p| p.to_string_lossy().to_string()).collect::<Vec<_>>(),
        "parts": ready_mkvs.iter().map(|p| p.to_string_lossy().to_string()).collect::<Vec<_>>(),
        "final_output": final_output.map(|p| p.to_string_lossy().to_string()),
        "playlist_output": playlist_output.map(|p| p.to_string_lossy().to_string()),
    });
    sink.progress("done", 100.0, "Done", Some(100.0), Some("Done".to_string()));
    sink.done(payload.clone());
    Ok(payload)
}

pub async fn run_pipeline_spec(
    rt: &ResolvedRuntime,
    spec_path: &Path,
    sink: &EventSink,
    cancel: Option<Arc<AtomicBool>>,
) -> Result<Value> {
    let raw = fs::read_to_string(spec_path)
        .with_context(|| format!("read spec json {}", spec_path.display()))?;
    let spec: Value = serde_json::from_str(&raw)?;
    let source = spec
        .get("source")
        .and_then(|x| x.as_str())
        .context("spec.source missing")?
        .to_string();

    let mut eff_rt = rt.clone();
    if let Some(dl_dir) = spec.get("downloads_dir").and_then(|x| x.as_str()) {
        if !dl_dir.trim().is_empty() {
            eff_rt.downloads_dir = crate::config::apply_downloads_dir_override(&rt.base_dir, dl_dir)?;
        }
    }

    let quality = spec
        .get("quality")
        .and_then(|x| x.as_u64())
        .unwrap_or(eff_rt.cfg.default_quality as u64) as u32;
    let chunk_sec = spec
        .get("chunk_sec")
        .and_then(|x| x.as_u64())
        .unwrap_or(eff_rt.cfg.cloud_chunk_sec as u64) as u32;
    let workers = spec
        .get("workers")
        .and_then(|x| x.as_u64())
        .unwrap_or(eff_rt.cfg.workers as u64) as u32;
    let src_lang = spec
        .get("lang")
        .and_then(|x| x.as_str())
        .unwrap_or(&eff_rt.cfg.source_lang)
        .to_string();
    let dst_lang = spec
        .get("reslang")
        .and_then(|x| x.as_str())
        .unwrap_or(&eff_rt.cfg.target_lang)
        .to_string();
    let token = spec
        .get("token")
        .and_then(|x| x.as_str())
        .unwrap_or(&eff_rt.cfg.yandex_oauth_token)
        .to_string();
    let lively = spec.get("lively").and_then(|x| x.as_bool()).unwrap_or(true);
    let delete_orig = spec.get("delete_orig").and_then(|x| x.as_bool()).unwrap_or(false);
    let merge = spec.get("merge").and_then(|x| x.as_bool()).unwrap_or(true);
    let do_dub = spec.get("do_dub").and_then(|x| x.as_bool()).unwrap_or(true);
    let cloud_mode = spec.get("cloud_mode").and_then(|x| x.as_str()).unwrap_or("auto");
    let download_only = !do_dub || cloud_mode.eq_ignore_ascii_case("manual");
    let force_redownload = spec.get("force_redownload").and_then(|x| x.as_bool()).unwrap_or(false);
    let force_redub = spec.get("force_redub").and_then(|x| x.as_bool()).unwrap_or(false);
    let direct_raw_mode = spec
        .get("direct_raw_mode")
        .and_then(|x| x.as_bool())
        .unwrap_or(eff_rt.cfg.direct_raw_mode);
    let route_mode = spec
        .get("route_mode")
        .and_then(|x| x.as_str())
        .unwrap_or(&eff_rt.cfg.route_mode)
        .to_string();
    let selected_ranges = spec.get("ranges").and_then(|r| r.as_array()).map(|arr| {
        arr.iter()
            .map(|item| RangeSpec {
                start: item.get("start").and_then(|x| x.as_str()).unwrap_or("00:00:00").to_string(),
                end: item.get("end").and_then(|x| x.as_str()).unwrap_or("end").to_string(),
                part_num: item.get("part_num").and_then(|x| x.as_u64()).map(|n| n as u32),
                existing_workdir: item
                    .get("existing_workdir")
                    .and_then(|x| x.as_str())
                    .filter(|s| !s.trim().is_empty())
                    .map(PathBuf::from),
            })
            .collect()
    });

    run_auto(
        &eff_rt,
        &AutoRequest {
            url: source,
            quality,
            start: None,
            end: None,
            chunk_sec,
            workers,
            src_lang,
            dst_lang,
            token,
            no_lively: !lively,
            delete_orig,
            merge,
            download_only,
            force_redownload,
            force_redub,
            direct_raw_mode,
            route_mode,
            selected_ranges,
        },
        sink,
        cancel,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_path_key_case_and_slashes() {
        let a = normalize_path_key(Path::new(r"M:\Downloads\Part1\"));
        let b = normalize_path_key(Path::new("m:/downloads/part1"));
        assert_eq!(a, b);
        assert_eq!(a, "m:/downloads/part1");
    }

    #[tokio::test]
    async fn task_abort_guard_extracts_and_awaits_tail_preload() {
        let guard = TaskAbortGuard::new();
        let wd = PathBuf::from(r"M:\Downloads\TestPart2");
        let key = normalize_path_key(&wd);
        let h = tokio::spawn(async move { Ok(PathBuf::from("done")) });
        guard.preloads.lock().unwrap().insert(
            key.clone(),
            TailPreloadHandle {
                handle: h,
                target_start_sec: 100.0,
                target_work_dir: wd,
            },
        );
        let pulled = guard.preloads.lock().unwrap().remove(&key);
        assert!(pulled.is_some());
        let res = pulled.unwrap().handle.await.unwrap().unwrap();
        assert_eq!(res, PathBuf::from("done"));
        assert!(guard.preloads.lock().unwrap().is_empty());
    }

    #[test]
    fn should_reuse_dub_chunk_skips_double_vot_on_force_redub() {
        let mut fresh = HashSet::new();
        fresh.insert(1);
        assert!(should_reuse_dub_chunk(true, Some(&fresh), 1, true));
        assert!(!should_reuse_dub_chunk(true, Some(&fresh), 2, true));
        assert!(!should_reuse_dub_chunk(true, None, 1, true));
        assert!(!should_reuse_dub_chunk(true, Some(&fresh), 1, false));
        assert!(should_reuse_dub_chunk(false, None, 2, true));
        assert!(!should_reuse_dub_chunk(false, None, 2, false));
    }

    #[test]
    fn should_schedule_tail_preload_disabled_on_force_redownload() {
        assert!(!should_schedule_tail_preload(false, true, true, false));
        assert!(!should_schedule_tail_preload(false, false, true, true));
        assert!(!should_schedule_tail_preload(true, false, true, false));
        assert!(!should_schedule_tail_preload(false, false, false, false));
        assert!(should_schedule_tail_preload(false, false, true, false));
    }
}
