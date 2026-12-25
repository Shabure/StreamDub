use crate::config::{
    free_disk_gb, require_tools, resolve_safe_child, ResolvedRuntime,
};
use crate::events::EventSink;
use crate::media::{
    compute_chunk_spans, extract_video_id, format_date_prefix, format_part_label, get_duration,
    merge_mkvs, merge_required_gb, mix_adaptive_audio, mux_dual_track_mkv, parse_time_sec,
    probe_media_valid, sanitize_filename, slice_audio_stub, validate_mp3_file, write_xspf_playlist,
    ChunkSpan,
};
use crate::upload_vot::{run_vot_download, upload_stub_auto};
use crate::youtube::{
    download_live_dash_range, download_vod_to_orig, extract_stream_date, get_ytdlp_metadata,
    probe_source,
};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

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
    let tmp = work_dir.join(format!(".manifest.{}.tmp", std::process::id()));
    let payload = serde_json::to_string_pretty(manifest)? + "\n";
    fs::write(&tmp, payload.as_bytes())?;
    if manifest_path.exists() {
        let _ = fs::remove_file(&manifest_path);
    }
    fs::rename(&tmp, &manifest_path)?;
    Ok(manifest_path)
}

pub fn load_manifest(work_dir: &Path) -> Result<Manifest> {
    let p = work_dir.join("manifest.json");
    let raw = fs::read_to_string(&p).with_context(|| format!("read {}", p.display()))?;
    let m: Manifest = serde_json::from_str(&raw).with_context(|| format!("parse {}", p.display()))?;
    Ok(m)
}

pub async fn create_cloud_stubs_and_manifest(
    rt: &ResolvedRuntime,
    work_dir: &Path,
    orig_media: &Path,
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
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Result<PathBuf> {
    let total_dur = get_duration(rt, orig_media).await?;
    let spans = compute_chunk_spans(total_dur, chunk_sec);
    if spans.is_empty() {
        bail!("Zero media duration ({total_dur:.2}s) for {}", orig_media.display());
    }

    let cloud_dir = work_dir.join("upload_to_cloud");
    fs::create_dir_all(&cloud_dir)?;

    // Reuse existing stubs if manifest matches spans and files exist
    let manifest_path = work_dir.join("manifest.json");
    if manifest_path.is_file() {
        if let Ok(old) = load_manifest(work_dir) {
            if old.chunk_sec == chunk_sec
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
        slice_audio_stub(rt, orig_media, sp.start_sec, sp.stub_duration_sec, &stub_path, cancel).await?;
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
        manifest_version: 1,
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
        raw_mode: false,
        orig_file: orig_media
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("orig.mkv")
            .to_string(),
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
    require_tools(rt, &["ffmpeg", "ffprobe"])?;
    let src = src_file
        .canonicalize()
        .with_context(|| format!("file not found: {}", src_file.display()))?;
    let stem = src.file_stem().and_then(|n| n.to_str()).unwrap_or("local");
    let safe_stem = sanitize_filename(stem, 64);
    let work_dir = match explicit_workdir {
        Some(w) => w.to_path_buf(),
        None => rt.downloads_dir.join(format!("local_{safe_stem}")),
    };
    fs::create_dir_all(&work_dir)?;

    let fname = src.file_name().and_then(|n| n.to_str()).unwrap_or("video.mkv");
    let dest_orig = work_dir.join(fname);
    let orig_media = if dest_orig.exists() {
        dest_orig
    } else if fs::hard_link(&src, &dest_orig).is_ok() {
        dest_orig
    } else {
        src.clone()
    };

    create_cloud_stubs_and_manifest(
        rt,
        &work_dir,
        &orig_media,
        "local",
        stem,
        stem,
        "local",
        "",
        0.0,
        None,
        true,
        None,
        chunk_sec,
        Some(src.to_string_lossy().to_string()),
        sink,
        cancel,
    )
    .await?;

    Ok(work_dir)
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
    part_num: Option<u32>,
    sink: &EventSink,
    stage_base_pct: f64,
    stage_span_pct: f64,
    overall_label: &str,
    cancel: Option<&AtomicBool>,
) -> Result<PathBuf> {
    require_tools(rt, &["yt_dlp", "ffmpeg", "ffprobe"])?;
    let has_cookies = !rt.yt_cookies_args.is_empty();
    let probe_client = if has_cookies {
        ""
    } else {
        "youtube:player_client=ios,web_safari,android_vr;formats=missing_pot"
    };
    let meta = get_ytdlp_metadata(rt, url, probe_client, false, route_mode, cancel).await?;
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

    let need_dl = force || probe_media_valid(rt, &orig_mkv, 2).await <= 1.0;
    if need_dl {
        if is_live {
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
                route_mode,
                sink,
                cancel,
            )
            .await?;
        } else {
            download_vod_to_orig(
                rt,
                url,
                max_height,
                start_sec,
                end_sec,
                &orig_mkv,
                route_mode,
                sink,
                stage_base_pct,
                stage_span_pct * 0.85,
                overall_label,
                cancel,
            )
            .await?;
        }
    } else {
        sink.info(format!("[Reuse] Found valid {}", orig_mkv.display()));
    }

    create_cloud_stubs_and_manifest(
        rt,
        &work_dir,
        &orig_mkv,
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
        sink,
        cancel,
    )
    .await?;

    Ok(work_dir)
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
    cancel: Option<&AtomicBool>,
) -> Result<PathBuf> {
    if opts.local_mp3s.is_some() {
        require_tools(rt, &["ffmpeg", "ffprobe"])?;
    } else {
        require_tools(rt, &["ffmpeg", "ffprobe", "vot_cli"])?;
    }

    let mut manifest = load_manifest(work_dir)?;
    let orig_media = {
        let local_cand = resolve_safe_child(work_dir, &manifest.orig_file, "orig.mkv")?;
        if local_cand.is_file() {
            local_cand
        } else if let Some(ref abs_p) = manifest.orig_abs_path {
            let p = PathBuf::from(abs_p);
            if p.is_file() {
                p
            } else {
                bail!("Original media file not found: {}", local_cand.display());
            }
        } else {
            bail!("Original media file not found: {}", local_cand.display());
        }
    };

    let dub_parts_dir = work_dir.join("dub_parts");
    fs::create_dir_all(&dub_parts_dir)?;
    let effective_token = if opts.no_lively { "" } else { opts.token.trim() };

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
                if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                    bail!("Dub cancelled");
                }
                let ch_index = manifest.chunks[i].index;
                let cached_mp3 = dub_parts_dir.join(format!("dub_part_{ch_index:02}.mp3"));
                if !opts.retranslate && validate_mp3_file(rt, &cached_mp3).await {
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
                let cached_u = manifest.chunks[i].uploaded_url.clone().unwrap_or_default();
                let u_base = stage_base_pct + stage_span_pct * 0.30 * (i as f64 / total_chunks.max(1) as f64);
                let u_span = stage_span_pct * 0.30 / total_chunks.max(1) as f64;
                let uploaded = upload_stub_auto(
                    &stub_path,
                    &cached_u,
                    sink,
                    &format!("{overall_label}Chunk {}/{total_chunks}: ", i + 1),
                    u_base,
                    u_span,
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
            if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                bail!("Dub cancelled");
            }
            let stem = format!("dub_part_{:02}", ch.index);
            let cached_mp3 = dub_parts_dir.join(format!("{stem}.mp3"));
            let mp3_path = if !opts.retranslate && validate_mp3_file(rt, &cached_mp3).await {
                sink.info(format!("[Skip] Reusing existing {}", cached_mp3.display()));
                cached_mp3
            } else {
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
                    cancel,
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
        get_duration(rt, &orig_media).await?
    };
    let mixed_m4a = work_dir.join("dub_adaptive.m4a");
    let reuse_mixed = !opts.retranslate && probe_media_valid(rt, &mixed_m4a, 1).await >= (total_orig_dur * 0.90).max(1.0);
    if !reuse_mixed {
        mix_adaptive_audio(
            rt,
            &orig_media,
            &dub_pairs,
            total_orig_dur,
            &mixed_m4a,
            work_dir,
            sink,
            stage_base_pct,
            stage_span_pct,
            overall_label,
            cancel,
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
    let (dur, streams) = mux_dual_track_mkv(
        rt,
        &orig_media,
        &mixed_m4a,
        &final_mkv,
        &opts.src_lang,
        &opts.dst_lang,
        total_orig_dur,
        cancel,
    )
    .await?;

    // Cleanup temporary WAVs and mixed M4A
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

    if opts.delete_orig
        && orig_media.file_name().and_then(|n| n.to_str()) == Some("orig.mkv")
        && orig_media.parent() == Some(work_dir)
    {
        let _ = fs::remove_file(&orig_media);
        sink.info("[Cleanup] Removed temporary orig.mkv after verifying _RU.mkv");
    }

    sink.info(format!(
        "[DONE] Ready: {} ({dur:.2}s | {streams} streams)",
        final_mkv.display()
    ));
    Ok(final_mkv)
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
    pub route_mode: String,
    pub selected_ranges: Option<Vec<(String, String, Option<u32>)>>,
}

pub async fn run_auto(
    rt: &ResolvedRuntime,
    req: &AutoRequest,
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Result<Value> {
    let source = req.url.trim();
    let is_local = Path::new(source).is_file();

    let mut ranges: Vec<(String, String, Option<u32>)> = if let Some(ref sel) = req.selected_ranges {
        sel.clone()
    } else if req.start.is_some() || req.end.is_some() {
        vec![(
            req.start.clone().unwrap_or_else(|| "00:00:00".to_string()),
            req.end.clone().unwrap_or_else(|| "end".to_string()),
            None,
        )]
    } else {
        let probe = probe_source(rt, source, &req.route_mode, cancel).await?;
        probe
            .suggested_ranges
            .into_iter()
            .filter(|r| r.default_checked)
            .map(|r| (r.start, r.end, r.part_num))
            .collect()
    };

    if ranges.is_empty() {
        ranges.push(("00:00:00".to_string(), "end".to_string(), None));
    }

    let n = ranges.len();
    let mut ready_mkvs = Vec::with_capacity(n);
    let dub_opts = DubOptions {
        urls: None,
        local_mp3s: None,
        token: req.token.clone(),
        src_lang: req.src_lang.clone(),
        dst_lang: req.dst_lang.clone(),
        no_lively: req.no_lively,
        retranslate: false,
        delete_orig: req.delete_orig,
        auto_upload: true,
    };

    for (i, (s_str, e_str, part_num)) in ranges.iter().enumerate() {
        if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
            bail!("Pipeline cancelled");
        }
        let base_pct = (100.0 * i as f64) / (n as f64 + if req.merge && n > 1 { 0.25 } else { 0.0 });
        let span_pct = 100.0 / (n as f64 + if req.merge && n > 1 { 0.25 } else { 0.0 });
        let lbl = if n > 1 { format!("Part {}/{n}: ", i + 1) } else { String::new() };

        let work_dir = if is_local {
            prep_local_workdir(rt, Path::new(source), req.chunk_sec, None, sink, cancel).await?
        } else {
            let s_sec = parse_time_sec(s_str)?.unwrap_or(0.0);
            let e_sec = parse_time_sec(e_str)?;
            download_range_workdir(
                rt,
                source,
                req.quality,
                s_sec,
                e_sec,
                req.chunk_sec,
                req.workers,
                None,
                false,
                false,
                &req.route_mode,
                *part_num,
                sink,
                base_pct,
                span_pct * 0.45,
                &lbl,
                cancel,
            )
            .await?
        };

        let out_mkv = dub_workdir(
            rt,
            &work_dir,
            &dub_opts,
            sink,
            base_pct + span_pct * 0.45,
            span_pct * 0.55,
            &lbl,
            cancel,
        )
        .await?;
        ready_mkvs.push(out_mkv);
    }

    let mut final_output = ready_mkvs.last().cloned();
    let mut playlist_output = None;
    if req.merge && ready_mkvs.len() >= 2 {
        let total_bytes: u64 = ready_mkvs
            .iter()
            .filter_map(|p| fs::metadata(p).ok().map(|m| m.len()))
            .sum();
        let req_gb = merge_required_gb(total_bytes, false);
        let free_gb = free_disk_gb(&rt.downloads_dir);
        let stem = ready_mkvs[0]
            .file_stem()
            .and_then(|n| n.to_str())
            .unwrap_or("StreamDub")
            .split("_part")
            .next()
            .unwrap_or("StreamDub");
        if free_gb >= req_gb {
            let out_full = rt.downloads_dir.join(format!("{stem}_FULL_RU.mkv"));
            let merged = merge_mkvs(rt, &ready_mkvs, &out_full, &req.src_lang, &req.dst_lang, sink, cancel).await?;
            final_output = Some(merged);
        } else {
            let out_xspf = rt.downloads_dir.join(format!("{stem}_FULL_RU.xspf"));
            sink.warn(format!(
                "Low disk space ({free_gb:.1} GB free < {req_gb:.1} GB needed); writing VLC playlist instead."
            ));
            let xspf = write_xspf_playlist(&ready_mkvs, &out_xspf, stem)?;
            playlist_output = Some(xspf);
        }
    }

    let payload = json!({
        "message": "All selected tasks completed",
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
    cancel: Option<&AtomicBool>,
) -> Result<Value> {
    let raw = fs::read_to_string(spec_path)
        .with_context(|| format!("read spec json {}", spec_path.display()))?;
    let spec: Value = serde_json::from_str(&raw)?;
    let source = spec
        .get("source")
        .and_then(|x| x.as_str())
        .context("spec.source missing")?
        .to_string();
    let quality = spec
        .get("quality")
        .and_then(|x| x.as_u64())
        .unwrap_or(rt.cfg.default_quality as u64) as u32;
    let chunk_sec = spec
        .get("chunk_sec")
        .and_then(|x| x.as_u64())
        .unwrap_or(rt.cfg.cloud_chunk_sec as u64) as u32;
    let workers = spec
        .get("workers")
        .and_then(|x| x.as_u64())
        .unwrap_or(rt.cfg.workers as u64) as u32;
    let src_lang = spec
        .get("lang")
        .and_then(|x| x.as_str())
        .unwrap_or(&rt.cfg.source_lang)
        .to_string();
    let dst_lang = spec
        .get("reslang")
        .and_then(|x| x.as_str())
        .unwrap_or(&rt.cfg.target_lang)
        .to_string();
    let token = spec
        .get("token")
        .and_then(|x| x.as_str())
        .unwrap_or(&rt.cfg.yandex_oauth_token)
        .to_string();
    let lively = spec.get("lively").and_then(|x| x.as_bool()).unwrap_or(true);
    let delete_orig = spec.get("delete_orig").and_then(|x| x.as_bool()).unwrap_or(false);
    let merge = spec.get("merge").and_then(|x| x.as_bool()).unwrap_or(true);
    let route_mode = spec
        .get("route_mode")
        .and_then(|x| x.as_str())
        .unwrap_or(&rt.cfg.route_mode)
        .to_string();
    let selected_ranges = spec.get("ranges").and_then(|r| r.as_array()).map(|arr| {
        arr.iter()
            .map(|item| {
                let s = item.get("start").and_then(|x| x.as_str()).unwrap_or("00:00:00").to_string();
                let e = item.get("end").and_then(|x| x.as_str()).unwrap_or("end").to_string();
                let pn = item.get("part_num").and_then(|x| x.as_u64()).map(|n| n as u32);
                (s, e, pn)
            })
            .collect()
    });

    run_auto(
        rt,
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
            route_mode,
            selected_ranges,
        },
        sink,
        cancel,
    )
    .await
}
