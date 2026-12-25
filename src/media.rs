use crate::config::ResolvedRuntime;
use crate::events::EventSink;
use crate::proc_job::{run_cmd_checked, spawn_streaming_in_job};
use anyhow::{bail, Context, Result};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use url::Url;

pub const MAX_VOT_CHUNK_SEC: f64 = 14400.0;
pub const TAIL_GOP_ABSORB_SEC: f64 = 5.0;

fn build_adaptive_ducking_filter(bg_sync: Option<crate::vod_engine::RawAudioSync>, total_orig_dur: f64) -> String {
    let mut bg_chain = String::new();
    if let Some(s) = bg_sync {
        if s.a_delay >= 0.05 {
            let ms = (s.a_delay * 1000.0).round() as u64;
            bg_chain.push_str(&format!("adelay={ms}:all=1,"));
        }
    }
    let trim_dur = bg_sync
        .and_then(|s| s.trim_dur)
        .map(|t| t.min(total_orig_dur.max(1.0)))
        .unwrap_or(total_orig_dur.max(1.0));
    format!(
        "[0:a:0]{bg_chain}aresample=44100:async=1:first_pts=0,atrim=0:{trim_dur:.3},asetpts=PTS-STARTPTS,aformat=channel_layouts=stereo,asplit=2[bg_a][bg_b];\
[bg_a]volume=0.30[bg_floor];\
[bg_b]volume=0.70[bg_top];\
[1:a:0]aresample=44100:async=1:first_pts=0,aformat=channel_layouts=stereo,asplit=2[vo_sc][vo_mix];\
[bg_top][vo_sc]sidechaincompress=threshold=0.012:ratio=20:attack=30:release=320:knee=2.5:level_sc=8[bg_top_d];\
[bg_floor][bg_top_d]amix=inputs=2:duration=first:normalize=0[bg_final];\
[bg_final][vo_mix]amix=inputs=2:duration=first:normalize=0,\
alimiter=limit=0.95:attack=5:release=50:level=disabled[out]"
    )
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChunkSpan {
    pub index: u32,
    pub start_sec: f64,
    pub stub_duration_sec: f64,
    pub duration_sec: f64,
}

pub fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

pub fn parse_time_sec(value: &str) -> Result<Option<f64>> {
    let raw = value.trim().to_ascii_lowercase();
    if matches!(raw.as_str(), "" | "end" | "full" | "all" | "none" | "inf") {
        return Ok(None);
    }
    if !raw.contains(':') {
        let res: f64 = raw
            .parse()
            .with_context(|| format!("Invalid time value '{value}'"))?;
        if !res.is_finite() || res < 0.0 {
            bail!("Invalid time value '{value}'");
        }
        return Ok(Some(res));
    }
    let parts: Vec<&str> = raw.split(':').collect();
    if parts.len() < 2 || parts.len() > 3 {
        bail!("Invalid time '{value}'. Expected HH:MM:SS, MM:SS, or seconds.");
    }
    let mut nums = Vec::with_capacity(parts.len());
    for p in parts {
        let v: f64 = p
            .parse()
            .with_context(|| format!("Invalid number in time '{value}'"))?;
        if !v.is_finite() || v < 0.0 {
            bail!("Invalid number in time '{value}'");
        }
        nums.push(v);
    }
    let sec = if nums.len() == 2 {
        nums[0] * 60.0 + nums[1]
    } else {
        nums[0] * 3600.0 + nums[1] * 60.0 + nums[2]
    };
    Ok(Some(sec))
}

pub fn fmt_hms(seconds: f64, sep: &str) -> String {
    let sec = seconds.max(0.0).round() as u64;
    let h = sec / 3600;
    let m = (sec % 3600) / 60;
    let s = sec % 60;
    format!("{h:02}{sep}{m:02}{sep}{s:02}")
}

pub fn sanitize_filename(name: &str, max_len: usize) -> String {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r#"[\\/:*?"<>|\r\n]+"#).unwrap());
    let cleaned = re.replace_all(name, "_");
    let mut trimmed = cleaned.trim_matches(|c: char| c == ' ' || c == '.').to_string();
    if trimmed.chars().count() > max_len {
        trimmed = trimmed.chars().take(max_len).collect::<String>();
        trimmed = trimmed
            .trim_end_matches(|c: char| c == ' ' || c == '.' || c == '_')
            .to_string();
    }
    if trimmed.is_empty() {
        "video".to_string()
    } else {
        trimmed
    }
}

pub fn extract_video_id(url: &str) -> Option<String> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"(?:v=|youtu\.be/|youtube\.com/(?:live|shorts|embed)/)([A-Za-z0-9_-]{11})")
            .unwrap()
    });
    re.captures(url).map(|c| c[1].to_string())
}

pub fn format_date_prefix(stream_date: &str) -> String {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"^\d{4}-\d{2}-\d{2}$").unwrap());
    let s = stream_date.trim();
    if re.is_match(s) {
        format!("{s}_")
    } else {
        String::new()
    }
}

pub fn format_part_label(
    start_sec: f64,
    end_sec: Option<f64>,
    block_sec: u32,
    is_full: bool,
    part_num: Option<u32>,
    total_dur: f64,
) -> String {
    if is_full {
        return "full".to_string();
    }
    if let Some(pn) = part_num {
        if pn >= 1 {
            return format!("part{pn}");
        }
    }
    if block_sec > 0 && start_sec >= 0.0 {
        let bs = block_sec as f64;
        let blk_idx = (start_sec / bs).round() as u32;
        if (start_sec - (blk_idx as f64) * bs).abs() <= 5.0 {
            match end_sec {
                None => return format!("part{}", blk_idx + 1),
                Some(e) => {
                    let span = e - start_sec;
                    if (span - bs).abs() <= 120.0 {
                        return format!("part{}", blk_idx + 1);
                    }
                    if total_dur > 0.0 && (e - total_dur).abs() <= 120.0 && span > 0.0 && span <= bs + 120.0 {
                        return format!("part{}", blk_idx + 1);
                    }
                }
            }
        }
    }
    let e_lbl = match end_sec {
        Some(e) => fmt_hms(e, "-"),
        None => "end".to_string(),
    };
    format!("{}_{}", fmt_hms(start_sec, "-"), e_lbl)
}

#[allow(dead_code)]
pub fn parse_range_label_bounds(range_label: &str) -> (Option<f64>, Option<f64>) {
    static RE_PART: OnceLock<Regex> = OnceLock::new();
    static RE_RANGE: OnceLock<Regex> = OnceLock::new();
    let rl = range_label.trim();
    if matches!(rl, "full" | "00-00-00_end" | "local") {
        return (Some(0.0), None);
    }
    let re_p = RE_PART.get_or_init(|| Regex::new(r"^part(\d+)$").unwrap());
    if let Some(c) = re_p.captures(rl) {
        if let Ok(idx) = c[1].parse::<u64>() {
            if idx >= 1 {
                return (Some(((idx - 1) * 14400) as f64), None);
            }
        }
    }
    let re_r = RE_RANGE
        .get_or_init(|| Regex::new(r"^(\d{2})-(\d{2})-(\d{2})_(?:(\d{2})-(\d{2})-(\d{2})|end)$").unwrap());
    if let Some(c) = re_r.captures(rl) {
        let s = c[1].parse::<u64>().unwrap_or(0) * 3600
            + c[2].parse::<u64>().unwrap_or(0) * 60
            + c[3].parse::<u64>().unwrap_or(0);
        if let (Some(eh), Some(em), Some(es)) = (c.get(4), c.get(5), c.get(6)) {
            let e = eh.as_str().parse::<u64>().unwrap_or(0) * 3600
                + em.as_str().parse::<u64>().unwrap_or(0) * 60
                + es.as_str().parse::<u64>().unwrap_or(0);
            return (Some(s as f64), Some(e as f64));
        }
        return (Some(s as f64), None);
    }
    (None, None)
}

pub fn iso639_2(code: &str, default_code: &str) -> String {
    let c = code.trim().to_ascii_lowercase();
    if c.len() == 3 && c.chars().all(|ch| ch.is_ascii_alphabetic()) {
        return c;
    }
    match c.as_str() {
        "en" => "eng",
        "ru" => "rus",
        "ja" => "jpn",
        "zh" => "zho",
        "ko" => "kor",
        "de" => "deu",
        "fr" => "fra",
        "es" => "spa",
        "it" => "ita",
        "pt" => "por",
        "uk" => "ukr",
        "kk" => "kaz",
        "ar" => "ara",
        "tr" => "tur",
        "pl" => "pol",
        _ => default_code,
    }
    .to_string()
}

pub fn compute_chunk_spans(total_dur: f64, chunk_sec: u32) -> Vec<ChunkSpan> {
    if !total_dur.is_finite() || total_dur <= 0.1 {
        return Vec::new();
    }
    let cs = (chunk_sec as f64).max(60.0).min(MAX_VOT_CHUNK_SEC);
    if total_dur <= cs {
        return vec![ChunkSpan {
            index: 1,
            start_sec: 0.0,
            stub_duration_sec: round3(total_dur),
            duration_sec: round3(total_dur),
        }];
    }
    if total_dur <= cs + TAIL_GOP_ABSORB_SEC {
        return vec![ChunkSpan {
            index: 1,
            start_sec: 0.0,
            stub_duration_sec: round3(cs),
            duration_sec: round3(total_dur),
        }];
    }
    let n = (total_dur / cs).ceil().max(1.0) as u32;
    let mut out: Vec<ChunkSpan> = Vec::with_capacity(n as usize);
    for i in 0..n {
        let s = (i as f64) * cs;
        let rem = total_dur - s;
        if rem <= 0.1 {
            break;
        }
        if i == n - 1 && rem <= TAIL_GOP_ABSORB_SEC && i > 0 {
            if let Some(last) = out.last_mut() {
                last.duration_sec = round3(last.duration_sec + rem);
            }
            break;
        }
        let d = cs.min(rem);
        out.push(ChunkSpan {
            index: i + 1,
            start_sec: round3(s),
            stub_duration_sec: round3(d.min(MAX_VOT_CHUNK_SEC)),
            duration_sec: round3(d),
        });
    }
    out
}

pub fn strip_part_suffix(stem: &str) -> String {
    static RE_PART_TAIL: OnceLock<Regex> = OnceLock::new();
    let re = RE_PART_TAIL.get_or_init(|| Regex::new(r"_part\d+(?:_RU)?$").unwrap());
    let cleaned = re.replace(stem, "").to_string();
    if let Some(s) = cleaned.strip_suffix("_RU") {
        s.to_string()
    } else {
        cleaned
    }
}

pub fn format_concat_path(p: &Path) -> String {
    let raw = p.to_string_lossy().to_string();
    let stripped = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
    stripped.replace('\\', "/").replace('\'', "'\\''")
}

struct TempFilesGuard {
    paths: Vec<PathBuf>,
    active: bool,
}

impl TempFilesGuard {
    fn new() -> Self {
        Self {
            paths: Vec::new(),
            active: true,
        }
    }
    fn track(&mut self, p: PathBuf) {
        self.paths.push(p);
    }
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for TempFilesGuard {
    fn drop(&mut self) {
        if self.active {
            for p in &self.paths {
                let _ = fs::remove_file(p);
            }
        }
    }
}

pub fn temp_output_path(path: &Path) -> PathBuf {
    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("output.tmp");
    let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("tmp");
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    path.with_file_name(format!(".{name}.{}.{ns}.{seq}.tmp.{ext}", std::process::id()))
}

pub async fn ffprobe_info(rt: &ResolvedRuntime, media_path: &Path) -> Result<Value> {
    let ffprobe = rt
        .ffprobe
        .as_ref()
        .context("ffprobe not found")?;
    let args = vec![
        "-v".to_string(),
        "error".to_string(),
        "-print_format".to_string(),
        "json".to_string(),
        "-show_format".to_string(),
        "-show_streams".to_string(),
        media_path.to_string_lossy().to_string(),
    ];
    let out = run_cmd_checked(ffprobe, &args, Duration::from_secs(60), None, false).await?;
    let val: Value = serde_json::from_str(&out.stdout)
        .with_context(|| format!("parse ffprobe json for {}", media_path.display()))?;
    Ok(val)
}

pub async fn get_duration(rt: &ResolvedRuntime, media_path: &Path) -> Result<f64> {
    let info = ffprobe_info(rt, media_path).await?;
    let dur = info
        .get("format")
        .and_then(|f| f.get("duration"))
        .and_then(|d| {
            d.as_f64()
                .or_else(|| d.as_str().and_then(|s| s.parse::<f64>().ok()))
        })
        .unwrap_or(0.0);
    Ok(dur)
}

pub async fn probe_media_valid(rt: &ResolvedRuntime, media_path: &Path, min_streams: usize) -> f64 {
    if !media_path.is_file() {
        return 0.0;
    }
    let Ok(meta) = fs::metadata(media_path) else {
        return 0.0;
    };
    if meta.len() < 1024 {
        return 0.0;
    }
    let Ok(info) = ffprobe_info(rt, media_path).await else {
        return 0.0;
    };
    let n_streams = info
        .get("streams")
        .and_then(|s| s.as_array())
        .map(|a| a.len())
        .unwrap_or(0);
    if n_streams < min_streams {
        return 0.0;
    }
    info.get("format")
        .and_then(|f| f.get("duration"))
        .and_then(|d| d.as_f64().or_else(|| d.as_str().and_then(|s| s.parse::<f64>().ok())))
        .unwrap_or(0.0)
}

pub async fn validate_mp3_file(rt: &ResolvedRuntime, path: &Path) -> bool {
    if !path.is_file() {
        return false;
    }
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    if meta.len() < 1024 {
        return false;
    }
    if rt.ffprobe.is_none() {
        return true;
    }
    probe_media_valid(rt, path, 1).await > 0.1
}

pub async fn slice_audio_stub(
    rt: &ResolvedRuntime,
    audio_path: &Path,
    start_s: f64,
    stub_dur: f64,
    a_delay_sec: f64,
    out_path: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<()> {
    let ffmpeg = rt.ffmpeg.as_ref().context("ffmpeg not found")?;
    let tmp = temp_output_path(out_path);
    let eff_start = (start_s - a_delay_sec.max(0.0)).max(0.0);
    let lead_pad = (a_delay_sec.max(0.0) - start_s).max(0.0);
    let mut args = vec![
        "-y".to_string(),
        "-hide_banner".to_string(),
        "-loglevel".to_string(),
        "error".to_string(),
    ];
    if eff_start > 0.001 {
        args.push("-ss".to_string());
        args.push(format!("{eff_start:.3}"));
    }
    args.extend([
        "-vn".to_string(),
        "-sn".to_string(),
        "-dn".to_string(),
        "-i".to_string(),
        audio_path.to_string_lossy().to_string(),
        "-f".to_string(),
        "lavfi".to_string(),
        "-i".to_string(),
        format!("color=c=black:s=64x64:r=1:d={:.3}", stub_dur.max(0.1)),
        "-map".to_string(),
        "1:v:0".to_string(),
        "-map".to_string(),
        "0:a:0".to_string(),
    ]);
    if lead_pad >= 0.05 {
        let ms = (lead_pad * 1000.0).round() as u64;
        args.push("-af".to_string());
        args.push(format!("adelay={ms}:all=1"));
    }
    args.extend([
        "-t".to_string(),
        format!("{:.3}", stub_dur.max(0.1)),
        "-c:v".to_string(),
        "libx264".to_string(),
        "-preset".to_string(),
        "ultrafast".to_string(),
        "-tune".to_string(),
        "stillimage".to_string(),
        "-pix_fmt".to_string(),
        "yuv420p".to_string(),
        "-c:a".to_string(),
        "aac".to_string(),
        "-b:a".to_string(),
        "96k".to_string(),
        "-ac".to_string(),
        "2".to_string(),
        "-ar".to_string(),
        "44100".to_string(),
        "-movflags".to_string(),
        "+faststart".to_string(),
        "-shortest".to_string(),
        tmp.to_string_lossy().to_string(),
    ]);
    let res = run_cmd_checked(ffmpeg, &args, Duration::from_secs(1800), cancel, true).await;
    if let Err(err) = res {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    crate::config::atomic_replace_file(&tmp, out_path)?;
    Ok(())
}

pub async fn mix_adaptive_audio(
    rt: &ResolvedRuntime,
    bg_media: &Path,
    bg_sync: Option<crate::vod_engine::RawAudioSync>,
    dub_parts: &[(ChunkSpan, PathBuf)],
    total_orig_dur: f64,
    mixed_m4a: &Path,
    work_dir: &Path,
    sink: &EventSink,
    stage_base_pct: f64,
    stage_span_pct: f64,
    overall_label: &str,
    cancel: Option<&AtomicBool>,
) -> Result<()> {
    let ffmpeg = rt.ffmpeg.as_ref().context("ffmpeg not found")?;
    let tmp_mixed = temp_output_path(mixed_m4a);
    let dub_parts_dir = work_dir.join("dub_parts");
    fs::create_dir_all(&dub_parts_dir)?;
    let mut temp_guard = TempFilesGuard::new();
    temp_guard.track(tmp_mixed.clone());

    let (vo_input_path, filter_str) = if dub_parts.len() == 1 {
        let dur_exact = dub_parts[0].0.duration_sec;
        let mut bg_chain = String::new();
        if let Some(s) = bg_sync {
            if s.a_delay >= 0.05 {
                let ms = (s.a_delay * 1000.0).round() as u64;
                bg_chain.push_str(&format!("adelay={ms}:all=1,"));
            }
        }
        let bg_trim = bg_sync
            .and_then(|s| s.trim_dur)
            .map(|t| t.min(total_orig_dur.max(1.0)))
            .unwrap_or(total_orig_dur.max(1.0));
        let flt = format!(
            "[0:a:0]{bg_chain}aresample=44100:async=1:first_pts=0,atrim=0:{bg_trim:.3},asetpts=PTS-STARTPTS,aformat=channel_layouts=stereo,asplit=2[bg_a][bg_b];\
[bg_a]volume=0.30[bg_floor];\
[bg_b]volume=0.70[bg_top];\
[1:a:0]aresample=44100:async=1:first_pts=0,aformat=channel_layouts=stereo,apad=whole_dur={dur_exact:.3},atrim=0:{dur_exact:.3},asplit=2[vo_sc][vo_mix];\
[bg_top][vo_sc]sidechaincompress=threshold=0.012:ratio=20:attack=30:release=320:knee=2.5:level_sc=8[bg_top_d];\
[bg_floor][bg_top_d]amix=inputs=2:duration=first:normalize=0[bg_final];\
[bg_final][vo_mix]amix=inputs=2:duration=first:normalize=0,\
alimiter=limit=0.95:attack=5:release=50:level=disabled[out]"
        );
        sink.info("Single-pass adaptive ducking mix (30% -> 100%, no temp WAV)...");
        (dub_parts[0].1.clone(), flt)
    } else {
        let mut aligned_wavs = Vec::with_capacity(dub_parts.len());
        for (idx, (sp, mp3)) in dub_parts.iter().enumerate() {
            if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                bail!("Cancelled by user");
            }
            let wav_path = dub_parts_dir.join(format!("aligned_{:02}.wav", sp.index));
            let tmp_wav = temp_output_path(&wav_path);
            temp_guard.track(wav_path.clone());
            temp_guard.track(tmp_wav.clone());
            let dur_exact = sp.duration_sec;
            sink.progress(
                "mix",
                (100.0 * idx as f64) / (dub_parts.len().max(1) as f64),
                format!("Aligning {} ({dur_exact:.0}s)...", mp3.file_name().and_then(|n| n.to_str()).unwrap_or("mp3")),
                Some(stage_base_pct + stage_span_pct * 0.72),
                Some(format!("{overall_label}Aligning dub audio")),
            );
            let af = format!(
                "aresample=44100:async=1:first_pts=0,aformat=sample_fmts=s16:channel_layouts=stereo,apad=whole_dur={dur_exact:.3},atrim=0:{dur_exact:.3}"
            );
            let args = vec![
                "-y".to_string(),
                "-hide_banner".to_string(),
                "-loglevel".to_string(),
                "error".to_string(),
                "-i".to_string(),
                mp3.to_string_lossy().to_string(),
                "-af".to_string(),
                af,
                "-rf64".to_string(),
                "auto".to_string(),
                tmp_wav.to_string_lossy().to_string(),
            ];
            let r = run_cmd_checked(ffmpeg, &args, Duration::from_secs(1800), cancel, true).await;
            if let Err(err) = r {
                return Err(err);
            }
            crate::config::atomic_replace_file(&tmp_wav, &wav_path)?;
            aligned_wavs.push(wav_path);
        }

        let concat_txt = dub_parts_dir.join("concat_wavs.txt");
        temp_guard.track(concat_txt.clone());
        let mut f = File::create(&concat_txt)?;
        for w in &aligned_wavs {
            let safe_w = format_concat_path(w);
            writeln!(f, "file '{safe_w}'")?;
        }
        f.flush()?;

        let full_vo_wav = dub_parts_dir.join("full_vo.wav");
        let tmp_full = temp_output_path(&full_vo_wav);
        temp_guard.track(full_vo_wav.clone());
        temp_guard.track(tmp_full.clone());
        let concat_args = vec![
            "-y".to_string(),
            "-hide_banner".to_string(),
            "-loglevel".to_string(),
            "error".to_string(),
            "-f".to_string(),
            "concat".to_string(),
            "-safe".to_string(),
            "0".to_string(),
            "-i".to_string(),
            concat_txt.to_string_lossy().to_string(),
            "-c".to_string(),
            "copy".to_string(),
            "-rf64".to_string(),
            "auto".to_string(),
            tmp_full.to_string_lossy().to_string(),
        ];
        if let Err(err) = run_cmd_checked(ffmpeg, &concat_args, Duration::from_secs(1800), cancel, true).await {
            return Err(err);
        }
        crate::config::atomic_replace_file(&tmp_full, &full_vo_wav)?;
        sink.info("Mixing multi-chunk adaptive ducking track (30% -> 100%)...");
        (full_vo_wav, build_adaptive_ducking_filter(bg_sync, total_orig_dur))
    };

    let mut mix_args = vec![
        "-y".to_string(),
        "-hide_banner".to_string(),
        "-loglevel".to_string(),
        "warning".to_string(),
        "-progress".to_string(),
        "pipe:1".to_string(),
        "-nostats".to_string(),
        "-vn".to_string(),
        "-sn".to_string(),
        "-dn".to_string(),
    ];
    if let Some(s) = bg_sync {
        if s.a_seek >= 0.05 {
            mix_args.push("-ss".to_string());
            mix_args.push(format!("{:.3}", s.a_seek));
        }
    }
    mix_args.extend([
        "-i".to_string(),
        bg_media.to_string_lossy().to_string(),
        "-i".to_string(),
        vo_input_path.to_string_lossy().to_string(),
        "-filter_complex".to_string(),
        filter_str,
        "-map".to_string(),
        "[out]".to_string(),
        "-vn".to_string(),
        "-c:a".to_string(),
        "aac".to_string(),
        "-b:a".to_string(),
        "192k".to_string(),
        "-movflags".to_string(),
        "+faststart".to_string(),
        tmp_mixed.to_string_lossy().to_string(),
    ]);
    let (mut child, mut out_rx, mut err_rx) = spawn_streaming_in_job(ffmpeg, &mix_args, true)
        .context("spawn ffmpeg mix")?;
    let err_task = tokio::spawn(async move {
        let mut tail = Vec::new();
        while let Some(ln) = err_rx.recv().await {
            tail.push(ln);
            if tail.len() > 60 {
                tail.remove(0);
            }
        }
        tail.join("\n")
    });

    let mix_start = Instant::now();
    let mut last_progress = Instant::now();
    let max_idle = Duration::from_secs(300);
    let max_total = Duration::from_secs(((total_orig_dur * 2.0).max(1800.0)).min(14400.0) as u64);
    let mut last_emit = Instant::now() - Duration::from_secs(10);
    let mut tick = tokio::time::interval(Duration::from_millis(150));
    loop {
        tokio::select! {
            _ = tick.tick() => {
                if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                    child.terminate();
                    err_task.abort();
                    bail!("Mix cancelled by user");
                }
                if last_progress.elapsed() > max_idle {
                    child.terminate();
                    err_task.abort();
                    bail!("ffmpeg mix stalled (no progress for {}s)", max_idle.as_secs());
                }
                if mix_start.elapsed() > max_total {
                    child.terminate();
                    err_task.abort();
                    bail!("ffmpeg mix exceeded total timeout ({}s)", max_total.as_secs());
                }
            }
            line_opt = out_rx.recv() => {
                match line_opt {
                    Some(ln) => {
                        last_progress = Instant::now();
                        if let Some(us_str) = ln.strip_prefix("out_time_us=") {
                            if let Ok(us) = us_str.trim().parse::<f64>() {
                                let pct = ((us / 1e6) / total_orig_dur.max(1.0) * 100.0).clamp(0.0, 100.0);
                                if last_emit.elapsed() >= Duration::from_millis(600) {
                                    last_emit = Instant::now();
                                    sink.progress(
                                        "mix",
                                        pct,
                                        format!("Ducking mix 30%/100%: {pct:.1}%"),
                                        Some(stage_base_pct + stage_span_pct * (0.75 + 0.18 * pct / 100.0)),
                                        Some(format!("{overall_label}Mixing audio {pct:.0}%")),
                                    );
                                }
                            }
                        }
                    }
                    None => break,
                }
            }
        }
    }

    let status = child.wait().await?;
    let err_tail = err_task.await.unwrap_or_default();
    if status != 0 {
        bail!("ffmpeg mix failed (exit {status}): {err_tail}");
    }
    crate::config::atomic_replace_file(&tmp_mixed, mixed_m4a)?;
    temp_guard.disarm();
    // Always remove intermediate multi-chunk WAVs right after success as well.
    if dub_parts.len() > 1 {
        for p in &temp_guard.paths {
            if p != &tmp_mixed {
                let _ = fs::remove_file(p);
            }
        }
    }
    Ok(())
}

pub async fn mux_dual_track_mkv(
    rt: &ResolvedRuntime,
    video_media: &Path,
    mixed_m4a: &Path,
    out_mkv: &Path,
    src_lang: &str,
    dst_lang: &str,
    expected_dur: f64,
    cancel: Option<&AtomicBool>,
) -> Result<(f64, usize)> {
    let ffmpeg = rt.ffmpeg.as_ref().context("ffmpeg not found")?;
    let tmp_final = temp_output_path(out_mkv);
    let dst_iso = iso639_2(dst_lang, "rus");
    let src_iso = iso639_2(src_lang, "und");
    let args = vec![
        "-y".to_string(),
        "-hide_banner".to_string(),
        "-loglevel".to_string(),
        "warning".to_string(),
        "-i".to_string(),
        video_media.to_string_lossy().to_string(),
        "-i".to_string(),
        mixed_m4a.to_string_lossy().to_string(),
        "-map".to_string(),
        "0:v:0".to_string(),
        "-map".to_string(),
        "1:a:0".to_string(),
        "-map".to_string(),
        "0:a:0".to_string(),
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
    ];
    if let Err(err) = run_cmd_checked(ffmpeg, &args, Duration::from_secs(7200), cancel, false).await {
        let _ = fs::remove_file(&tmp_final);
        return Err(err);
    }
    let info = ffprobe_info(rt, &tmp_final).await?;
    let streams = info
        .get("streams")
        .and_then(|s| s.as_array())
        .map(|a| a.len())
        .unwrap_or(0);
    let dur = info
        .get("format")
        .and_then(|f| f.get("duration"))
        .and_then(|d| d.as_f64().or_else(|| d.as_str().and_then(|s| s.parse::<f64>().ok())))
        .unwrap_or(0.0);
    if dur <= 1.0 || streams < 3 || (expected_dur > 5.0 && dur < expected_dur * 0.85) {
        let _ = fs::remove_file(&tmp_final);
        bail!(
            "Invalid output MKV {}: dur={dur:.2}s (expected ~{expected_dur:.2}s), streams={streams}",
            out_mkv.display()
        );
    }
    crate::config::atomic_replace_file(&tmp_final, out_mkv)?;
    Ok((dur, streams))
}

#[derive(Debug, Clone)]
pub struct MergeSignatures {
    pub need_reencode: bool,
    pub first_width: u32,
    pub first_height: u32,
    pub min_audio_count: usize,
    pub sum_duration: f64,
}

pub async fn probe_merge_signatures(
    rt: &ResolvedRuntime,
    inputs: &[PathBuf],
) -> Result<MergeSignatures> {
    let mut sigs = Vec::new();
    let mut first_w = 1920u32;
    let mut first_h = 1080u32;
    let mut first_v_set = false;
    let mut min_a = usize::MAX;
    let mut sum_dur = 0.0;
    let mut missing_track = false;

    for p in inputs {
        let info = ffprobe_info(rt, p).await?;
        let dur = info
            .get("format")
            .and_then(|f| f.get("duration"))
            .and_then(|d| d.as_f64().or_else(|| d.as_str().and_then(|s| s.parse::<f64>().ok())))
            .unwrap_or(0.0);
        sum_dur += dur;
        let streams = info
            .get("streams")
            .and_then(|s| s.as_array())
            .cloned()
            .unwrap_or_default();
        let vs: Vec<&Value> = streams
            .iter()
            .filter(|s| s.get("codec_type").and_then(|x| x.as_str()) == Some("video"))
            .collect();
        let aus: Vec<&Value> = streams
            .iter()
            .filter(|s| s.get("codec_type").and_then(|x| x.as_str()) == Some("audio"))
            .collect();
        if vs.is_empty() || aus.is_empty() {
            missing_track = true;
        }
        if !first_v_set {
            if let Some(v0) = vs.first() {
                first_w = v0.get("width").and_then(|x| x.as_u64()).unwrap_or(1920) as u32;
                first_h = v0.get("height").and_then(|x| x.as_u64()).unwrap_or(1080) as u32;
                first_v_set = true;
            }
        }
        min_a = min_a.min(aus.len());
        let v_sig = vs
            .first()
            .map(|s| {
                format!(
                    "{}|{}x{}|{}|{}",
                    s.get("codec_name").and_then(|x| x.as_str()).unwrap_or(""),
                    s.get("width").and_then(|x| x.as_u64()).unwrap_or(0),
                    s.get("height").and_then(|x| x.as_u64()).unwrap_or(0),
                    s.get("pix_fmt").and_then(|x| x.as_str()).unwrap_or(""),
                    s.get("r_frame_rate").and_then(|x| x.as_str()).unwrap_or("")
                )
            })
            .unwrap_or_default();
        let a_sig: Vec<String> = aus
            .iter()
            .map(|s| {
                format!(
                    "{}|{}|{}",
                    s.get("codec_name").and_then(|x| x.as_str()).unwrap_or(""),
                    s.get("sample_rate")
                        .and_then(|x| x.as_str().map(|t| t.to_string()).or_else(|| x.as_u64().map(|n| n.to_string())))
                        .unwrap_or_default(),
                    s.get("channels").and_then(|x| x.as_u64()).unwrap_or(0)
                )
            })
            .collect();
        sigs.push(format!("{v_sig}::{}", a_sig.join(",")));
    }

    let first_sig = sigs.first().cloned().unwrap_or_default();
    let need_reencode = missing_track || sigs.iter().any(|s| s != &first_sig);
    Ok(MergeSignatures {
        need_reencode,
        first_width: ((first_w / 2) * 2).max(2),
        first_height: ((first_h / 2) * 2).max(2),
        min_audio_count: if min_a == usize::MAX { 0 } else { min_a },
        sum_duration: sum_dur,
    })
}

pub fn merge_required_gb(total_parts_bytes: u64, need_reencode: bool) -> f64 {
    let mult = if need_reencode { 1.15 } else { 1.05 };
    (((total_parts_bytes as f64) * mult) / (1024.0 * 1024.0 * 1024.0) + 5.0)
        .mul_add(100.0, 0.0)
        .round()
        / 100.0
}

pub async fn merge_mkvs(
    rt: &ResolvedRuntime,
    inputs: &[PathBuf],
    out_path: &Path,
    src_lang: &str,
    dst_lang: &str,
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Result<PathBuf> {
    if inputs.len() < 2 {
        bail!("Merge requires at least 2 MKV files.");
    }
    for p in inputs {
        if !p.is_file() {
            bail!("Input file not found: {}", p.display());
        }
    }
    let ffmpeg = rt.ffmpeg.as_ref().context("ffmpeg not found")?;
    let out_res = out_path.to_path_buf();
    if let Some(parent) = out_res.parent() {
        fs::create_dir_all(parent)?;
    }

    let sig = probe_merge_signatures(rt, inputs).await?;
    let dst_iso = iso639_2(dst_lang, "rus");
    let src_iso = iso639_2(src_lang, "und");
    let tmp_out = temp_output_path(&out_res);

    let res = if !sig.need_reencode {
        let list_file = out_res.with_extension("concat.txt");
        {
            let mut f = File::create(&list_file)?;
            for p in inputs {
                let safe_p = format_concat_path(p);
                writeln!(f, "file '{safe_p}'")?;
            }
            f.flush()?;
        }
        sink.progress(
            "merge",
            50.0,
            format!(
                "Stream-copy concat of {} files into {}...",
                inputs.len(),
                out_res.file_name().and_then(|n| n.to_str()).unwrap_or("output.mkv")
            ),
            None,
            None,
        );
        let mut args = vec![
            "-y".to_string(),
            "-hide_banner".to_string(),
            "-loglevel".to_string(),
            "warning".to_string(),
            "-f".to_string(),
            "concat".to_string(),
            "-safe".to_string(),
            "0".to_string(),
            "-i".to_string(),
            list_file.to_string_lossy().to_string(),
            "-map".to_string(),
            "0:v".to_string(),
            "-map".to_string(),
            "0:a".to_string(),
            "-c".to_string(),
            "copy".to_string(),
        ];
        if sig.min_audio_count >= 2 {
            args.extend([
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
            ]);
        }
        args.push(tmp_out.to_string_lossy().to_string());
        let r = run_cmd_checked(ffmpeg, &args, Duration::from_secs(7200), cancel, false).await;
        let _ = fs::remove_file(&list_file);
        r
    } else {
        sink.info("Codecs/parameters differ between parts; normalizing via libx264 veryfast crf 18...");
        sink.progress(
            "merge",
            30.0,
            format!("Normalizing & merging {} parts...", inputs.len()),
            None,
            None,
        );
        let w = sig.first_width;
        let h = sig.first_height;
        let n_a = sig.min_audio_count.max(1);
        let mut args = vec![
            "-y".to_string(),
            "-hide_banner".to_string(),
            "-loglevel".to_string(),
            "warning".to_string(),
        ];
        for p in inputs {
            args.push("-i".to_string());
            args.push(p.to_string_lossy().to_string());
        }
        let mut f_parts = Vec::new();
        let mut concat_in = Vec::new();
        for i in 0..inputs.len() {
            f_parts.push(format!(
                "[{i}:v:0]scale={w}:{h}:force_original_aspect_ratio=decrease,pad={w}:{h}:(ow-iw)/2:(oh-ih)/2,setsar=1,format=yuv420p[v{i}]"
            ));
            concat_in.push(format!("[v{i}]"));
            for ai in 0..n_a {
                f_parts.push(format!(
                    "[{i}:a:{ai}]aresample=44100:async=1:first_pts=0,aformat=channel_layouts=stereo[a{i}_{ai}]"
                ));
                concat_in.push(format!("[a{i}_{ai}]"));
            }
        }
        let out_a_labels: String = (0..n_a).map(|ai| format!("[outa{ai}]")).collect();
        f_parts.push(format!(
            "{}concat=n={}:v=1:a={n_a}[outv]{out_a_labels}",
            concat_in.join(""),
            inputs.len()
        ));
        args.push("-filter_complex".to_string());
        args.push(f_parts.join(";"));
        args.push("-map".to_string());
        args.push("[outv]".to_string());
        for ai in 0..n_a {
            args.push("-map".to_string());
            args.push(format!("[outa{ai}]"));
        }
        args.extend([
            "-c:v".to_string(),
            "libx264".to_string(),
            "-preset".to_string(),
            "veryfast".to_string(),
            "-crf".to_string(),
            "18".to_string(),
            "-c:a".to_string(),
            "aac".to_string(),
            "-b:a".to_string(),
            "192k".to_string(),
        ]);
        if n_a >= 2 {
            args.extend([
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
            ]);
        }
        args.push(tmp_out.to_string_lossy().to_string());
        run_cmd_checked(ffmpeg, &args, Duration::from_secs(7200), cancel, false).await
    };

    if let Err(err) = res {
        let _ = fs::remove_file(&tmp_out);
        return Err(err);
    }

    let out_info = ffprobe_info(rt, &tmp_out).await?;
    let out_streams = out_info
        .get("streams")
        .and_then(|s| s.as_array())
        .map(|a| a.len())
        .unwrap_or(0);
    let dur = out_info
        .get("format")
        .and_then(|f| f.get("duration"))
        .and_then(|d| d.as_f64().or_else(|| d.as_str().and_then(|s| s.parse::<f64>().ok())))
        .unwrap_or(0.0);
    if dur <= 1.0 || out_streams < 2 || (sig.sum_duration > 0.0 && dur < sig.sum_duration * 0.85) {
        let _ = fs::remove_file(&tmp_out);
        bail!(
            "Merged MKV validation failed ({}): dur={dur:.2}s (expected ~{:.2}s), streams={out_streams}",
            out_res.display(),
            sig.sum_duration
        );
    }
    crate::config::atomic_replace_file(&tmp_out, &out_res)?;
    sink.info(format!(
        "[DONE] Merged {} parts -> {} ({dur:.2}s, {out_streams} streams)",
        inputs.len(),
        out_res.display()
    ));
    Ok(out_res)
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            other => out.push(other),
        }
    }
    out
}

pub fn build_xspf_xml(parts: &[PathBuf], title: &str) -> Result<String> {
    if parts.is_empty() {
        bail!("Parts list for XSPF playlist is empty.");
    }
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<playlist version=\"1\" xmlns=\"http://xspf.org/ns/0/\">\n",
    );
    xml.push_str(&format!("  <title>{}</title>\n  <trackList>\n", xml_escape(title)));
    for p in parts {
        let abs = p.canonicalize().unwrap_or_else(|_| p.clone());
        // Strip Windows extended-length \\?\ prefix if present so VLC reads file:/// normally
        let cleaned_path = {
            let s = abs.to_string_lossy().to_string();
            if let Some(rest) = s.strip_prefix(r"\\?\") {
                PathBuf::from(rest)
            } else {
                abs
            }
        };
        let uri = Url::from_file_path(&cleaned_path)
            .map(|u| u.to_string())
            .unwrap_or_else(|_| format!("file:///{}", cleaned_path.to_string_lossy().replace('\\', "/")));
        let name = p
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("part.mkv");
        xml.push_str(&format!(
            "    <track>\n      <location>{}</location>\n      <title>{}</title>\n    </track>\n",
            xml_escape(&uri),
            xml_escape(name)
        ));
    }
    xml.push_str("  </trackList>\n</playlist>\n");
    Ok(xml)
}

pub fn write_xspf_playlist(parts: &[PathBuf], out_path: &Path, title: &str) -> Result<PathBuf> {
    let out_res = if out_path
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.eq_ignore_ascii_case("xspf"))
        .unwrap_or(false)
    {
        out_path.to_path_buf()
    } else {
        out_path.with_extension("xspf")
    };
    if let Some(parent) = out_res.parent() {
        fs::create_dir_all(parent)?;
    }
    let eff_title = if title.trim().is_empty() {
        out_res
            .file_stem()
            .and_then(|n| n.to_str())
            .unwrap_or("playlist")
    } else {
        title
    };
    let xml = build_xspf_xml(parts, eff_title)?;
    let tmp = temp_output_path(&out_res);
    fs::write(&tmp, xml.as_bytes())?;
    crate::config::atomic_replace_file(&tmp, &out_res)?;
    Ok(out_res)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn temp_output_path_is_unique_within_same_pid() {
        let base = Path::new("M:/tmp/dub_src_01.mp4");
        let a = temp_output_path(base);
        let b = temp_output_path(base);
        assert_ne!(a, b);
    }

    #[test]
    fn compute_chunk_spans_respects_cap_and_tail_absorb() {
        let one = compute_chunk_spans(3600.0, 14400);
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].stub_duration_sec, 3600.0);

        // 4h + 3s absorbed into single chunk with stub capped at 14400
        let absorb1 = compute_chunk_spans(14403.0, 14400);
        assert_eq!(absorb1.len(), 1);
        assert_eq!(absorb1[0].stub_duration_sec, 14400.0);
        assert_eq!(absorb1[0].duration_sec, 14403.0);

        // 8h + 4s absorbed into chunk 2
        let absorb2 = compute_chunk_spans(28804.0, 14400);
        assert_eq!(absorb2.len(), 2);
        assert_eq!(absorb2[1].stub_duration_sec, 14400.0);
        assert_eq!(absorb2[1].duration_sec, 14404.0);

        // 9h -> 3 chunks (4h, 4h, 1h)
        let three = compute_chunk_spans(32400.0, 14400);
        assert_eq!(three.len(), 3);
        assert_eq!(three[2].start_sec, 28800.0);
        assert_eq!(three[2].duration_sec, 3600.0);

        // Cap enforcement even if caller passes >14400
        let capped = compute_chunk_spans(20000.0, 99999);
        assert_eq!(capped.len(), 2);
        assert_eq!(capped[0].stub_duration_sec, 14400.0);

        assert!(compute_chunk_spans(0.0, 14400).is_empty());
        assert!(compute_chunk_spans(f64::NAN, 14400).is_empty());
    }

    #[test]
    fn parse_time_and_fmt_hms_roundtrip() {
        assert_eq!(parse_time_sec("01:02:03").unwrap(), Some(3723.0));
        assert_eq!(parse_time_sec("05:30").unwrap(), Some(330.0));
        assert_eq!(parse_time_sec("90").unwrap(), Some(90.0));
        assert_eq!(parse_time_sec("end").unwrap(), None);
        assert_eq!(parse_time_sec("").unwrap(), None);
        assert!(parse_time_sec("-5").is_err());
        assert!(parse_time_sec("1:2:3:4").is_err());
        assert_eq!(fmt_hms(3723.0, ":"), "01:02:03");
        assert_eq!(fmt_hms(3723.0, "-"), "01-02-03");
    }

    #[test]
    fn sanitize_and_video_id_work() {
        assert_eq!(sanitize_filename(r#"A/B:C*"D"? <test>."#, 80), "A_B_C_D_ _test_");
        assert_eq!(sanitize_filename("...", 80), "video");
        assert_eq!(
            extract_video_id("https://www.youtube.com/watch?v=dQw4w9WgXcQ&t=10"),
            Some("dQw4w9WgXcQ".to_string())
        );
        assert_eq!(
            extract_video_id("https://youtu.be/AbCdEf12345"),
            Some("AbCdEf12345".to_string())
        );
        assert_eq!(
            extract_video_id("https://youtube.com/live/ZzYyXx98765"),
            Some("ZzYyXx98765".to_string())
        );
        assert_eq!(extract_video_id("https://example.com"), None);
    }

    #[test]
    fn xspf_escapes_xml_entities() {
        let parts = vec![
            PathBuf::from("M:/tmp/Rock & Roll <Part 1> \"RU\".mkv"),
            PathBuf::from("M:/tmp/Part '2'.mkv"),
        ];
        let xml = build_xspf_xml(&parts, "A & B <Live>").unwrap();
        assert!(xml.contains("<title>A &amp; B &lt;Live&gt;</title>"));
        assert!(xml.contains("Rock &amp; Roll &lt;Part 1&gt; &quot;RU&quot;.mkv"));
        assert!(xml.contains("Part &apos;2&apos;.mkv"));
        assert!(xml.contains("file:///"));
    }

    #[test]
    fn strip_part_suffix_preserves_inner_part_text() {
        assert_eq!(strip_part_suffix("stream_part_one_part1_RU"), "stream_part_one");
        assert_eq!(strip_part_suffix("my_part2_title_part3_RU"), "my_part2_title");
        assert_eq!(strip_part_suffix("solo_RU"), "solo");
        assert_eq!(strip_part_suffix("foo_part2"), "foo");
    }

    #[test]
    fn format_concat_path_normalizes_windows_prefix_and_quotes() {
        let p = Path::new(r"\\?\M:\dir\it's here\a.wav");
        assert_eq!(format_concat_path(p), "M:/dir/it'\\''s here/a.wav");
    }

    #[test]
    fn parse_range_label_bounds_handles_variants() {
        assert_eq!(parse_range_label_bounds("full"), (Some(0.0), None));
        assert_eq!(parse_range_label_bounds("local"), (Some(0.0), None));
        assert_eq!(parse_range_label_bounds("part1"), (Some(0.0), None));
        assert_eq!(parse_range_label_bounds("part2"), (Some(14400.0), None));
        assert_eq!(
            parse_range_label_bounds("01-00-00_02-30-00"),
            (Some(3600.0), Some(9000.0))
        );
        assert_eq!(parse_range_label_bounds("00-30-00_end"), (Some(1800.0), None));
        assert_eq!(parse_range_label_bounds("invalid"), (None, None));
    }
}
