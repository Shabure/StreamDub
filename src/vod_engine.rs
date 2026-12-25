use crate::config::ResolvedRuntime;
use crate::events::EventSink;
use crate::media::{ffprobe_info, probe_media_valid, temp_output_path};
use crate::proc_job::run_cmd_capture;
use crate::youtube::{
    get_ytdlp_metadata_fresh, invalidate_meta_cache, ChunkLedger, VOD_CLIENT_ROTATION,
    VOD_COOKIE_CLIENT_ROTATION,
};
use anyhow::{bail, Context, Result};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};
use tokio::sync::{Notify, RwLock};
use url::Url;

pub const DEFAULT_MIN_WORKERS: usize = 4;
pub const DEFAULT_BASE_WORKERS: usize = 12;
pub const DEFAULT_MAX_WORKERS: usize = 18;
pub const MAX_REFRESHES_PER_WINDOW: usize = 8;
pub const REFRESH_WINDOW_SEC: u64 = 600;
const MAX_HEAD_PROBE_BYTES: usize = 8 * 1024 * 1024;
const INITIAL_HEAD_PROBE_BYTES: u64 = 524_288;

/// Rolling throughput tracker (bytes/sec over sliding window) for AIMD & rollback.
#[derive(Debug)]
pub struct RollingSpeedTracker {
    window_sec: f64,
    samples: Mutex<VecDeque<(Instant, u64)>>,
}

impl RollingSpeedTracker {
    pub fn new(window_sec: f64) -> Self {
        Self {
            window_sec: window_sec.max(2.0),
            samples: Mutex::new(VecDeque::new()),
        }
    }

    pub fn record(&self, bytes_len: u64) {
        if let Ok(mut q) = self.samples.lock() {
            let now = Instant::now();
            q.push_back((now, bytes_len));
            while let Some(&(ts, _)) = q.front() {
                if now.duration_since(ts).as_secs_f64() > self.window_sec {
                    q.pop_front();
                } else {
                    break;
                }
            }
        }
    }

    pub fn bytes_per_sec(&self) -> f64 {
        let Ok(mut q) = self.samples.lock() else {
            return 0.0;
        };
        let now = Instant::now();
        while let Some(&(ts, _)) = q.front() {
            if now.duration_since(ts).as_secs_f64() > self.window_sec {
                q.pop_front();
            } else {
                break;
            }
        }
        if q.is_empty() {
            return 0.0;
        }
        let sum: u64 = q.iter().map(|&(_, b)| b).sum();
        let span = now
            .duration_since(q.front().unwrap().0)
            .as_secs_f64()
            .max(1.0);
        (sum as f64) / span
    }
}

/// Anti-ban guard limiting YouTube URL refresh calls inside a sliding 10-minute window.
#[derive(Debug)]
pub struct RefreshRateGuard {
    max_calls: usize,
    window: Duration,
    calls: Mutex<VecDeque<Instant>>,
}

impl RefreshRateGuard {
    pub fn new(max_calls: usize, window_sec: u64) -> Self {
        Self {
            max_calls: max_calls.max(1),
            window: Duration::from_secs(window_sec.max(10)),
            calls: Mutex::new(VecDeque::new()),
        }
    }

    pub fn default_guard() -> Self {
        Self::new(MAX_REFRESHES_PER_WINDOW, REFRESH_WINDOW_SEC)
    }

    pub fn try_acquire(&self) -> bool {
        let Ok(mut q) = self.calls.lock() else {
            return false;
        };
        let now = Instant::now();
        while let Some(&ts) = q.front() {
            if now.duration_since(ts) > self.window {
                q.pop_front();
            } else {
                break;
            }
        }
        if q.len() >= self.max_calls {
            return false;
        }
        q.push_back(now);
        true
    }

    #[allow(dead_code)]
    pub fn remaining(&self) -> usize {
        let Ok(mut q) = self.calls.lock() else {
            return 0;
        };
        let now = Instant::now();
        while let Some(&ts) = q.front() {
            if now.duration_since(ts) > self.window {
                q.pop_front();
            } else {
                break;
            }
        }
        self.max_calls.saturating_sub(q.len())
    }
}

/// Dynamic AIMD worker gate (12 -> 18 ramp-up, multiplicative backoff on 429/503, bad-host ban).
pub struct AdaptiveConcurrencyGate {
    inner: Mutex<GateState>,
    active: AtomicUsize,
    notify: Notify,
}

#[derive(Debug)]
struct GateState {
    current: usize,
    min_w: usize,
    max_w: usize,
    prev_good: usize,
    prev_good_bps: f64,
    ok_streak: usize,
    last_adjust: Instant,
    banned_hosts: HashMap<String, Instant>,
    host_errors: HashMap<String, usize>,
}

pub struct GatePermit<'a> {
    gate: &'a AdaptiveConcurrencyGate,
}

impl Drop for GatePermit<'_> {
    fn drop(&mut self) {
        self.gate.active.fetch_sub(1, Ordering::AcqRel);
        self.gate.notify.notify_waiters();
    }
}

impl AdaptiveConcurrencyGate {
    pub fn new(user_workers: usize, allow_ramp_up: bool) -> Self {
        let base = user_workers.clamp(1, DEFAULT_BASE_WORKERS);
        let max_w = if allow_ramp_up {
            user_workers.max(base).min(DEFAULT_MAX_WORKERS).max(DEFAULT_BASE_WORKERS)
        } else {
            base
        };
        Self {
            inner: Mutex::new(GateState {
                current: base,
                min_w: DEFAULT_MIN_WORKERS.min(base),
                max_w,
                prev_good: base,
                prev_good_bps: 0.0,
                ok_streak: 0,
                last_adjust: Instant::now(),
                banned_hosts: HashMap::new(),
                host_errors: HashMap::new(),
            }),
            active: AtomicUsize::new(0),
            notify: Notify::new(),
        }
    }

    pub fn current_limit(&self) -> usize {
        self.inner.lock().map(|g| g.current).unwrap_or(DEFAULT_BASE_WORKERS)
    }

    #[allow(dead_code)]
    pub fn active_count(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }

    pub async fn acquire_slot<'a>(&'a self, cancel: Option<&AtomicBool>) -> Result<GatePermit<'a>> {
        loop {
            if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                bail!("Download cancelled");
            }
            let limit = self.current_limit().max(1);
            let cur = self.active.load(Ordering::Acquire);
            if cur < limit {
                if self
                    .active
                    .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return Ok(GatePermit { gate: self });
                }
                continue;
            }
            tokio::select! {
                _ = self.notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(150)) => {}
            }
        }
    }

    pub fn is_host_banned(&self, host: &str) -> bool {
        let Ok(mut g) = self.inner.lock() else {
            return false;
        };
        if let Some(&until) = g.banned_hosts.get(host) {
            if Instant::now() < until {
                return true;
            }
            g.banned_hosts.remove(host);
        }
        false
    }

    pub fn record_success(&self, host: &str, current_bps: f64) -> usize {
        let new_lim = {
            let Ok(mut g) = self.inner.lock() else {
                return DEFAULT_BASE_WORKERS;
            };
            g.host_errors.remove(host);
            g.ok_streak += 1;
            if current_bps > g.prev_good_bps * 1.05 {
                g.prev_good = g.current;
                g.prev_good_bps = current_bps;
            }
            if g.ok_streak >= 8 && g.current < g.max_w && g.last_adjust.elapsed() >= Duration::from_secs(3) {
                g.current += 1;
                g.ok_streak = 0;
                g.last_adjust = Instant::now();
            }
            if g.current > g.prev_good
                && g.prev_good_bps > 100_000.0
                && current_bps > 0.0
                && current_bps < g.prev_good_bps * 0.65
                && g.last_adjust.elapsed() >= Duration::from_secs(6)
            {
                g.current = g.prev_good.max(g.min_w);
                g.last_adjust = Instant::now();
            }
            g.current
        };
        self.notify.notify_waiters();
        new_lim
    }

    pub fn clear_host_bans(&self) {
        if let Ok(mut g) = self.inner.lock() {
            g.banned_hosts.clear();
            g.host_errors.clear();
        }
    }

    pub fn record_throttle_or_error(&self, host: &str, status: u16) -> usize {
        let new_lim = {
            let Ok(mut g) = self.inner.lock() else {
                return DEFAULT_MIN_WORKERS;
            };
            g.ok_streak = 0;
            let cur_ec = {
                let ec = g.host_errors.entry(host.to_string()).or_insert(0);
                *ec += 1;
                *ec
            };
            // Only ban after 3 consecutive errors so the first 403/429 can immediately retry after URL refresh.
            if cur_ec >= 3 {
                g.banned_hosts
                    .insert(host.to_string(), Instant::now() + Duration::from_secs(90));
            }
            if status == 429 || status == 503 {
                g.current = ((g.current * 2) / 3).max(g.min_w);
                g.last_adjust = Instant::now();
            } else if cur_ec >= 4 {
                g.current = (g.current.saturating_sub(1)).max(g.min_w);
                g.last_adjust = Instant::now();
            }
            g.current
        };
        self.notify.notify_waiters();
        new_lim
    }
}

pub fn url_host(raw: &str) -> String {
    Url::parse(raw)
        .ok()
        .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()))
        .unwrap_or_default()
}

pub fn looks_like_html(data: &[u8], content_type: &str) -> bool {
    let ct = content_type.to_ascii_lowercase();
    if ct.contains("text/html") || ct.contains("application/xhtml") {
        return true;
    }
    let head_len = data.len().min(64);
    let head = String::from_utf8_lossy(&data[..head_len]).trim_start().to_ascii_lowercase();
    head.starts_with("<!doctype html") || head.starts_with("<html") || head.starts_with("<head")
}

pub fn content_length_matches(header_val: Option<&str>, data_len: usize) -> bool {
    let Some(v) = header_val else {
        return true;
    };
    match v.trim().parse::<usize>() {
        Ok(expected) if expected > 0 => data_len == expected,
        _ => true,
    }
}

// ---------- Pure-Rust EBML / WebM Parser & Validator ----------

pub fn read_ebml_id(buf: &[u8], pos: usize) -> Option<(u32, usize)> {
    let &b0 = buf.get(pos)?;
    if b0 == 0 {
        return None;
    }
    let mut len = 1usize;
    let mut mask = 0x80u8;
    while len <= 4 && (b0 & mask) == 0 {
        mask >>= 1;
        len += 1;
    }
    if len > 4 || pos + len > buf.len() {
        return None;
    }
    let mut id = 0u32;
    for i in 0..len {
        id = (id << 8) | (buf[pos + i] as u32);
    }
    Some((id, len))
}

pub fn read_ebml_size_ex(buf: &[u8], pos: usize) -> Option<(u64, usize, bool)> {
    let &b0 = buf.get(pos)?;
    if b0 == 0 {
        return None;
    }
    let mut len = 1usize;
    let mut mask = 0x80u8;
    while len <= 8 && (b0 & mask) == 0 {
        mask >>= 1;
        len += 1;
    }
    if len > 8 || pos + len > buf.len() {
        return None;
    }
    let mut val = (b0 & (mask - 1)) as u64;
    let mut all_ones = val == (mask - 1) as u64;
    for i in 1..len {
        let bi = buf[pos + i];
        if bi != 0xFF {
            all_ones = false;
        }
        val = (val << 8) | (bi as u64);
    }
    Some((val, len, all_ones))
}

#[cfg(test)]
pub fn patch_webm_segment_unknown(init_bytes: &[u8]) -> Vec<u8> {
    patch_webm_init_for_slice(init_bytes, false)
}

/// Patches Segment size to unknown; when `strip_cues_and_seekhead` is true, overwrites
/// Cues (0x1C53BB6B) and SeekHead (0x114D9B74) in-place with EBML Void (0xEC) elements
/// of identical byte length so sliced part2+ files never advertise full-file byte offsets.
pub fn patch_webm_init_for_slice(init_bytes: &[u8], strip_cues_and_seekhead: bool) -> Vec<u8> {
    let mut out = init_bytes.to_vec();
    let mut pos = 0usize;
    let mut seg_data_start: Option<usize> = None;
    while pos + 4 <= out.len() {
        let Some((eid, id_len)) = read_ebml_id(&out, pos) else {
            break;
        };
        let Some((sz, sz_len, _)) = read_ebml_size_ex(&out, pos + id_len) else {
            break;
        };
        if eid == 0x1853_8067 {
            if sz_len == 8 {
                let s = pos + id_len;
                out[s] = 0x01;
                for b in &mut out[s + 1..s + 8] {
                    *b = 0xFF;
                }
            }
            seg_data_start = Some(pos + id_len + sz_len);
            break;
        }
        if sz_len == 0 || pos + id_len + sz_len > out.len() {
            break;
        }
        pos = pos.saturating_add(id_len + sz_len + sz as usize);
    }

    if strip_cues_and_seekhead {
        if let Some(mut p) = seg_data_start {
            while p < out.len() {
                let Some((eid, id_len)) = read_ebml_id(&out, p) else {
                    break;
                };
                let Some((sz, sz_len, unknown)) = read_ebml_size_ex(&out, p + id_len) else {
                    break;
                };
                if eid == 0x1F43_B675 || unknown {
                    break;
                }
                let d_start = p + id_len + sz_len;
                let elem_end = d_start.saturating_add(sz as usize);
                if elem_end > out.len() || elem_end <= p {
                    break;
                }
                if eid == 0x1C53_BB6B || eid == 0x114D_9B74 {
                    let elem_len = elem_end - p;
                    if elem_len >= 5 && (elem_len - 5) <= 0x0FFF_FFFE {
                        let payload = (elem_len - 5) as u32;
                        out[p] = 0xEC; // EBML Void
                        out[p + 1] = 0x10 | (((payload >> 24) & 0x0F) as u8);
                        out[p + 2] = ((payload >> 16) & 0xFF) as u8;
                        out[p + 3] = ((payload >> 8) & 0xFF) as u8;
                        out[p + 4] = (payload & 0xFF) as u8;
                        for b in &mut out[p + 5..elem_end] {
                            *b = 0;
                        }
                    } else if elem_len >= 2 && (elem_len - 2) < 127 {
                        out[p] = 0xEC;
                        out[p + 1] = 0x80 | ((elem_len - 2) as u8);
                        for b in &mut out[p + 2..elem_end] {
                            *b = 0;
                        }
                    }
                }
                p = elem_end;
            }
        }
    }
    out
}

fn read_uint_be(buf: &[u8]) -> u64 {
    let mut v = 0u64;
    for &b in buf {
        v = (v << 8) | (b as u64);
    }
    v
}

/// Parses WebM Segment Info TimecodeScale + first Cluster offset + Cues (cue_time_sec, byte_offset).
/// Returns `(0, vec![])` if no Cluster header was seen yet or if the Cues element is truncated.
pub fn parse_webm_cues(buf: &[u8]) -> (usize, Vec<(f64, u64)>) {
    let mut timecode_scale: u64 = 1_000_000;
    let mut seg_data_start: u64 = 0;
    let mut first_cluster: usize = 0;
    let mut found_cluster = false;
    let mut cues_truncated = false;
    let mut cues: Vec<(f64, u64)> = Vec::new();
    let mut pos = 0usize;

    while pos < buf.len() {
        let Some((eid, id_len)) = read_ebml_id(buf, pos) else {
            break;
        };
        let Some((sz, sz_len, unknown)) = read_ebml_size_ex(buf, pos + id_len) else {
            break;
        };
        let d_start = pos + id_len + sz_len;
        if eid == 0x1853_8067 {
            seg_data_start = d_start as u64;
            pos = d_start;
            continue;
        }
        if eid == 0x1F43_B675 {
            first_cluster = pos;
            found_cluster = true;
            break;
        }
        let d_end = if unknown {
            buf.len()
        } else {
            d_start.saturating_add(sz as usize).min(buf.len())
        };
        if eid == 0x1549_A966 {
            let mut p = d_start;
            while p < d_end {
                let Some((cid, cl)) = read_ebml_id(buf, p) else { break };
                let Some((csz, csl, _)) = read_ebml_size_ex(buf, p + cl) else { break };
                let cs = p + cl + csl;
                let ce = cs.saturating_add(csz as usize).min(d_end);
                if cid == 0x002A_D7B1 && ce > cs {
                    timecode_scale = read_uint_be(&buf[cs..ce]).max(1);
                }
                p = ce;
            }
        } else if eid == 0x1C53_BB6B {
            if !unknown && d_start.saturating_add(sz as usize) > buf.len() {
                cues_truncated = true;
                break;
            }
            let mut p = d_start;
            while p < d_end {
                let Some((cid, cl)) = read_ebml_id(buf, p) else { break };
                let Some((csz, csl, _)) = read_ebml_size_ex(buf, p + cl) else { break };
                let cs = p + cl + csl;
                let ce = cs.saturating_add(csz as usize).min(d_end);
                if cid == 0xBB {
                    let mut cue_t: Option<u64> = None;
                    let mut cue_pos: Option<u64> = None;
                    let mut q = cs;
                    while q < ce {
                        let Some((qid, ql)) = read_ebml_id(buf, q) else { break };
                        let Some((qsz, qsl, _)) = read_ebml_size_ex(buf, q + ql) else { break };
                        let qs = q + ql + qsl;
                        let qe = qs.saturating_add(qsz as usize).min(ce);
                        if qid == 0xB3 && qe > qs {
                            cue_t = Some(read_uint_be(&buf[qs..qe]));
                        } else if qid == 0xB7 {
                            let mut r = qs;
                            while r < qe {
                                let Some((rid, rl)) = read_ebml_id(buf, r) else { break };
                                let Some((rsz, rsl, _)) = read_ebml_size_ex(buf, r + rl) else { break };
                                let rs = r + rl + rsl;
                                let re = rs.saturating_add(rsz as usize).min(qe);
                                if rid == 0xF1 && re > rs && cue_pos.is_none() {
                                    cue_pos = Some(seg_data_start + read_uint_be(&buf[rs..re]));
                                }
                                r = re;
                            }
                        }
                        q = qe;
                    }
                    if let (Some(t), Some(cp)) = (cue_t, cue_pos) {
                        let sec = (t as f64) * (timecode_scale as f64) / 1e9;
                        cues.push((sec, cp));
                    }
                }
                p = ce;
            }
        }
        if unknown || d_end <= pos {
            break;
        }
        pos = d_end;
    }
    if !found_cluster || cues_truncated {
        return (0, Vec::new());
    }
    (first_cluster, cues)
}

/// Validates WebM EBML header + cluster count + structural integrity.
pub fn validate_webm_structure(webm_path: &Path) -> Result<(u64, usize, usize)> {
    let mut f = File::open(webm_path)?;
    let total_len = f.metadata()?.len();
    if total_len < 64 {
        bail!("WebM file too small ({total_len} B)");
    }
    let mut head = vec![0u8; (total_len.min(1024 * 1024)) as usize];
    let n = f.read(&mut head)?;
    head.truncate(n);
    if !head.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]) {
        bail!("Missing EBML magic header in {}", webm_path.display());
    }
    f.seek(SeekFrom::Start(0))?;
    let mut clusters = 0usize;
    let mut buf = vec![0u8; 1024 * 1024];
    let mut carry = Vec::new();
    let mut seen_bytes = 0u64;
    let tracks_count = if head.windows(2).any(|w| w == [0xAE, 0x80] || w == [0x16, 0x54]) {
        1
    } else {
        0
    };
    loop {
        let r = f.read(&mut buf)?;
        if r == 0 {
            break;
        }
        seen_bytes += r as u64;
        carry.extend_from_slice(&buf[..r]);
        clusters += carry
            .windows(4)
            .filter(|w| *w == [0x1F, 0x43, 0xB6, 0x75])
            .count();
        let keep = carry.len().min(3);
        let tail = carry[carry.len() - keep..].to_vec();
        carry = tail;
    }
    if clusters == 0 {
        bail!("WebM contains 0 clusters: {}", webm_path.display());
    }
    Ok((seen_bytes, tracks_count, clusters))
}

// ---------- Pure-Rust MP4 moov + sidx Parser & fMP4 Validator ----------

#[derive(Debug, Clone, PartialEq)]
pub struct SidxEntry {
    pub start_sec: f64,
    pub end_sec: f64,
    pub byte_offset: u64,
    pub byte_len: u64,
}

/// Parses top-level MP4 boxes returning `(moov_end, timescale, sidx_entries)`.
pub fn parse_mp4_moov_and_sidx(buf: &[u8]) -> (usize, u32, Vec<SidxEntry>) {
    let mut pos = 0usize;
    let mut moov_end = 0usize;
    let mut timescale = 0u32;
    let mut entries = Vec::new();

    while pos + 8 <= buf.len() {
        let box_sz = u32::from_be_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]) as u64;
        let btype = &buf[pos + 4..pos + 8];
        let (hdr_sz, total_sz) = if box_sz == 1 && pos + 16 <= buf.len() {
            let ext = u64::from_be_bytes([
                buf[pos + 8], buf[pos + 9], buf[pos + 10], buf[pos + 11],
                buf[pos + 12], buf[pos + 13], buf[pos + 14], buf[pos + 15],
            ]);
            (16usize, ext)
        } else if box_sz == 0 {
            (8usize, (buf.len() - pos) as u64)
        } else {
            (8usize, box_sz)
        };
        if total_sz < hdr_sz as u64 {
            break;
        }
        let end_u64 = (pos as u64).saturating_add(total_sz);
        if end_u64 > buf.len() as u64 {
            // Box extends beyond current buffer (caller should fetch more head bytes).
            break;
        }
        let end = end_u64 as usize;
        if btype == b"moov" {
            moov_end = end;
        } else if btype == b"sidx" && pos + hdr_sz + 16 <= end {
            let p = pos + hdr_sz;
            let version = buf[p];
            timescale = u32::from_be_bytes([buf[p + 8], buf[p + 9], buf[p + 10], buf[p + 11]]).max(1);
            let (earliest, first_off, ref_pos) = if version == 0 {
                if p + 24 > end {
                    break;
                }
                let ep = u32::from_be_bytes([buf[p + 12], buf[p + 13], buf[p + 14], buf[p + 15]]) as u64;
                let fo = u32::from_be_bytes([buf[p + 16], buf[p + 17], buf[p + 18], buf[p + 19]]) as u64;
                (ep, fo, p + 20)
            } else {
                if p + 32 > end {
                    break;
                }
                let ep = u64::from_be_bytes([
                    buf[p + 12], buf[p + 13], buf[p + 14], buf[p + 15],
                    buf[p + 16], buf[p + 17], buf[p + 18], buf[p + 19],
                ]);
                let fo = u64::from_be_bytes([
                    buf[p + 20], buf[p + 21], buf[p + 22], buf[p + 23],
                    buf[p + 24], buf[p + 25], buf[p + 26], buf[p + 27],
                ]);
                (ep, fo, p + 28)
            };
            if ref_pos + 4 > end {
                break;
            }
            let ref_count = u16::from_be_bytes([buf[ref_pos + 2], buf[ref_pos + 3]]) as usize;
            let mut cur_t = earliest;
            let mut cur_off = (end as u64) + first_off;
            let mut rp = ref_pos + 4;
            for _ in 0..ref_count {
                if rp + 12 > end {
                    break;
                }
                let sz_field = u32::from_be_bytes([buf[rp], buf[rp + 1], buf[rp + 2], buf[rp + 3]]);
                let seg_sz = (sz_field & 0x7FFF_FFFF) as u64;
                let seg_dur = u32::from_be_bytes([buf[rp + 4], buf[rp + 5], buf[rp + 6], buf[rp + 7]]) as u64;
                entries.push(SidxEntry {
                    start_sec: (cur_t as f64) / (timescale as f64),
                    end_sec: ((cur_t + seg_dur) as f64) / (timescale as f64),
                    byte_offset: cur_off,
                    byte_len: seg_sz,
                });
                cur_t = cur_t.saturating_add(seg_dur);
                cur_off = cur_off.saturating_add(seg_sz);
                rp += 12;
            }
            if moov_end == 0 {
                moov_end = pos;
            }
            break;
        }
        pos = end;
    }
    (moov_end, timescale, entries)
}

#[allow(dead_code)]
pub fn parse_mp4_sidx(buf: &[u8]) -> (u32, Vec<SidxEntry>) {
    let (_moov, ts, entries) = parse_mp4_moov_and_sidx(buf);
    (ts, entries)
}

pub fn compute_sidx_effective_duration(entries: &[SidxEntry], start_sec: f64, end_sec: Option<f64>) -> f64 {
    let mut min_s = f64::MAX;
    let mut max_e = 0.0f64;
    for e in entries {
        if e.end_sec <= start_sec {
            continue;
        }
        if let Some(lim) = end_sec {
            if e.start_sec >= lim {
                continue;
            }
        }
        min_s = min_s.min(e.start_sec);
        max_e = max_e.max(e.end_sec);
    }
    if min_s < max_e { max_e - min_s } else { 0.0 }
}

pub fn validate_fmp4_structure(mp4_path: &Path) -> Result<(u64, usize, usize)> {
    let mut f = File::open(mp4_path)?;
    let total_len = f.metadata()?.len();
    if total_len < 32 {
        bail!("fMP4 file too small ({total_len} B)");
    }
    let mut pos = 0u64;
    let mut moov = 0usize;
    let mut moof = 0usize;
    let mut hdr = [0u8; 16];
    while pos + 8 <= total_len {
        f.seek(SeekFrom::Start(pos))?;
        let n = f.read(&mut hdr)?;
        if n < 8 {
            break;
        }
        let sz = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as u64;
        let btype = &hdr[4..8];
        let real_sz = if sz == 1 {
            if n < 16 {
                break;
            }
            u64::from_be_bytes([
                hdr[8], hdr[9], hdr[10], hdr[11], hdr[12], hdr[13], hdr[14], hdr[15],
            ])
        } else if sz == 0 {
            total_len - pos
        } else {
            sz
        };
        if real_sz < 8 || pos.saturating_add(real_sz) > total_len {
            bail!("Truncated fMP4 box at offset {pos} (need {real_sz}, total {total_len})");
        }
        if btype == b"moov" {
            moov += 1;
        } else if btype == b"moof" {
            moof += 1;
        }
        pos += real_sz;
    }
    if moov == 0 || moof == 0 {
        bail!("Invalid fMP4 structure: moov={moov}, moof={moof}");
    }
    Ok((total_len, moov, moof))
}

pub async fn pipe_framecrc_tail_ok(
    rt: &ResolvedRuntime,
    media_path: &Path,
    expected_dur: f64,
    cancel: Option<&AtomicBool>,
) -> Result<bool> {
    if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
        bail!("Download cancelled");
    }
    let Some(ref ffmpeg) = rt.ffmpeg else {
        return Ok(true);
    };
    let seek_s = (expected_dur - 12.0).max(0.0);
    let args = vec![
        "-v".to_string(),
        "error".to_string(),
        "-ss".to_string(),
        format!("{seek_s:.2}"),
        "-i".to_string(),
        media_path.to_string_lossy().to_string(),
        "-f".to_string(),
        "framecrc".to_string(),
        "pipe:1".to_string(),
    ];
    match run_cmd_capture(ffmpeg, &args, Duration::from_secs(45), cancel, true).await {
        Ok(out) => Ok(out.code == 0 && !out.stdout.trim().is_empty()),
        Err(err) => {
            if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false)
                || err.to_string().to_ascii_lowercase().contains("cancel")
            {
                Err(err)
            } else {
                Ok(false)
            }
        }
    }
}

// ---------- O2 Direct Raw A/V Workdir Helpers ----------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawAvMeta {
    pub video_file: String,
    pub audio_file: String,
    pub duration_sec: f64,
    pub max_height: u32,
    pub start_sec: f64,
    pub end_sec: Option<f64>,
    pub video_size: u64,
    pub audio_size: u64,
    #[serde(default)]
    pub v_start_t: f64,
    #[serde(default)]
    pub a_start_t: f64,
    #[serde(default)]
    pub sidx_duration_sec: f64,
    #[serde(default)]
    pub trim_start_sec: f64,
    #[serde(default)]
    pub trim_end_sec: Option<f64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct RawAudioSync {
    pub a_seek: f64,
    pub a_delay: f64,
    pub trim_dur: Option<f64>,
}

pub fn compute_raw_audio_sync(rm: &RawAvMeta) -> RawAudioSync {
    let delta = rm.v_start_t - rm.a_start_t;
    let a_seek = if delta >= 0.05 { delta } else { 0.0 };
    let a_delay = if delta <= -0.05 { -delta } else { 0.0 };
    let trim_dur = rm.trim_end_sec.map(|e| (e - rm.v_start_t).max(1.0));
    RawAudioSync { a_seek, a_delay, trim_dur }
}

pub fn compute_effective_raw_duration(raw_audio_dur: f64, sync: RawAudioSync) -> f64 {
    let shifted = (raw_audio_dur - sync.a_seek + sync.a_delay).max(1.0);
    match sync.trim_dur {
        Some(t) => shifted.min(t).max(1.0),
        None => shifted,
    }
}

pub fn load_raw_meta(work_dir: &Path) -> Option<RawAvMeta> {
    let raw = fs::read_to_string(work_dir.join("raw_meta.json")).ok()?;
    serde_json::from_str(&raw).ok()
}

pub fn cleanup_raw_av_files(work_dir: &Path) {
    for name in [
        "raw_video.webm",
        "raw_video.mp4",
        "raw_audio.m4a",
        "raw_audio.webm",
        "raw_meta.json",
    ] {
        let _ = fs::remove_file(work_dir.join(name));
    }
}

pub fn orig_sources_mtime(work_dir: &Path, orig_file: &str) -> u64 {
    let mut best = 0u64;
    let cands = [
        work_dir.join(orig_file),
        work_dir.join("raw_video.webm"),
        work_dir.join("raw_video.mp4"),
        work_dir.join("raw_audio.m4a"),
        work_dir.join("raw_audio.webm"),
    ];
    for p in cands {
        if let Ok(m) = fs::metadata(&p) {
            if let Ok(mt) = m.modified() {
                if let Ok(d) = mt.duration_since(UNIX_EPOCH) {
                    best = best.max(d.as_secs());
                }
            }
        }
    }
    best
}

pub async fn validate_raw_av_workdir(
    rt: &ResolvedRuntime,
    work_dir: &Path,
    min_dur: f64,
    max_height: u32,
) -> Option<(PathBuf, PathBuf, f64)> {
    let meta = load_raw_meta(work_dir)?;
    if max_height > 0 && meta.max_height > 0 && meta.max_height < max_height.saturating_sub(80) {
        return None;
    }
    let vp = crate::config::resolve_safe_child(work_dir, &meta.video_file, "raw_video.webm").ok()?;
    let ap = crate::config::resolve_safe_child(work_dir, &meta.audio_file, "raw_audio.m4a").ok()?;
    let vm = fs::metadata(&vp).ok()?.len();
    let am = fs::metadata(&ap).ok()?.len();
    if vm < 10_000 || am < 4_000 {
        return None;
    }
    if meta.video_size > 0 && vm != meta.video_size {
        return None;
    }
    if meta.audio_size > 0 && am != meta.audio_size {
        return None;
    }
    let v_ok = if meta.video_file.ends_with(".webm") {
        validate_webm_structure(&vp).is_ok()
    } else {
        validate_fmp4_structure(&vp).is_ok()
    };
    let a_ok = if meta.audio_file.ends_with(".webm") {
        validate_webm_structure(&ap).is_ok()
    } else {
        validate_fmp4_structure(&ap).is_ok()
    };
    if !v_ok || !a_ok {
        return None;
    }
    let mut dur = if meta.sidx_duration_sec > 1.0 {
        meta.sidx_duration_sec
    } else {
        meta.duration_sec
    };
    if dur <= 1.0 && rt.ffprobe.is_some() {
        if let Ok(info) = ffprobe_info(rt, &ap).await {
            dur = info
                .get("format")
                .and_then(|f| f.get("duration"))
                .and_then(|d| d.as_f64().or_else(|| d.as_str().and_then(|s| s.parse::<f64>().ok())))
                .unwrap_or(0.0);
        }
    }
    if min_dur > 5.0 && dur < min_dur * 0.85 {
        return None;
    }
    Some((vp, ap, dur))
}

pub fn resolve_workdir_media(work_dir: &Path, raw_mode: bool, orig_file: &str) -> (PathBuf, PathBuf) {
    if raw_mode {
        if let Some(m) = load_raw_meta(work_dir) {
            if let (Ok(vp), Ok(ap)) = (
                crate::config::resolve_safe_child(work_dir, &m.video_file, "raw_video.webm"),
                crate::config::resolve_safe_child(work_dir, &m.audio_file, "raw_audio.m4a"),
            ) {
                if vp.is_file() && ap.is_file() {
                    return (vp, ap);
                }
            }
        }
    }
    let p = crate::config::resolve_safe_child(work_dir, orig_file, "orig.mkv")
        .unwrap_or_else(|_| work_dir.join("orig.mkv"));
    (p.clone(), p)
}

// ---------- HTTP Range Downloader (Strict 200 Guard, Content-Length, Resume) ----------

#[derive(Debug)]
pub struct RefreshableHttpError(pub u16);

impl std::fmt::Display for RefreshableHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HTTP {} (refreshable URL expired/throttled)", self.0)
    }
}

impl std::error::Error for RefreshableHttpError {}

pub fn parse_content_range(hdr: &str) -> Option<(u64, u64, Option<u64>)> {
    let trimmed = hdr.trim();
    let rest = trimmed
        .strip_prefix("bytes ")
        .or_else(|| trimmed.strip_prefix("BYTES "))?;
    let (range_part, total_part) = rest.split_once('/')?;
    let (s_str, e_str) = range_part.trim().split_once('-')?;
    let start = s_str.trim().parse::<u64>().ok()?;
    let end = e_str.trim().parse::<u64>().ok()?;
    if end < start {
        return None;
    }
    let total = {
        let tp = total_part.trim();
        if tp == "*" {
            None
        } else {
            Some(tp.parse::<u64>().ok()?)
        }
    };
    Some((start, end, total))
}

pub async fn http_range_get(
    client: &reqwest::Client,
    url: &str,
    byte_start: u64,
    byte_end_inclusive: Option<u64>,
    dest: &Path,
    gate: Option<&AdaptiveConcurrencyGate>,
    speed: Option<&RollingSpeedTracker>,
    cancel: Option<&AtomicBool>,
    progress_cb: Option<&(dyn Fn(u64) + Send + Sync)>,
) -> Result<u64> {
    let host = url_host(url);
    let mut have: u64 = fs::metadata(dest).map(|m| m.len()).unwrap_or(0);
    let mut eff_target = byte_end_inclusive.map(|e| e.saturating_sub(byte_start) + 1);
    let mut high_water: u64 = have;
    if let Some(tt) = eff_target {
        if have == tt && have > 0 {
            return Ok(have);
        }
        if have > tt {
            let _ = fs::remove_file(dest);
            have = 0;
            high_water = 0;
        }
    }

    let mut last_err = String::new();
    for attempt in 0..5 {
        if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
            bail!("Download cancelled");
        }
        if let Some(g) = gate {
            if g.is_host_banned(&host) {
                return Err(RefreshableHttpError(403).into());
            }
        }
        let req_start = byte_start + have;
        let range_hdr = match byte_end_inclusive {
            Some(end_i) => format!("bytes={req_start}-{end_i}"),
            None => format!("bytes={req_start}-"),
        };
        let resp_res = client.get(url).header("Range", &range_hdr).send().await;
        match resp_res {
            Ok(resp) => {
                let st = resp.status().as_u16();
                if st == 403 || st == 429 || st == 503 {
                    if let Some(g) = gate {
                        g.record_throttle_or_error(&host, st);
                    }
                    if st == 403 || st == 429 {
                        return Err(RefreshableHttpError(st).into());
                    }
                    last_err = format!("HTTP {st}");
                    tokio::time::sleep(Duration::from_millis(500 * (attempt + 1) as u64)).await;
                    continue;
                }
                if st != 200 && st != 206 {
                    last_err = format!("HTTP {st}");
                    tokio::time::sleep(Duration::from_millis(350 * (attempt + 1) as u64)).await;
                    continue;
                }
                let ct = resp
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let exp_len = resp
                    .headers()
                    .get("content-length")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.trim().parse::<u64>().ok());
                let cr_hdr = resp
                    .headers()
                    .get("content-range")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string());

                if st == 206 {
                    if let Some(ref cr_str) = cr_hdr {
                        let Some((cr_start, cr_end, cr_total)) = parse_content_range(cr_str) else {
                            last_err = format!("invalid Content-Range header: {cr_str}");
                            tokio::time::sleep(Duration::from_millis(300)).await;
                            continue;
                        };
                        if cr_start != req_start {
                            last_err = format!("Content-Range start mismatch: got {cr_start}, expected {req_start}");
                            tokio::time::sleep(Duration::from_millis(300)).await;
                            continue;
                        }
                        if let Some(total_sz) = cr_total {
                            if total_sz <= byte_start {
                                return Ok(have);
                            }
                            let max_avail = total_sz.saturating_sub(byte_start);
                            eff_target = Some(match eff_target {
                                Some(tt) => tt.min(max_avail),
                                None => max_avail,
                            });
                        } else if let Some(end_i) = byte_end_inclusive {
                            if cr_end < end_i {
                                let max_avail = cr_end.saturating_sub(byte_start) + 1;
                                eff_target = Some(match eff_target {
                                    Some(tt) => tt.min(max_avail),
                                    None => max_avail,
                                });
                            }
                        }
                    }
                }

                // Reject unexpected HTTP 200 for partial range request (allow whole file <= requested target).
                if st == 200 && byte_end_inclusive.is_some() {
                    let allowed_small = byte_start == 0
                        && matches!((exp_len, eff_target), (Some(el), Some(tt)) if el <= tt);
                    if !allowed_small {
                        bail!(
                            "Server returned HTTP 200 instead of 206 for range {range_hdr} (exp_len={exp_len:?}, target={eff_target:?})"
                        );
                    }
                    eff_target = exp_len;
                    have = 0;
                } else if st == 200 && have > 0 {
                    have = 0;
                }

                let mut f = if have > 0 {
                    OpenOptions::new().create(true).append(true).open(dest)?
                } else {
                    File::create(dest)?
                };
                let mut stream = resp.bytes_stream();
                let mut got_this = 0u64;
                let mut checked_html = false;
                let mut read_err = None;
                while let Some(chunk_res) = stream.next().await {
                    if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                        bail!("Download cancelled");
                    }
                    match chunk_res {
                        Ok(b) => {
                            if !checked_html && !b.is_empty() {
                                checked_html = true;
                                if looks_like_html(&b, &ct) {
                                    read_err = Some("Received HTML instead of media bytes".to_string());
                                    break;
                                }
                            }
                            f.write_all(&b)?;
                            let bl = b.len() as u64;
                            got_this += bl;
                            if let Some(sp) = speed {
                                sp.record(bl);
                            }
                            let cur_total = have + got_this;
                            if cur_total > high_water {
                                let delta = cur_total - high_water;
                                high_water = cur_total;
                                if let Some(cb) = progress_cb {
                                    cb(delta);
                                }
                            }
                        }
                        Err(e) => {
                            read_err = Some(e.to_string());
                            break;
                        }
                    }
                }
                f.flush()?;
                have += got_this;
                if let Some(re) = read_err {
                    last_err = re;
                    tokio::time::sleep(Duration::from_millis(300 * (attempt + 1) as u64)).await;
                    continue;
                }
                if let Some(cl) = exp_len {
                    if !content_length_matches(Some(&cl.to_string()), got_this as usize) {
                        last_err = format!("truncated range body ({got_this}/{cl})");
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        continue;
                    }
                }
                if let Some(tt) = eff_target {
                    if have < tt {
                        last_err = format!("incomplete range ({have}/{tt})");
                        continue;
                    }
                }
                if let Some(g) = gate {
                    let bps = speed.map(|s| s.bytes_per_sec()).unwrap_or(0.0);
                    g.record_success(&host, bps);
                }
                return Ok(have);
            }
            Err(e) => {
                if let Some(g) = gate {
                    g.record_throttle_or_error(&host, 0);
                }
                last_err = e.to_string();
                tokio::time::sleep(Duration::from_millis(400 * (attempt + 1) as u64)).await;
            }
        }
    }
    bail!("http_range_get failed for {host}: {last_err}")
}

// ---------- Compact VOD DASH (WebM Cues / MP4 moov+sidx) & O2/O3 ----------

#[derive(Debug, Clone)]
pub struct DashSlice {
    pub index: usize,
    pub byte_start: u64,
    pub byte_end_inclusive: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct VodRangeSignature {
    pub vf: String,
    pub af: String,
    pub vb: [u64; 2],
    pub ab: [u64; 2],
    pub chunk_sz: u64,
}

#[derive(Debug, Clone)]
pub struct VodDashSlicePlan {
    pub v_start_t: f64,
    pub v_byte0: u64,
    pub v_byte1: u64,
    pub a_start_t: f64,
    pub a_byte0: u64,
    pub a_byte1: u64,
    pub sidx_eff_dur: f64,
    pub a_seek: f64,
    pub a_delay: f64,
    pub chunk_sz: u64,
    pub sig: VodRangeSignature,
}

pub fn pick_compact_vod_formats(meta: &Value, max_height: u32) -> Option<(Value, Value)> {
    let fmts = meta.get("formats").and_then(|x| x.as_array())?;
    let mut vs: Vec<Value> = fmts
        .iter()
        .filter(|f| {
            let proto = f.get("protocol").and_then(|x| x.as_str()).unwrap_or("");
            let vc = f.get("vcodec").and_then(|x| x.as_str()).unwrap_or("none");
            let ac = f.get("acodec").and_then(|x| x.as_str()).unwrap_or("none");
            let h = f.get("height").and_then(|x| x.as_u64()).unwrap_or(0) as u32;
            let sz = f.get("filesize").and_then(|x| x.as_u64()).unwrap_or(0);
            let ext = f.get("ext").and_then(|x| x.as_str()).unwrap_or("");
            (proto == "https" || proto == "http")
                && vc != "none"
                && ac == "none"
                && ext == "webm"
                && h > 0
                && h <= max_height
                && sz > 100_000
                && f.get("url").and_then(|x| x.as_str()).is_some()
        })
        .cloned()
        .collect();
    let mut aus: Vec<Value> = fmts
        .iter()
        .filter(|f| {
            let proto = f.get("protocol").and_then(|x| x.as_str()).unwrap_or("");
            let vc = f.get("vcodec").and_then(|x| x.as_str()).unwrap_or("none");
            let ac = f.get("acodec").and_then(|x| x.as_str()).unwrap_or("none");
            let sz = f.get("filesize").and_then(|x| x.as_u64()).unwrap_or(0);
            let ext = f.get("ext").and_then(|x| x.as_str()).unwrap_or("");
            (proto == "https" || proto == "http")
                && vc == "none"
                && ac != "none"
                && ext == "m4a"
                && sz > 10_000
                && f.get("url").and_then(|x| x.as_str()).is_some()
        })
        .cloned()
        .collect();
    if vs.is_empty() || aus.is_empty() {
        return None;
    }
    vs.sort_by_key(|f| {
        let h = f.get("height").and_then(|x| x.as_u64()).unwrap_or(0);
        let fps = f.get("fps").and_then(|x| x.as_f64()).unwrap_or(0.0).round() as u64;
        let sz = f.get("filesize").and_then(|x| x.as_u64()).unwrap_or(u64::MAX);
        (h, fps, std::cmp::Reverse(sz))
    });
    aus.sort_by_key(|f| {
        f.get("abr")
            .or_else(|| f.get("tbr"))
            .and_then(|x| x.as_f64())
            .unwrap_or(0.0)
            .round() as u64
    });
    Some((vs.pop()?, aus.pop()?))
}

pub fn compute_vod_dash_slice_plan(byte_start: u64, byte_end_inclusive: u64, chunk_bytes: u64) -> Vec<DashSlice> {
    if byte_end_inclusive < byte_start {
        return Vec::new();
    }
    let step = chunk_bytes.max(256 * 1024);
    let mut out = Vec::new();
    let mut cur = byte_start;
    let mut idx = 0usize;
    while cur <= byte_end_inclusive {
        let end = cur.saturating_add(step - 1).min(byte_end_inclusive);
        out.push(DashSlice {
            index: idx,
            byte_start: cur,
            byte_end_inclusive: end,
        });
        idx += 1;
        if end == u64::MAX {
            break;
        }
        cur = end + 1;
    }
    out
}

pub fn compute_aligned_vod_dash_plan(
    vf_id: &str,
    af_id: &str,
    v_total: u64,
    first_cluster: usize,
    v_cues: &[(f64, u64)],
    a_refs: &[SidxEntry],
    start_sec: f64,
    end_sec: Option<f64>,
    cache_dir: &Path,
    force: bool,
) -> Option<VodDashSlicePlan> {
    if v_total <= first_cluster as u64 || a_refs.is_empty() {
        return None;
    }
    let (v_start_t, v_byte0) = if start_sec <= 0.5 {
        (0.0, first_cluster as u64)
    } else {
        let idx = v_cues
            .iter()
            .rposition(|&(t, _)| t <= start_sec)
            .unwrap_or(0);
        *v_cues.get(idx)?
    };
    let v_byte1 = if let Some(lim) = end_sec {
        v_cues
            .iter()
            .find(|&&(t, _)| t >= lim + 1.0)
            .map(|&(_, off)| off.saturating_sub(1))
            .unwrap_or(v_total - 1)
    } else {
        v_total - 1
    };
    if v_byte1 <= v_byte0 {
        return None;
    }

    let a_sel: Vec<SidxEntry> = if start_sec <= 0.5 {
        a_refs
            .iter()
            .filter(|r| end_sec.map(|lim| r.start_sec < lim + 2.0).unwrap_or(true))
            .cloned()
            .collect()
    } else {
        let lo = (v_start_t - 1.5).max(0.0);
        a_refs
            .iter()
            .filter(|r| r.end_sec > lo && end_sec.map(|lim| r.start_sec < lim + 2.0).unwrap_or(true))
            .cloned()
            .collect()
    };
    if a_sel.is_empty() {
        return None;
    }
    let a_start_t = a_sel[0].start_sec;
    let a_byte0 = a_sel[0].byte_offset;
    let last_a = a_sel.last()?;
    let a_byte1 = last_a.byte_offset.saturating_add(last_a.byte_len).saturating_sub(1);
    if a_byte1 < a_byte0 {
        return None;
    }

    let total_range_bytes = (v_byte1 - v_byte0 + 1).saturating_add(a_byte1 - a_byte0 + 1);
    let mut chunk_sz = if total_range_bytes >= 32 * 1024 * 1024 {
        4 * 1024 * 1024
    } else {
        1 * 1024 * 1024
    };
    let meta_marker = cache_dir.join("range_meta.json");
    if !force && meta_marker.is_file() {
        if let Ok(raw) = fs::read_to_string(&meta_marker) {
            if let Ok(old) = serde_json::from_str::<VodRangeSignature>(&raw) {
                if old.vf == vf_id
                    && old.af == af_id
                    && old.vb == [v_byte0, v_byte1]
                    && old.ab == [a_byte0, a_byte1]
                    && (1_048_576..=8_388_608).contains(&old.chunk_sz)
                {
                    chunk_sz = old.chunk_sz;
                }
            }
        }
    }

    let delta_sync = v_start_t - a_start_t;
    let a_seek = if delta_sync >= -0.05 {
        delta_sync.max(0.0)
    } else {
        0.0
    };
    let a_delay = if delta_sync < -0.05 {
        delta_sync.abs()
    } else {
        0.0
    };
    let sidx_eff_dur = compute_sidx_effective_duration(&a_sel, start_sec.max(v_start_t), end_sec);

    let sig = VodRangeSignature {
        vf: vf_id.to_string(),
        af: af_id.to_string(),
        vb: [v_byte0, v_byte1],
        ab: [a_byte0, a_byte1],
        chunk_sz,
    };

    Some(VodDashSlicePlan {
        v_start_t,
        v_byte0,
        v_byte1,
        a_start_t,
        a_byte0,
        a_byte1,
        sidx_eff_dur,
        a_seek,
        a_delay,
        chunk_sz,
        sig,
    })
}

pub struct TailPreloadHandle {
    pub handle: tokio::task::JoinHandle<Result<PathBuf>>,
    #[allow(dead_code)]
    pub target_start_sec: f64,
    #[allow(dead_code)]
    pub target_work_dir: PathBuf,
}

pub fn build_http_client(direct: bool, timeout_sec: u64) -> Result<reqwest::Client> {
    let mut b = reqwest::Client::builder()
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64)")
        .connect_timeout(Duration::from_secs(12))
        .timeout(Duration::from_secs(timeout_sec));
    if direct {
        b = b.no_proxy();
    }
    b.build().context("build VOD HTTP client")
}

struct TempChunkGuard(PathBuf);

impl Drop for TempChunkGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

async fn fetch_head_expanding(
    client: &reqwest::Client,
    url: &str,
    tmp_path: &Path,
    cancel: Option<&AtomicBool>,
    mut ready_fn: impl FnMut(&[u8]) -> bool,
) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut cur_end = INITIAL_HEAD_PROBE_BYTES - 1;
    let _ = fs::remove_file(tmp_path);
    loop {
        let start = buf.len() as u64;
        if start as usize >= MAX_HEAD_PROBE_BYTES {
            break;
        }
        let chunk_tmp = tmp_path.with_extension("hdr_chunk");
        let _chunk_guard = TempChunkGuard(chunk_tmp.clone());
        let _ = fs::remove_file(&chunk_tmp);
        http_range_get(client, url, start, Some(cur_end), &chunk_tmp, None, None, cancel, None).await?;
        let more = fs::read(&chunk_tmp)?;
        if more.is_empty() {
            break;
        }
        buf.extend_from_slice(&more);
        if ready_fn(&buf) {
            break;
        }
        let next_step = (1024 * 1024usize).min(MAX_HEAD_PROBE_BYTES.saturating_sub(buf.len()));
        if next_step == 0 {
            break;
        }
        cur_end = (buf.len() + next_step - 1) as u64;
    }
    Ok(buf)
}

pub(crate) struct SharedRefreshUrls {
    inner: RwLock<(String, String, u64)>,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl SharedRefreshUrls {
    pub(crate) fn new(v_url: String, a_url: String) -> Self {
        Self {
            inner: RwLock::new((v_url, a_url, 0)),
            refresh_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub(crate) async fn read_url(&self, is_video: bool) -> (String, u64) {
        let r = self.inner.read().await;
        (if is_video { r.0.clone() } else { r.1.clone() }, r.2)
    }

    pub(crate) async fn refresh_single_flight<F, Fut>(&self, seen_gen: u64, refresh_fn: F) -> bool
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Option<(String, String)>>,
    {
        let _guard = self.refresh_lock.lock().await;
        if self.inner.read().await.2 != seen_gen {
            return true;
        }
        if let Some((nv, na)) = refresh_fn().await {
            let mut w = self.inner.write().await;
            w.0 = nv;
            w.1 = na;
            w.2 = w.2.wrapping_add(1);
            true
        } else {
            false
        }
    }
}

async fn refresh_vod_urls(
    rt: &ResolvedRuntime,
    url: &str,
    vf_id: &str,
    af_id: &str,
    route_mode: &str,
    rg: &RefreshRateGuard,
    gate: &AdaptiveConcurrencyGate,
    sink: &EventSink,
    cancel: Option<&AtomicBool>,
) -> Option<(String, String)> {
    if !rg.try_acquire() {
        sink.warn("[VOD][Refresh] Rate limit reached for 10-min window");
        return None;
    }
    invalidate_meta_cache(url);
    let clients = if !rt.yt_cookies_args.is_empty() {
        VOD_COOKIE_CLIENT_ROTATION
    } else {
        VOD_CLIENT_ROTATION
    };
    for &c_arg in clients {
        match get_ytdlp_metadata_fresh(rt, url, c_arg, false, route_mode, cancel).await {
            Ok(meta) => {
                if let Some(fmts) = meta.get("formats").and_then(|x| x.as_array()) {
                    let nv = fmts
                        .iter()
                        .find(|f| f.get("format_id").and_then(|x| x.as_str()) == Some(vf_id))
                        .and_then(|f| f.get("url").and_then(|x| x.as_str()));
                    let na = fmts
                        .iter()
                        .find(|f| f.get("format_id").and_then(|x| x.as_str()) == Some(af_id))
                        .and_then(|f| f.get("url").and_then(|x| x.as_str()));
                    if let (Some(nvu), Some(nau)) = (nv, na) {
                        gate.clear_host_bans();
                        sink.info(format!(
                            "[VOD][Refresh OK] Refreshed URLs via client '{}' (host bans cleared)",
                            if c_arg.is_empty() { "default" } else { c_arg }
                        ));
                        return Some((nvu.to_string(), nau.to_string()));
                    }
                }
            }
            Err(err) => {
                if err.to_string().contains("[antibot]") {
                    sink.warn(format!("[VOD][Refresh] Stopping client rotation on antibot/429: {err}"));
                    return None;
                }
            }
        }
    }
    None
}

/// Downloads a byte range into `seg_dir` with dynamic AIMD concurrency, ChunkLedger, and 403/429 refresh.
async fn download_range_chunks_to_dir(
    rt: &ResolvedRuntime,
    source_url: &str,
    vf_id: &str,
    af_id: &str,
    is_video: bool,
    route_mode: &str,
    client: &reqwest::Client,
    shared_urls: Arc<SharedRefreshUrls>,
    refresh_guard: Arc<RefreshRateGuard>,
    ledger: Arc<ChunkLedger>,
    seg_dir: &Path,
    byte_start: u64,
    byte_end_inclusive: u64,
    chunk_bytes: u64,
    gate: Arc<AdaptiveConcurrencyGate>,
    speed: Arc<RollingSpeedTracker>,
    cancel: Option<Arc<AtomicBool>>,
    sink: &EventSink,
    label: &str,
    stage_base_pct: f64,
    stage_span_pct: f64,
    on_90pct: Option<Arc<dyn Fn() + Send + Sync>>,
) -> Result<Vec<PathBuf>> {
    fs::create_dir_all(seg_dir)?;
    let slices = compute_vod_dash_slice_plan(byte_start, byte_end_inclusive, chunk_bytes);
    if slices.is_empty() {
        bail!("Empty byte slice plan");
    }
    let total_bytes = (byte_end_inclusive - byte_start + 1).max(1);
    let done_bytes = Arc::new(AtomicU64::new(0));
    let aborted = Arc::new(AtomicBool::new(false));
    let triggered_90 = Arc::new(AtomicBool::new(false));
    let last_emit = Arc::new(Mutex::new(Instant::now() - Duration::from_secs(2)));
    let kind_tag = if is_video { "v" } else { "a" };

    let mut handles = Vec::with_capacity(slices.len());
    let mut seg_paths = Vec::with_capacity(slices.len());

    for sl in &slices {
        let part = seg_dir.join(format!("{:06}.seg", sl.index));
        seg_paths.push(part.clone());
        let ldg = ledger.clone();
        let lkey = format!("{kind_tag}_{}_{}_{}", sl.index, sl.byte_start, sl.byte_end_inclusive);
        let cli = client.clone();
        let urls_c = shared_urls.clone();
        let rg_c = refresh_guard.clone();
        let rt_c = rt.clone();
        let src_u = source_url.to_string();
        let vfid = vf_id.to_string();
        let afid = af_id.to_string();
        let route_c = route_mode.to_string();
        let g = gate.clone();
        let sp = speed.clone();
        let cc = cancel.clone();
        let ab = aborted.clone();
        let db = done_bytes.clone();
        let le = last_emit.clone();
        let sk = sink.clone();
        let lbl = label.to_string();
        let bs = sl.byte_start;
        let be = sl.byte_end_inclusive;
        let t90 = triggered_90.clone();
        let cb90 = on_90pct.clone();

        handles.push(tokio::spawn(async move {
            if ab.load(Ordering::Relaxed) || cc.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                bail!("Download cancelled");
            }
            let expected_len = be - bs + 1;
            if part.is_file() && ldg.verify_file(&lkey, &part) {
                let got = db.fetch_add(expected_len, Ordering::Relaxed) + expected_len;
                let pct = (got as f64 * 100.0 / total_bytes as f64).clamp(0.0, 100.0);
                if pct >= 90.0 {
                    if let Some(ref f90) = cb90 {
                        if !t90.swap(true, Ordering::AcqRel) {
                            f90();
                        }
                    }
                }
                return Ok::<u64, anyhow::Error>(expected_len);
            }

            let _perm = g.acquire_slot(cc.as_deref()).await?;
            if ab.load(Ordering::Relaxed) || cc.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                bail!("Download cancelled");
            }

            let cb = |n: u64| {
                let got = db.fetch_add(n, Ordering::Relaxed) + n;
                let pct = (got as f64 * 100.0 / total_bytes as f64).clamp(0.0, 100.0);
                if pct >= 90.0 {
                    if let Some(ref f90) = cb90 {
                        if !t90.swap(true, Ordering::AcqRel) {
                            f90();
                        }
                    }
                }
                let ok_emit = le
                    .lock()
                    .map(|mut t| {
                        if t.elapsed() >= Duration::from_millis(500) || got >= total_bytes {
                            *t = Instant::now();
                            true
                        } else {
                            false
                        }
                    })
                    .unwrap_or(false);
                if ok_emit {
                    let mb_s = sp.bytes_per_sec() / (1024.0 * 1024.0);
                    let ov = stage_base_pct + stage_span_pct * (pct / 100.0);
                    sk.progress(
                        "download",
                        pct,
                        format!(
                            "{lbl}{:.1}/{:.1} MB | {:.1} MB/s | w={}",
                            got as f64 / (1024.0 * 1024.0),
                            total_bytes as f64 / (1024.0 * 1024.0),
                            mb_s,
                            g.current_limit()
                        ),
                        Some(ov),
                        Some(format!("{lbl}Downloading {pct:.0}%")),
                    );
                }
            };

            let mut refreshed_once = false;
            loop {
                let (cur_url, seen_gen) = urls_c.read_url(is_video).await;
                match http_range_get(
                    &cli,
                    &cur_url,
                    bs,
                    Some(be),
                    &part,
                    Some(&g),
                    Some(&sp),
                    cc.as_deref(),
                    Some(&cb),
                )
                .await
                {
                    Ok(sz) => {
                        if let Ok(bytes) = fs::read(&part) {
                            if bytes.len() as u64 == expected_len {
                                ldg.record(&lkey, &bytes);
                            }
                        }
                        return Ok(sz);
                    }
                    Err(e) => {
                        let is_refreshable = e.downcast_ref::<RefreshableHttpError>().is_some();
                        if is_refreshable && !refreshed_once {
                            refreshed_once = true;
                            if urls_c
                                .refresh_single_flight(seen_gen, || {
                                    refresh_vod_urls(
                                        &rt_c,
                                        &src_u,
                                        &vfid,
                                        &afid,
                                        &route_c,
                                        &rg_c,
                                        &g,
                                        &sk,
                                        cc.as_deref(),
                                    )
                                })
                                .await
                            {
                                continue;
                            }
                        }
                        ab.store(true, Ordering::Relaxed);
                        return Err(e);
                    }
                }
            }
        }));
    }

    let mut first_err: Option<anyhow::Error> = None;
    let mut abort_handles: Vec<tokio::task::AbortHandle> =
        handles.iter().map(|h| h.abort_handle()).collect();
    for h in handles {
        match h.await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                if first_err.is_none() {
                    aborted.store(true, Ordering::Relaxed);
                    first_err = Some(e);
                    for ah in abort_handles.drain(..) {
                        ah.abort();
                    }
                }
            }
            Err(je) => {
                if !je.is_cancelled() && first_err.is_none() {
                    aborted.store(true, Ordering::Relaxed);
                    first_err = Some(je.into());
                    for ah in abort_handles.drain(..) {
                        ah.abort();
                    }
                }
            }
        }
    }
    if let Some(e) = first_err {
        return Err(e);
    }
    Ok(seg_paths)
}

fn stream_join_with_prefix(
    prefix: &[u8],
    seg_paths: &[PathBuf],
    dest: &Path,
    unlink_each: bool,
) -> Result<u64> {
    let tmp = temp_output_path(dest);
    {
        let mut out_f = File::create(&tmp)?;
        if !prefix.is_empty() {
            out_f.write_all(prefix)?;
        }
        for p in seg_paths {
            let mut pf = File::open(p)?;
            std::io::copy(&mut pf, &mut out_f)?;
            drop(pf);
            if unlink_each {
                let _ = fs::remove_file(p);
            }
        }
        out_f.flush()?;
    }
    crate::config::atomic_replace_file(&tmp, dest)?;
    Ok(fs::metadata(dest).map(|m| m.len()).unwrap_or(0))
}

/// Downloads a compact VOD or sub-range using real WebM Cues / MP4 moov+sidx byte slicing.
/// Audio downloads FIRST (triggering `on_audio_ready` for intra-part O3 pre-dubbing),
/// video downloads SECOND (triggering `on_video_90pct` for inter-part O3 tail preload).
pub async fn try_download_vod_dash_range(
    rt: &ResolvedRuntime,
    source_url: &str,
    meta: &Value,
    max_height: u32,
    start_sec: f64,
    end_sec: Option<f64>,
    work_dir: &Path,
    orig_mkv: &Path,
    direct_raw_mode: bool,
    force: bool,
    workers: usize,
    route_mode: &str,
    sink: &EventSink,
    stage_base_pct: f64,
    stage_span_pct: f64,
    overall_label: &str,
    cancel: Option<Arc<AtomicBool>>,
    on_audio_ready: Option<Arc<dyn Fn(PathBuf, f64, f64, f64) + Send + Sync>>,
    on_video_90pct: Option<Arc<dyn Fn() + Send + Sync>>,
) -> Result<bool> {
    let Some((v_fmt, a_fmt)) = pick_compact_vod_formats(meta, max_height) else {
        return Ok(false);
    };
    let v_url = v_fmt.get("url").and_then(|x| x.as_str()).unwrap_or("").to_string();
    let a_url = a_fmt.get("url").and_then(|x| x.as_str()).unwrap_or("").to_string();
    let v_id = v_fmt.get("format_id").and_then(|x| x.as_str()).unwrap_or("v").to_string();
    let a_id = a_fmt.get("format_id").and_then(|x| x.as_str()).unwrap_or("a").to_string();
    let v_sz = v_fmt.get("filesize").and_then(|x| x.as_u64()).unwrap_or(0);
    let a_sz = a_fmt.get("filesize").and_then(|x| x.as_u64()).unwrap_or(0);
    let total_dur = meta.get("duration").and_then(|x| x.as_f64()).unwrap_or(0.0);

    if v_url.is_empty() || a_url.is_empty() || v_sz < 100_000 || a_sz < 10_000 {
        return Ok(false);
    }

    let client = build_http_client(route_mode == "direct", 90)?;
    let probe_tmp_v = work_dir.join("_v_idx_probe.bin");
    let _probe_v_guard = TempChunkGuard(probe_tmp_v.clone());
    let probe_tmp_a = work_dir.join("_a_idx_probe.bin");
    let _probe_a_guard = TempChunkGuard(probe_tmp_a.clone());

    let mut first_cluster = 0usize;
    let mut v_cues = Vec::new();
    let v_head = fetch_head_expanding(&client, &v_url, &probe_tmp_v, cancel.as_deref(), |buf| {
        let (fc, cues) = parse_webm_cues(buf);
        first_cluster = fc;
        if fc > 0 && !cues.is_empty() {
            v_cues = cues;
            true
        } else {
            false
        }
    })
    .await;
    let v_head = match v_head {
        Ok(b) => b,
        Err(e) => {
            if cancel.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false)
                || e.to_string().to_ascii_lowercase().contains("cancel")
            {
                return Err(e);
            }
            return Ok(false);
        }
    };
    if first_cluster == 0 || (start_sec > 0.5 && v_cues.is_empty()) {
        return Ok(false);
    }

    let mut moov_end = 0usize;
    let mut a_refs = Vec::new();
    let a_head = fetch_head_expanding(&client, &a_url, &probe_tmp_a, cancel.as_deref(), |buf| {
        let (me, _ts, refs) = parse_mp4_moov_and_sidx(buf);
        moov_end = me;
        if me > 0 && !refs.is_empty() {
            a_refs = refs;
            true
        } else {
            false
        }
    })
    .await;
    let a_head = match a_head {
        Ok(b) => b,
        Err(e) => {
            if cancel.as_ref().map(|c| c.load(Ordering::Relaxed)).unwrap_or(false)
                || e.to_string().to_ascii_lowercase().contains("cancel")
            {
                return Err(e);
            }
            return Ok(false);
        }
    };
    if moov_end == 0 || a_refs.is_empty() {
        return Ok(false);
    }

    let cache_dir = work_dir.join("_vod_cache");
    let v_dir = cache_dir.join(format!("v_{v_id}"));
    let a_dir = cache_dir.join(format!("a_{a_id}"));
    if force {
        let _ = fs::remove_dir_all(&v_dir);
        let _ = fs::remove_dir_all(&a_dir);
        let _ = fs::remove_file(cache_dir.join("_ledger.jsonl"));
    }
    fs::create_dir_all(&v_dir)?;
    fs::create_dir_all(&a_dir)?;

    let Some(plan) = compute_aligned_vod_dash_plan(
        &v_id,
        &a_id,
        v_sz,
        first_cluster,
        &v_cues,
        &a_refs,
        start_sec,
        end_sec,
        &cache_dir,
        force,
    ) else {
        return Ok(false);
    };

    let meta_marker = cache_dir.join("range_meta.json");
    if meta_marker.is_file() {
        if let Ok(raw) = fs::read_to_string(&meta_marker) {
            if let Ok(old_sig) = serde_json::from_str::<VodRangeSignature>(&raw) {
                if old_sig != plan.sig {
                    let _ = fs::remove_dir_all(&v_dir);
                    let _ = fs::remove_dir_all(&a_dir);
                    let _ = fs::remove_file(cache_dir.join("_ledger.jsonl"));
                    fs::create_dir_all(&v_dir)?;
                    fs::create_dir_all(&a_dir)?;
                }
            }
        }
    }
    fs::write(&meta_marker, serde_json::to_string(&plan.sig)?)?;

    let range_mb = ((plan.v_byte1 - plan.v_byte0 + 1) + (plan.a_byte1 - plan.a_byte0 + 1)) as f64
        / (1024.0 * 1024.0);
    let gate = Arc::new(AdaptiveConcurrencyGate::new(workers, true));
    let speed = Arc::new(RollingSpeedTracker::new(8.0));
    let ledger = Arc::new(ChunkLedger::open(&cache_dir));
    let refresh_guard = Arc::new(RefreshRateGuard::default_guard());
    let shared_urls = Arc::new(SharedRefreshUrls::new(v_url, a_url));

    sink.info(format!(
        "[VOD-DASH] Compact {v_id}+{a_id} ({range_mb:.1} MB, raw_mode={direct_raw_mode}, w={}, chunk={:.0} MB)",
        gate.current_limit(),
        plan.chunk_sz as f64 / (1024.0 * 1024.0)
    ));

    // 1. Download AUDIO FIRST and join with moov_end prefix so intra-part O3 pre-dub can start immediately.
    let a_segs = download_range_chunks_to_dir(
        rt,
        source_url,
        &v_id,
        &a_id,
        false,
        route_mode,
        &client,
        shared_urls.clone(),
        refresh_guard.clone(),
        ledger.clone(),
        &a_dir,
        plan.a_byte0,
        plan.a_byte1,
        plan.chunk_sz,
        gate.clone(),
        speed.clone(),
        cancel.clone(),
        sink,
        &format!("{overall_label}Audio "),
        stage_base_pct,
        stage_span_pct * 0.18,
        None,
    )
    .await?;

    let raw_a_path = if direct_raw_mode {
        work_dir.join("raw_audio.m4a")
    } else {
        cache_dir.join("a_joined.m4a")
    };
    let a_got = stream_join_with_prefix(&a_head[..moov_end], &a_segs, &raw_a_path, true)?;
    let _ = fs::remove_dir_all(&a_dir);
    validate_fmp4_structure(&raw_a_path)?;
    if let Some(ref cb) = on_audio_ready {
        let trim_dur = end_sec
            .map(|e| (e - plan.v_start_t).max(1.0))
            .unwrap_or(0.0);
        let predub_audio_path = if direct_raw_mode {
            raw_a_path.clone()
        } else {
            // Isolate predub audio outside _vod_cache so cache cleanup after mux cannot delete it mid-slice.
            let isolated = work_dir.join("_predub_audio.m4a");
            let _ = fs::remove_file(&isolated);
            if fs::hard_link(&raw_a_path, &isolated).is_err() {
                fs::copy(&raw_a_path, &isolated)?;
            }
            isolated
        };
        cb(predub_audio_path, plan.a_seek, plan.a_delay, trim_dur);
    }

    // 2. Download VIDEO SECOND (fires on_video_90pct for inter-part O3 tail preload).
    let v_segs = download_range_chunks_to_dir(
        rt,
        source_url,
        &v_id,
        &a_id,
        true,
        route_mode,
        &client,
        shared_urls,
        refresh_guard,
        ledger,
        &v_dir,
        plan.v_byte0,
        plan.v_byte1,
        plan.chunk_sz,
        gate,
        speed,
        cancel.clone(),
        sink,
        &format!("{overall_label}Video "),
        stage_base_pct + stage_span_pct * 0.18,
        stage_span_pct * 0.78,
        on_video_90pct,
    )
    .await?;

    let raw_v_path = if direct_raw_mode {
        work_dir.join("raw_video.webm")
    } else {
        cache_dir.join("v_joined.webm")
    };
    let strip_offsets = plan.v_byte0 > first_cluster as u64 || end_sec.is_some();
    let v_prefix = patch_webm_init_for_slice(&v_head[..first_cluster], strip_offsets);
    let v_got = stream_join_with_prefix(&v_prefix, &v_segs, &raw_v_path, true)?;
    let _ = fs::remove_dir_all(&v_dir);
    validate_webm_structure(&raw_v_path)?;

    let eff_dur = if plan.sidx_eff_dur > 1.0 {
        plan.sidx_eff_dur
    } else {
        end_sec.unwrap_or(total_dur) - start_sec
    };
    if !pipe_framecrc_tail_ok(rt, &raw_v_path, eff_dur, cancel.as_deref()).await? {
        bail!("framecrc tail check failed on {}", raw_v_path.display());
    }

    if direct_raw_mode {
        let meta_obj = RawAvMeta {
            video_file: "raw_video.webm".to_string(),
            audio_file: "raw_audio.m4a".to_string(),
            duration_sec: eff_dur,
            max_height,
            start_sec,
            end_sec,
            video_size: v_got,
            audio_size: a_got,
            v_start_t: plan.v_start_t,
            a_start_t: plan.a_start_t,
            sidx_duration_sec: plan.sidx_eff_dur,
            trim_start_sec: start_sec,
            trim_end_sec: end_sec,
        };
        let meta_json = serde_json::to_string_pretty(&meta_obj)?;
        let final_m = work_dir.join("raw_meta.json");
        let tmp_m = temp_output_path(&final_m);
        fs::write(&tmp_m, meta_json.as_bytes())?;
        crate::config::atomic_replace_file(&tmp_m, &final_m)?;
        let _ = fs::remove_dir_all(&cache_dir);
        sink.info(format!(
            "[VOD-DASH][O2] Saved direct_raw_mode streams ({eff_dur:.1}s, v={:.1} MB, a={:.1} MB)",
            v_got as f64 / (1024.0 * 1024.0),
            a_got as f64 / (1024.0 * 1024.0)
        ));
        return Ok(true);
    }

    let Some(ref ffmpeg) = rt.ffmpeg else {
        bail!("ffmpeg missing for VOD DASH mux");
    };
    let tmp_mkv = temp_output_path(orig_mkv);
    let mut args = vec![
        "-y".to_string(),
        "-hide_banner".to_string(),
        "-loglevel".to_string(),
        "warning".to_string(),
    ];
    if plan.a_seek > 0.05 {
        args.push("-i".to_string());
        args.push(raw_v_path.to_string_lossy().to_string());
        args.push("-ss".to_string());
        args.push(format!("{:.3}", plan.a_seek));
        args.push("-i".to_string());
        args.push(raw_a_path.to_string_lossy().to_string());
    } else if plan.a_delay > 0.05 {
        args.push("-i".to_string());
        args.push(raw_v_path.to_string_lossy().to_string());
        args.push("-itsoffset".to_string());
        args.push(format!("{:.3}", plan.a_delay));
        args.push("-i".to_string());
        args.push(raw_a_path.to_string_lossy().to_string());
    } else {
        args.push("-i".to_string());
        args.push(raw_v_path.to_string_lossy().to_string());
        args.push("-i".to_string());
        args.push(raw_a_path.to_string_lossy().to_string());
    }
    if let Some(lim) = end_sec {
        let span = (lim - plan.v_start_t).max(1.0);
        args.push("-t".to_string());
        args.push(format!("{span:.3}"));
    }
    args.extend([
        "-c".to_string(),
        "copy".to_string(),
        "-avoid_negative_ts".to_string(),
        "make_zero".to_string(),
        tmp_mkv.to_string_lossy().to_string(),
    ]);
    let res = run_cmd_capture(ffmpeg, &args, Duration::from_secs(3600), cancel.as_deref(), false).await?;
    let _ = fs::remove_dir_all(&cache_dir);
    if res.code != 0 {
        let _ = fs::remove_file(&tmp_mkv);
        bail!("VOD DASH mux failed: {}", res.stderr.trim());
    }
    crate::config::atomic_replace_file(&tmp_mkv, orig_mkv)?;
    cleanup_raw_av_files(work_dir);
    Ok(true)
}

/// Inter-part O3 preload: fetches the NEXT part's real audio range into its `_vod_cache/a_<id>/` + `_ledger.jsonl` + `range_meta.json`.
pub fn preload_vod_dash_audio(
    rt: ResolvedRuntime,
    source_url: String,
    meta: Value,
    max_height: u32,
    start_sec: f64,
    end_sec: Option<f64>,
    next_work_dir: PathBuf,
    route_mode: String,
    sink: EventSink,
    cancel: Option<Arc<AtomicBool>>,
) -> TailPreloadHandle {
    let target_wd_ret = next_work_dir.clone();
    let handle = tokio::spawn(async move {
        let Some((v_fmt, a_fmt)) = pick_compact_vod_formats(&meta, max_height) else {
            bail!("No compact VOD formats for tail preload");
        };
        let v_url = v_fmt.get("url").and_then(|x| x.as_str()).unwrap_or("").to_string();
        let a_url = a_fmt.get("url").and_then(|x| x.as_str()).unwrap_or("").to_string();
        let v_id = v_fmt.get("format_id").and_then(|x| x.as_str()).unwrap_or("v").to_string();
        let a_id = a_fmt.get("format_id").and_then(|x| x.as_str()).unwrap_or("a").to_string();
        let v_sz = v_fmt.get("filesize").and_then(|x| x.as_u64()).unwrap_or(0);
        if v_url.is_empty() || a_url.is_empty() || v_sz < 100_000 {
            bail!("Incomplete format metadata for tail preload");
        }
        fs::create_dir_all(&next_work_dir)?;
        let client = build_http_client(route_mode == "direct", 90)?;
        let tmp_v = next_work_dir.join("_pl_v.bin");
        let _tmp_v_guard = TempChunkGuard(tmp_v.clone());
        let tmp_a = next_work_dir.join("_pl_a.bin");
        let _tmp_a_guard = TempChunkGuard(tmp_a.clone());
        let mut fc = 0usize;
        let mut v_cues = Vec::new();
        let _ = fetch_head_expanding(&client, &v_url, &tmp_v, cancel.as_deref(), |b| {
            let (f, c) = parse_webm_cues(b);
            fc = f;
            if f > 0 && !c.is_empty() {
                v_cues = c;
                true
            } else {
                false
            }
        })
        .await?;
        let _ = fs::remove_file(&tmp_v);
        let mut moov_end = 0usize;
        let mut a_refs = Vec::new();
        let _ = fetch_head_expanding(&client, &a_url, &tmp_a, cancel.as_deref(), |b| {
            let (m, _t, r) = parse_mp4_moov_and_sidx(b);
            moov_end = m;
            if m > 0 && !r.is_empty() {
                a_refs = r;
                true
            } else {
                false
            }
        })
        .await?;
        let _ = fs::remove_file(&tmp_a);
        if fc == 0 || moov_end == 0 || a_refs.is_empty() {
            bail!("Tail preload index unavailable");
        }
        let cache_dir = next_work_dir.join("_vod_cache");
        let a_dir = cache_dir.join(format!("a_{a_id}"));
        fs::create_dir_all(&a_dir)?;
        let Some(plan) = compute_aligned_vod_dash_plan(
            &v_id,
            &a_id,
            v_sz,
            fc,
            &v_cues,
            &a_refs,
            start_sec,
            end_sec,
            &cache_dir,
            false,
        ) else {
            bail!("Tail preload slice plan empty");
        };
        let rm_final = cache_dir.join("range_meta.json");
        let rm_tmp = temp_output_path(&rm_final);
        fs::write(&rm_tmp, serde_json::to_string(&plan.sig)?)?;
        crate::config::atomic_replace_file(&rm_tmp, &rm_final)?;
        let ledger = Arc::new(ChunkLedger::open(&cache_dir));
        let gate = Arc::new(AdaptiveConcurrencyGate::new(6, false));
        let speed = Arc::new(RollingSpeedTracker::new(8.0));
        let rg = Arc::new(RefreshRateGuard::default_guard());
        let shared = Arc::new(SharedRefreshUrls::new(v_url, a_url));
        sink.info(format!("[O3 TailPreload] Preloading next part audio into {}", a_dir.display()));
        let _ = download_range_chunks_to_dir(
            &rt,
            &source_url,
            &v_id,
            &a_id,
            false,
            &route_mode,
            &client,
            shared,
            rg,
            ledger,
            &a_dir,
            plan.a_byte0,
            plan.a_byte1,
            plan.chunk_sz,
            gate,
            speed,
            cancel,
            &sink,
            "[TailPreload] ",
            0.0,
            0.0,
            None,
        )
        .await?;
        Ok(a_dir)
    });
    TailPreloadHandle {
        handle,
        target_start_sec: start_sec,
        target_work_dir: target_wd_ret,
    }
}

// ---------- Fallback VOD HLS Parallel Range Downloader ----------

#[derive(Debug, Clone, PartialEq)]
pub struct HlsSegment {
    pub url: String,
    pub duration_sec: f64,
    pub start_sec: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HlsPlaylist {
    pub init_url: Option<String>,
    pub segments: Vec<HlsSegment>,
}

fn resolve_hls_uri(raw: &str, base: Option<&Url>) -> String {
    if raw.starts_with("http://") || raw.starts_with("https://") {
        raw.to_string()
    } else if let Some(b) = base {
        b.join(raw).map(|u| u.to_string()).unwrap_or_else(|_| raw.to_string())
    } else {
        raw.to_string()
    }
}

fn parse_ext_x_map_uri(line: &str) -> Option<String> {
    let rest = line.strip_prefix("#EXT-X-MAP:")?;
    if let Some(pos) = rest.find("URI=\"") {
        let after = &rest[pos + 5..];
        let end = after.find('"')?;
        let uri = after[..end].trim();
        if !uri.is_empty() {
            return Some(uri.to_string());
        }
    } else if let Some(pos) = rest.find("URI=") {
        let after = &rest[pos + 4..];
        let uri = after.split(',').next()?.trim().trim_matches('"');
        if !uri.is_empty() {
            return Some(uri.to_string());
        }
    }
    None
}

pub fn parse_hls_playlist_ex(text: &str, base_url: &str) -> HlsPlaylist {
    let base = Url::parse(base_url).ok();
    let mut init_url = None;
    let mut segs = Vec::new();
    let mut cur_dur = 0.0f64;
    let mut acc_t = 0.0f64;
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(map_uri) = parse_ext_x_map_uri(line) {
            if init_url.is_none() {
                init_url = Some(resolve_hls_uri(&map_uri, base.as_ref()));
            }
        } else if let Some(rest) = line.strip_prefix("#EXTINF:") {
            let num_s = rest.split(',').next().unwrap_or("0").trim();
            cur_dur = num_s.parse::<f64>().unwrap_or(0.0).max(0.0);
        } else if !line.starts_with('#') {
            segs.push(HlsSegment {
                url: resolve_hls_uri(line, base.as_ref()),
                duration_sec: cur_dur,
                start_sec: acc_t,
            });
            acc_t += cur_dur;
            cur_dur = 0.0;
        }
    }
    HlsPlaylist { init_url, segments: segs }
}

#[cfg(test)]
pub fn parse_hls_playlist(text: &str, base_url: &str) -> Vec<HlsSegment> {
    parse_hls_playlist_ex(text, base_url).segments
}

struct HlsDirGuard(PathBuf);

impl Drop for HlsDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub fn pick_hls_vod_formats(meta: &Value, max_height: u32) -> Option<(Value, Value)> {
    let fmts = meta.get("formats").and_then(|x| x.as_array())?;
    let mut vs: Vec<Value> = fmts
        .iter()
        .filter(|f| {
            let proto = f.get("protocol").and_then(|x| x.as_str()).unwrap_or("");
            let vc = f.get("vcodec").and_then(|x| x.as_str()).unwrap_or("none");
            let h = f.get("height").and_then(|x| x.as_u64()).unwrap_or(0) as u32;
            (proto == "m3u8" || proto == "m3u8_native")
                && vc != "none"
                && h > 0
                && h <= max_height
                && f.get("url").and_then(|x| x.as_str()).is_some()
        })
        .cloned()
        .collect();
    let mut aus: Vec<Value> = fmts
        .iter()
        .filter(|f| {
            let proto = f.get("protocol").and_then(|x| x.as_str()).unwrap_or("");
            let vc = f.get("vcodec").and_then(|x| x.as_str()).unwrap_or("none");
            let ac = f.get("acodec").and_then(|x| x.as_str()).unwrap_or("none");
            (proto == "m3u8" || proto == "m3u8_native")
                && vc == "none"
                && ac != "none"
                && f.get("url").and_then(|x| x.as_str()).is_some()
        })
        .cloned()
        .collect();
    if vs.is_empty() {
        return None;
    }
    vs.sort_by_key(|f| {
        (
            f.get("height").and_then(|x| x.as_u64()).unwrap_or(0),
            f.get("fps").and_then(|x| x.as_f64()).unwrap_or(0.0).round() as u64,
        )
    });
    let best_v = vs.pop()?;
    if aus.is_empty() {
        return Some((best_v.clone(), best_v));
    }
    aus.sort_by_key(|f| {
        f.get("abr")
            .or_else(|| f.get("tbr"))
            .and_then(|x| x.as_f64())
            .unwrap_or(0.0)
            .round() as u64
    });
    Some((best_v, aus.pop()?))
}

pub async fn try_download_vod_hls_range(
    rt: &ResolvedRuntime,
    meta: &Value,
    max_height: u32,
    start_sec: f64,
    end_sec: Option<f64>,
    work_dir: &Path,
    orig_mkv: &Path,
    workers: usize,
    route_mode: &str,
    sink: &EventSink,
    cancel: Option<Arc<AtomicBool>>,
) -> Result<bool> {
    let Some((v_fmt, a_fmt)) = pick_hls_vod_formats(meta, max_height) else {
        return Ok(false);
    };
    let v_m3u8 = v_fmt.get("url").and_then(|x| x.as_str()).unwrap_or("");
    let a_m3u8 = a_fmt.get("url").and_then(|x| x.as_str()).unwrap_or("");
    let client = build_http_client(route_mode == "direct", 60)?;

    let v_txt = client.get(v_m3u8).send().await?.error_for_status()?.text().await?;
    let v_pl = parse_hls_playlist_ex(&v_txt, v_m3u8);
    let v_segs: Vec<HlsSegment> = v_pl
        .segments
        .into_iter()
        .filter(|s| s.start_sec + s.duration_sec > start_sec && end_sec.map(|e| s.start_sec < e).unwrap_or(true))
        .collect();
    if v_segs.is_empty() {
        return Ok(false);
    }
    let muxed = v_m3u8 == a_m3u8;
    let (a_init_url, a_segs): (Option<String>, Vec<HlsSegment>) = if muxed {
        (None, Vec::new())
    } else {
        let a_txt = client.get(a_m3u8).send().await?.error_for_status()?.text().await?;
        let a_pl = parse_hls_playlist_ex(&a_txt, a_m3u8);
        let filtered = a_pl
            .segments
            .into_iter()
            .filter(|s| s.start_sec + s.duration_sec > start_sec && end_sec.map(|e| s.start_sec < e).unwrap_or(true))
            .collect();
        (a_pl.init_url, filtered)
    };

    sink.info(format!(
        "[VOD-HLS] Parallel download: {} video segs, {} audio segs (muxed={muxed})",
        v_segs.len(),
        a_segs.len()
    ));

    let hls_dir = work_dir.join("_hls_cache");
    fs::create_dir_all(&hls_dir)?;
    let _hls_guard = HlsDirGuard(hls_dir.clone());
    let sem = Arc::new(tokio::sync::Semaphore::new(workers.clamp(1, DEFAULT_BASE_WORKERS)));
    let aborted = Arc::new(AtomicBool::new(false));

    let download_list = |segs: Vec<HlsSegment>, pfx: &'static str| {
        let cli = client.clone();
        let dir = hls_dir.clone();
        let sm = sem.clone();
        let cc = cancel.clone();
        let ab = aborted.clone();
        async move {
            let mut tasks = Vec::with_capacity(segs.len());
            for (i, seg) in segs.into_iter().enumerate() {
                let s = sm.clone();
                let c = cli.clone();
                let dst = dir.join(format!("{pfx}_{i:05}.ts"));
                let cf = cc.clone();
                let af = ab.clone();
                tasks.push(tokio::spawn(async move {
                    let _p = s.acquire().await.map_err(|_| anyhow::anyhow!("HLS semaphore closed"))?;
                    if af.load(Ordering::Relaxed) || cf.as_ref().map(|x| x.load(Ordering::Relaxed)).unwrap_or(false) {
                        bail!("HLS cancelled");
                    }
                    let res = http_range_get(&c, &seg.url, 0, None, &dst, None, None, cf.as_deref(), None).await;
                    if res.is_err() {
                        af.store(true, Ordering::Relaxed);
                    }
                    res.map(|_| dst)
                }));
            }
            let mut abort_handles: Vec<tokio::task::AbortHandle> =
                tasks.iter().map(|t| t.abort_handle()).collect();
            let mut paths = Vec::with_capacity(tasks.len());
            for t in tasks {
                match t.await {
                    Ok(Ok(p)) => paths.push(p),
                    Ok(Err(e)) => {
                        ab.store(true, Ordering::Relaxed);
                        for ah in abort_handles.drain(..) {
                            ah.abort();
                        }
                        return Err(e);
                    }
                    Err(je) => {
                        ab.store(true, Ordering::Relaxed);
                        for ah in abort_handles.drain(..) {
                            ah.abort();
                        }
                        return Err(je.into());
                    }
                }
            }
            Ok::<Vec<PathBuf>, anyhow::Error>(paths)
        }
    };

    let v_init_bytes = if let Some(ref iu) = v_pl.init_url {
        let p = hls_dir.join("v_init.mp4");
        http_range_get(&client, iu, 0, None, &p, None, None, cancel.as_deref(), None).await?;
        let b = fs::read(&p)?;
        let _ = fs::remove_file(&p);
        b
    } else {
        Vec::new()
    };
    let v_files = download_list(v_segs, "v").await?;
    let v_joined = hls_dir.join("joined_v.ts");
    let _ = stream_join_with_prefix(&v_init_bytes, &v_files, &v_joined, true)?;
    let a_joined = if muxed {
        None
    } else {
        let a_init_bytes = if let Some(ref iu) = a_init_url {
            let p = hls_dir.join("a_init.mp4");
            http_range_get(&client, iu, 0, None, &p, None, None, cancel.as_deref(), None).await?;
            let b = fs::read(&p)?;
            let _ = fs::remove_file(&p);
            b
        } else {
            Vec::new()
        };
        let a_files = download_list(a_segs, "a").await?;
        let aj = hls_dir.join("joined_a.ts");
        let _ = stream_join_with_prefix(&a_init_bytes, &a_files, &aj, true)?;
        Some(aj)
    };

    let Some(ref ffmpeg) = rt.ffmpeg else {
        bail!("ffmpeg missing for VOD HLS mux");
    };
    let tmp_mkv = temp_output_path(orig_mkv);
    let mut args = vec![
        "-y".to_string(),
        "-hide_banner".to_string(),
        "-loglevel".to_string(),
        "warning".to_string(),
        "-i".to_string(),
        v_joined.to_string_lossy().to_string(),
    ];
    if let Some(ref aj) = a_joined {
        args.push("-i".to_string());
        args.push(aj.to_string_lossy().to_string());
    }
    args.extend([
        "-c".to_string(),
        "copy".to_string(),
        "-avoid_negative_ts".to_string(),
        "make_zero".to_string(),
        tmp_mkv.to_string_lossy().to_string(),
    ]);
    let res = run_cmd_capture(ffmpeg, &args, Duration::from_secs(3600), cancel.as_deref(), false).await?;
    if res.code != 0 {
        let _ = fs::remove_file(&tmp_mkv);
        bail!("HLS mux failed: {}", res.stderr.trim());
    }
    let min_streams = if muxed { 1 } else { 2 };
    let probed_dur = probe_media_valid(rt, &tmp_mkv, min_streams).await;
    if probed_dur <= 1.0 {
        let _ = fs::remove_file(&tmp_mkv);
        bail!("HLS mux output failed ffprobe validation (dur={probed_dur:.2}s, min_streams={min_streams})");
    }
    crate::config::atomic_replace_file(&tmp_mkv, orig_mkv)?;
    Ok(true)
}

// ---------- O6 Disk Budget Planner & Merge Readiness ----------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiskPlan {
    pub estimated_download_gb: f64,
    pub required_gb: f64,
    pub free_gb: f64,
    pub ok: bool,
    pub warning: Option<String>,
}

pub fn compute_disk_plan(
    estimated_bytes: u64,
    raw_mode: bool,
    merge_enabled: bool,
    free_gb: f64,
) -> DiskPlan {
    let dl_gb = (estimated_bytes as f64) / (1024.0 * 1024.0 * 1024.0);
    let mult = if raw_mode { 1.15 } else { 1.85 } + if merge_enabled { 0.5 } else { 0.0 };
    let req_gb = (dl_gb * mult + 1.5).max(1.0);
    let ok = free_gb > 0.0 && free_gb >= req_gb;
    let warning = if free_gb <= 0.0 {
        Some(format!(
            "Could not verify free disk space (free={free_gb:.1} GB, need {req_gb:.1} GB planned)"
        ))
    } else if !ok {
        Some(format!(
            "Low disk space: {free_gb:.1} GB free < {req_gb:.1} GB planned (est. download {dl_gb:.1} GB)"
        ))
    } else {
        None
    };
    DiskPlan {
        estimated_download_gb: (dl_gb * 100.0).round() / 100.0,
        required_gb: (req_gb * 100.0).round() / 100.0,
        free_gb: (free_gb * 100.0).round() / 100.0,
        ok,
        warning,
    }
}

/// Disk plan for LIVE DASH downloads: segments + joined_* + orig.mkv coexist until post-mux cleanup (~3.1x peak).
pub fn compute_disk_plan_live(estimated_bytes: u64, free_gb: f64) -> DiskPlan {
    let dl_gb = (estimated_bytes as f64) / (1024.0 * 1024.0 * 1024.0);
    let req_gb = (dl_gb * 3.1 + 1.5).max(1.0);
    let ok = free_gb > 0.0 && free_gb >= req_gb;
    let warning = if free_gb <= 0.0 {
        Some(format!(
            "Could not verify free disk space for LIVE stream (free={free_gb:.1} GB, need {req_gb:.1} GB planned for ~3x peak)"
        ))
    } else if !ok {
        Some(format!(
            "Low disk space for LIVE stream: {free_gb:.1} GB free < {req_gb:.1} GB planned (est. download {dl_gb:.1} GB, ~3x peak)"
        ))
    } else {
        None
    };
    DiskPlan {
        estimated_download_gb: (dl_gb * 100.0).round() / 100.0,
        required_gb: (req_gb * 100.0).round() / 100.0,
        free_gb: (free_gb * 100.0).round() / 100.0,
        ok,
        warning,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeReadiness {
    pub ready: bool,
    pub part_count: usize,
    pub need_reencode: bool,
    pub required_gb: f64,
    pub free_gb: f64,
    pub can_merge_on_disk: bool,
    pub total_bytes: u64,
    pub parts: Vec<String>,
}

pub fn evaluate_merge_readiness(parts: &[PathBuf], need_reencode: bool, free_gb: f64) -> MergeReadiness {
    let existing: Vec<&PathBuf> = parts.iter().filter(|p| p.is_file()).collect();
    let total_bytes: u64 = existing
        .iter()
        .filter_map(|p| fs::metadata(p).ok().map(|m| m.len()))
        .sum();
    let required_gb = crate::media::merge_required_gb(total_bytes, need_reencode);
    let ready = existing.len() >= 2;
    MergeReadiness {
        ready,
        part_count: existing.len(),
        need_reencode,
        required_gb,
        free_gb,
        can_merge_on_disk: free_gb >= required_gb,
        total_bytes,
        parts: existing.iter().map(|p| p.to_string_lossy().to_string()).collect(),
    }
}

/// 4 MB A/B probe deciding whether direct or system proxy is faster when route_mode == "auto".
pub async fn resolve_pipeline_route_mode(
    configured_mode: &str,
    probe_url: Option<&str>,
    sink: &EventSink,
) -> String {
    let norm = crate::config::normalize_route_mode(configured_mode);
    if norm != "auto" {
        return norm;
    }
    let Some(u) = probe_url.filter(|s| s.starts_with("http://") || s.starts_with("https://")) else {
        return "proxy".to_string();
    };
    let sample_end = 4 * 1024 * 1024 - 1;
    let measure = |direct: bool| {
        let u = u.to_string();
        async move {
            let Ok(cli) = build_http_client(direct, 10) else {
                return 0.0f64;
            };
            let t0 = Instant::now();
            let Ok(resp) = cli.get(&u).header("Range", format!("bytes=0-{sample_end}")).send().await else {
                return 0.0;
            };
            if !resp.status().is_success() {
                return 0.0;
            }
            let Ok(b) = resp.bytes().await else {
                return 0.0;
            };
            let dt = t0.elapsed().as_secs_f64().max(0.05);
            (b.len() as f64) / dt
        }
    };
    let (bps_proxy, bps_direct) = tokio::join!(measure(false), measure(true));
    let chosen = if bps_direct > bps_proxy * 1.15 && bps_direct > 50_000.0 {
        "direct"
    } else {
        "proxy"
    };
    sink.info(format!(
        "[Route A/B] proxy={:.2} MB/s direct={:.2} MB/s -> {chosen}",
        bps_proxy / (1024.0 * 1024.0),
        bps_direct / (1024.0 * 1024.0)
    ));
    chosen.to_string()
}

#[allow(dead_code)]
pub fn make_raw_mode_json(meta: &RawAvMeta) -> Value {
    json!(meta)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ebml_vint_and_cues_parse() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&[0x18, 0x53, 0x80, 0x67, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x20]);
        // Without a Cluster element, parse_webm_cues must return (0, empty) to keep expanding head probe.
        assert_eq!(parse_webm_cues(&buf), (0, Vec::new()));

        let mut with_cluster = buf.clone();
        with_cluster.extend_from_slice(&[0x1F, 0x43, 0xB6, 0x75, 0x80]);
        let (first_cluster, cues) = parse_webm_cues(&with_cluster);
        assert_eq!(first_cluster, 12);
        assert!(cues.is_empty());

        let patched = patch_webm_segment_unknown(&buf);
        assert_eq!(&patched[4..12], &[0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]);

        let (id, il) = read_ebml_id(&buf, 0).unwrap();
        assert_eq!(id, 0x1853_8067);
        assert_eq!(il, 4);
        let (sz, sl, unk) = read_ebml_size_ex(&patched, 4).unwrap();
        assert_eq!(sl, 8);
        assert!(unk);
        assert_eq!(sz, 0x00FF_FFFF_FFFF_FFFF);
    }

    #[test]
    fn parse_webm_cues_rejects_truncated_cues_and_missing_cluster() {
        // Segment header (12 B) + Cues element claiming 64 B body (0xC0) with only 1 CuePoint present.
        let mut cue_pt = Vec::new();
        cue_pt.extend_from_slice(&[0xB3, 0x81, 0x00]); // CueTime = 0
        cue_pt.extend_from_slice(&[0xB7, 0x83, 0xF1, 0x81, 0x20]); // CueTrackPositions -> CueClusterPosition = 0x20
        let mut cues_body = vec![0xBB, 0x80 | (cue_pt.len() as u8)];
        cues_body.extend_from_slice(&cue_pt);

        let mut trunc = Vec::new();
        trunc.extend_from_slice(&[0x18, 0x53, 0x80, 0x67, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]);
        trunc.extend_from_slice(&[0x1C, 0x53, 0xBB, 0x6B, 0xC0]); // size = 64
        trunc.extend_from_slice(&cues_body);
        assert_eq!(parse_webm_cues(&trunc), (0, Vec::new()));

        // Complete Cues + Cluster header succeeds with exact Cluster offset.
        let mut complete = Vec::new();
        complete.extend_from_slice(&[0x18, 0x53, 0x80, 0x67, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]);
        complete.extend_from_slice(&[0x1C, 0x53, 0xBB, 0x6B, 0x80 | (cues_body.len() as u8)]);
        complete.extend_from_slice(&cues_body);
        let expected_cluster = complete.len();
        complete.extend_from_slice(&[0x1F, 0x43, 0xB6, 0x75, 0x84, 0, 0, 0, 0]);
        let (fc, cues) = parse_webm_cues(&complete);
        assert_eq!(fc, expected_cluster);
        assert_eq!(cues.len(), 1);
        assert_eq!(cues[0].1, 12 + 0x20);
    }

    #[test]
    fn resolve_workdir_media_rejects_raw_meta_path_traversal() {
        let tmp = std::env::temp_dir().join(format!("sd_raw_meta_sec_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let meta = RawAvMeta {
            video_file: "../escape.webm".to_string(),
            audio_file: "C:/Windows/System32/cmd.exe".to_string(),
            duration_sec: 10.0,
            max_height: 1080,
            start_sec: 0.0,
            end_sec: None,
            video_size: 0,
            audio_size: 0,
            v_start_t: 0.0,
            a_start_t: 0.0,
            sidx_duration_sec: 10.0,
            trim_start_sec: 0.0,
            trim_end_sec: None,
        };
        fs::write(tmp.join("raw_meta.json"), serde_json::to_string(&meta).unwrap()).unwrap();
        let (vp, ap) = resolve_workdir_media(&tmp, true, "orig.mkv");
        assert_eq!(vp, tmp.join("orig.mkv"));
        assert_eq!(ap, tmp.join("orig.mkv"));
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn mp4_moov_and_sidx_parse_and_duration() {
        let mut b = Vec::new();
        // Minimal moov box (16 bytes)
        b.extend_from_slice(&16u32.to_be_bytes());
        b.extend_from_slice(b"moov");
        b.extend_from_slice(&[0u8; 8]);
        // sidx box total = 44 bytes (hdr 8 + body 36)
        b.extend_from_slice(&44u32.to_be_bytes());
        b.extend_from_slice(b"sidx");
        b.extend_from_slice(&[0, 0, 0, 0]);
        b.extend_from_slice(&1u32.to_be_bytes());
        b.extend_from_slice(&1000u32.to_be_bytes());
        b.extend_from_slice(&0u32.to_be_bytes());
        b.extend_from_slice(&0u32.to_be_bytes());
        b.extend_from_slice(&0u16.to_be_bytes());
        b.extend_from_slice(&1u16.to_be_bytes());
        b.extend_from_slice(&5000u32.to_be_bytes());
        b.extend_from_slice(&4000u32.to_be_bytes());
        b.extend_from_slice(&0x9000_0000u32.to_be_bytes());
        let (moov_end, ts, entries) = parse_mp4_moov_and_sidx(&b);
        assert_eq!(moov_end, 16);
        assert_eq!(ts, 1000);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].byte_offset, 60);
        assert_eq!(entries[0].byte_len, 5000);
        assert!((compute_sidx_effective_duration(&entries, 0.0, None) - 4.0).abs() < 0.01);
    }

    #[test]
    fn aligned_vod_dash_plan_slices_subrange_correctly() {
        let cues = vec![(0.0, 1000u64), (10.0, 10_000), (20.0, 20_000), (30.0, 30_000)];
        let refs = vec![
            SidxEntry { start_sec: 0.0, end_sec: 10.0, byte_offset: 500, byte_len: 1000 },
            SidxEntry { start_sec: 10.0, end_sec: 20.0, byte_offset: 1500, byte_len: 1000 },
            SidxEntry { start_sec: 20.0, end_sec: 30.0, byte_offset: 2500, byte_len: 1000 },
        ];
        let tmp = std::env::temp_dir().join(format!("sd_plan_test_{}", std::process::id()));
        let _ = fs::create_dir_all(&tmp);
        let plan = compute_aligned_vod_dash_plan(
            "248",
            "140",
            50_000,
            1000,
            &cues,
            &refs,
            12.0,
            Some(18.0),
            &tmp,
            true,
        )
        .unwrap();
        assert_eq!(plan.v_byte0, 10_000);
        assert_eq!(plan.v_byte1, 19_999);
        assert_eq!(plan.a_byte0, 500); // overlap v_start_t - 1.5 = 8.5s
        assert_eq!(plan.a_byte1, 2499); // end_sec + 2.0 = 20.0s
        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn dynamic_aimd_gate_throttle_and_acquire() {
        let gate = AdaptiveConcurrencyGate::new(12, true);
        assert_eq!(gate.current_limit(), 12);
        let p = gate.acquire_slot(None).await.unwrap();
        assert_eq!(gate.active_count(), 1);
        drop(p);
        assert_eq!(gate.active_count(), 0);
        let after_429_1 = gate.record_throttle_or_error("rr1.googlevideo.com", 429);
        assert_eq!(after_429_1, 8);
        assert!(!gate.is_host_banned("rr1.googlevideo.com"));
        let _ = gate.record_throttle_or_error("rr1.googlevideo.com", 403);
        assert!(!gate.is_host_banned("rr1.googlevideo.com"));
        let _ = gate.record_throttle_or_error("rr1.googlevideo.com", 403);
        assert!(gate.is_host_banned("rr1.googlevideo.com"));
        gate.clear_host_bans();
        assert!(!gate.is_host_banned("rr1.googlevideo.com"));

        let rg = RefreshRateGuard::new(2, 600);
        assert!(rg.try_acquire());
        assert!(rg.try_acquire());
        assert!(!rg.try_acquire());
        assert_eq!(rg.remaining(), 0);

        let dp = compute_disk_plan(10 * 1024 * 1024 * 1024, false, true, 5.0);
        assert!(!dp.ok);
        assert!(dp.warning.is_some());
        let dp_zero = compute_disk_plan(1024 * 1024, true, false, 0.0);
        assert!(!dp_zero.ok);
        assert!(dp_zero.warning.is_some());
        let dp_raw = compute_disk_plan(10 * 1024 * 1024 * 1024, true, false, 15.0);
        assert!(dp_raw.ok);
    }

    #[test]
    fn strip_webm_cues_and_seekhead_preserves_len() {
        // Segment (unknown 8-byte size) + SeekHead (9 bytes) + Cues (12 bytes) + Info (12 bytes) + Cluster
        let mut buf = Vec::new();
        buf.extend_from_slice(&[0x18, 0x53, 0x80, 0x67, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x40]);
        // SeekHead: id 0x114D9B74 (4B), size 0x84 = 4 (1B), 4 payload bytes (total 9B)
        buf.extend_from_slice(&[0x11, 0x4D, 0x9B, 0x74, 0x84, 0xAA, 0xBB, 0xCC, 0xDD]);
        // Cues: id 0x1C53BB6B (4B), size 0x87 = 7 (1B), minimal CuePoint payload (total 12B)
        buf.extend_from_slice(&[0x1C, 0x53, 0xBB, 0x6B, 0x87, 0xBB, 0x85, 0xB3, 0x81, 0x00, 0x00, 0x00]);
        // Info: id 0x1549A966 (4B), size 0x83 = 3 (1B), TimecodeScale 0x2AD7B1 size 0x80
        buf.extend_from_slice(&[0x15, 0x49, 0xA9, 0x66, 0x83, 0x2A, 0xD7, 0xB1]);
        // Cluster marker
        buf.extend_from_slice(&[0x1F, 0x43, 0xB6, 0x75, 0x81, 0x00]);

        let patched = patch_webm_init_for_slice(&buf, true);
        assert_eq!(patched.len(), buf.len());
        assert_eq!(&patched[4..12], &[0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]);
        assert_eq!(patched[12], 0xEC); // SeekHead -> Void
        assert_eq!(patched[21], 0xEC); // Cues -> Void
        let (id1, il1) = read_ebml_id(&patched, 12).unwrap();
        let (sz1, sl1, _) = read_ebml_size_ex(&patched, 12 + il1).unwrap();
        assert_eq!(id1, 0xEC);
        assert_eq!(12 + il1 + sl1 + sz1 as usize, 21);
        let (id2, il2) = read_ebml_id(&patched, 21).unwrap();
        let (sz2, sl2, _) = read_ebml_size_ex(&patched, 21 + il2).unwrap();
        assert_eq!(id2, 0xEC);
        assert_eq!(21 + il2 + sl2 + sz2 as usize, 33);
        let (_fc, cues) = parse_webm_cues(&patched);
        assert!(cues.is_empty());
    }

    #[test]
    fn raw_audio_sync_and_content_range() {
        let rm_pos = RawAvMeta {
            video_file: "raw_video.webm".to_string(),
            audio_file: "raw_audio.m4a".to_string(),
            duration_sec: 100.0,
            max_height: 1080,
            start_sec: 60.0,
            end_sec: Some(120.0),
            video_size: 10,
            audio_size: 10,
            v_start_t: 60.0,
            a_start_t: 58.2,
            sidx_duration_sec: 61.8,
            trim_start_sec: 60.0,
            trim_end_sec: Some(120.0),
        };
        let sp = compute_raw_audio_sync(&rm_pos);
        assert!((sp.a_seek - 1.8).abs() < 0.001);
        assert_eq!(sp.a_delay, 0.0);
        assert_eq!(sp.trim_dur, Some(60.0));
        assert!((compute_effective_raw_duration(62.5, sp) - 60.0).abs() < 0.001);

        let rm_neg = RawAvMeta { v_start_t: 10.0, a_start_t: 11.2, trim_end_sec: None, ..rm_pos };
        let sn = compute_raw_audio_sync(&rm_neg);
        assert_eq!(sn.a_seek, 0.0);
        assert!((sn.a_delay - 1.2).abs() < 0.001);
        assert!((compute_effective_raw_duration(50.0, sn) - 51.2).abs() < 0.001);

        assert_eq!(parse_content_range("bytes 0-524287/1000000"), Some((0, 524287, Some(1000000))));
        assert_eq!(parse_content_range("bytes 100-199/*"), Some((100, 199, None)));
        assert_eq!(parse_content_range("bytes 200-100/500"), None);
        assert_eq!(parse_content_range("items 0-5/10"), None);
    }

    #[test]
    fn hls_playlist_and_html_and_content_length() {
        let pl = "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:6.0,\nseg0.ts\n#EXTINF:6.0,\nhttps://cdn.example/seg1.ts\n";
        let ex = parse_hls_playlist_ex(pl, "https://host.example/live/index.m3u8");
        assert_eq!(ex.init_url.as_deref(), Some("https://host.example/live/init.mp4"));
        let segs = ex.segments;
        assert_eq!(segs.len(), 2);
        assert_eq!(segs[0].url, "https://host.example/live/seg0.ts");
        assert_eq!(segs[1].start_sec, 6.0);
        assert!(looks_like_html(b"<!DOCTYPE html><html>", ""));
        assert!(looks_like_html(b"abc", "text/html; charset=utf-8"));
        assert!(!looks_like_html(&[0x1A, 0x45, 0xDF, 0xA3], "video/webm"));
        assert!(content_length_matches(Some("100"), 100));
        assert!(!content_length_matches(Some("100"), 80));
    }

    #[test]
    fn shared_refresh_urls_single_flight_dedup() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let shared = Arc::new(SharedRefreshUrls::new("v1".to_string(), "a1".to_string()));
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let mut tasks = Vec::new();
            for _ in 0..16 {
                let s = shared.clone();
                let c = calls.clone();
                tasks.push(tokio::spawn(async move {
                    let (_, seen_gen) = s.read_url(true).await;
                    s.refresh_single_flight(seen_gen, || async {
                        c.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        Some(("v2".to_string(), "a2".to_string()))
                    })
                    .await
                }));
            }
            for t in tasks {
                assert!(t.await.unwrap());
            }
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(shared.read_url(true).await, ("v2".to_string(), 1));
            assert_eq!(shared.read_url(false).await, ("a2".to_string(), 1));
        });
    }

    #[test]
    fn fuzz_ebml_sidx_hls_no_panic() {
        let mut seed: u64 = 0xCAFE_BABE_1234_5678;
        for _ in 0..200 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let len = ((seed >> 32) % 96) as usize;
            let mut bytes = Vec::with_capacity(len);
            for _ in 0..len {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                bytes.push((seed >> 40) as u8);
            }
            let _ = parse_webm_cues(&bytes);
            let _ = patch_webm_segment_unknown(&bytes);
            let _ = parse_mp4_moov_and_sidx(&bytes);
            let s = String::from_utf8_lossy(&bytes);
            let _ = parse_hls_playlist(&s, "https://example.com/a.m3u8");
        }
    }

    #[tokio::test]
    async fn pipe_framecrc_tail_ok_propagates_cancel() {
        let rt = ResolvedRuntime {
            base_dir: PathBuf::from("."),
            config_path: PathBuf::from("config.json"),
            downloads_dir: PathBuf::from("."),
            ffmpeg: Some(PathBuf::from("ffmpeg")),
            ffprobe: None,
            yt_dlp: None,
            js_runtime: None,
            node: None,
            vot_cli: None,
            vlc: None,
            yt_cookies_args: Vec::new(),
            yt_cookies_label: String::new(),
            cfg: crate::config::AppConfig::default(),
        };
        let cancel = AtomicBool::new(true);
        let res = pipe_framecrc_tail_ok(&rt, Path::new("missing.webm"), 60.0, Some(&cancel)).await;
        assert!(res.is_err());
        assert!(res.unwrap_err().to_string().to_ascii_lowercase().contains("cancel"));
    }

    #[test]
    fn compute_disk_plan_live_accounts_for_3x_peak() {
        let gb = 1024u64 * 1024 * 1024;
        let dp_low = compute_disk_plan_live(10 * gb, 25.0);
        assert!(!dp_low.ok);
        assert!((dp_low.required_gb - 32.5).abs() < 0.01);
        assert!(dp_low.warning.as_deref().unwrap_or("").contains("3x peak"));
        let dp_ok = compute_disk_plan_live(10 * gb, 40.0);
        assert!(dp_ok.ok);
        assert!(dp_ok.warning.is_none());
    }
}
