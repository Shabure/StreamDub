use crate::config::{redact_secret, ResolvedRuntime};
use crate::events::EventSink;
use crate::media::validate_mp3_file;
use crate::proc_job::{new_hidden_command, JobGuard};
use anyhow::{bail, Context, Result};
use futures_util::stream;
use reqwest::multipart::{Form, Part};
use serde_json::Value;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, BufReader};

fn build_client(timeout_sec: u64) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64)")
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(timeout_sec))
        .build()
        .context("build HTTP client")
}

pub async fn verify_direct_mp4_url(raw_url: &str) -> bool {
    let Ok(client) = reqwest::Client::builder()
        .user_agent("Mozilla/5.0")
        .redirect(reqwest::redirect::Policy::limited(4))
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(15))
        .build()
    else {
        return false;
    };
    let u = raw_url.trim();
    if !(u.starts_with("http://") || u.starts_with("https://")) {
        return false;
    }
    for method in ["HEAD", "GET"] {
        let req = if method == "HEAD" {
            client.head(u)
        } else {
            client.get(u).header("Range", "bytes=0-15")
        };
        if let Ok(resp) = req.send().await {
            let st = resp.status().as_u16();
            let ct = resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_ascii_lowercase();
            if (st == 200 || st == 206) && !ct.contains("text/html") {
                return true;
            }
        }
    }
    false
}

async fn upload_to_host(
    client: &reqwest::Client,
    url: &str,
    fields: &[(&str, &str)],
    file_field: &str,
    file_path: &Path,
    on_progress: impl Fn(f64, String) + Send + Sync + 'static,
) -> Result<(u16, String)> {
    let file_size = fs::metadata(file_path)?.len();
    let file_name = file_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("stub.mp4")
        .to_string();
    let file = std::fs::File::open(file_path)?;
    let cb = Arc::new(on_progress);
    let t0 = Instant::now();
    let sent_acc = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let last_emit = Arc::new(std::sync::Mutex::new(Instant::now() - Duration::from_secs(2)));

    let file_stream = stream::unfold(file, move |mut f| {
        let cb_c = cb.clone();
        let sent_c = sent_acc.clone();
        let emit_c = last_emit.clone();
        async move {
            let mut buf = vec![0u8; 262_144];
            match f.read(&mut buf) {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    let sent = sent_c.fetch_add(n as u64, Ordering::Relaxed) + n as u64;
                    let should_emit = sent == file_size
                        || emit_c
                            .lock()
                            .map(|mut t| {
                                if t.elapsed() >= Duration::from_millis(600) {
                                    *t = Instant::now();
                                    true
                                } else {
                                    false
                                }
                            })
                            .unwrap_or(false);
                    if should_emit {
                        let el = t0.elapsed().as_secs_f64().max(0.1);
                        let kb_s = (sent as f64 / 1024.0) / el;
                        let pct = (sent as f64 * 100.0) / (file_size.max(1) as f64);
                        let rem_mb = ((file_size.saturating_sub(sent)) as f64) / (1024.0 * 1024.0);
                        let eta_s = ((file_size.saturating_sub(sent)) as f64 / (sent as f64 / el).max(1.0)) as u64;
                        cb_c(
                            pct,
                            format!(
                                "{:.1}/{:.1} MB | {:.0} KB/s | ETA ~{}s (left {:.1} MB)",
                                sent as f64 / (1024.0 * 1024.0),
                                file_size as f64 / (1024.0 * 1024.0),
                                kb_s,
                                eta_s,
                                rem_mb
                            ),
                        );
                    }
                    Some((Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(buf)), f))
                }
                Err(err) => Some((Err(err), f)),
            }
        }
    });

    let body = reqwest::Body::wrap_stream(file_stream);
    let part = Part::stream_with_length(body, file_size)
        .file_name(file_name)
        .mime_str("video/mp4")?;
    let mut form = Form::new();
    for (k, v) in fields {
        form = form.text((*k).to_string(), (*v).to_string());
    }
    form = form.part(file_field.to_string(), part);

    let resp = client.post(url).multipart(form).send().await?;
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap_or_default();
    Ok((status, text))
}

pub async fn upload_stub_auto(
    file_path: &Path,
    cached_url: &str,
    sink: &EventSink,
    label: &str,
    stage_base_pct: f64,
    stage_span_pct: f64,
) -> Result<String> {
    if !cached_url.trim().is_empty() && verify_direct_mp4_url(cached_url).await {
        sink.info(format!("[Cache] Stub already uploaded: {cached_url}"));
        return Ok(cached_url.trim().to_string());
    }

    let client = build_client(180)?;
    let size_mb = (fs::metadata(file_path)?.len() as f64) / (1024.0 * 1024.0);
    let hosts: &[(&str, &str, &[(&str, &str)], &str, bool)] = &[
        ("pomf2.lain.la", "https://pomf2.lain.la/upload.php", &[], "files[]", true),
        (
            "litterbox.catbox.moe",
            "https://litterbox.catbox.moe/resources/internals/api.php",
            &[("reqtype", "fileupload"), ("time", "12h")],
            "fileToUpload",
            false,
        ),
    ];

    let mut last_err = String::from("unknown");
    for &(host_name, endpoint, fields, ffield, is_pomf) in hosts {
        for attempt in 0..2 {
            sink.info(format!(
                "[Upload] Uploading {} ({size_mb:.1} MB) to {host_name} (try {})...",
                file_path.file_name().and_then(|n| n.to_str()).unwrap_or("stub.mp4"),
                attempt + 1
            ));
            let sink_c = sink.clone();
            let lbl = label.to_string();
            let res = upload_to_host(&client, endpoint, fields, ffield, file_path, move |pct, det| {
                let ov = stage_base_pct + stage_span_pct * (pct / 100.0);
                sink_c.progress("upload", pct, format!("{lbl}{det}"), Some(ov), Some(format!("{lbl}Uploading stub")));
            })
            .await;

            match res {
                Ok((status, body)) => {
                    if status != 200 {
                        let snippet: String = body.chars().take(200).collect();
                        last_err = format!("{host_name}: HTTP {status}: {snippet}");
                        sink.warn(&last_err);
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                    let parsed_url = if is_pomf {
                        serde_json::from_str::<Value>(&body)
                            .ok()
                            .filter(|v| v.get("success").and_then(|x| x.as_bool()) == Some(true))
                            .and_then(|v| {
                                v.get("files")
                                    .and_then(|f| f.as_array())
                                    .and_then(|arr| arr.first())
                                    .and_then(|item| item.get("url"))
                                    .and_then(|u| u.as_str())
                                    .map(|s| s.trim().to_string())
                            })
                            .unwrap_or_default()
                    } else {
                        body.trim().to_string()
                    };
                    if (parsed_url.starts_with("https://") || parsed_url.starts_with("http://"))
                        && verify_direct_mp4_url(&parsed_url).await
                    {
                        sink.info(format!("[Upload OK] {parsed_url}"));
                        return Ok(parsed_url);
                    }
                    let snippet: String = body.chars().take(200).collect();
                    last_err = format!("{host_name}: invalid response: {snippet}");
                    sink.warn(&last_err);
                }
                Err(err) => {
                    last_err = format!("{host_name}: {err}");
                    sink.warn(&last_err);
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
    bail!("Failed to upload {} to cloud host: {last_err}", file_path.display())
}

async fn sleep_cancellable(dur: Duration, cancel: Option<&AtomicBool>) -> bool {
    let start = Instant::now();
    while start.elapsed() < dur {
        if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    false
}

pub async fn run_vot_download(
    rt: &ResolvedRuntime,
    cloud_url: &str,
    out_dir: &Path,
    out_stem: &str,
    token: &str,
    src_lang: &str,
    dst_lang: &str,
    sink: &EventSink,
    overall_pct: Option<f64>,
    overall_label: &str,
    cancel: Option<&AtomicBool>,
) -> Result<PathBuf> {
    let backoffs = [15u64, 30, 60];
    let mut last_err = None;
    for attempt in 0..=backoffs.len() {
        match run_vot_download_once(
            rt,
            cloud_url,
            out_dir,
            out_stem,
            token,
            src_lang,
            dst_lang,
            sink,
            overall_pct,
            overall_label,
            cancel,
        )
        .await
        {
            Ok(p) => return Ok(p),
            Err(err) => {
                let msg_low = err.to_string().to_ascii_lowercase();
                let is_429 = msg_low.contains("429")
                    || msg_low.contains("too many requests")
                    || msg_low.contains("rate limit");
                if is_429 && attempt < backoffs.len() {
                    let wait_s = backoffs[attempt];
                    sink.warn(format!("[VOT][429] Rate limit; waiting {wait_s}s before retry..."));
                    if sleep_cancellable(Duration::from_secs(wait_s), cancel).await {
                        bail!("Translation cancelled");
                    }
                    last_err = Some(err);
                    continue;
                }
                return Err(err);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("VOT download failed")))
}

async fn run_vot_download_once(
    rt: &ResolvedRuntime,
    cloud_url: &str,
    out_dir: &Path,
    out_stem: &str,
    token: &str,
    src_lang: &str,
    dst_lang: &str,
    sink: &EventSink,
    overall_pct: Option<f64>,
    overall_label: &str,
    cancel: Option<&AtomicBool>,
) -> Result<PathBuf> {
    if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
        bail!("Translation cancelled");
    }
    let vot_bin = rt.vot_cli.as_ref().context("vot-cli not found")?;
    let out_path = out_dir.join(format!("{out_stem}.mp3"));
    if out_path.exists() {
        let _ = fs::remove_file(&out_path);
    }

    let clean_tok = token.trim();
    let mut args = vec![
        "--json".to_string(),
        "--no-title".to_string(),
        format!("--lang={src_lang}"),
        format!("--reslang={dst_lang}"),
        format!("--outdir={}", out_dir.to_string_lossy()),
        format!("--outfile={out_stem}"),
    ];
    if !clean_tok.is_empty() {
        args.push("--lively-voice".to_string());
        args.push(format!("--api-token={clean_tok}"));
    }
    args.push("--".to_string());
    args.push(cloud_url.trim().to_string());

    sink.info(format!(
        "[VOT] Requesting Yandex translation: {} (lively={}) | args: {}",
        cloud_url.trim(),
        !clean_tok.is_empty(),
        crate::config::redact_args_for_log(&args)
    ));

    let mut cmd = new_hidden_command(vot_bin, false);
    cmd.args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(Stdio::null())
        .kill_on_drop(true);
    let mut child = cmd.spawn().with_context(|| format!("spawn {}", vot_bin.display()))?;
    let job = JobGuard::new();
    if let Some(ref j) = job {
        j.assign_child(&child);
    }

    let stdout_pipe = child.stdout.take().context("vot stdout")?;
    let stderr_pipe = child.stderr.take().context("vot stderr")?;
    let out_task = tokio::spawn(async move {
        let mut lines = Vec::new();
        let mut r = BufReader::new(stdout_pipe).lines();
        while let Ok(Some(ln)) = r.next_line().await {
            lines.push(ln);
        }
        lines
    });
    let err_task = tokio::spawn(async move {
        let mut lines = Vec::new();
        let mut r = BufReader::new(stderr_pipe).lines();
        while let Ok(Some(ln)) = r.next_line().await {
            lines.push(ln);
        }
        lines
    });

    let t0 = Instant::now();
    let max_wait = Duration::from_secs(1800);
    let status = loop {
        if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
            if let Some(ref j) = job {
                j.terminate();
            }
            let _ = child.kill().await;
            let _ = child.wait().await;
            bail!("Translation cancelled");
        }
        let el = t0.elapsed();
        if el > max_wait {
            if let Some(ref j) = job {
                j.terminate();
            }
            let _ = child.kill().await;
            let _ = child.wait().await;
            bail!("Yandex VOT timed out after 30 minutes");
        }
        sink.progress(
            "translate",
            -1.0,
            format!("Yandex translating & voicing... ({}s elapsed)", el.as_secs()),
            overall_pct,
            Some(overall_label.to_string()),
        );
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) => tokio::time::sleep(Duration::from_secs(1)).await,
            Err(err) => return Err(err.into()),
        }
    };

    let mut lines = out_task.await.unwrap_or_default();
    let err_lines = err_task.await.unwrap_or_default();
    lines.extend(err_lines);

    let rc = status.code().unwrap_or(-1);
    let valid_mp3 = validate_mp3_file(rt, &out_path).await;
    if rc != 0 || !valid_mp3 {
        let _ = fs::remove_file(&out_path);
        let joined = lines.join("\n");
        let mut err_msg = if !joined.trim().is_empty() {
            let tail: String = joined.chars().rev().take(600).collect::<String>().chars().rev().collect();
            tail
        } else {
            format!("exit code {rc}")
        };
        for ln in lines.iter().rev() {
            let trimmed = ln.trim();
            if trimmed.starts_with('{') {
                if let Ok(v) = serde_json::from_str::<Value>(trimmed) {
                    if let Some(e) = v
                        .get("results")
                        .and_then(|r| r.as_array())
                        .and_then(|a| a.first())
                        .and_then(|x| x.get("error"))
                        .and_then(|x| x.as_str())
                    {
                        err_msg = e.to_string();
                        break;
                    }
                }
            }
        }
        let redacted = redact_secret(&err_msg, clean_tok);
        bail!("Yandex VOT error: {redacted}");
    }

    let mb = fs::metadata(&out_path).map(|m| m.len() as f64 / (1024.0 * 1024.0)).unwrap_or(0.0);
    sink.progress("translate", 100.0, format!("Translation received ({mb:.1} MB)"), overall_pct, Some(overall_label.to_string()));
    Ok(out_path)
}
