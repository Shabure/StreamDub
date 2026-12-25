use crate::config::{
    apply_downloads_dir_override, base_dir, collect_diagnostics, format_diagnostics_text,
    load_config, normalize_route_mode, require_tools, resolve_runtime,
};
use crate::events::EventSink;
use crate::media::{merge_mkvs, parse_time_sec, write_xspf_playlist};
use crate::pipeline::{
    download_range_workdir, dub_workdir, prep_local_workdir, run_auto, run_pipeline_spec,
    AutoRequest, DubOptions,
};
use crate::setup::run_setup;
use crate::youtube::probe_source;
use anyhow::Result;
use clap::{Parser, Subcommand};
use serde_json::json;
use std::env;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(
    name = "streamdub",
    version = env!("CARGO_PKG_VERSION"),
    about = "Portable YouTube VOD/LIVE downloader and Yandex VOT Russian dual-track MKV dubber"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Download external upgradable tools (vot-cli, yt-dlp, ffmpeg) into bin/
    Setup {
        #[arg(long, default_value = "all")]
        only: String,
        #[arg(long)]
        force: bool,
        #[arg(long)]
        json: bool,
    },
    /// Inspect installed tools, config, and free disk space
    CheckEnv {
        #[arg(long)]
        json: bool,
    },
    /// Probe YouTube URL or local file and list suggested 4-hour blocks
    Probe {
        #[arg(long)]
        url: String,
        #[arg(long)]
        route_mode: Option<String>,
        #[arg(long)]
        downloads_dir: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Full automated flow (probe -> download -> slice -> upload -> dub -> merge)
    Auto {
        #[arg(long)]
        url: String,
        #[arg(long)]
        quality: Option<u32>,
        #[arg(long)]
        start: Option<String>,
        #[arg(long)]
        end: Option<String>,
        #[arg(long)]
        chunk_sec: Option<u32>,
        #[arg(long)]
        workers: Option<u32>,
        #[arg(long)]
        lang: Option<String>,
        #[arg(long)]
        reslang: Option<String>,
        #[arg(long)]
        token: Option<String>,
        #[arg(long)]
        no_lively: bool,
        #[arg(long)]
        delete_orig: bool,
        #[arg(long)]
        no_merge: bool,
        #[arg(long)]
        download_only: bool,
        #[arg(long)]
        no_direct_raw: bool,
        #[arg(long)]
        route_mode: Option<String>,
        #[arg(long)]
        downloads_dir: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Download a YouTube live range or VOD and slice cloud audio stubs
    Download {
        #[arg(long)]
        url: String,
        #[arg(long, default_value = "00:00:00")]
        start: String,
        #[arg(long, default_value = "end")]
        end: String,
        #[arg(long)]
        quality: Option<u32>,
        #[arg(long)]
        chunk_sec: Option<u32>,
        #[arg(long)]
        workers: Option<u32>,
        #[arg(long)]
        route_mode: Option<String>,
        #[arg(long)]
        downloads_dir: Option<String>,
        #[arg(long)]
        workdir: Option<String>,
        #[arg(long)]
        keep_cache: bool,
        #[arg(long)]
        force: bool,
        #[arg(long)]
        json: bool,
    },
    /// Slice cloud audio stubs from an existing local video file
    PrepLocal {
        #[arg(long)]
        file: String,
        #[arg(long)]
        chunk_sec: Option<u32>,
        #[arg(long)]
        downloads_dir: Option<String>,
        #[arg(long)]
        workdir: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Translate cloud stubs via vot-cli and mux dual-track MKV
    Dub {
        #[arg(long)]
        workdir: String,
        #[arg(long, num_args = 0..)]
        urls: Option<Vec<String>>,
        #[arg(long, num_args = 0..)]
        local_mp3: Option<Vec<String>>,
        #[arg(long)]
        token: Option<String>,
        #[arg(long)]
        lang: Option<String>,
        #[arg(long)]
        reslang: Option<String>,
        #[arg(long)]
        no_lively: bool,
        #[arg(long)]
        retranslate: bool,
        #[arg(long)]
        delete_orig: bool,
        #[arg(long)]
        auto_upload: bool,
        #[arg(long)]
        json: bool,
    },
    /// Merge multiple dual-track MKVs or emit an XSPF playlist
    Merge {
        #[arg(long)]
        output: String,
        #[arg(long)]
        playlist_only: bool,
        #[arg(long)]
        json: bool,
        #[arg(required = true)]
        inputs: Vec<String>,
    },
    /// Run multi-part pipeline from a JSON specification file
    Pipeline {
        #[arg(long)]
        spec_json: String,
        #[arg(long)]
        json: bool,
    },
}

fn resolve_token(cli_token: Option<String>, cfg_token: &str) -> String {
    if let Some(t) = cli_token {
        let tr = t.trim().to_string();
        if !tr.is_empty() {
            // One-shot CLI token stays strictly in memory; never secretly write to config.json.
            return tr;
        }
    }
    if let Ok(env_tok) = env::var("STREAMDUB_YANDEX_TOKEN") {
        if !env_tok.trim().is_empty() {
            return env_tok.trim().to_string();
        }
    }
    cfg_token.trim().to_string()
}

pub fn run_cli() -> Result<()> {
    let cli = Cli::parse();
    let rt_tokio = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let base = base_dir();
    let mut cfg = load_config(&base);

    rt_tokio.block_on(async move {
        match cli.command {
            Commands::Setup { only, force, json } => {
                let sink = EventSink::console(json);
                if let Err(err) = run_setup(&base, &only, force, &sink, None).await {
                    sink.error(err.to_string());
                    return Err(err);
                }
                Ok(())
            }
            Commands::CheckEnv { json } => {
                let rt = resolve_runtime(&base, &cfg);
                let diag = collect_diagnostics(&rt);
                if json {
                    println!("{}", serde_json::to_string_pretty(&diag)?);
                } else {
                    println!("{}", format_diagnostics_text(&diag));
                }
                if !diag.ready {
                    std::process::exit(1);
                }
                Ok(())
            }
            Commands::Probe {
                url,
                route_mode,
                downloads_dir,
                json,
            } => {
                let sink = EventSink::console(json);
                let run = async {
                    if let Some(d) = downloads_dir {
                        cfg.downloads_dir = apply_downloads_dir_override(&base, &d)?
                            .to_string_lossy()
                            .to_string();
                    }
                    let rt = resolve_runtime(&base, &cfg);
                    if !PathBuf::from(url.trim()).is_file() {
                        require_tools(&rt, &["yt_dlp"])?;
                    } else {
                        require_tools(&rt, &["ffprobe"])?;
                    }
                    let rm = route_mode.unwrap_or_else(|| cfg.route_mode.clone());
                    let res = probe_source(&rt, &url, &rm, None).await?;
                    sink.probe(serde_json::to_value(res)?);
                    Ok::<(), anyhow::Error>(())
                }
                .await;
                if let Err(err) = run {
                    sink.error(err.to_string());
                    return Err(err);
                }
                Ok(())
            }
            Commands::Auto {
                url,
                quality,
                start,
                end,
                chunk_sec,
                workers,
                lang,
                reslang,
                token,
                no_lively,
                delete_orig,
                no_merge,
                download_only,
                no_direct_raw,
                route_mode,
                downloads_dir,
                json,
            } => {
                let sink = EventSink::console(json);
                let run = async {
                    if let Some(d) = downloads_dir {
                        cfg.downloads_dir = apply_downloads_dir_override(&base, &d)?
                            .to_string_lossy()
                            .to_string();
                    }
                    let eff_tok = resolve_token(token, &cfg.yandex_oauth_token);
                    let rt = resolve_runtime(&base, &cfg);
                    let req = AutoRequest {
                        url,
                        quality: quality.unwrap_or(cfg.default_quality),
                        start,
                        end,
                        chunk_sec: chunk_sec.unwrap_or(cfg.cloud_chunk_sec),
                        workers: workers.unwrap_or(cfg.workers),
                        src_lang: lang.unwrap_or_else(|| cfg.source_lang.clone()),
                        dst_lang: reslang.unwrap_or_else(|| cfg.target_lang.clone()),
                        token: eff_tok,
                        no_lively,
                        delete_orig,
                        merge: !no_merge,
                        download_only,
                        force_redownload: false,
                        force_redub: false,
                        direct_raw_mode: if no_direct_raw { false } else { cfg.direct_raw_mode },
                        route_mode: normalize_route_mode(&route_mode.unwrap_or_else(|| cfg.route_mode.clone())),
                        selected_ranges: None,
                    };
                    let _ = run_auto(&rt, &req, &sink, None).await?;
                    Ok::<(), anyhow::Error>(())
                }
                .await;
                if let Err(err) = run {
                    sink.error(err.to_string());
                    return Err(err);
                }
                Ok(())
            }
            Commands::Download {
                url,
                start,
                end,
                quality,
                chunk_sec,
                workers,
                route_mode,
                downloads_dir,
                workdir,
                keep_cache,
                force,
                json,
            } => {
                let sink = EventSink::console(json);
                let run = async {
                    if let Some(d) = downloads_dir {
                        cfg.downloads_dir = apply_downloads_dir_override(&base, &d)?
                            .to_string_lossy()
                            .to_string();
                    }
                    let rt = resolve_runtime(&base, &cfg);
                    let s_sec = parse_time_sec(&start)?.unwrap_or(0.0);
                    let e_sec = parse_time_sec(&end)?;
                    let wd = workdir.map(PathBuf::from);
                    let rm = normalize_route_mode(&route_mode.unwrap_or_else(|| cfg.route_mode.clone()));
                    let out_dir = download_range_workdir(
                        &rt,
                        &url,
                        quality.unwrap_or(cfg.default_quality),
                        s_sec,
                        e_sec,
                        chunk_sec.unwrap_or(cfg.cloud_chunk_sec),
                        workers.unwrap_or(cfg.workers),
                        wd.as_deref(),
                        keep_cache,
                        force,
                        &rm,
                        cfg.direct_raw_mode,
                        None,
                        &sink,
                        0.0,
                        100.0,
                        "",
                        None,
                    )
                    .await?;
                    sink.done(json!({
                        "message": "Download complete",
                        "workdir": out_dir.to_string_lossy().to_string()
                    }));
                    Ok::<(), anyhow::Error>(())
                }
                .await;
                if let Err(err) = run {
                    sink.error(err.to_string());
                    return Err(err);
                }
                Ok(())
            }
            Commands::PrepLocal {
                file,
                chunk_sec,
                downloads_dir,
                workdir,
                json,
            } => {
                let sink = EventSink::console(json);
                let run = async {
                    if let Some(d) = downloads_dir {
                        cfg.downloads_dir = apply_downloads_dir_override(&base, &d)?
                            .to_string_lossy()
                            .to_string();
                    }
                    let rt = resolve_runtime(&base, &cfg);
                    let wd = workdir.map(PathBuf::from);
                    let out_dir = prep_local_workdir(
                        &rt,
                        PathBuf::from(&file).as_path(),
                        chunk_sec.unwrap_or(cfg.cloud_chunk_sec),
                        wd.as_deref(),
                        &sink,
                        None,
                    )
                    .await?;
                    sink.done(json!({
                        "message": "Local preparation complete",
                        "workdir": out_dir.to_string_lossy().to_string()
                    }));
                    Ok::<(), anyhow::Error>(())
                }
                .await;
                if let Err(err) = run {
                    sink.error(err.to_string());
                    return Err(err);
                }
                Ok(())
            }
            Commands::Dub {
                workdir,
                urls,
                local_mp3,
                token,
                lang,
                reslang,
                no_lively,
                retranslate,
                delete_orig,
                auto_upload,
                json,
            } => {
                let sink = EventSink::console(json);
                let run = async {
                    let eff_tok = resolve_token(token, &cfg.yandex_oauth_token);
                    let rt = resolve_runtime(&base, &cfg);
                    let opts = DubOptions {
                        urls,
                        local_mp3s: local_mp3.map(|v| v.into_iter().map(PathBuf::from).collect()),
                        token: eff_tok,
                        src_lang: lang.unwrap_or_else(|| cfg.source_lang.clone()),
                        dst_lang: reslang.unwrap_or_else(|| cfg.target_lang.clone()),
                        no_lively,
                        retranslate,
                        delete_orig,
                        auto_upload,
                    };
                    let final_mkv = dub_workdir(
                        &rt,
                        PathBuf::from(&workdir).as_path(),
                        &opts,
                        &sink,
                        0.0,
                        100.0,
                        "",
                        None,
                    )
                    .await?;
                    sink.done(json!({
                        "message": "Dubbing complete",
                        "output": final_mkv.to_string_lossy().to_string()
                    }));
                    Ok::<(), anyhow::Error>(())
                }
                .await;
                if let Err(err) = run {
                    sink.error(err.to_string());
                    return Err(err);
                }
                Ok(())
            }
            Commands::Merge {
                output,
                playlist_only,
                json,
                inputs,
            } => {
                let sink = EventSink::console(json);
                let run = async {
                    let rt = resolve_runtime(&base, &cfg);
                    let in_paths: Vec<PathBuf> = inputs.into_iter().map(PathBuf::from).collect();
                    if playlist_only {
                        let out = write_xspf_playlist(&in_paths, PathBuf::from(&output).as_path(), "")?;
                        sink.done(json!({
                            "message": "XSPF playlist created",
                            "output": out.to_string_lossy().to_string()
                        }));
                    } else {
                        require_tools(&rt, &["ffmpeg", "ffprobe"])?;
                        let out = merge_mkvs(
                            &rt,
                            &in_paths,
                            PathBuf::from(&output).as_path(),
                            &cfg.source_lang,
                            &cfg.target_lang,
                            &sink,
                            None,
                        )
                        .await?;
                        sink.done(json!({
                            "message": "Merge complete",
                            "output": out.to_string_lossy().to_string()
                        }));
                    }
                    Ok::<(), anyhow::Error>(())
                }
                .await;
                if let Err(err) = run {
                    sink.error(err.to_string());
                    return Err(err);
                }
                Ok(())
            }
            Commands::Pipeline { spec_json, json } => {
                let sink = EventSink::console(json);
                let rt = resolve_runtime(&base, &cfg);
                if let Err(err) = run_pipeline_spec(&rt, PathBuf::from(&spec_json).as_path(), &sink, None).await {
                    sink.error(err.to_string());
                    return Err(err);
                }
                Ok(())
            }
        }
    })
}
