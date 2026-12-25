use crate::config::{
    base_dir, collect_diagnostics, format_diagnostics_text, free_disk_gb, load_config,
    redact_secret, resolve_runtime, save_config, AppConfig, Diagnostics,
};
use crate::events::{EventSink, UiEvent};
use crate::media::{fmt_hms, merge_mkvs, write_xspf_playlist};
use crate::pipeline::{dub_workdir, prep_local_workdir, run_auto, AutoRequest, DubOptions};
use crate::setup::run_setup;
use crate::youtube::{probe_source, ProbeResult};
use eframe::egui::{self, Color32, CornerRadius, FontData, FontDefinitions, FontFamily, RichText, Stroke, Vec2};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::thread;

#[derive(PartialEq, Clone, Copy)]
enum ActiveTab {
    Wizard,
    ManualAndTools,
}

struct RangeRow {
    part_num: Option<u32>,
    label: String,
    start: String,
    end: String,
    checked: bool,
    existing_ru: Option<String>,
}

pub struct StreamDubGui {
    base: PathBuf,
    cfg: AppConfig,
    diag: Diagnostics,
    tab: ActiveTab,

    // Wizard state
    source_input: String,
    selected_quality: u32,
    lively_voice: bool,
    show_token: bool,
    delete_orig: bool,
    auto_merge: bool,
    probe_result: Option<ProbeResult>,
    range_rows: Vec<RangeRow>,

    // Manual tab state
    local_file_input: String,
    dub_workdir_input: String,
    dub_auto_upload: bool,
    dub_retranslate: bool,
    dub_manual_urls: String,
    dub_local_mp3s: Vec<String>,
    merge_inputs: Vec<String>,
    merge_output: String,

    // Worker / progress / log state
    tx: Sender<UiEvent>,
    rx: Receiver<UiEvent>,
    cancel_flag: Arc<AtomicBool>,
    busy: bool,
    stage_pct: f32,
    stage_text: String,
    overall_pct: f32,
    overall_text: String,
    logs: Vec<String>,
    last_output_path: Option<String>,
}

fn load_cyrillic_fonts(ctx: &egui::Context) {
    let mut fonts = FontDefinitions::default();
    let ui_candidates: &[&str] = if cfg!(windows) {
        &[r"C:\Windows\Fonts\segoeui.ttf", r"C:\Windows\Fonts\arial.ttf"]
    } else if cfg!(target_os = "macos") {
        &["/System/Library/Fonts/Supplemental/Arial.ttf", "/System/Library/Fonts/Helvetica.ttc"]
    } else {
        &[
            "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
            "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
        ]
    };
    let mono_candidates: &[&str] = if cfg!(windows) {
        &[r"C:\Windows\Fonts\consola.ttf", r"C:\Windows\Fonts\cour.ttf"]
    } else {
        &["/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf"]
    };

    for path in ui_candidates {
        if let Ok(bytes) = fs::read(path) {
            fonts
                .font_data
                .insert("cyrillic_ui".to_owned(), Arc::new(FontData::from_owned(bytes)));
            fonts
                .families
                .entry(FontFamily::Proportional)
                .or_default()
                .insert(0, "cyrillic_ui".to_owned());
            break;
        }
    }
    for path in mono_candidates {
        if let Ok(bytes) = fs::read(path) {
            fonts
                .font_data
                .insert("cyrillic_mono".to_owned(), Arc::new(FontData::from_owned(bytes)));
            fonts
                .families
                .entry(FontFamily::Monospace)
                .or_default()
                .insert(0, "cyrillic_mono".to_owned());
            break;
        }
    }
    ctx.set_fonts(fonts);
}

fn apply_dark_theme(ctx: &egui::Context) {
    let mut visuals = egui::Visuals::dark();
    visuals.window_fill = Color32::from_rgb(20, 22, 27);
    visuals.panel_fill = Color32::from_rgb(20, 22, 27);
    visuals.extreme_bg_color = Color32::from_rgb(13, 15, 19);
    visuals.widgets.noninteractive.bg_fill = Color32::from_rgb(30, 34, 42);
    visuals.widgets.inactive.bg_fill = Color32::from_rgb(38, 43, 54);
    visuals.widgets.hovered.bg_fill = Color32::from_rgb(52, 60, 76);
    visuals.widgets.active.bg_fill = Color32::from_rgb(59, 130, 246);
    visuals.selection.bg_fill = Color32::from_rgb(59, 130, 246);
    visuals.window_corner_radius = CornerRadius::same(8);
    ctx.set_visuals(visuals);
}

fn open_in_os(path: &Path) {
    #[cfg(windows)]
    {
        let _ = std::process::Command::new("explorer").arg(path).spawn();
    }
    #[cfg(target_os = "macos")]
    {
        let _ = std::process::Command::new("open").arg(path).spawn();
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = std::process::Command::new("xdg-open").arg(path).spawn();
    }
}

impl StreamDubGui {
    pub fn new(cc: &eframe::CreationContext<'_>) -> Self {
        load_cyrillic_fonts(&cc.egui_ctx);
        apply_dark_theme(&cc.egui_ctx);

        let base = base_dir();
        let cfg = load_config(&base);
        let rt = resolve_runtime(&base, &cfg);
        let diag = collect_diagnostics(&rt);
        let (tx, rx) = mpsc::channel();
        let default_q = cfg.default_quality;
        let lively = !cfg.yandex_oauth_token.trim().is_empty();

        Self {
            base,
            cfg,
            diag,
            tab: ActiveTab::Wizard,
            source_input: String::new(),
            selected_quality: default_q,
            lively_voice: lively,
            show_token: false,
            delete_orig: false,
            auto_merge: true,
            probe_result: None,
            range_rows: Vec::new(),
            local_file_input: String::new(),
            dub_workdir_input: String::new(),
            dub_auto_upload: true,
            dub_retranslate: false,
            dub_manual_urls: String::new(),
            dub_local_mp3s: Vec::new(),
            merge_inputs: Vec::new(),
            merge_output: String::new(),
            tx,
            rx,
            cancel_flag: Arc::new(AtomicBool::new(false)),
            busy: false,
            stage_pct: 0.0,
            stage_text: "Готов к работе".to_string(),
            overall_pct: 0.0,
            overall_text: String::new(),
            logs: vec![format!("[OK] StreamDub v{} (Rust pure binary)", env!("CARGO_PKG_VERSION"))],
            last_output_path: None,
        }
    }

    fn push_log(&mut self, line: impl Into<String>) {
        let line_s = line.into();
        let safe = redact_secret(&line_s, &self.cfg.yandex_oauth_token);
        self.logs.push(safe);
        if self.logs.len() > 800 {
            let drain = self.logs.len() - 800;
            self.logs.drain(0..drain);
        }
    }

    fn refresh_diagnostics(&mut self) {
        let rt = resolve_runtime(&self.base, &self.cfg);
        self.diag = collect_diagnostics(&rt);
    }

    fn spawn_async<F, Fut>(&mut self, task: F)
    where
        F: FnOnce(EventSink, Arc<AtomicBool>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        if self.busy {
            return;
        }
        self.busy = true;
        self.cancel_flag.store(false, Ordering::Relaxed);
        let cancel = self.cancel_flag.clone();
        let sink = EventSink::channel(self.tx.clone());
        let sink_err = sink.clone();
        thread::spawn(move || {
            let rt_res = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build();
            match rt_res {
                Ok(rt) => {
                    if let Err(err) = rt.block_on(task(sink, cancel)) {
                        sink_err.error(err.to_string());
                    }
                }
                Err(err) => sink_err.error(format!("Tokio runtime error: {err}")),
            }
        });
    }

    fn drain_events(&mut self) {
        while let Ok(ev) = self.rx.try_recv() {
            match ev {
                UiEvent::Log { level, message } => {
                    self.push_log(format!("[{level}] {message}"));
                }
                UiEvent::Progress {
                    stage,
                    pct,
                    detail,
                    overall_pct,
                    overall_detail,
                } => {
                    if pct >= 0.0 {
                        self.stage_pct = (pct as f32 / 100.0).clamp(0.0, 1.0);
                    }
                    self.stage_text = format!("[{stage}] {detail}");
                    if let Some(op) = overall_pct {
                        self.overall_pct = (op as f32 / 100.0).clamp(0.0, 1.0);
                    }
                    if let Some(od) = overall_detail {
                        self.overall_text = od;
                    }
                }
                UiEvent::Probe(val) => {
                    self.busy = false;
                    self.stage_pct = 1.0;
                    self.stage_text = "Анализ завершен".to_string();
                    if let Ok(pr) = serde_json::from_value::<ProbeResult>(val) {
                        self.push_log(format!(
                            "[OK] Найдено: {} | {} | {} | {} блок(ов)",
                            pr.title,
                            if pr.is_live { "LIVE" } else { &pr.kind },
                            fmt_hms(pr.duration_sec, ":"),
                            pr.suggested_ranges.len()
                        ));
                        self.range_rows = pr
                            .suggested_ranges
                            .iter()
                            .map(|r| RangeRow {
                                part_num: r.part_num,
                                label: r.label.clone(),
                                start: r.start.clone(),
                                end: r.end.clone(),
                                checked: r.default_checked,
                                existing_ru: r.existing_ru_mkv.clone(),
                            })
                            .collect();
                        if !pr.qualities.is_empty()
                            && !pr.qualities.iter().any(|q| q.height == self.selected_quality)
                        {
                            self.selected_quality = pr.qualities[0].height;
                        }
                        self.probe_result = Some(pr);
                    }
                }
                UiEvent::Done(val) => {
                    self.busy = false;
                    self.stage_pct = 1.0;
                    self.overall_pct = 1.0;
                    let msg = val
                        .get("message")
                        .and_then(|x| x.as_str())
                        .unwrap_or("Готово")
                        .to_string();
                    self.stage_text = msg.clone();
                    self.push_log(format!("[DONE] {msg}"));
                    for k in ["final_output", "playlist_output", "output", "workdir"] {
                        if let Some(p) = val.get(k).and_then(|x| x.as_str()) {
                            self.push_log(format!("  Файл/папка: {p}"));
                            self.last_output_path = Some(p.to_string());
                            if k == "workdir" {
                                self.dub_workdir_input = p.to_string();
                            }
                            break;
                        }
                    }
                    self.refresh_diagnostics();
                }
                UiEvent::Error(msg) => {
                    self.busy = false;
                    self.stage_text = "Ошибка (см. лог)".to_string();
                    self.push_log(format!("[ERROR] {msg}"));
                }
                UiEvent::SetupDone { ok, message } => {
                    self.busy = false;
                    self.stage_pct = if ok { 1.0 } else { 0.0 };
                    self.stage_text = message.clone();
                    self.push_log(format!("[{}] {message}", if ok { "OK" } else { "ERROR" }));
                    self.refresh_diagnostics();
                }
            }
        }
    }

    fn start_setup(&mut self, target: &'static str, force: bool) {
        let base = self.base.clone();
        self.stage_text = format!("Установка {target}...");
        self.stage_pct = 0.0;
        self.spawn_async(move |sink, _cancel| async move {
            run_setup(&base, target, force, &sink).await
        });
    }

    fn start_probe(&mut self) {
        let src = self.source_input.trim().to_string();
        if src.is_empty() {
            self.push_log("[WARN] Укажите ссылку YouTube или путь к локальному файлу.");
            return;
        }
        let _ = save_config(&self.base, &self.cfg);
        let rt = resolve_runtime(&self.base, &self.cfg);
        let rm = self.cfg.route_mode.clone();
        self.stage_text = "Анализ ссылки...".to_string();
        self.spawn_async(move |sink, cancel| async move {
            let res = probe_source(&rt, &src, &rm, Some(&cancel)).await?;
            sink.probe(serde_json::to_value(res)?);
            Ok(())
        });
    }

    fn start_auto_run(&mut self) {
        let src = self.source_input.trim().to_string();
        if src.is_empty() {
            self.push_log("[WARN] Сначала укажите ссылку YouTube или файл.");
            return;
        }
        let _ = save_config(&self.base, &self.cfg);
        let rt = resolve_runtime(&self.base, &self.cfg);
        let selected: Option<Vec<(String, String, Option<u32>)>> = if self.range_rows.is_empty() {
            None
        } else {
            let picked: Vec<_> = self
                .range_rows
                .iter()
                .filter(|r| r.checked)
                .map(|r| (r.start.clone(), r.end.clone(), r.part_num))
                .collect();
            if picked.is_empty() {
                self.push_log("[WARN] Отметьте хотя бы один диапазон.");
                return;
            }
            Some(picked)
        };
        let req = AutoRequest {
            url: src,
            quality: self.selected_quality,
            start: None,
            end: None,
            chunk_sec: self.cfg.cloud_chunk_sec,
            workers: self.cfg.workers,
            src_lang: self.cfg.source_lang.clone(),
            dst_lang: self.cfg.target_lang.clone(),
            token: self.cfg.yandex_oauth_token.clone(),
            no_lively: !self.lively_voice,
            delete_orig: self.delete_orig,
            merge: self.auto_merge,
            route_mode: self.cfg.route_mode.clone(),
            selected_ranges: selected,
        };
        self.overall_pct = 0.0;
        self.stage_pct = 0.0;
        self.spawn_async(move |sink, cancel| async move {
            let _ = run_auto(&rt, &req, &sink, Some(&cancel)).await?;
            Ok(())
        });
    }

    fn render_header(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.heading(RichText::new(format!("StreamDub v{}", env!("CARGO_PKG_VERSION"))).color(Color32::WHITE));
            ui.add_space(12.0);
            for (name, label) in [
                ("ffmpeg", "ffmpeg"),
                ("ffprobe", "ffprobe"),
                ("yt_dlp", "yt-dlp"),
                ("vot_cli", "vot-cli"),
            ] {
                let ok = self.diag.tools.get(name).map(|t| t.ok).unwrap_or(false);
                let col = if ok {
                    Color32::from_rgb(34, 197, 94)
                } else {
                    Color32::from_rgb(239, 68, 68)
                };
                let prefix = if ok { "[OK]" } else { "[--]" };
                ui.label(RichText::new(format!("{prefix} {label}")).color(col).small());
            }
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                let free = free_disk_gb(Path::new(&self.diag.downloads_dir));
                ui.label(RichText::new(format!("Свободно: {free:.1} ГБ")).weak().small());
                if !self.diag.ready && !self.busy {
                    if ui.button("Установить недостающие").clicked() {
                        self.start_setup("all", false);
                    }
                }
            });
        });
        if !self.diag.ready {
            egui::Frame::NONE
                .fill(Color32::from_rgb(66, 32, 32))
                .stroke(Stroke::new(1.0_f32, Color32::from_rgb(185, 68, 68)))
                .corner_radius(CornerRadius::same(6))
                .inner_margin(8.0)
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.label(
                            RichText::new(format!(
                                "Отсутствуют обязательные утилиты: {}. Нажмите кнопку справа для автоустановки в bin/.",
                                self.diag.missing_required.join(", ")
                            ))
                            .color(Color32::from_rgb(254, 202, 202)),
                        );
                        if ui.add_enabled(!self.busy, egui::Button::new("Установить все")).clicked() {
                            self.start_setup("all", false);
                        }
                    });
                });
        }
    }

    fn render_wizard_tab(&mut self, ui: &mut egui::Ui) {
        egui::Frame::NONE
            .fill(Color32::from_rgb(30, 34, 42))
            .corner_radius(CornerRadius::same(6))
            .inner_margin(10.0)
            .show(ui, |ui| {
                ui.label(RichText::new("Источник (URL YouTube или локальный видеофайл):").strong());
                ui.horizontal(|ui| {
                    ui.add(
                        egui::TextEdit::singleline(&mut self.source_input)
                            .desired_width(ui.available_width() - 210.0)
                            .hint_text("https://www.youtube.com/watch?v=..."),
                    );
                    if ui.button("Файл...").clicked() {
                        if let Some(p) = rfd::FileDialog::new()
                            .add_filter("Видео", &["mkv", "mp4", "webm", "mov"])
                            .pick_file()
                        {
                            self.source_input = p.to_string_lossy().to_string();
                        }
                    }
                    if ui.add_enabled(!self.busy, egui::Button::new("Проверить")).clicked() {
                        self.start_probe();
                    }
                });

                if let Some(ref pr) = self.probe_result {
                    ui.add_space(6.0);
                    ui.label(
                        RichText::new(format!(
                            "{} | {} | Длительность: {}",
                            pr.title,
                            if pr.is_live { "LIVE" } else { &pr.kind },
                            fmt_hms(pr.duration_sec, ":")
                        ))
                        .color(Color32::from_rgb(147, 197, 253)),
                    );
                    ui.add_space(4.0);
                    egui::ScrollArea::vertical()
                        .id_salt("ranges_scroll")
                        .max_height(130.0)
                        .show(ui, |ui| {
                            for row in &mut self.range_rows {
                                ui.horizontal(|ui| {
                                    ui.checkbox(&mut row.checked, &row.label);
                                    if let Some(ref ru) = row.existing_ru {
                                        ui.label(
                                            RichText::new(format!("[ГОТОВО: {}]", Path::new(ru).file_name().and_then(|n| n.to_str()).unwrap_or("RU.mkv")))
                                                .color(Color32::from_rgb(34, 197, 94))
                                                .small(),
                                        );
                                    }
                                });
                            }
                        });
                }
            });

        ui.add_space(8.0);
        egui::Frame::NONE
            .fill(Color32::from_rgb(30, 34, 42))
            .corner_radius(CornerRadius::same(6))
            .inner_margin(10.0)
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.label("Качество:");
                    egui::ComboBox::from_id_salt("quality_cb")
                        .selected_text(format!("{}p", self.selected_quality))
                        .show_ui(ui, |ui| {
                            for q in [2160u32, 1440, 1080, 720, 480] {
                                ui.selectable_value(&mut self.selected_quality, q, format!("{q}p"));
                            }
                        });
                    ui.add_space(12.0);
                    ui.label("Маршрут:");
                    egui::ComboBox::from_id_salt("route_cb")
                        .selected_text(&self.cfg.route_mode)
                        .show_ui(ui, |ui| {
                            for rm in ["auto", "proxy", "direct"] {
                                ui.selectable_value(&mut self.cfg.route_mode, rm.to_string(), rm);
                            }
                        });
                    ui.add_space(12.0);
                    ui.label("Языки:");
                    ui.add(egui::TextEdit::singleline(&mut self.cfg.source_lang).desired_width(36.0));
                    ui.label("->");
                    ui.add(egui::TextEdit::singleline(&mut self.cfg.target_lang).desired_width(36.0));
                });

                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.label("Папка сохранения:");
                    ui.add(egui::TextEdit::singleline(&mut self.cfg.downloads_dir).desired_width(380.0));
                    if ui.button("Выбрать...").clicked() {
                        if let Some(dir) = rfd::FileDialog::new().pick_folder() {
                            self.cfg.downloads_dir = dir.to_string_lossy().to_string();
                            self.refresh_diagnostics();
                        }
                    }
                    if ui.button("По умолчанию").clicked() {
                        self.cfg.downloads_dir = "downloads".to_string();
                        self.refresh_diagnostics();
                    }
                });

                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.checkbox(&mut self.lively_voice, "Живые голоса Яндекса");
                    ui.label("OAuth токен:");
                    ui.add(
                        egui::TextEdit::singleline(&mut self.cfg.yandex_oauth_token)
                            .password(!self.show_token)
                            .desired_width(220.0),
                    );
                    ui.checkbox(&mut self.show_token, "Показать");
                });

                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    ui.checkbox(&mut self.auto_merge, "Склеить части после озвучки (или XSPF)");
                    ui.checkbox(&mut self.delete_orig, "Удалять orig.mkv после сборки _RU.mkv");
                    if ui.button("Сохранить настройки").clicked() {
                        match save_config(&self.base, &self.cfg) {
                            Ok(()) => self.push_log("[OK] Настройки сохранены в config.json".to_string()),
                            Err(e) => self.push_log(format!("[ERROR] {e}")),
                        }
                        self.refresh_diagnostics();
                    }
                });
            });

        ui.add_space(8.0);
        ui.horizontal(|ui| {
            let start_btn = egui::Button::new(RichText::new("Скачать и озвучить").strong())
                .min_size(Vec2::new(200.0, 34.0))
                .fill(Color32::from_rgb(37, 99, 235));
            if ui.add_enabled(!self.busy, start_btn).clicked() {
                self.start_auto_run();
            }
            if ui.add_enabled(self.busy, egui::Button::new("Отмена").min_size(Vec2::new(100.0, 34.0))).clicked() {
                self.cancel_flag.store(true, Ordering::Relaxed);
                self.push_log("[WARN] Отправка сигнала отмены...");
            }
            if let Some(ref last) = self.last_output_path {
                if ui.button("Открыть результат").clicked() {
                    let p = Path::new(last);
                    let target = p.parent().unwrap_or(p);
                    open_in_os(target);
                }
            }
            if ui.button("Открыть downloads").clicked() {
                let d = PathBuf::from(&self.diag.downloads_dir);
                let _ = fs::create_dir_all(&d);
                open_in_os(&d);
            }
        });
    }

    fn render_manual_tab(&mut self, ui: &mut egui::Ui) {
        egui::ScrollArea::vertical().id_salt("manual_scroll").show(ui, |ui| {
            // 1. Local prep
            egui::Frame::NONE
                .fill(Color32::from_rgb(30, 34, 42))
                .corner_radius(CornerRadius::same(6))
                .inner_margin(10.0)
                .show(ui, |ui| {
                    ui.label(RichText::new("1. Нарезка локального видео под Яндекс (prep-local)").strong());
                    ui.horizontal(|ui| {
                        ui.add(egui::TextEdit::singleline(&mut self.local_file_input).desired_width(420.0));
                        if ui.button("Выбрать видео...").clicked() {
                            if let Some(p) = rfd::FileDialog::new()
                                .add_filter("Видео", &["mkv", "mp4", "webm", "mov"])
                                .pick_file()
                            {
                                self.local_file_input = p.to_string_lossy().to_string();
                            }
                        }
                        if ui.add_enabled(!self.busy && !self.local_file_input.trim().is_empty(), egui::Button::new("Нарезать заглушки")).clicked() {
                            let rt = resolve_runtime(&self.base, &self.cfg);
                            let f = PathBuf::from(self.local_file_input.trim());
                            let cs = self.cfg.cloud_chunk_sec;
                            self.spawn_async(move |sink, cancel| async move {
                                let out = prep_local_workdir(&rt, &f, cs, None, &sink, Some(&cancel)).await?;
                                sink.done(serde_json::json!({
                                    "message": "Нарезка локального видео завершена",
                                    "workdir": out.to_string_lossy().to_string()
                                }));
                                Ok(())
                            });
                        }
                    });
                });

            ui.add_space(6.0);
            // 2. Dub workdir
            egui::Frame::NONE
                .fill(Color32::from_rgb(30, 34, 42))
                .corner_radius(CornerRadius::same(6))
                .inner_margin(10.0)
                .show(ui, |ui| {
                    ui.label(RichText::new("2. Озвучка рабочей папки (dub)").strong());
                    ui.horizontal(|ui| {
                        ui.add(egui::TextEdit::singleline(&mut self.dub_workdir_input).desired_width(420.0).hint_text("Путь к папке с manifest.json"));
                        if ui.button("Папка...").clicked() {
                            if let Some(d) = rfd::FileDialog::new().pick_folder() {
                                self.dub_workdir_input = d.to_string_lossy().to_string();
                            }
                        }
                    });
                    ui.horizontal(|ui| {
                        ui.checkbox(&mut self.dub_auto_upload, "Автовыгрузка заглушек");
                        ui.checkbox(&mut self.dub_retranslate, "Перевести заново");
                        if ui.button("Локальные MP3...").clicked() {
                            if let Some(files) = rfd::FileDialog::new().add_filter("MP3", &["mp3"]).pick_files() {
                                self.dub_local_mp3s = files.into_iter().map(|p| p.to_string_lossy().to_string()).collect();
                            }
                        }
                        if !self.dub_local_mp3s.is_empty() {
                            ui.label(format!("Выбрано MP3: {}", self.dub_local_mp3s.len()));
                        }
                    });
                    if !self.dub_auto_upload && self.dub_local_mp3s.is_empty() {
                        ui.add(egui::TextEdit::singleline(&mut self.dub_manual_urls).desired_width(500.0).hint_text("Прямые URL через пробел"));
                    }
                    if ui.add_enabled(!self.busy && !self.dub_workdir_input.trim().is_empty(), egui::Button::new("Озвучить и собрать _RU.mkv")).clicked() {
                        let rt = resolve_runtime(&self.base, &self.cfg);
                        let wd = PathBuf::from(self.dub_workdir_input.trim());
                        let urls: Option<Vec<String>> = if self.dub_auto_upload || !self.dub_local_mp3s.is_empty() {
                            None
                        } else {
                            Some(self.dub_manual_urls.split_whitespace().map(|s| s.to_string()).collect())
                        };
                        let mp3s: Option<Vec<PathBuf>> = if self.dub_local_mp3s.is_empty() {
                            None
                        } else {
                            Some(self.dub_local_mp3s.iter().map(PathBuf::from).collect())
                        };
                        let opts = DubOptions {
                            urls,
                            local_mp3s: mp3s,
                            token: self.cfg.yandex_oauth_token.clone(),
                            src_lang: self.cfg.source_lang.clone(),
                            dst_lang: self.cfg.target_lang.clone(),
                            no_lively: !self.lively_voice,
                            retranslate: self.dub_retranslate,
                            delete_orig: self.delete_orig,
                            auto_upload: self.dub_auto_upload,
                        };
                        self.spawn_async(move |sink, cancel| async move {
                            let out = dub_workdir(&rt, &wd, &opts, &sink, 0.0, 100.0, "", Some(&cancel)).await?;
                            sink.done(serde_json::json!({
                                "message": "Озвучка завершена",
                                "output": out.to_string_lossy().to_string()
                            }));
                            Ok(())
                        });
                    }
                });

            ui.add_space(6.0);
            // 3. Merge / XSPF
            egui::Frame::NONE
                .fill(Color32::from_rgb(30, 34, 42))
                .corner_radius(CornerRadius::same(6))
                .inner_margin(10.0)
                .show(ui, |ui| {
                    ui.label(RichText::new("3. Склейка нескольких MKV или создание VLC-плейлиста (.xspf)").strong());
                    ui.horizontal(|ui| {
                        if ui.button("Добавить MKV...").clicked() {
                            if let Some(files) = rfd::FileDialog::new().add_filter("MKV", &["mkv"]).pick_files() {
                                for p in files {
                                    self.merge_inputs.push(p.to_string_lossy().to_string());
                                }
                                if self.merge_output.is_empty() {
                                    if let Some(first) = self.merge_inputs.first() {
                                        let p = Path::new(first);
                                        let parent = p.parent().unwrap_or_else(|| Path::new(&self.diag.downloads_dir));
                                        self.merge_output = parent.join("merged_FULL_RU.mkv").to_string_lossy().to_string();
                                    }
                                }
                            }
                        }
                        if ui.button("Очистить").clicked() {
                            self.merge_inputs.clear();
                        }
                        ui.label(format!("Файлов: {}", self.merge_inputs.len()));
                    });
                    ui.horizontal(|ui| {
                        ui.label("Выходной файл:");
                        ui.add(egui::TextEdit::singleline(&mut self.merge_output).desired_width(420.0));
                    });
                    ui.horizontal(|ui| {
                        let ready = !self.busy && self.merge_inputs.len() >= 2 && !self.merge_output.trim().is_empty();
                        if ui.add_enabled(ready, egui::Button::new("Склеить в MKV")).clicked() {
                            let rt = resolve_runtime(&self.base, &self.cfg);
                            let ins: Vec<PathBuf> = self.merge_inputs.iter().map(PathBuf::from).collect();
                            let out_p = PathBuf::from(self.merge_output.trim());
                            let sl = self.cfg.source_lang.clone();
                            let dl = self.cfg.target_lang.clone();
                            self.spawn_async(move |sink, cancel| async move {
                                let res = merge_mkvs(&rt, &ins, &out_p, &sl, &dl, &sink, Some(&cancel)).await?;
                                sink.done(serde_json::json!({
                                    "message": "Склейка завершена",
                                    "output": res.to_string_lossy().to_string()
                                }));
                                Ok(())
                            });
                        }
                        if ui.add_enabled(ready, egui::Button::new("Создать .xspf")).clicked() {
                            let ins: Vec<PathBuf> = self.merge_inputs.iter().map(PathBuf::from).collect();
                            let out_p = PathBuf::from(self.merge_output.trim());
                            match write_xspf_playlist(&ins, &out_p, "") {
                                Ok(p) => {
                                    self.push_log(format!("[DONE] XSPF создан: {}", p.display()));
                                    self.last_output_path = Some(p.to_string_lossy().to_string());
                                }
                                Err(e) => self.push_log(format!("[ERROR] {e}")),
                            }
                        }
                    });
                });

            ui.add_space(6.0);
            // 4. Utilities & installer
            egui::Frame::NONE
                .fill(Color32::from_rgb(30, 34, 42))
                .corner_radius(CornerRadius::same(6))
                .inner_margin(10.0)
                .show(ui, |ui| {
                    ui.label(RichText::new("4. Внешние утилиты (автоустановка в bin/)").strong());
                    ui.horizontal(|ui| {
                        if ui.add_enabled(!self.busy, egui::Button::new("Установить vot-cli")).clicked() {
                            self.start_setup("vot", true);
                        }
                        if ui.add_enabled(!self.busy, egui::Button::new("Установить yt-dlp")).clicked() {
                            self.start_setup("ytdlp", true);
                        }
                        if ui.add_enabled(!self.busy, egui::Button::new("Установить FFmpeg")).clicked() {
                            self.start_setup("ffmpeg", false);
                        }
                        if ui.add_enabled(!self.busy, egui::Button::new("Проверить окружение")).clicked() {
                            self.refresh_diagnostics();
                            let txt = format_diagnostics_text(&self.diag);
                            self.push_log(txt);
                        }
                    });
                    ui.add_space(4.0);
                    ui.monospace(format_diagnostics_text(&self.diag));
                });
        });
    }
}

impl eframe::App for StreamDubGui {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.drain_events();
        if self.busy {
            ctx.request_repaint_after(std::time::Duration::from_millis(80));
        }

        egui::CentralPanel::default().show(ctx, |ui| {
            self.render_header(ui);
            ui.separator();
            ui.horizontal(|ui| {
                ui.selectable_value(&mut self.tab, ActiveTab::Wizard, "1. Мастер (Авто)");
                ui.selectable_value(&mut self.tab, ActiveTab::ManualAndTools, "2. Ручной режим, склейка и утилиты");
            });
            ui.separator();

            match self.tab {
                ActiveTab::Wizard => self.render_wizard_tab(ui),
                ActiveTab::ManualAndTools => self.render_manual_tab(ui),
            }

            ui.add_space(8.0);
            ui.separator();
            ui.add(
                egui::ProgressBar::new(self.stage_pct)
                    .text(&self.stage_text)
                    .animate(self.busy && self.stage_pct < 0.01),
            );
            if !self.overall_text.is_empty() || self.overall_pct > 0.0 {
                ui.add_space(2.0);
                ui.add(egui::ProgressBar::new(self.overall_pct).text(&self.overall_text));
            }
            ui.add_space(4.0);
            ui.label(RichText::new("Журнал выполнения:").small().weak());
            egui::Frame::NONE
                .fill(Color32::from_rgb(13, 15, 19))
                .corner_radius(CornerRadius::same(4))
                .inner_margin(6.0)
                .show(ui, |ui| {
                    egui::ScrollArea::vertical()
                        .id_salt("log_scroll")
                        .stick_to_bottom(true)
                        .max_height(ui.available_height().max(110.0))
                        .show(ui, |ui| {
                            for line in &self.logs {
                                ui.label(RichText::new(line).monospace().size(12.0));
                            }
                        });
                });
        });
    }
}

pub fn run_gui() -> eframe::Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([920.0, 740.0])
            .with_min_inner_size([760.0, 560.0])
            .with_title("StreamDub v2.0"),
        ..Default::default()
    };
    eframe::run_native(
        "StreamDub",
        options,
        Box::new(|cc| Ok(Box::new(StreamDubGui::new(cc)))),
    )
}
