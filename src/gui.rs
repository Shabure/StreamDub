use crate::config::{
    base_dir, collect_diagnostics, format_diagnostics_text, free_disk_gb, load_config,
    redact_secret, resolve_runtime, save_config, AppConfig, Diagnostics,
};
use crate::events::{EventSink, UiEvent};
use crate::media::{fmt_hms, merge_mkvs, write_xspf_playlist};
use crate::pipeline::{
    dub_workdir, prep_local_workdir, run_auto, AutoRequest, DubOptions, RangeSpec,
};
use crate::setup::run_setup;
use crate::vod_engine::MergeReadiness;
use crate::youtube::{probe_source, ProbeResult};
use eframe::egui::{
    self, Color32, CornerRadius, FontData, FontDefinitions, FontFamily, RichText, Stroke, Vec2,
};
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use url::Url;

const MAX_LOG_BYTES: u64 = 2 * 1024 * 1024;
const YANDEX_CLIENT_ID: &str = "1666fbe22f3749c581002a4f97b2592d";
const YANDEX_REDIRECT_URI: &str = "https://oauth.yandex.ru/verification_code";
const CHUNK_TOOLTIP: &str = "Максимальная длина одной части при разбиении длинных видео для озвучки Яндекса (лимит API Яндекса - 4 ч / 240 мин). Выберите готовый вариант или введите вручную: например 90 (мин), 90м, 1.5ч, 2ч, 1:30.";
const CHUNK_PRESETS: &[(u32, &str)] = &[
    (1800, "30 мин"),
    (3600, "1 ч"),
    (7200, "2 ч"),
    (10800, "3 ч"),
    (14400, "4 ч (макс.)"),
];

pub fn format_chunk_human(sec: u32) -> String {
    if sec >= 3600 && sec % 3600 == 0 {
        format!("{} ч", sec / 3600)
    } else if sec >= 3600 && sec % 60 == 0 {
        format!("{} ч {} м", sec / 3600, (sec % 3600) / 60)
    } else if sec >= 60 && sec % 60 == 0 {
        format!("{} мин", sec / 60)
    } else {
        format!("{sec} с")
    }
}

pub fn parse_chunk_input(raw: &str) -> Result<u32, String> {
    let s = raw.trim().to_lowercase();
    if s.is_empty() {
        return Err("Введите длительность (от 1 мин до 4 ч).".to_string());
    }
    let total_f64 = if s.contains(':') {
        let parts: Vec<&str> = s.split(':').map(|p| p.trim()).collect();
        match parts.as_slice() {
            [hh, mm] => {
                let h = hh
                    .parse::<u32>()
                    .map_err(|_| "Неверный формат ЧЧ:ММ (пример: 1:30).".to_string())?;
                let m = mm
                    .parse::<u32>()
                    .map_err(|_| "Неверный формат ЧЧ:ММ (пример: 1:30).".to_string())?;
                if m >= 60 {
                    return Err("Минуты должны быть от 00 до 59.".to_string());
                }
                (h as f64) * 3600.0 + (m as f64) * 60.0
            }
            [hh, mm, ss] => {
                let h = hh
                    .parse::<u32>()
                    .map_err(|_| "Неверный формат ЧЧ:ММ:СС.".to_string())?;
                let m = mm
                    .parse::<u32>()
                    .map_err(|_| "Неверный формат ЧЧ:ММ:СС.".to_string())?;
                let sec_p = ss
                    .parse::<u32>()
                    .map_err(|_| "Неверный формат ЧЧ:ММ:СС.".to_string())?;
                if m >= 60 || sec_p >= 60 {
                    return Err("Минуты и секунды должны быть от 00 до 59.".to_string());
                }
                (h as f64) * 3600.0 + (m as f64) * 60.0 + (sec_p as f64)
            }
            _ => return Err("Неверный формат времени (пример: 1:30 или 1:30:00).".to_string()),
        }
    } else {
        let chars: Vec<char> = s.chars().collect();
        let mut idx = 0usize;
        let mut acc = 0.0f64;
        let mut parsed_any = false;
        while idx < chars.len() {
            while idx < chars.len() && chars[idx].is_whitespace() {
                idx += 1;
            }
            if idx >= chars.len() {
                break;
            }
            let num_start = idx;
            while idx < chars.len() && (chars[idx].is_ascii_digit() || matches!(chars[idx], '.' | ',')) {
                idx += 1;
            }
            if idx == num_start {
                return Err("Пример ввода: 90, 90м, 1.5ч, 2ч, 3600с или 1:30.".to_string());
            }
            let num_str: String = chars[num_start..idx]
                .iter()
                .map(|&c| if c == ',' { '.' } else { c })
                .collect();
            let val = num_str
                .parse::<f64>()
                .map_err(|_| format!("Не удалось разобрать число: {num_str}"))?;
            while idx < chars.len() && chars[idx].is_whitespace() {
                idx += 1;
            }
            let unit_start = idx;
            while idx < chars.len() && chars[idx].is_alphabetic() {
                idx += 1;
            }
            let unit: String = chars[unit_start..idx].iter().collect();
            let mult = match unit.as_str() {
                "" | "м" | "мин" | "минут" | "минута" | "минуты" | "m" | "min" | "mins" => 60.0,
                "ч" | "час" | "часа" | "часов" | "h" | "hr" | "hrs" | "hour" | "hours" => 3600.0,
                "с" | "сек" | "секунд" | "секунда" | "секунды" | "s" | "sec" | "secs" => 1.0,
                other => {
                    return Err(format!("Неизвестная единица \"{other}\" (используйте ч, мин, с)."));
                }
            };
            acc += val * mult;
            parsed_any = true;
        }
        if !parsed_any {
            return Err("Введите длительность (от 1 мин до 4 ч).".to_string());
        }
        acc
    };
    if !total_f64.is_finite() || total_f64 <= 0.0 {
        return Err("Длительность должна быть больше нуля.".to_string());
    }
    let rounded = total_f64.round();
    if !(60.0..=14400.0).contains(&rounded) {
        return Err("Допустимо от 1 мин (60 с) до 4 ч (14400 с - лимит Яндекса).".to_string());
    }
    Ok(rounded as u32)
}

fn load_app_icon() -> Option<egui::IconData> {
    let packed = include_bytes!("../assets/app_icon_64.rgba.zlib");
    let mut decoder = flate2::read::ZlibDecoder::new(&packed[..]);
    let mut rgba = Vec::with_capacity(64 * 64 * 4);
    decoder.read_to_end(&mut rgba).ok()?;
    if rgba.len() == 64 * 64 * 4 {
        Some(egui::IconData {
            rgba,
            width: 64,
            height: 64,
        })
    } else {
        None
    }
}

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
    existing_workdir: Option<PathBuf>,
}

struct OAuthPending {
    req_id: u64,
    verifier: String,
    state: String,
    code_input: String,
    error: Option<String>,
    exchanging: bool,
}

struct ThemePalette {
    is_dark: bool,
    bg: Color32,
    card: Color32,
    card_border: Color32,
    input_bg: Color32,
    text: Color32,
    text_muted: Color32,
    accent: Color32,
    ok: Color32,
    warn_text: Color32,
    err_bg: Color32,
    err_border: Color32,
    err_text: Color32,
    info_bg: Color32,
    info_border: Color32,
}

impl ThemePalette {
    fn dark() -> Self {
        Self {
            is_dark: true,
            bg: Color32::from_rgb(20, 22, 27),
            card: Color32::from_rgb(30, 34, 42),
            card_border: Color32::from_rgb(48, 54, 66),
            input_bg: Color32::from_rgb(13, 15, 19),
            text: Color32::from_rgb(235, 240, 248),
            text_muted: Color32::from_rgb(156, 163, 175),
            accent: Color32::from_rgb(59, 130, 246),
            ok: Color32::from_rgb(34, 197, 94),
            warn_text: Color32::from_rgb(253, 230, 138),
            err_bg: Color32::from_rgb(66, 32, 32),
            err_border: Color32::from_rgb(185, 68, 68),
            err_text: Color32::from_rgb(254, 202, 202),
            info_bg: Color32::from_rgb(24, 42, 66),
            info_border: Color32::from_rgb(59, 130, 246),
        }
    }

    fn light() -> Self {
        Self {
            is_dark: false,
            bg: Color32::from_rgb(243, 243, 243),
            card: Color32::from_rgb(255, 255, 255),
            card_border: Color32::from_rgb(220, 224, 230),
            input_bg: Color32::from_rgb(249, 250, 251),
            text: Color32::from_rgb(26, 28, 32),
            text_muted: Color32::from_rgb(96, 102, 112),
            accent: Color32::from_rgb(0, 103, 192),
            ok: Color32::from_rgb(16, 124, 16),
            warn_text: Color32::from_rgb(102, 68, 0),
            err_bg: Color32::from_rgb(253, 231, 233),
            err_border: Color32::from_rgb(209, 52, 56),
            err_text: Color32::from_rgb(138, 22, 26),
            info_bg: Color32::from_rgb(232, 244, 253),
            info_border: Color32::from_rgb(0, 103, 192),
        }
    }
}

fn detect_system_light_theme() -> bool {
    #[cfg(windows)]
    {
        use std::ffi::c_void;
        const HKEY_CURRENT_USER: isize = -2147483647;
        const KEY_READ: u32 = 0x20019;
        #[link(name = "advapi32")]
        extern "system" {
            fn RegOpenKeyExW(hkey: isize, sub: *const u16, opts: u32, sam: u32, out: *mut isize) -> i32;
            fn RegQueryValueExW(
                hkey: isize,
                val: *const u16,
                res: *mut c_void,
                ty: *mut u32,
                data: *mut u8,
                cb: *mut u32,
            ) -> i32;
            fn RegCloseKey(hkey: isize) -> i32;
        }
        let sub: Vec<u16> = "Software\\Microsoft\\Windows\\CurrentVersion\\Themes\\Personalize\0"
            .encode_utf16()
            .collect();
        let val: Vec<u16> = "AppsUseLightTheme\0".encode_utf16().collect();
        let mut hk: isize = 0;
        let rc = unsafe { RegOpenKeyExW(HKEY_CURRENT_USER, sub.as_ptr(), 0, KEY_READ, &mut hk) };
        if rc == 0 && hk != 0 {
            let mut dw: u32 = 1;
            let mut cb: u32 = 4;
            let mut ty: u32 = 0;
            let qrc = unsafe {
                RegQueryValueExW(
                    hk,
                    val.as_ptr(),
                    std::ptr::null_mut(),
                    &mut ty,
                    &mut dw as *mut u32 as *mut u8,
                    &mut cb,
                )
            };
            unsafe { RegCloseKey(hk) };
            if qrc == 0 {
                return dw != 0;
            }
        }
        true
    }
    #[cfg(not(windows))]
    {
        false
    }
}

fn resolve_palette(theme_mode: &str) -> ThemePalette {
    match theme_mode.trim().to_ascii_lowercase().as_str() {
        "light" => ThemePalette::light(),
        "dark" => ThemePalette::dark(),
        _ => {
            if detect_system_light_theme() {
                ThemePalette::light()
            } else {
                ThemePalette::dark()
            }
        }
    }
}

fn apply_theme(ctx: &egui::Context, p: &ThemePalette) {
    let mut visuals = if p.is_dark {
        egui::Visuals::dark()
    } else {
        egui::Visuals::light()
    };
    visuals.window_fill = p.bg;
    visuals.panel_fill = p.bg;
    visuals.extreme_bg_color = p.input_bg;
    visuals.widgets.noninteractive.bg_fill = p.card;
    visuals.widgets.noninteractive.bg_stroke = Stroke::new(1.0_f32, p.card_border);
    visuals.widgets.inactive.bg_fill = if p.is_dark {
        Color32::from_rgb(42, 48, 60)
    } else {
        Color32::from_rgb(236, 239, 244)
    };
    visuals.widgets.hovered.bg_fill = if p.is_dark {
        Color32::from_rgb(56, 64, 82)
    } else {
        Color32::from_rgb(220, 226, 235)
    };
    visuals.widgets.active.bg_fill = p.accent;
    visuals.selection.bg_fill = p.accent;
    visuals.selection.stroke = Stroke::new(1.0_f32, Color32::WHITE);
    visuals.window_corner_radius = CornerRadius::same(8);
    visuals.widgets.inactive.corner_radius = CornerRadius::same(5);
    visuals.widgets.hovered.corner_radius = CornerRadius::same(5);
    visuals.widgets.active.corner_radius = CornerRadius::same(5);
    ctx.set_visuals(visuals);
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

fn open_url_in_browser(url: &str) {
    #[cfg(windows)]
    {
        let _ = std::process::Command::new("rundll32")
            .args(["url.dll,FileProtocolHandler", url])
            .spawn();
    }
    #[cfg(target_os = "macos")]
    {
        let _ = std::process::Command::new("open").arg(url).spawn();
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = std::process::Command::new("xdg-open").arg(url).spawn();
    }
}

fn read_os_clipboard_text() -> Option<String> {
    #[cfg(windows)]
    {
        use std::ffi::c_void;
        const CF_UNICODETEXT: u32 = 13;
        #[link(name = "user32")]
        extern "system" {
            fn OpenClipboard(hwnd: *mut c_void) -> i32;
            fn CloseClipboard() -> i32;
            fn GetClipboardData(fmt: u32) -> *mut c_void;
        }
        #[link(name = "kernel32")]
        extern "system" {
            fn GlobalLock(hmem: *mut c_void) -> *mut u16;
            fn GlobalUnlock(hmem: *mut c_void) -> i32;
        }
        unsafe {
            if OpenClipboard(std::ptr::null_mut()) == 0 {
                return None;
            }
            let h = GetClipboardData(CF_UNICODETEXT);
            let mut out = None;
            if !h.is_null() {
                let ptr = GlobalLock(h);
                if !ptr.is_null() {
                    let mut len = 0usize;
                    while *ptr.add(len) != 0 && len < 65536 {
                        len += 1;
                    }
                    out = Some(String::from_utf16_lossy(std::slice::from_raw_parts(ptr, len)));
                    GlobalUnlock(h);
                }
            }
            CloseClipboard();
            out
        }
    }
    #[cfg(not(windows))]
    {
        None
    }
}

fn random_bytes_32() -> [u8; 32] {
    let mut buf = [0u8; 32];
    #[cfg(windows)]
    {
        use std::ffi::c_void;
        use std::sync::OnceLock;
        const BCRYPT_USE_SYSTEM_PREFERRED_RNG: u32 = 0x2;
        type FnBCryptGenRandom = unsafe extern "system" fn(*mut c_void, *mut u8, u32, u32) -> i32;
        #[link(name = "kernel32")]
        extern "system" {
            fn LoadLibraryW(name: *const u16) -> *mut c_void;
            fn GetProcAddress(hmod: *mut c_void, proc_name: *const u8) -> *mut c_void;
        }
        static FN_PTR: OnceLock<Option<usize>> = OnceLock::new();
        let addr_opt = FN_PTR.get_or_init(|| unsafe {
            let dll: Vec<u16> = "bcrypt.dll\0".encode_utf16().collect();
            let h = LoadLibraryW(dll.as_ptr());
            if h.is_null() {
                return None;
            }
            let p = GetProcAddress(h, b"BCryptGenRandom\0".as_ptr());
            if p.is_null() {
                None
            } else {
                Some(p as usize)
            }
        });
        if let Some(addr) = addr_opt {
            let func: FnBCryptGenRandom = unsafe { std::mem::transmute(*addr) };
            let st = unsafe {
                func(
                    std::ptr::null_mut(),
                    buf.as_mut_ptr(),
                    buf.len() as u32,
                    BCRYPT_USE_SYSTEM_PREFERRED_RNG,
                )
            };
            if st == 0 {
                return buf;
            }
        }
    }
    #[cfg(unix)]
    {
        if let Ok(mut f) = fs::File::open("/dev/urandom") {
            use std::io::Read;
            if f.read_exact(&mut buf).is_ok() {
                return buf;
            }
        }
    }
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let h = Sha256::digest(format!("{ns}:{}", std::process::id()).as_bytes());
    buf.copy_from_slice(&h);
    buf
}

fn b64url_nopad(input: &[u8]) -> String {
    const ALPHA: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((input.len() * 4 + 2) / 3);
    let mut i = 0;
    while i < input.len() {
        let b0 = input[i] as u32;
        let b1 = if i + 1 < input.len() { input[i + 1] as u32 } else { 0 };
        let b2 = if i + 2 < input.len() { input[i + 2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(ALPHA[((n >> 18) & 63) as usize] as char);
        out.push(ALPHA[((n >> 12) & 63) as usize] as char);
        if i + 1 < input.len() {
            out.push(ALPHA[((n >> 6) & 63) as usize] as char);
        }
        if i + 2 < input.len() {
            out.push(ALPHA[(n & 63) as usize] as char);
        }
        i += 3;
    }
    out
}

fn rotate_and_append_log(log_path: &Path, line: &str) {
    if let Ok(m) = fs::metadata(log_path) {
        if m.len() > MAX_LOG_BYTES {
            let bak = log_path.with_file_name("last_run.log.1");
            let _ = fs::remove_file(&bak);
            if fs::rename(log_path, &bak).is_err() {
                let _ = fs::copy(log_path, &bak);
                let _ = fs::write(log_path, b"");
            }
        }
    }
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(log_path) {
        let _ = writeln!(f, "{line}");
    }
}

fn install_crash_hook(base: PathBuf) {
    std::panic::set_hook(Box::new(move |info| {
        let crash_path = base.join("crash.log");
        let ts = chrono::Local::now().format("%Y-%m-%d %H:%M:%S");
        let msg = format!("[{ts}] PANIC: {info}\n");
        let _ = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&crash_path)
            .and_then(|mut f| f.write_all(msg.as_bytes()));
    }));
}

enum InternalEvent {
    OAuthToken(u64, Result<String, String>),
}

pub struct StreamDubGui {
    base: PathBuf,
    cfg: AppConfig,
    diag: Diagnostics,
    palette: ThemePalette,
    tab: ActiveTab,

    // Wizard state
    source_input: String,
    selected_quality: u32,
    lively_voice: bool,
    show_token: bool,
    delete_orig: bool,
    auto_merge: bool,
    download_only: bool,
    custom_start: String,
    custom_end: String,
    chunk_input: String,
    chunk_input_err: Option<String>,
    probe_result: Option<ProbeResult>,
    range_rows: Vec<RangeRow>,

    // Manual tab state
    local_file_input: String,
    dub_workdir_input: String,
    dub_auto_upload: bool,
    dub_retranslate: bool,
    dub_manual_urls: Vec<String>,
    dub_local_mp3s: Vec<String>,
    merge_inputs: Vec<String>,
    merge_output: String,

    // Dialogs & banners
    oauth_modal: Option<OAuthPending>,
    oauth_next_req_id: u64,
    merge_ready: Option<MergeReadiness>,
    confirm_cleanup_parts: bool,
    confirm_close_modal: bool,
    allow_close: bool,
    save_error_banner: Option<String>,
    cookies_help_open: bool,

    // Cached disk stats (5s TTL to avoid per-frame syscalls)
    cached_free_gb: f64,
    cached_free_at: Instant,

    // Worker / progress / log state
    tx: Sender<UiEvent>,
    rx: Receiver<UiEvent>,
    itx: Sender<InternalEvent>,
    irx: Receiver<InternalEvent>,
    cancel_flag: Arc<AtomicBool>,
    busy: bool,
    stage_pct: f32,
    stage_text: String,
    overall_pct: f32,
    overall_text: String,
    log_lines: Vec<String>,
    log_text_cache: String,
    last_output_path: Option<String>,
    log_path: PathBuf,
}

impl StreamDubGui {
    pub fn new(cc: &eframe::CreationContext<'_>) -> Self {
        load_cyrillic_fonts(&cc.egui_ctx);

        let base = base_dir();
        install_crash_hook(base.clone());
        let cfg = load_config(&base);
        let palette = resolve_palette(&cfg.theme_mode);
        apply_theme(&cc.egui_ctx, &palette);

        let rt = resolve_runtime(&base, &cfg);
        let diag = collect_diagnostics(&rt);
        let free_gb = diag.free_disk_gb;
        let (tx, rx) = mpsc::channel();
        let (itx, irx) = mpsc::channel();
        let default_q = cfg.default_quality;
        let chunk_input = format_chunk_human(cfg.cloud_chunk_sec);
        let lively = !cfg.yandex_oauth_token.trim().is_empty();
        let log_path = base.join("last_run.log");
        let init_line = format!("[OK] StreamDub v{} (Rust pure binary)", env!("CARGO_PKG_VERSION"));
        rotate_and_append_log(&log_path, &init_line);

        Self {
            base,
            cfg,
            diag,
            palette,
            tab: ActiveTab::Wizard,
            source_input: String::new(),
            selected_quality: default_q,
            lively_voice: lively,
            show_token: false,
            delete_orig: false,
            auto_merge: true,
            download_only: false,
            custom_start: String::new(),
            custom_end: String::new(),
            chunk_input,
            chunk_input_err: None,
            probe_result: None,
            range_rows: Vec::new(),
            local_file_input: String::new(),
            dub_workdir_input: String::new(),
            dub_auto_upload: true,
            dub_retranslate: false,
            dub_manual_urls: vec![String::new()],
            dub_local_mp3s: Vec::new(),
            merge_inputs: Vec::new(),
            merge_output: String::new(),
            oauth_modal: None,
            oauth_next_req_id: 1,
            merge_ready: None,
            confirm_cleanup_parts: false,
            confirm_close_modal: false,
            allow_close: false,
            save_error_banner: None,
            cookies_help_open: false,
            cached_free_gb: free_gb,
            cached_free_at: Instant::now(),
            tx,
            rx,
            itx,
            irx,
            cancel_flag: Arc::new(AtomicBool::new(false)),
            busy: false,
            stage_pct: 0.0,
            stage_text: "Готов к работе".to_string(),
            overall_pct: 0.0,
            overall_text: String::new(),
            log_lines: vec![init_line.clone()],
            log_text_cache: init_line,
            last_output_path: None,
            log_path,
        }
    }

    fn persist_config(&mut self) -> bool {
        match save_config(&self.base, &self.cfg) {
            Ok(()) => {
                self.save_error_banner = None;
                true
            }
            Err(e) => {
                let msg = format!("Ошибка сохранения config.json: {e}");
                self.save_error_banner = Some(msg.clone());
                self.push_log(format!("[ERROR] {msg}"));
                false
            }
        }
    }

    fn push_log(&mut self, line: impl Into<String>) {
        let line_s = line.into();
        let safe = redact_secret(&line_s, &self.cfg.yandex_oauth_token);
        rotate_and_append_log(&self.log_path, &safe);
        self.log_lines.push(safe);
        if self.log_lines.len() > 800 {
            let drain = self.log_lines.len() - 800;
            self.log_lines.drain(0..drain);
        }
        self.log_text_cache = self.log_lines.join("\n");
    }

    fn refresh_diagnostics(&mut self) {
        let rt = resolve_runtime(&self.base, &self.cfg);
        self.diag = collect_diagnostics(&rt);
        self.cached_free_gb = self.diag.free_disk_gb;
        self.cached_free_at = Instant::now();
    }

    fn cached_free_disk_gb(&mut self) -> f64 {
        if self.cached_free_at.elapsed() >= Duration::from_secs(5) {
            self.cached_free_gb = free_disk_gb(Path::new(&self.diag.downloads_dir));
            self.cached_free_at = Instant::now();
        }
        self.cached_free_gb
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
        while let Ok(ie) = self.irx.try_recv() {
            match ie {
                InternalEvent::OAuthToken(req_id, Ok(tok)) => {
                    let active = self
                        .oauth_modal
                        .as_ref()
                        .map(|m| m.exchanging && m.req_id == req_id)
                        .unwrap_or(false);
                    if !active {
                        self.push_log("[INFO] Отмененный ответ OAuth проигнорирован".to_string());
                        continue;
                    }
                    self.cfg.yandex_oauth_token = tok;
                    self.lively_voice = true;
                    self.oauth_modal = None;
                    if self.persist_config() {
                        self.push_log("[OK] OAuth-токен Яндекса получен и сохранен в config.json".to_string());
                    }
                }
                InternalEvent::OAuthToken(req_id, Err(err)) => {
                    let active = self
                        .oauth_modal
                        .as_ref()
                        .map(|m| m.exchanging && m.req_id == req_id)
                        .unwrap_or(false);
                    if !active {
                        self.push_log("[INFO] Ошибка отмененного OAuth-запроса проигнорирована".to_string());
                        continue;
                    }
                    if let Some(ref mut m) = self.oauth_modal {
                        m.exchanging = false;
                        m.error = Some(err.clone());
                    }
                    self.push_log(format!("[ERROR] OAuth: {err}"));
                }
            }
        }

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
                                existing_workdir: r.existing_workdir.as_ref().map(PathBuf::from),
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
                UiEvent::MergeReady(val) => {
                    if let Ok(mr) = serde_json::from_value::<MergeReadiness>(val) {
                        self.push_log(format!(
                            "[INFO] Готово к склейке: {} част(и/ей), нужно {:.1} ГБ, свободно {:.1} ГБ (reencode={})",
                            mr.part_count, mr.required_gb, mr.free_gb, mr.need_reencode
                        ));
                        self.merge_ready = Some(mr);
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

    fn start_oauth_pkce(&mut self) {
        let verifier = b64url_nopad(&random_bytes_32());
        let challenge = b64url_nopad(&Sha256::digest(verifier.as_bytes()));
        let state = b64url_nopad(&random_bytes_32()[..16]);
        let et = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let auth_url = format!(
            "https://oauth.yandex.ru/authorize?client_id={YANDEX_CLIENT_ID}&response_type=code&redirect_uri={}&et={et}&force_confirm=1&state={state}&code_challenge={challenge}&code_challenge_method=S256",
            urlencoding_simple(YANDEX_REDIRECT_URI)
        );
        open_url_in_browser(&auth_url);
        let req_id = self.oauth_next_req_id;
        self.oauth_next_req_id = self.oauth_next_req_id.wrapping_add(1);
        self.oauth_modal = Some(OAuthPending {
            req_id,
            verifier,
            state,
            code_input: String::new(),
            error: None,
            exchanging: false,
        });
    }

    fn submit_oauth_code(&mut self) {
        let req_id = self.oauth_next_req_id;
        self.oauth_next_req_id = self.oauth_next_req_id.wrapping_add(1);
        let Some(ref mut m) = self.oauth_modal else {
            return;
        };
        let code = match parse_oauth_code_input(&m.code_input, &m.state) {
            Ok(c) => c,
            Err(msg) => {
                m.error = Some(msg);
                return;
            }
        };
        m.req_id = req_id;
        m.exchanging = true;
        m.error = None;
        let verifier = m.verifier.clone();
        let tx = self.itx.clone();
        thread::spawn(move || {
            let rt_res = tokio::runtime::Builder::new_current_thread().enable_all().build();
            let res = match rt_res {
                Ok(rt) => rt.block_on(async move {
                    let client = reqwest::Client::builder()
                        .timeout(Duration::from_secs(15))
                        .build()
                        .map_err(|e| e.to_string())?;
                    let resp = client
                        .post("https://oauth.yandex.ru/token")
                        .form(&[
                            ("grant_type", "authorization_code"),
                            ("code", code.as_str()),
                            ("client_id", YANDEX_CLIENT_ID),
                            ("redirect_uri", YANDEX_REDIRECT_URI),
                            ("code_verifier", verifier.as_str()),
                        ])
                        .send()
                        .await
                        .map_err(|e| e.to_string())?;
                    let body: serde_json::Value = resp.json().await.map_err(|e| e.to_string())?;
                    let tok = body
                        .get("access_token")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .trim()
                        .to_string();
                    if tok.is_empty() {
                        let desc = body
                            .get("error_description")
                            .or_else(|| body.get("error"))
                            .and_then(|x| x.as_str())
                            .unwrap_or("empty access_token");
                        return Err(format!("Yandex OAuth: {desc}"));
                    }
                    Ok(tok)
                }),
                Err(e) => Err(e.to_string()),
            };
            let _ = tx.send(InternalEvent::OAuthToken(req_id, res));
        });
    }

    fn start_setup(&mut self, target: &'static str, force: bool) {
        let base = self.base.clone();
        self.stage_text = format!("Установка {target}...");
        self.stage_pct = 0.0;
        self.spawn_async(move |sink, cancel| async move {
            run_setup(&base, target, force, &sink, Some(&cancel)).await
        });
    }

    fn start_probe(&mut self) {
        let src = self.source_input.trim().to_string();
        if src.is_empty() {
            self.push_log("[WARN] Укажите ссылку YouTube или путь к локальному файлу.");
            return;
        }
        let _ = self.persist_config();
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
        let _ = self.persist_config();
        let rt = resolve_runtime(&self.base, &self.cfg);
        let c_start = self.custom_start.trim();
        let c_end = self.custom_end.trim();
        let (opt_start, opt_end, selected): (Option<String>, Option<String>, Option<Vec<RangeSpec>>) =
            if !c_start.is_empty() || !c_end.is_empty() {
                (
                    Some(if c_start.is_empty() { "00:00:00".to_string() } else { c_start.to_string() }),
                    Some(if c_end.is_empty() { "end".to_string() } else { c_end.to_string() }),
                    None,
                )
            } else if self.range_rows.is_empty() {
                (None, None, None)
            } else {
                let picked: Vec<RangeSpec> = self
                    .range_rows
                    .iter()
                    .filter(|r| r.checked)
                    .map(|r| RangeSpec {
                        start: r.start.clone(),
                        end: r.end.clone(),
                        part_num: r.part_num,
                        existing_workdir: r.existing_workdir.clone(),
                    })
                    .collect();
                if picked.is_empty() {
                    self.push_log("[WARN] Отметьте хотя бы один диапазон.");
                    return;
                }
                (None, None, Some(picked))
            };

        let req = AutoRequest {
            url: src,
            quality: self.selected_quality,
            start: opt_start,
            end: opt_end,
            chunk_sec: self.cfg.cloud_chunk_sec,
            workers: self.cfg.workers.clamp(1, 18),
            src_lang: self.cfg.source_lang.clone(),
            dst_lang: self.cfg.target_lang.clone(),
            token: self.cfg.yandex_oauth_token.clone(),
            no_lively: !self.lively_voice,
            delete_orig: self.delete_orig,
            merge: self.auto_merge,
            download_only: self.download_only,
            force_redownload: false,
            force_redub: false,
            direct_raw_mode: self.cfg.direct_raw_mode,
            route_mode: self.cfg.route_mode.clone(),
            selected_ranges: selected,
        };
        self.overall_pct = 0.0;
        self.stage_pct = 0.0;
        self.spawn_async(move |sink, cancel| async move {
            let _ = run_auto(&rt, &req, &sink, Some(cancel)).await?;
            Ok(())
        });
    }

    fn open_in_vlc(&mut self, target_path: &Path) {
        let rt = resolve_runtime(&self.base, &self.cfg);
        if let Some(vlc) = rt.vlc {
            match std::process::Command::new(&vlc).arg(target_path).spawn() {
                Ok(_) => self.push_log(format!("[OK] Открыто в VLC: {}", target_path.display())),
                Err(e) => self.push_log(format!("[ERROR] Не удалось запустить VLC: {e}")),
            }
        } else {
            self.push_log("[WARN] VLC не найден; открываю системным приложением...".to_string());
            open_in_os(target_path);
        }
    }

    fn render_header(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        ui.horizontal(|ui| {
            ui.heading(
                RichText::new(format!("StreamDub v{}", env!("CARGO_PKG_VERSION")))
                    .color(self.palette.text),
            );
            ui.add_space(10.0);
            for (name, label) in [
                ("ffmpeg", "ffmpeg"),
                ("ffprobe", "ffprobe"),
                ("yt_dlp", "yt-dlp"),
                ("vot_cli", "vot-cli"),
            ] {
                let ok = self.diag.tools.get(name).map(|t| t.ok).unwrap_or(false);
                let col = if ok {
                    self.palette.ok
                } else {
                    self.palette.err_border
                };
                let prefix = if ok { "[OK]" } else { "[--]" };
                ui.label(RichText::new(format!("{prefix} {label}")).color(col).small());
            }
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                let old_theme = self.cfg.theme_mode.clone();
                egui::ComboBox::from_id_salt("theme_cb")
                    .width(92.0)
                    .selected_text(match self.cfg.theme_mode.as_str() {
                        "light" => "Светлая",
                        "dark" => "Темная",
                        _ => "Авто",
                    })
                    .show_ui(ui, |ui| {
                        ui.selectable_value(&mut self.cfg.theme_mode, "auto".to_string(), "Авто");
                        ui.selectable_value(&mut self.cfg.theme_mode, "light".to_string(), "Светлая");
                        ui.selectable_value(&mut self.cfg.theme_mode, "dark".to_string(), "Темная");
                    });
                if self.cfg.theme_mode != old_theme {
                    self.palette = resolve_palette(&self.cfg.theme_mode);
                    apply_theme(ctx, &self.palette);
                    self.persist_config();
                }
                let free = self.cached_free_disk_gb();
                ui.label(RichText::new(format!("Свободно: {free:.1} ГБ")).color(self.palette.text_muted).small());
            });
        });

        if let Some(err_msg) = self.save_error_banner.clone() {
            ui.add_space(4.0);
            egui::Frame::NONE
                .fill(self.palette.err_bg)
                .stroke(Stroke::new(1.0_f32, self.palette.err_border))
                .corner_radius(CornerRadius::same(6))
                .inner_margin(7.0)
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.label(RichText::new(err_msg).color(self.palette.err_text));
                        if ui.button("Закрыть").clicked() {
                            self.save_error_banner = None;
                        }
                    });
                });
        }

        // Single install banner (no duplicate install button in header)
        if !self.diag.ready {
            ui.add_space(4.0);
            egui::Frame::NONE
                .fill(self.palette.err_bg)
                .stroke(Stroke::new(1.0_f32, self.palette.err_border))
                .corner_radius(CornerRadius::same(6))
                .inner_margin(8.0)
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.label(
                            RichText::new(format!(
                                "Отсутствуют обязательные утилиты: {}.",
                                self.diag.missing_required.join(", ")
                            ))
                            .color(self.palette.err_text),
                        );
                        if ui.add_enabled(!self.busy, egui::Button::new("Установить недостающие в bin/")).clicked() {
                            self.start_setup("all", false);
                        }
                    });
                });
        }

        // @@MERGE_READY banner
        if let Some(mr) = self.merge_ready.clone() {
            ui.add_space(4.0);
            egui::Frame::NONE
                .fill(self.palette.info_bg)
                .stroke(Stroke::new(1.0_f32, self.palette.info_border))
                .corner_radius(CornerRadius::same(6))
                .inner_margin(8.0)
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.label(
                            RichText::new(format!(
                                "Готово {} част(и/ей) к склейке (нужно {:.1} ГБ, свободно {:.1} ГБ, перекодирование={})",
                                mr.part_count, mr.required_gb, mr.free_gb, if mr.need_reencode { "да" } else { "нет" }
                            ))
                            .color(self.palette.text),
                        );
                        if ui.add_enabled(!self.busy && mr.part_count >= 2, egui::Button::new("Склеить в MKV")).clicked() {
                            let rt = resolve_runtime(&self.base, &self.cfg);
                            let ins: Vec<PathBuf> = mr.parts.iter().map(PathBuf::from).collect();
                            let raw_stem = ins
                                .first()
                                .and_then(|fp| fp.file_stem())
                                .and_then(|n| n.to_str())
                                .unwrap_or("StreamDub");
                            let stem = crate::media::strip_part_suffix(raw_stem);
                            let out_p = PathBuf::from(&self.diag.downloads_dir)
                                .join(format!("{stem}_FULL_RU.mkv"));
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
                        if ui.button("Создать .xspf").clicked() {
                            let ins: Vec<PathBuf> = mr.parts.iter().map(PathBuf::from).collect();
                            let raw_stem = ins
                                .first()
                                .and_then(|fp| fp.file_stem())
                                .and_then(|n| n.to_str())
                                .unwrap_or("StreamDub");
                            let stem = crate::media::strip_part_suffix(raw_stem);
                            let out_p = PathBuf::from(&self.diag.downloads_dir)
                                .join(format!("{stem}_FULL_RU.xspf"));
                            match write_xspf_playlist(&ins, &out_p, &stem) {
                                Ok(p) => {
                                    self.last_output_path = Some(p.to_string_lossy().to_string());
                                    self.push_log(format!("[DONE] XSPF создан: {}", p.display()));
                                }
                                Err(e) => self.push_log(format!("[ERROR] {e}")),
                            }
                        }
                        if ui.button("Удалить части...").clicked() {
                            self.confirm_cleanup_parts = true;
                        }
                        if ui.button("Скрыть").clicked() {
                            self.merge_ready = None;
                        }
                    });
                });
        }
    }

    fn render_wizard_tab(&mut self, ui: &mut egui::Ui) {
        let card_bg = self.palette.card;
        let card_br = self.palette.card_border;
        let accent = self.palette.accent;
        let ok_col = self.palette.ok;
        egui::Frame::NONE
            .fill(card_bg)
            .stroke(Stroke::new(1.0_f32, card_br))
            .corner_radius(CornerRadius::same(7))
            .inner_margin(10.0)
            .show(ui, |ui| {
                ui.label(RichText::new("Источник (URL YouTube или локальный видеофайл):").strong());
                ui.horizontal(|ui| {
                    let w = (ui.available_width() - 340.0).max(180.0);
                    ui.add(
                        egui::TextEdit::singleline(&mut self.source_input)
                            .desired_width(w)
                            .hint_text("https://www.youtube.com/watch?v=..."),
                    );
                    if ui.button("Файл...").clicked() {
                        if let Some(fp) = rfd::FileDialog::new()
                            .add_filter("Видео", &["mkv", "mp4", "webm", "mov"])
                            .pick_file()
                        {
                            self.source_input = fp.to_string_lossy().to_string();
                        }
                    }
                    if ui.add_enabled(!self.busy, egui::Button::new("Вставить и проверить")).clicked() {
                        if let Some(txt) = read_os_clipboard_text() {
                            let tr = txt.trim().to_string();
                            if !tr.is_empty() {
                                self.source_input = tr;
                                self.start_probe();
                            }
                        } else {
                            self.push_log("[WARN] Буфер обмена пуст или недоступен.");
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
                        .color(accent),
                    );
                    ui.add_space(4.0);
                    egui::ScrollArea::vertical()
                        .id_salt("ranges_scroll")
                        .max_height(115.0)
                        .show(ui, |ui| {
                            for row in &mut self.range_rows {
                                ui.horizontal(|ui| {
                                    ui.checkbox(&mut row.checked, &row.label);
                                    if let Some(ref ru) = row.existing_ru {
                                        ui.label(
                                            RichText::new(format!(
                                                "[ГОТОВО: {}]",
                                                Path::new(ru).file_name().and_then(|n| n.to_str()).unwrap_or("RU.mkv")
                                            ))
                                            .color(ok_col)
                                            .small(),
                                        );
                                    }
                                });
                            }
                        });
                }

                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    ui.label("Свой интервал (необязательно):");
                    ui.add(egui::TextEdit::singleline(&mut self.custom_start).desired_width(82.0).hint_text("00:00:00"));
                    ui.label("-");
                    ui.add(egui::TextEdit::singleline(&mut self.custom_end).desired_width(82.0).hint_text("end"));
                    if !self.custom_start.is_empty() || !self.custom_end.is_empty() {
                        if ui.button("Сбросить").clicked() {
                            self.custom_start.clear();
                            self.custom_end.clear();
                        }
                    }
                });
            });

        ui.add_space(6.0);
        egui::Frame::NONE
            .fill(self.palette.card)
            .stroke(Stroke::new(1.0_f32, self.palette.card_border))
            .corner_radius(CornerRadius::same(7))
            .inner_margin(10.0)
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.label("Качество:");
                    let avail_q: Vec<(u32, String)> = match self.probe_result {
                        Some(ref pr) if !pr.qualities.is_empty() => {
                            pr.qualities.iter().map(|q| (q.height, q.label.clone())).collect()
                        }
                        _ => vec![
                            (2160, "2160p".to_string()),
                            (1440, "1440p".to_string()),
                            (1080, "1080p".to_string()),
                            (720, "720p".to_string()),
                            (480, "480p".to_string()),
                        ],
                    };
                    let sel_lbl = avail_q
                        .iter()
                        .find(|(h, _)| *h == self.selected_quality)
                        .map(|(_, l)| l.clone())
                        .unwrap_or_else(|| format!("{}p", self.selected_quality));
                    egui::ComboBox::from_id_salt("quality_cb")
                        .selected_text(sel_lbl)
                        .show_ui(ui, |ui| {
                            for (h, lbl) in avail_q {
                                ui.selectable_value(&mut self.selected_quality, h, lbl);
                            }
                        });
                    ui.add_space(8.0);
                    ui.label("Маршрут:");
                    egui::ComboBox::from_id_salt("route_cb")
                        .width(74.0)
                        .selected_text(&self.cfg.route_mode)
                        .show_ui(ui, |ui| {
                            for rm in ["auto", "proxy", "direct"] {
                                ui.selectable_value(&mut self.cfg.route_mode, rm.to_string(), rm);
                            }
                        });
                    ui.add_space(8.0);
                    ui.label("Потоки:");
                    ui.add(egui::DragValue::new(&mut self.cfg.workers).range(1..=18));
                    ui.add_space(8.0);
                    ui.label("Нарезка:").on_hover_text(CHUNK_TOOLTIP);
                    let chunk_resp = ui
                        .add(
                            egui::TextEdit::singleline(&mut self.chunk_input)
                                .desired_width(68.0)
                                .hint_text("4 ч"),
                        )
                        .on_hover_text(CHUNK_TOOLTIP);
                    let commit_chunk = chunk_resp.lost_focus()
                        || (chunk_resp.has_focus()
                            && ui.input(|i| i.key_pressed(egui::Key::Enter)));
                    if commit_chunk {
                        match parse_chunk_input(&self.chunk_input) {
                            Ok(sec) => {
                                self.cfg.cloud_chunk_sec = sec;
                                self.chunk_input = format_chunk_human(sec);
                                self.chunk_input_err = None;
                            }
                            Err(err) => {
                                self.chunk_input_err = Some(err);
                            }
                        }
                    }
                    let cur_preset = CHUNK_PRESETS
                        .iter()
                        .find(|(s, _)| *s == self.cfg.cloud_chunk_sec)
                        .map(|(_, l)| *l)
                        .unwrap_or("Свое");
                    egui::ComboBox::from_id_salt("chunk_cb")
                        .width(106.0)
                        .selected_text(cur_preset)
                        .show_ui(ui, |ui| {
                            for &(cs, lbl) in CHUNK_PRESETS {
                                if ui
                                    .selectable_value(&mut self.cfg.cloud_chunk_sec, cs, lbl)
                                    .clicked()
                                {
                                    self.chunk_input = format_chunk_human(cs);
                                    self.chunk_input_err = None;
                                }
                            }
                        })
                        .response
                        .on_hover_text(CHUNK_TOOLTIP);
                    ui.add_space(8.0);
                    ui.label("Языки:");
                    ui.add(egui::TextEdit::singleline(&mut self.cfg.source_lang).desired_width(34.0));
                    ui.label("->");
                    ui.add(egui::TextEdit::singleline(&mut self.cfg.target_lang).desired_width(34.0));
                });
                if let Some(ref err) = self.chunk_input_err {
                    ui.colored_label(Color32::from_rgb(239, 68, 68), format!("Нарезка: {err}"));
                }

                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.label("Папка сохранения:");
                    ui.add(egui::TextEdit::singleline(&mut self.cfg.downloads_dir).desired_width(370.0));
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
                            .desired_width(210.0),
                    );
                    ui.checkbox(&mut self.show_token, "Показать");
                    if ui.button("Получить токен (OAuth)").clicked() {
                        self.start_oauth_pkce();
                    }
                });

                // YouTube cookies panel
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.label("YouTube cookies:");
                    egui::ComboBox::from_id_salt("cookies_mode_cb")
                        .width(96.0)
                        .selected_text(&self.cfg.yt_cookies_mode)
                        .show_ui(ui, |ui| {
                            for m in ["auto", "none", "file", "browser"] {
                                ui.selectable_value(&mut self.cfg.yt_cookies_mode, m.to_string(), m);
                            }
                        });
                    if self.cfg.yt_cookies_mode == "browser" || self.cfg.yt_cookies_mode == "auto" {
                        ui.label("Браузер:");
                        egui::ComboBox::from_id_salt("cookies_br_cb")
                            .width(96.0)
                            .selected_text(if self.cfg.yt_cookies_browser.is_empty() {
                                "(нет)"
                            } else {
                                &self.cfg.yt_cookies_browser
                            })
                            .show_ui(ui, |ui| {
                                ui.selectable_value(&mut self.cfg.yt_cookies_browser, String::new(), "(нет)");
                                for br in ["firefox", "chrome", "edge", "brave", "opera", "vivaldi"] {
                                    ui.selectable_value(&mut self.cfg.yt_cookies_browser, br.to_string(), br);
                                }
                            });
                    }
                    if self.cfg.yt_cookies_mode == "file" || self.cfg.yt_cookies_mode == "auto" {
                        ui.add(egui::TextEdit::singleline(&mut self.cfg.yt_cookies_file).desired_width(140.0));
                        if ui.button("Выбрать...").clicked() {
                            if let Some(fp) = rfd::FileDialog::new().add_filter("Cookies", &["txt"]).pick_file() {
                                self.cfg.yt_cookies_file = fp.to_string_lossy().to_string();
                            }
                        }
                    }
                    if ui.button("?").clicked() {
                        self.cookies_help_open = !self.cookies_help_open;
                    }
                });
                if self.cookies_help_open {
                    ui.label(
                        RichText::new(
                            "Совет: для YouTube лучше использовать отдельный cookies.txt, экспортированный из инкогнито/технического аккаунта, чтобы избежать блокировок и ротации сессий.",
                        )
                        .color(self.palette.warn_text)
                        .small(),
                    );
                }

                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    ui.checkbox(&mut self.auto_merge, "Склеить части после озвучки");
                    ui.checkbox(&mut self.download_only, "Только скачать (без озвучки)");
                    ui.checkbox(&mut self.cfg.direct_raw_mode, "O2 direct_raw (экономия диска)");
                    ui.checkbox(&mut self.delete_orig, "Удалять исходник после _RU.mkv");
                });
                ui.horizontal(|ui| {
                    if ui.button("Сохранить настройки").clicked() {
                        if self.persist_config() {
                            self.push_log("[OK] Настройки сохранены в config.json".to_string());
                        }
                        self.refresh_diagnostics();
                    }
                    ui.label(
                        RichText::new(format!("Cookies: {}", self.diag.yt_cookies_label))
                            .color(self.palette.text_muted)
                            .small(),
                    );
                });
            });

        ui.add_space(6.0);
        ui.horizontal(|ui| {
            let btn_lbl = if self.download_only {
                "Скачать и нарезать"
            } else {
                "Скачать и озвучить"
            };
            let start_btn = egui::Button::new(RichText::new(btn_lbl).color(Color32::WHITE).strong())
                .min_size(Vec2::new(190.0, 34.0))
                .fill(self.palette.accent);
            if ui.add_enabled(!self.busy, start_btn).clicked() {
                self.start_auto_run();
            }
            if ui.add_enabled(self.busy, egui::Button::new("Отмена").min_size(Vec2::new(96.0, 34.0))).clicked() {
                self.cancel_flag.store(true, Ordering::Relaxed);
                self.push_log("[WARN] Отправка сигнала отмены...");
            }
            if let Some(last) = self.last_output_path.clone() {
                if ui.button("Открыть в VLC").clicked() {
                    self.open_in_vlc(Path::new(&last));
                }
                if ui.button("Показать папку").clicked() {
                    let p = Path::new(&last);
                    open_in_os(p.parent().unwrap_or(p));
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
            let local_in = self.local_file_input.clone();
            let card_bg = self.palette.card;
            let card_br = self.palette.card_border;
            egui::Frame::NONE
                .fill(card_bg)
                .stroke(Stroke::new(1.0_f32, card_br))
                .corner_radius(CornerRadius::same(7))
                .inner_margin(10.0)
                .show(ui, |ui| {
                    ui.label(RichText::new("1. Нарезка локального видео под Яндекс (prep-local)").strong());
                    ui.horizontal(|ui| {
                        ui.add(egui::TextEdit::singleline(&mut self.local_file_input).desired_width(420.0));
                        if ui.button("Выбрать видео...").clicked() {
                            if let Some(fp) = rfd::FileDialog::new()
                                .add_filter("Видео", &["mkv", "mp4", "webm", "mov"])
                                .pick_file()
                            {
                                self.local_file_input = fp.to_string_lossy().to_string();
                            }
                        }
                        if ui.add_enabled(!self.busy && !local_in.trim().is_empty(), egui::Button::new("Нарезать заглушки")).clicked() {
                            let rt = resolve_runtime(&self.base, &self.cfg);
                            let f = PathBuf::from(local_in.trim());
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
            // 2. Dub workdir (multi-row manual URLs & MP3 with clear)
            egui::Frame::NONE
                .fill(card_bg)
                .stroke(Stroke::new(1.0_f32, card_br))
                .corner_radius(CornerRadius::same(7))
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
                        if ui.button("Выбрать MP3...").clicked() {
                            if let Some(files) = rfd::FileDialog::new().add_filter("MP3", &["mp3"]).pick_files() {
                                self.dub_local_mp3s = files.into_iter().map(|p| p.to_string_lossy().to_string()).collect();
                            }
                        }
                        if !self.dub_local_mp3s.is_empty() {
                            ui.label(format!("MP3: {}", self.dub_local_mp3s.len()));
                            if ui.button("Сбросить MP3").clicked() {
                                self.dub_local_mp3s.clear();
                            }
                        }
                    });
                    if !self.dub_local_mp3s.is_empty() {
                        for (idx, mp) in self.dub_local_mp3s.iter().enumerate() {
                            ui.label(RichText::new(format!("  #{}: {mp}", idx + 1)).small());
                        }
                    } else if !self.dub_auto_upload {
                        ui.label(RichText::new("Прямые URL заглушек (по одной строке на чанк):").small());
                        let can_remove = self.dub_manual_urls.len() > 1;
                        let mut remove_idx = None;
                        for (idx, u) in self.dub_manual_urls.iter_mut().enumerate() {
                            ui.horizontal(|ui| {
                                ui.label(format!("#{}:", idx + 1));
                                ui.add(egui::TextEdit::singleline(u).desired_width(440.0).hint_text("https://.../dub_src_01.mp4"));
                                if can_remove && ui.button("x").clicked() {
                                    remove_idx = Some(idx);
                                }
                            });
                        }
                        if let Some(ri) = remove_idx {
                            self.dub_manual_urls.remove(ri);
                        }
                        if ui.button("+ Добавить строку URL").clicked() {
                            self.dub_manual_urls.push(String::new());
                        }
                    }
                    if ui.add_enabled(!self.busy && !self.dub_workdir_input.trim().is_empty(), egui::Button::new("Озвучить и собрать _RU.mkv")).clicked() {
                        let rt = resolve_runtime(&self.base, &self.cfg);
                        let wd = PathBuf::from(self.dub_workdir_input.trim());
                        let urls: Option<Vec<String>> = if self.dub_auto_upload || !self.dub_local_mp3s.is_empty() {
                            None
                        } else {
                            let rows: Vec<String> = self
                                .dub_manual_urls
                                .iter()
                                .map(|s| s.trim().to_string())
                                .filter(|s| !s.is_empty())
                                .collect();
                            Some(rows)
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
                            let out = dub_workdir(&rt, &wd, &opts, &sink, 0.0, 100.0, "", Some(cancel)).await?;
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
                .fill(card_bg)
                .stroke(Stroke::new(1.0_f32, card_br))
                .corner_radius(CornerRadius::same(7))
                .inner_margin(10.0)
                .show(ui, |ui| {
                    ui.label(RichText::new("3. Склейка нескольких MKV или создание VLC-плейлиста (.xspf)").strong());
                    ui.horizontal(|ui| {
                        if ui.button("Добавить MKV...").clicked() {
                            if let Some(files) = rfd::FileDialog::new().add_filter("MKV", &["mkv"]).pick_files() {
                                for fp in files {
                                    self.merge_inputs.push(fp.to_string_lossy().to_string());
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
                    for (idx, fp) in self.merge_inputs.iter().enumerate() {
                        ui.label(RichText::new(format!("  #{}: {fp}", idx + 1)).small());
                    }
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
            // 4. Utilities
            egui::Frame::NONE
                .fill(card_bg)
                .stroke(Stroke::new(1.0_f32, card_br))
                .corner_radius(CornerRadius::same(7))
                .inner_margin(10.0)
                .show(ui, |ui| {
                    ui.label(RichText::new("4. Внешние утилиты (автоустановка в bin/)").strong());
                    ui.horizontal(|ui| {
                        if ui.add_enabled(!self.busy, egui::Button::new("Обновить vot-cli")).clicked() {
                            self.start_setup("vot", true);
                        }
                        if ui.add_enabled(!self.busy, egui::Button::new("Обновить yt-dlp")).clicked() {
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

    fn render_modals(&mut self, ctx: &egui::Context) {
        // Yandex OAuth PKCE modal
        let mut close_oauth = false;
        let mut do_submit = false;
        if let Some(ref mut m) = self.oauth_modal {
            egui::Window::new("Вход через Яндекс ID (OAuth PKCE)")
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                .show(ctx, |ui| {
                    ui.label("Браузер открыл страницу Яндекс OAuth.");
                    ui.label("Нажмите 'Разрешить' и вставьте код подтверждения (или полную ссылку):");
                    ui.add_space(4.0);
                    ui.add(egui::TextEdit::singleline(&mut m.code_input).desired_width(360.0));
                    if let Some(ref err) = m.error {
                        ui.label(RichText::new(err).color(Color32::from_rgb(220, 60, 60)).small());
                    }
                    ui.add_space(6.0);
                    ui.horizontal(|ui| {
                        if ui.add_enabled(!m.exchanging, egui::Button::new("Подтвердить")).clicked() {
                            do_submit = true;
                        }
                        if ui.button("Отмена").clicked() {
                            close_oauth = true;
                        }
                    });
                });
        }
        if do_submit {
            self.submit_oauth_code();
        }
        if close_oauth {
            self.oauth_modal = None;
            self.oauth_next_req_id = self.oauth_next_req_id.wrapping_add(1);
        }

        // Cleanup source parts confirmation
        if self.confirm_cleanup_parts {
            let mut do_del = false;
            let mut cancel_del = false;
            egui::Window::new("Удалить исходные части?")
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                .show(ctx, |ui| {
                    ui.label("Удалить отдельные файлы частей (_RU.mkv), перечисленные в баннере склейки?");
                    ui.horizontal(|ui| {
                        if ui.button("Удалить").clicked() {
                            do_del = true;
                        }
                        if ui.button("Отмена").clicked() {
                            cancel_del = true;
                        }
                    });
                });
            if do_del {
                if let Some(ref mr) = self.merge_ready {
                    let mut n_del = 0usize;
                    for p in &mr.parts {
                        if fs::remove_file(p).is_ok() {
                            n_del += 1;
                        }
                    }
                    self.push_log(format!("[Cleanup] Удалено файлов частей: {n_del}"));
                }
                self.merge_ready = None;
                self.confirm_cleanup_parts = false;
            } else if cancel_del {
                self.confirm_cleanup_parts = false;
            }
        }

        // Close confirmation while busy
        if self.confirm_close_modal {
            egui::Window::new("Операция еще выполняется")
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                .show(ctx, |ui| {
                    ui.label("Остановить текущую задачу и закрыть StreamDub?");
                    ui.horizontal(|ui| {
                        if ui.button("Остановить и выйти").clicked() {
                            self.cancel_flag.store(true, Ordering::Relaxed);
                            self.allow_close = true;
                            self.confirm_close_modal = false;
                            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                        }
                        if ui.button("Остаться").clicked() {
                            self.confirm_close_modal = false;
                        }
                    });
                });
        }
    }
}

fn urlencoding_simple(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

impl eframe::App for StreamDubGui {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.drain_events();
        if self.busy {
            ctx.request_repaint_after(Duration::from_millis(80));
        }
        if ctx.input(|i| i.viewport().close_requested()) && self.busy && !self.allow_close {
            ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
            self.confirm_close_modal = true;
        }

        egui::CentralPanel::default().show(ctx, |ui| {
            self.render_header(ui, ctx);
            ui.separator();
            ui.horizontal(|ui| {
                ui.selectable_value(&mut self.tab, ActiveTab::Wizard, "1. Мастер (Авто)");
                ui.selectable_value(
                    &mut self.tab,
                    ActiveTab::ManualAndTools,
                    "2. Ручной режим, склейка и утилиты",
                );
            });
            ui.separator();

            match self.tab {
                ActiveTab::Wizard => self.render_wizard_tab(ui),
                ActiveTab::ManualAndTools => self.render_manual_tab(ui),
            }

            ui.add_space(6.0);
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
            ui.horizontal(|ui| {
                ui.label(
                    RichText::new("Журнал выполнения (можно выделять и копировать):")
                        .color(self.palette.text_muted)
                        .small(),
                );
                if ui.button("Копировать").clicked() {
                    ctx.copy_text(self.log_text_cache.clone());
                }
                if ui.button("Очистить").clicked() {
                    self.log_lines.clear();
                    self.log_text_cache.clear();
                }
            });
            let log_h = ui.available_height().max(95.0);
            egui::ScrollArea::vertical()
                .id_salt("log_scroll")
                .stick_to_bottom(true)
                .max_height(log_h)
                .show(ui, |ui| {
                    let mut view_ref = self.log_text_cache.as_str();
                    ui.add(
                        egui::TextEdit::multiline(&mut view_ref)
                            .font(egui::TextStyle::Monospace)
                            .desired_width(f32::INFINITY)
                            .desired_rows(6),
                    );
                });
        });

        self.render_modals(ctx);
    }
}

fn parse_oauth_code_input(raw_input: &str, expected_state: &str) -> Result<String, String> {
    let raw = raw_input.trim();
    if raw.is_empty() {
        return Err("Вставьте код подтверждения с экрана Яндекса.".to_string());
    }
    if raw.contains("://") || raw.contains('?') || raw.contains("code=") || raw.contains("state=") {
        let parsed = if raw.contains("://") {
            Url::parse(raw)
        } else if raw.starts_with('?') {
            Url::parse(&format!("http://localhost/{raw}"))
        } else {
            Url::parse(&format!("http://localhost/?{raw}"))
        };
        let u = parsed.map_err(|_| "Не удалось разобрать ссылку OAuth.".to_string())?;
        let mut got_code: Option<String> = None;
        let mut got_state: Option<String> = None;
        for (k, v) in u.query_pairs() {
            if k == "state" {
                got_state = Some(v.into_owned());
            } else if k == "code" {
                got_code = Some(v.into_owned());
            }
        }
        if !expected_state.is_empty() {
            match got_state.as_deref() {
                None => return Err("В ссылке OAuth отсутствует параметр state.".to_string()),
                Some(st) if st != expected_state => {
                    return Err("Несоответствие параметра state в ссылке OAuth.".to_string());
                }
                Some(_) => {}
            }
        }
        return got_code
            .map(|c| c.trim().to_string())
            .filter(|c| !c.is_empty())
            .ok_or_else(|| "Не удалось извлечь код подтверждения.".to_string());
    }
    if raw.chars().any(|c| c.is_whitespace()) {
        return Err("Неверный формат кода подтверждения.".to_string());
    }
    Ok(raw.to_string())
}

pub fn run_gui() -> eframe::Result<()> {
    let mut vp = egui::ViewportBuilder::default()
        .with_inner_size([960.0, 780.0])
        .with_min_inner_size([780.0, 600.0])
        .with_title("StreamDub v2.0");
    if let Some(icon) = load_app_icon() {
        vp = vp.with_icon(icon);
    }
    let options = eframe::NativeOptions {
        viewport: vp,
        ..Default::default()
    };
    eframe::run_native(
        "StreamDub",
        options,
        Box::new(|cc| Ok(Box::new(StreamDubGui::new(cc)))),
    )
}

#[cfg(test)]
mod tests {
    use super::{format_chunk_human, parse_chunk_input, parse_oauth_code_input};

    #[test]
    fn oauth_callback_enforces_state_and_parses_variants() {
        assert_eq!(
            parse_oauth_code_input("https://oauth.yandex.ru/verification_code?code=12345&state=abc", "abc").unwrap(),
            "12345"
        );
        assert!(parse_oauth_code_input("https://oauth.yandex.ru/verification_code?code=12345", "abc").is_err());
        assert!(parse_oauth_code_input("https://oauth.yandex.ru/verification_code?code=12345&state=wrong", "abc").is_err());
        assert_eq!(parse_oauth_code_input("code=xyz&state=abc", "abc").unwrap(), "xyz");
        assert!(parse_oauth_code_input("code=xyz", "abc").is_err());
        assert_eq!(parse_oauth_code_input("?code=q1&state=s1", "s1").unwrap(), "q1");
        assert_eq!(parse_oauth_code_input("7654321", "abc").unwrap(), "7654321");
        assert!(parse_oauth_code_input("   ", "abc").is_err());
        assert!(parse_oauth_code_input("bad code", "abc").is_err());
    }

    #[test]
    fn chunk_duration_format_and_parse_work() {
        assert_eq!(format_chunk_human(1800), "30 мин");
        assert_eq!(format_chunk_human(3600), "1 ч");
        assert_eq!(format_chunk_human(5400), "1 ч 30 м");
        assert_eq!(format_chunk_human(14400), "4 ч");
        assert_eq!(format_chunk_human(95), "95 с");

        assert_eq!(parse_chunk_input("90").unwrap(), 5400);
        assert_eq!(parse_chunk_input("90м").unwrap(), 5400);
        assert_eq!(parse_chunk_input("45 мин").unwrap(), 2700);
        assert_eq!(parse_chunk_input("1.5ч").unwrap(), 5400);
        assert_eq!(parse_chunk_input("1,5 ч").unwrap(), 5400);
        assert_eq!(parse_chunk_input("1 ч 30 м").unwrap(), 5400);
        assert_eq!(parse_chunk_input("1:30").unwrap(), 5400);
        assert_eq!(parse_chunk_input("1:30:00").unwrap(), 5400);
        assert_eq!(parse_chunk_input("3600с").unwrap(), 3600);
        assert_eq!(parse_chunk_input("2h").unwrap(), 7200);
        assert_eq!(parse_chunk_input("4 ч").unwrap(), 14400);

        assert!(parse_chunk_input("").is_err());
        assert!(parse_chunk_input("0").is_err());
        assert!(parse_chunk_input("241").is_err());
        assert!(parse_chunk_input("15000с").is_err());
        assert!(parse_chunk_input("5ч").is_err());
        assert!(parse_chunk_input("abc").is_err());
        assert!(parse_chunk_input("1:75").is_err());
    }
}
