from __future__ import annotations

import base64
import hashlib
import json
import os
import queue
import secrets
import shutil
import signal
import subprocess
import sys
import threading
import time
import tkinter as tk
import traceback
import urllib.parse
import urllib.request
import uuid
import webbrowser
from pathlib import Path
from tkinter import filedialog, messagebox, scrolledtext, simpledialog, ttk

from portable_env import (
    BASE_DIR,
    CONFIG_PATH,
    collect_diagnostics,
    format_diagnostics_text,
    load_raw_config,
    resolve_downloads_dir,
    resolve_python_console,
    resolve_runtime_config,
    resolve_vlc,
    resolve_yt_cookies_args,
    update_raw_config,
)

ENGINE_PATH = BASE_DIR / "stream_dub.py"
STARTUP_LOG_PATH = BASE_DIR / "_startup.log"
RUN_LOG_PATH = BASE_DIR / "last_run.log"


def _redact_args_for_log(args: list[str]) -> str:
    """Redact sensitive tokens from CLI argument list before writing log lines."""
    masked: list[str] = []
    hide_next = False
    for a in args:
        if hide_next:
            masked.append("[REDACTED]")
            hide_next = False
            continue
        if a in ("--token", "--api-token"):
            masked.append(a)
            hide_next = True
        elif a.startswith(("--token=", "--api-token=")):
            key = a.split("=", 1)[0]
            masked.append(f"{key}=[REDACTED]")
        else:
            masked.append(a)
    return " ".join(masked)


def _platform_fonts() -> tuple[str, str]:
    """Return (ui_font, mono_font) suitable for the current operating system."""
    if os.name == "nt":
        return ("Segoe UI", "Consolas")
    if sys.platform == "darwin":
        return ("SF Pro Text", "Menlo")
    return ("DejaVu Sans", "DejaVu Sans Mono")


def _open_in_os(path: Path) -> None:
    """Open a file or folder in the platform default file manager or handler."""
    if os.name == "nt":
        os.startfile(str(path))  # type: ignore[attr-defined]
    elif sys.platform == "darwin":
        subprocess.Popen(["open", str(path)])
    else:
        subprocess.Popen(["xdg-open", str(path)])


def _kill_process_tree(proc: subprocess.Popen | None) -> None:
    """Terminate parent engine process and all descendant subprocesses on Windows/POSIX."""
    if proc is None or proc.poll() is not None:
        return
    if os.name == "nt":
        try:
            proc.terminate()
        except Exception:
            pass
        try:
            flags = subprocess.CREATE_NO_WINDOW if hasattr(subprocess, "CREATE_NO_WINDOW") else 0
            subprocess.run(
                ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                capture_output=True,
                timeout=3,
                creationflags=flags,
            )
        except Exception:
            pass
    else:
        try:
            pgid = os.getpgid(proc.pid)
            os.killpg(pgid, signal.SIGTERM)
            try:
                proc.wait(timeout=1.5)
            except subprocess.TimeoutExpired:
                os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.terminate()
            except Exception:
                pass
    if proc.poll() is None:
        try:
            proc.kill()
        except Exception:
            pass
    try:
        if proc.stdout is not None:
            proc.stdout.close()
    except Exception:
        pass


def _trace_startup(msg: str, reset: bool = False) -> None:
    try:
        line = f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}\n"
        if reset:
            STARTUP_LOG_PATH.write_text(line, encoding="utf-8")
        else:
            with STARTUP_LOG_PATH.open("a", encoding="utf-8") as f:
                f.write(line)
    except Exception:
        pass


class StreamDubApp:
    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.raw_cfg = load_raw_config()
        self.cfg = dict(self.raw_cfg)
        self.proc: subprocess.Popen | None = None
        self.log_queue: queue.Queue[str] = queue.Queue()
        self.closing = False
        self.last_ready_mkv: Path | None = None
        self.probe_data: dict | None = None
        self.probed_source: str = ""
        self.probed_downloads_dir: str = ""
        self._probe_req_source: str = ""
        self.merge_ready_data: dict | None = None
        self._pending_merge_cleanup: dict | None = None
        self.range_vars: list[tuple[dict, tk.BooleanVar]] = []
        self.manual_entries: list[tuple[dict, ttk.Entry]] = []
        self._loaded_manual_workdir: str = ""
        self.stage_indeterminate = False
        self.bg_indeterminate = False
        self._bg_visible = False
        self._spawn_lock = threading.Lock()
        self._is_busy_state = False
        self._stop_requested = False
        self._disk_timer_id = None

        self.root.title("StreamDub - Скачивание YouTube 2K/4K и авто-озвучка RU (VLC)")
        self.root.geometry("980x855")
        self.root.minsize(860, 720)

        self._setup_style()
        self._build_ui()

        self.root.update_idletasks()
        self.root.deiconify()
        self.root.lift()
        self.root.attributes("-topmost", True)
        self.root.after(250, self._clear_topmost)

        self.root.after(50, self._preload_latest)
        self.root.after(100, self._refresh_disk_label)
        self.root.after(150, self._start_async_env_check)
        self.root.after(100, self._poll_logs)
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)

    def _clear_topmost(self) -> None:
        if self.closing:
            return
        try:
            self.root.attributes("-topmost", False)
        except tk.TclError:
            pass

    def _default_downloads_dir(self) -> Path:
        return (BASE_DIR / "downloads").resolve()

    def _validate_downloads_dir_text(self, raw_text: str) -> Path:
        text = str(raw_text or "").strip()
        if not text or text.lower() == "auto":
            return self._default_downloads_dir()
        expanded = os.path.expanduser(os.path.expandvars(text))
        p = Path(expanded)
        if not p.is_absolute():
            return (BASE_DIR / p).resolve()
        try:
            anchor_ok = bool(p.anchor) and Path(p.anchor).exists()
        except OSError:
            anchor_ok = False
        if not anchor_ok:
            raise ValueError(f"Диск или корень пути сохранения недоступен: {text}")
        target = Path(os.path.abspath(str(p)))
        if target.exists() and not target.is_dir():
            raise ValueError(f"Указанный путь является файлом, а не папкой: {target}")
        return target

    def _downloads_dir_storage_value(self, target: Path) -> str:
        default_dir = self._default_downloads_dir()
        try:
            if target.resolve() == default_dir:
                return "downloads"
        except OSError:
            if os.path.normcase(os.path.abspath(str(target))) == os.path.normcase(str(default_dir)):
                return "downloads"
        return str(target)

    def _downloads_dir(self) -> Path:
        val = str(self.cfg.get("downloads_dir") or "").strip()
        if val:
            try:
                return self._validate_downloads_dir_text(val)
            except ValueError:
                pass
        return resolve_downloads_dir(self.raw_cfg)

    def _apply_downloads_dir(self, raw_text: str, persist: bool = True, log_msg: bool = True, strict: bool = False) -> Path | None:
        prev_dir = self._downloads_dir()
        try:
            target = self._validate_downloads_dir_text(raw_text)
        except ValueError as exc:
            if hasattr(self, "wiz_downloads_dir"):
                self.wiz_downloads_dir.set(str(prev_dir))
            if strict:
                messagebox.showerror("StreamDub", str(exc))
            else:
                self._log(f"[Warn] Некорректная папка сохранения ({exc}) - возвращено прежнее значение.")
            return None

        norm_target = str(target)
        changed = os.path.normcase(norm_target) != os.path.normcase(str(prev_dir))
        prev_merge_default = str(prev_dir / "full_stream_RU.mkv")
        if hasattr(self, "wiz_downloads_dir"):
            self.wiz_downloads_dir.set(norm_target)
        self.cfg["downloads_dir"] = norm_target

        stored = self._downloads_dir_storage_value(target)
        if persist and (stored != str(self.raw_cfg.get("downloads_dir") or "").strip() or changed):
            self.raw_cfg = update_raw_config({"downloads_dir": stored})
            self.cfg["downloads_dir"] = norm_target

        if hasattr(self, "merge_out"):
            cur_merge = self.merge_out.get().strip()
            if not cur_merge or os.path.normcase(cur_merge) == os.path.normcase(prev_merge_default):
                self.merge_out.set(str(target / "full_stream_RU.mkv"))

        if changed:
            self._update_disk_label_now()
            if log_msg:
                self._log(f"[OutDir] Папка сохранения: {norm_target}")
        return target

    def _browse_downloads_dir(self) -> None:
        cur_txt = self.wiz_downloads_dir.get().strip() if hasattr(self, "wiz_downloads_dir") else ""
        d = filedialog.askdirectory(initialdir=str(self._default_browse_dir(cur_txt)))
        if d:
            self._apply_downloads_dir(d, persist=True, log_msg=True, strict=True)

    def _reset_downloads_dir(self) -> None:
        self._apply_downloads_dir("downloads", persist=True, log_msg=True, strict=True)

    def _sync_downloads_dir_if_changed(self, strict: bool = True) -> Path | None:
        if not hasattr(self, "wiz_downloads_dir"):
            return self._downloads_dir()
        return self._apply_downloads_dir(self.wiz_downloads_dir.get(), persist=True, log_msg=False, strict=strict)

    def _default_browse_dir(self, preferred: str = "") -> Path:
        if preferred:
            try:
                p = Path(preferred)
                if p.is_dir():
                    return p
            except OSError:
                pass
        dl = self._downloads_dir()
        try:
            if dl.is_dir():
                return dl
        except OSError:
            pass
        return BASE_DIR

    def _setup_style(self) -> None:
        bg = "#141821"
        panel = "#1e2330"
        card = "#252b3b"
        field = "#2b3245"
        fg = "#eef2f8"
        muted = "#9aa5bc"
        accent = "#3b82f6"

        self.colors = {"bg": bg, "panel": panel, "card": card, "field": field, "fg": fg, "muted": muted, "accent": accent}
        self.root.configure(bg=bg)

        style = ttk.Style()
        style.theme_use("clam")
        ui_font, _ = _platform_fonts()
        style.configure(".", background=panel, foreground=fg, font=(ui_font, 10))
        style.configure("TFrame", background=panel)
        style.configure("Bg.TFrame", background=bg)
        style.configure("Card.TFrame", background=card)
        style.configure("TLabel", background=panel, foreground=fg)
        style.configure("Card.TLabel", background=card, foreground=fg)
        style.configure("Muted.TLabel", background=panel, foreground=muted, font=(ui_font, 9))
        style.configure("CardMuted.TLabel", background=card, foreground=muted, font=(ui_font, 9))
        style.configure("Header.TLabel", background=bg, foreground=fg, font=(ui_font, 12, "bold"))
        style.configure("Sec.TLabel", background=panel, foreground="#93c5fd", font=(ui_font, 10, "bold"))
        style.configure("Disk.TLabel", background=bg, foreground="#6ee7b7", font=(ui_font, 10, "bold"))
        style.configure("TNotebook", background=bg, borderwidth=0)
        style.configure("TNotebook.Tab", background="#222836", foreground=muted, padding=(14, 7), font=(ui_font, 10, "bold"))
        style.map("TNotebook.Tab", background=[("selected", panel)], foreground=[("selected", fg)])
        style.configure("TButton", background="#31394c", foreground=fg, padding=(10, 5), borderwidth=0)
        style.map("TButton", background=[("active", "#3e4860")])
        style.configure("Accent.TButton", background=accent, foreground="#ffffff", padding=(14, 7), font=(ui_font, 10, "bold"))
        style.map("Accent.TButton", background=[("active", "#2563eb")])
        style.configure("Danger.TButton", background="#b91c1c", foreground="#ffffff", padding=(10, 6))
        style.map("Danger.TButton", background=[("active", "#dc2626")])
        style.configure("TCheckbutton", background=panel, foreground=fg)
        style.map("TCheckbutton", background=[("active", panel)])
        style.configure("Card.TCheckbutton", background=card, foreground=fg)
        style.map("Card.TCheckbutton", background=[("active", card)])
        style.configure("TRadiobutton", background=panel, foreground=fg)
        style.map("TRadiobutton", background=[("active", panel)])
        style.configure("TEntry", fieldbackground=field, foreground=fg, insertcolor=fg, bordercolor="#394154")
        style.configure("TCombobox", fieldbackground=field, foreground=fg, background=field, bordercolor="#394154")
        style.map("TCombobox", fieldbackground=[("readonly", field)], selectbackground=[("readonly", field)], selectforeground=[("readonly", fg)])
        style.configure("Blue.Horizontal.TProgressbar", troughcolor="#0f1218", background=accent, bordercolor="#2a3142", lightcolor=accent, darkcolor=accent)
        style.configure("Green.Horizontal.TProgressbar", troughcolor="#0f1218", background="#10b981", bordercolor="#2a3142", lightcolor="#10b981", darkcolor="#10b981")
        style.configure("Violet.Horizontal.TProgressbar", troughcolor="#0f1218", background="#8b5cf6", bordercolor="#2a3142", lightcolor="#8b5cf6", darkcolor="#8b5cf6")

    def _build_ui(self) -> None:
        top = ttk.Frame(self.root, style="Bg.TFrame")
        top.pack(fill="x", padx=14, pady=(10, 6))
        ttk.Label(top, text="StreamDub  |  YouTube 2K/4K -> Живые голоса RU (30%/100%) -> MKV", style="Header.TLabel").pack(side="left")
        ttk.Button(top, text="Окружение", command=self._show_env_dialog).pack(side="right", padx=(10, 0))
        self.disk_label = ttk.Label(top, text="Диск: ...", style="Disk.TLabel")
        self.disk_label.pack(side="right")

        self.notebook = ttk.Notebook(self.root)
        self.notebook.pack(fill="x", padx=14, pady=(0, 8))

        self.tab_wizard = ttk.Frame(self.notebook, padding=14)
        self.tab_manual = ttk.Frame(self.notebook, padding=14)
        self.notebook.add(self.tab_wizard, text="1. Мастер (Всё на автомате)")
        self.notebook.add(self.tab_manual, text="2. Ручной режим и склейка MKV")

        self._build_wizard_tab()
        self._build_manual_tab()

        # Shared Progress & Status Bar + Log
        status_wrap = ttk.Frame(self.root, style="Bg.TFrame")
        status_wrap.pack(fill="both", expand=True, padx=14, pady=(0, 12))

        pb_card = ttk.Frame(status_wrap, style="Card.TFrame", padding=10)
        pb_card.pack(fill="x", pady=(0, 8))
        pb_card.columnconfigure(1, weight=1)

        ttk.Label(pb_card, text="Общий прогресс:", style="Card.TLabel").grid(row=0, column=0, sticky="w", padx=(0, 10), pady=2)
        self.pb_overall = ttk.Progressbar(pb_card, style="Green.Horizontal.TProgressbar", maximum=100, value=0)
        self.pb_overall.grid(row=0, column=1, sticky="ew", pady=2)
        self.lbl_overall = ttk.Label(pb_card, text="Готов к работе", style="CardMuted.TLabel", width=50, anchor="e")
        self.lbl_overall.grid(row=0, column=2, sticky="e", padx=(10, 0), pady=2)

        ttk.Label(pb_card, text="Текущий этап:", style="Card.TLabel").grid(row=1, column=0, sticky="w", padx=(0, 10), pady=2)
        self.pb_stage = ttk.Progressbar(pb_card, style="Blue.Horizontal.TProgressbar", maximum=100, value=0)
        self.pb_stage.grid(row=1, column=1, sticky="ew", pady=2)
        self.lbl_stage = ttk.Label(pb_card, text="Ожидание запуска", style="CardMuted.TLabel", width=50, anchor="e")
        self.lbl_stage.grid(row=1, column=2, sticky="e", padx=(10, 0), pady=2)

        self.lbl_bg_title = ttk.Label(pb_card, text="Фон (сборка):", style="CardMuted.TLabel")
        self.lbl_bg_title.grid(row=2, column=0, sticky="w", padx=(0, 10), pady=2)
        self.pb_bg = ttk.Progressbar(pb_card, style="Violet.Horizontal.TProgressbar", maximum=100, value=0)
        self.pb_bg.grid(row=2, column=1, sticky="ew", pady=2)
        self.lbl_bg = ttk.Label(pb_card, text="", style="CardMuted.TLabel", width=50, anchor="e")
        self.lbl_bg.grid(row=2, column=2, sticky="e", padx=(10, 0), pady=2)
        self.lbl_bg_title.grid_remove()
        self.pb_bg.grid_remove()
        self.lbl_bg.grid_remove()

        log_bar = ttk.Frame(status_wrap, style="Bg.TFrame")
        log_bar.pack(fill="x", pady=(0, 4))
        ttk.Label(log_bar, text="Журнал выполнения:", style="Muted.TLabel").pack(side="left")
        self.btn_stop = ttk.Button(log_bar, text="Остановить", style="Danger.TButton", command=self._stop_process, state="disabled")
        self.btn_stop.pack(side="right")
        ttk.Button(log_bar, text="Очистить лог", command=lambda: self.log_box.delete("1.0", "end")).pack(side="right", padx=(0, 8))

        _, mono_font = _platform_fonts()
        self.log_box = scrolledtext.ScrolledText(
            status_wrap,
            height=9,
            bg="#0f1218",
            fg="#d8e1f0",
            insertbackground="#ffffff",
            font=(mono_font, 9),
            relief="flat",
            wrap="word",
        )
        self.log_box.pack(fill="both", expand=True)

    def _build_wizard_tab(self) -> None:
        f = self.tab_wizard
        f.columnconfigure(1, weight=1)

        # Step 1: Source
        ttk.Label(f, text="Шаг 1. Ссылка YouTube или видеофайл:", style="Sec.TLabel").grid(row=0, column=0, columnspan=3, sticky="w", pady=(0, 4))
        self.src_var = tk.StringVar()
        self.src_var.trace_add("write", self._on_src_changed)
        self.ent_src = ttk.Entry(f, textvariable=self.src_var)
        self.ent_src.grid(row=1, column=0, columnspan=2, sticky="ew", padx=(0, 8), pady=2)
        self.ent_src.bind("<Return>", lambda _e: None if self._is_busy_state else self._run_probe())

        src_btns = ttk.Frame(f)
        src_btns.grid(row=1, column=2, sticky="e")
        self.btn_paste_probe = ttk.Button(src_btns, text="Вставить и проверить", command=self._paste_and_probe)
        self.btn_paste_probe.pack(side="left", padx=(0, 4))
        self.btn_pick_file = ttk.Button(src_btns, text="Файл...", command=self._pick_local_and_probe)
        self.btn_pick_file.pack(side="left", padx=(0, 4))
        self.btn_probe = ttk.Button(src_btns, text="Проверить", style="Accent.TButton", command=self._run_probe)
        self.btn_probe.pack(side="left")

        # Probe info card + dynamic choices
        self.info_card = ttk.Frame(f, style="Card.TFrame", padding=10)
        self.info_card.grid(row=2, column=0, columnspan=3, sticky="ew", pady=(10, 8))
        self.info_card.columnconfigure(0, weight=1)

        self.probe_title_lbl = ttk.Label(
            self.info_card,
            text="Вставьте ссылку YouTube (или выберите локальный файл) и нажмите 'Проверить'.",
            style="CardMuted.TLabel",
        )
        self.probe_title_lbl.grid(row=0, column=0, sticky="w")

        self.ranges_frame = ttk.Frame(self.info_card, style="Card.TFrame")
        self.ranges_frame.grid(row=1, column=0, sticky="ew", pady=(6, 0))

        # Custom range override row
        custom_row = ttk.Frame(self.info_card, style="Card.TFrame")
        custom_row.grid(row=2, column=0, sticky="w", pady=(6, 0))
        self.use_custom_range = tk.BooleanVar(value=False)
        self.chk_custom_range = ttk.Checkbutton(custom_row, text="Свой интервал:", variable=self.use_custom_range, style="Card.TCheckbutton")
        self.chk_custom_range.pack(side="left")
        ttk.Label(custom_row, text="От:", style="CardMuted.TLabel").pack(side="left", padx=(8, 4))
        self.custom_start = tk.StringVar(value="00:00:00")
        ttk.Entry(custom_row, textvariable=self.custom_start, width=9).pack(side="left")
        ttk.Label(custom_row, text="До:", style="CardMuted.TLabel").pack(side="left", padx=(8, 4))
        self.custom_end = tk.StringVar(value="end")
        ttk.Entry(custom_row, textvariable=self.custom_end, width=9).pack(side="left")

        # Inline merge readiness banner (shown via _update_merge_banner when >=2 finished parts found)
        self.merge_banner = ttk.Frame(self.info_card, style="Card.TFrame")
        self.merge_banner_lbl = ttk.Label(self.merge_banner, text="", style="Card.TLabel")
        self.merge_banner_lbl.pack(side="left")
        self.btn_merge_now = ttk.Button(
            self.merge_banner,
            text="Объединить все части в 1 MKV",
            style="Accent.TButton",
            command=self._trigger_banner_merge,
        )
        self.btn_merge_now.pack(side="right", padx=(10, 0))

        # Step 2: Options
        ttk.Label(f, text="Шаг 2. Параметры обработки:", style="Sec.TLabel").grid(row=3, column=0, columnspan=3, sticky="w", pady=(4, 4))

        opt_row1 = ttk.Frame(f)
        opt_row1.grid(row=4, column=0, columnspan=3, sticky="ew", pady=3)
        ttk.Label(opt_row1, text="Качество:").pack(side="left")
        self.wiz_quality = tk.StringVar(value=f"{self.cfg.get('default_quality', 1440)}p60")
        self.cb_quality = ttk.Combobox(
            opt_row1, textvariable=self.wiz_quality,
            values=["2160p60", "1440p60", "1080p60", "720p60", "480p"], width=10, state="readonly",
        )
        self.cb_quality.pack(side="left", padx=(6, 18))

        self.wiz_do_dub = tk.BooleanVar(value=True)
        ttk.Checkbutton(opt_row1, text="Сделать RU озвучку (30%/100%)", variable=self.wiz_do_dub).pack(side="left", padx=(0, 14))

        self.wiz_lively = tk.BooleanVar(value=True)
        ttk.Checkbutton(opt_row1, text="Живые голоса (--lively-voice)", variable=self.wiz_lively).pack(side="left", padx=(0, 14))

        self.wiz_merge = tk.BooleanVar(value=True)
        ttk.Checkbutton(opt_row1, text="Склеить части в один MKV", variable=self.wiz_merge).pack(side="left")

        opt_row2 = ttk.Frame(f)
        opt_row2.grid(row=5, column=0, columnspan=3, sticky="ew", pady=3)
        ttk.Label(opt_row2, text="Облако:").pack(side="left")
        self.wiz_cloud_mode = tk.StringVar(value="auto")
        ttk.Radiobutton(opt_row2, text="Автомат (pomf2 / litterbox, без браузера)", variable=self.wiz_cloud_mode, value="auto").pack(side="left", padx=(6, 14))
        ttk.Radiobutton(opt_row2, text="Только скачать + нарезать (ссылки вставлю вручную на вкладке 2)", variable=self.wiz_cloud_mode, value="download_only").pack(side="left")

        opt_row3 = ttk.Frame(f)
        opt_row3.grid(row=6, column=0, columnspan=3, sticky="ew", pady=3)
        opt_row3.columnconfigure(1, weight=1)
        ttk.Label(opt_row3, text="Yandex OAuth-токен:").grid(row=0, column=0, sticky="w")
        self.wiz_token = tk.StringVar(value=self.cfg.get("yandex_oauth_token", ""))
        ttk.Entry(opt_row3, textvariable=self.wiz_token, show="*").grid(row=0, column=1, sticky="ew", padx=8)
        ttk.Button(opt_row3, text="Сохранить", command=self._save_token).grid(row=0, column=2, padx=(0, 4))
        ttk.Button(opt_row3, text="Получить токен", command=self._yandex_pkce_login).grid(row=0, column=3, padx=(0, 12))
        self.wiz_del_orig = tk.BooleanVar(value=True)
        ttk.Checkbutton(opt_row3, text="Удалять orig.mkv после сборки _RU.mkv", variable=self.wiz_del_orig).grid(row=0, column=4, sticky="e")

        opt_row4 = ttk.Frame(f)
        opt_row4.grid(row=7, column=0, columnspan=3, sticky="ew", pady=3)
        opt_row4.columnconfigure(2, weight=1)
        ttk.Label(opt_row4, text="YouTube cookies:").grid(row=0, column=0, sticky="w")
        self._cookie_mode_items = [
            ("Авто (cookies.txt)", "auto"),
            ("Файл cookies.txt", "file"),
            ("Из браузера", "browser"),
            ("Выкл (анонимно)", "none"),
        ]
        self._cookie_lbl_to_val = {lbl: val for lbl, val in self._cookie_mode_items}
        self._cookie_val_to_lbl = {val: lbl for lbl, val in self._cookie_mode_items}
        init_cmode = str(self.raw_cfg.get("yt_cookies_mode") or "auto").strip().lower()
        if init_cmode not in self._cookie_val_to_lbl:
            init_cmode = "auto"
        self.wiz_cookies_mode_lbl = tk.StringVar(value=self._cookie_val_to_lbl[init_cmode])
        self.wiz_cookies_file = tk.StringVar(value=str(self.raw_cfg.get("yt_cookies_file") or "cookies.txt"))
        self.wiz_cookies_browser = tk.StringVar(value=str(self.raw_cfg.get("yt_cookies_browser") or ""))

        self.cb_cookies_mode = ttk.Combobox(
            opt_row4,
            textvariable=self.wiz_cookies_mode_lbl,
            values=[lbl for lbl, _ in self._cookie_mode_items],
            width=18,
            state="readonly",
        )
        self.cb_cookies_mode.grid(row=0, column=1, padx=(8, 0), sticky="w")
        self.cb_cookies_mode.bind("<<ComboboxSelected>>", lambda _e: self._sync_cookies_widgets())

        self.cookies_dyn_wrap = ttk.Frame(opt_row4)
        self.cookies_dyn_wrap.grid(row=0, column=2, sticky="ew", padx=6)
        self.cookies_dyn_wrap.columnconfigure(0, weight=1)
        self.ent_cookies_file = ttk.Entry(self.cookies_dyn_wrap, textvariable=self.wiz_cookies_file)
        self.btn_cookies_browse = ttk.Button(self.cookies_dyn_wrap, text="Выбрать...", command=self._browse_cookies_file)
        self.cb_cookies_browser = ttk.Combobox(
            self.cookies_dyn_wrap,
            textvariable=self.wiz_cookies_browser,
            values=["firefox", "chrome", "edge", "brave", "opera", "vivaldi", "yandex"],
            width=18,
        )

        ttk.Button(opt_row4, text="Сохранить", command=self._save_yt_cookies).grid(row=0, column=3, padx=(0, 4))
        ttk.Button(opt_row4, text="?", width=3, command=self._show_cookies_help).grid(row=0, column=4)
        self._sync_cookies_widgets()

        opt_row5 = ttk.Frame(f)
        opt_row5.grid(row=8, column=0, columnspan=3, sticky="ew", pady=3)
        ttk.Label(opt_row5, text="Маршрут YouTube:").pack(side="left")
        self._route_mode_items = [
            ("Авто", "auto"),
            ("Прокси", "proxy"),
            ("Прямой", "direct"),
        ]
        self._route_lbl_to_val = {lbl: val for lbl, val in self._route_mode_items}
        self._route_val_to_lbl = {val: lbl for lbl, val in self._route_mode_items}
        init_rmode = str(self.raw_cfg.get("route_mode") or "auto").strip().lower()
        if init_rmode not in self._route_val_to_lbl:
            init_rmode = "auto"
        self.wiz_route_mode_lbl = tk.StringVar(value=self._route_val_to_lbl[init_rmode])
        self.cb_route_mode = ttk.Combobox(
            opt_row5,
            textvariable=self.wiz_route_mode_lbl,
            values=[lbl for lbl, _ in self._route_mode_items],
            width=12,
            state="readonly",
        )
        self.cb_route_mode.pack(side="left", padx=(8, 12))
        ttk.Label(
            opt_row5,
            text="Авто делает быстрый 4 МБ A/B-замер перед запуском (прямой vs прокси)",
            style="Muted.TLabel",
        ).pack(side="left")

        opt_row6 = ttk.Frame(f)
        opt_row6.grid(row=9, column=0, columnspan=3, sticky="ew", pady=3)
        opt_row6.columnconfigure(1, weight=1)
        ttk.Label(opt_row6, text="Папка сохранения:").grid(row=0, column=0, sticky="w")
        self.wiz_downloads_dir = tk.StringVar(value=str(self._downloads_dir()))
        self.ent_downloads_dir = ttk.Entry(opt_row6, textvariable=self.wiz_downloads_dir)
        self.ent_downloads_dir.grid(row=0, column=1, sticky="ew", padx=(8, 6))
        self.ent_downloads_dir.bind(
            "<Return>",
            lambda _e: (self._apply_downloads_dir(self.wiz_downloads_dir.get(), persist=True, log_msg=True, strict=True), "break")[1],
        )
        self.ent_downloads_dir.bind(
            "<FocusOut>",
            lambda _e: self._apply_downloads_dir(self.wiz_downloads_dir.get(), persist=True, log_msg=False, strict=False),
        )
        self.btn_downloads_browse = ttk.Button(opt_row6, text="Обзор...", command=self._browse_downloads_dir)
        self.btn_downloads_browse.grid(row=0, column=2, padx=(0, 4))
        self.btn_downloads_default = ttk.Button(opt_row6, text="По умолчанию", command=self._reset_downloads_dir)
        self.btn_downloads_default.grid(row=0, column=3)

        # Step 3: Action Buttons
        act_row = ttk.Frame(f)
        act_row.grid(row=10, column=0, columnspan=3, sticky="ew", pady=(10, 0))
        self.btn_start = ttk.Button(act_row, text="Запустить обработку", style="Accent.TButton", command=self._run_wizard)
        self.btn_start.pack(side="left")
        self.btn_open_vlc = ttk.Button(act_row, text="Открыть готовый MKV в VLC", command=self._open_last_mkv, state="disabled")
        self.btn_open_vlc.pack(side="left", padx=(10, 0))
        ttk.Button(
            act_row,
            text="Открыть папку сохранения",
            command=lambda: self._open_path(self._downloads_dir()),
        ).pack(side="left", padx=10)

    def _build_manual_tab(self) -> None:
        f = self.tab_manual
        f.columnconfigure(1, weight=1)

        ttk.Label(f, text="Рабочая папка (с manifest.json):", style="Sec.TLabel").grid(row=0, column=0, sticky="w", pady=4)
        self.man_workdir = tk.StringVar()
        self.man_workdir.trace_add("write", self._on_man_workdir_changed)
        ttk.Entry(f, textvariable=self.man_workdir).grid(row=0, column=1, sticky="ew", padx=8, pady=4)
        b0 = ttk.Frame(f)
        b0.grid(row=0, column=2)
        ttk.Button(b0, text="Выбрать...", command=self._browse_manual_workdir).pack(side="left")
        ttk.Button(b0, text="upload_to_cloud", command=self._open_upload_cloud).pack(side="left", padx=(4, 0))

        self.manual_chunks_box = ttk.Frame(f)
        self.manual_chunks_box.grid(row=1, column=0, columnspan=3, sticky="ew", pady=6)
        self.manual_chunks_box.columnconfigure(1, weight=1)

        mb = ttk.Frame(f)
        mb.grid(row=2, column=0, columnspan=3, sticky="w", pady=(0, 10))
        self.btn_man_dub = ttk.Button(mb, text="Собрать _RU.mkv из указанных ссылок / .mp3", style="Accent.TButton", command=self._run_manual_dub)
        self.btn_man_dub.pack(side="left")
        self.btn_man_auto_dub = ttk.Button(mb, text="Авто-залить через pomf2 и собрать _RU.mkv", command=self._run_manual_auto_dub)
        self.btn_man_auto_dub.pack(side="left", padx=10)

        ttk.Label(f, text="Склейка нескольких готовых _RU.mkv без перекодирования:", style="Sec.TLabel").grid(row=3, column=0, columnspan=3, sticky="w", pady=(6, 4))
        mid = ttk.Frame(f)
        mid.grid(row=4, column=0, columnspan=3, sticky="ew")
        mid.columnconfigure(0, weight=1)
        self.merge_list = tk.Listbox(mid, height=4, bg="#282e3d", fg="#eef2f8", relief="flat", selectbackground="#3b82f6")
        self.merge_list.grid(row=0, column=0, sticky="ew")
        side = ttk.Frame(mid)
        side.grid(row=0, column=1, sticky="ns", padx=(8, 0))
        ttk.Button(side, text="Добавить MKV...", command=self._add_merge_files).pack(fill="x", pady=2)
        ttk.Button(side, text="Удалить", command=lambda: [self.merge_list.delete(i) for i in reversed(self.merge_list.curselection())]).pack(fill="x", pady=2)
        self.btn_man_merge = ttk.Button(side, text="Склеить MKV", style="Accent.TButton", command=self._run_merge)
        self.btn_man_merge.pack(fill="x", pady=(6, 0))

        out_row = ttk.Frame(f)
        out_row.grid(row=5, column=0, columnspan=3, sticky="ew", pady=(6, 0))
        out_row.columnconfigure(1, weight=1)
        ttk.Label(out_row, text="Итоговый файл:").grid(row=0, column=0, sticky="w")
        self.merge_out = tk.StringVar(value=str(self._downloads_dir() / "full_stream_RU.mkv"))
        ttk.Entry(out_row, textvariable=self.merge_out).grid(row=0, column=1, sticky="ew", padx=8)
        ttk.Button(out_row, text="Обзор...", command=self._browse_merge_out).grid(row=0, column=2)

    def _preload_latest(self) -> None:
        if self.closing:
            return
        dl = self._downloads_dir()
        if not dl.exists():
            return
        try:
            dirs = [d for d in dl.iterdir() if d.is_dir() and (d / "manifest.json").exists()]
        except OSError:
            return
        cand_mkvs: list[Path] = []
        try:
            for fm in dl.glob("*_FULL_RU.mkv"):
                if fm.is_file() and fm.stat().st_size > 1024 * 1024:
                    cand_mkvs.append(fm)
        except OSError:
            pass
        if dirs:
            latest = max(dirs, key=lambda d: d.stat().st_mtime)
            self.man_workdir.set(str(latest))
            self._load_manual_chunks(latest)
            try:
                m = json.loads((latest / "manifest.json").read_text(encoding="utf-8"))
                if isinstance(m, dict) and m.get("video_url") and m["video_url"] != "local" and not self.src_var.get().strip():
                    self.src_var.set(str(m["video_url"]))
            except Exception:
                pass
            try:
                for p in latest.glob("*_RU.mkv"):
                    if p.is_file() and p.stat().st_size > 1024 * 1024:
                        cand_mkvs.append(p)
            except OSError:
                pass
        if self.last_ready_mkv and self.last_ready_mkv.exists():
            try:
                if self.last_ready_mkv.stat().st_size > 1024 * 1024:
                    cand_mkvs.append(self.last_ready_mkv)
            except OSError:
                pass
        if cand_mkvs:
            best = max(cand_mkvs, key=lambda p: (p.stat().st_mtime, p.name.endswith("_FULL_RU.mkv")))
            self.last_ready_mkv = best
            self.btn_open_vlc.configure(state="normal")

    def _paste_and_probe(self) -> None:
        try:
            txt = self.root.clipboard_get().strip()
            if txt:
                self.src_var.set(txt)
                self._run_probe()
        except tk.TclError:
            pass

    def _pick_local_and_probe(self) -> None:
        p = filedialog.askopenfilename(initialdir=str(self._default_browse_dir()), filetypes=[("Video", "*.mp4 *.mkv *.webm *.mov"), ("All", "*.*")])
        if p:
            self.src_var.set(p)
            self._run_probe()

    def _selected_cookies_mode(self) -> str:
        return self._cookie_lbl_to_val.get(self.wiz_cookies_mode_lbl.get(), "auto")

    def _sync_cookies_widgets(self) -> None:
        mode = self._selected_cookies_mode()
        if mode == "browser":
            self.ent_cookies_file.grid_remove()
            self.btn_cookies_browse.grid_remove()
            self.cb_cookies_browser.grid(row=0, column=0, columnspan=2, sticky="w")
        elif mode in ("auto", "file"):
            self.cb_cookies_browser.grid_remove()
            self.ent_cookies_file.grid(row=0, column=0, sticky="ew")
            self.btn_cookies_browse.grid(row=0, column=1, padx=(4, 0))
            self.ent_cookies_file.configure(state="normal")
            self.btn_cookies_browse.configure(state="normal")
        else:
            self.cb_cookies_browser.grid_remove()
            self.ent_cookies_file.grid(row=0, column=0, sticky="ew")
            self.btn_cookies_browse.grid(row=0, column=1, padx=(4, 0))
            self.ent_cookies_file.configure(state="disabled")
            self.btn_cookies_browse.configure(state="disabled")

    def _browse_cookies_file(self) -> None:
        chosen = filedialog.askopenfilename(
            title="Выберите cookies.txt для YouTube",
            initialdir=str(BASE_DIR),
            filetypes=[("Netscape cookies", "*.txt"), ("Все файлы", "*.*")],
        )
        if not chosen:
            return
        try:
            rel = Path(chosen).resolve().relative_to(BASE_DIR.resolve())
            val = rel.as_posix()
        except ValueError:
            val = str(chosen)
        self.wiz_cookies_file.set(val)
        if self._selected_cookies_mode() in ("browser", "none"):
            self.wiz_cookies_mode_lbl.set(self._cookie_val_to_lbl["file"])
            self._sync_cookies_widgets()
        self._save_yt_cookies()

    def _save_yt_cookies(self, log_msg: bool = True) -> None:
        mode = self._selected_cookies_mode()
        cfile = self.wiz_cookies_file.get().strip() or "cookies.txt"
        cbrowser = self.wiz_cookies_browser.get().strip()
        self.wiz_cookies_file.set(cfile)
        self.raw_cfg = update_raw_config({
            "yt_cookies_mode": mode,
            "yt_cookies_file": cfile,
            "yt_cookies_browser": cbrowser,
        })
        tok = self.cfg.get("yandex_oauth_token")
        resolved = resolve_runtime_config(self.raw_cfg)
        self.cfg.update(resolved)
        if tok is not None:
            self.cfg["yandex_oauth_token"] = tok
        if log_msg:
            _, lbl = resolve_yt_cookies_args(self.cfg)
            self._log(f"[Config] YouTube cookies: {lbl}")

    def _sync_cookies_if_changed(self) -> None:
        mode = self._selected_cookies_mode()
        cfile = self.wiz_cookies_file.get().strip() or "cookies.txt"
        cbrowser = self.wiz_cookies_browser.get().strip()
        if (
            mode != str(self.raw_cfg.get("yt_cookies_mode") or "auto")
            or cfile != str(self.raw_cfg.get("yt_cookies_file") or "cookies.txt")
            or cbrowser != str(self.raw_cfg.get("yt_cookies_browser") or "")
        ):
            self._save_yt_cookies(log_msg=False)

    def _get_route_mode_val(self) -> str:
        return self._route_lbl_to_val.get(self.wiz_route_mode_lbl.get(), "auto")

    def _sync_route_mode_if_changed(self) -> None:
        mode = self._get_route_mode_val()
        if mode != str(self.raw_cfg.get("route_mode") or "auto").strip().lower():
            self.raw_cfg = update_raw_config({"route_mode": mode})
            self.cfg["route_mode"] = mode

    def _show_cookies_help(self) -> None:
        messagebox.showinfo(
            "YouTube cookies - Справка",
            "1. Самый надежный и портативный способ на Windows - экспортировать cookies YouTube в формат Netscape (файл cookies.txt, например через расширение \"Get cookies.txt LOCALLY\") и положить его рядом с программой.\n\n"
            "2. Режим \"Из браузера\" стабильнее всего работает с Firefox (\"firefox\"). Chrome и Edge на Windows часто блокируют или шифруют базу cookies через DPAPI при запущенном браузере.\n\n"
            "3. Не передавайте файл cookies.txt третьим лицам - он содержит авторизованную сессию вашего аккаунта YouTube.",
        )

    def _save_token(self) -> None:
        tok = self.wiz_token.get().strip()
        self.raw_cfg = update_raw_config({"yandex_oauth_token": tok})
        self.cfg["yandex_oauth_token"] = tok
        self._log("[Config] Yandex OAuth-токен сохранен в config.json")

    def _yandex_pkce_login(self) -> None:
        verifier = base64.urlsafe_b64encode(secrets.token_bytes(32)).rstrip(b"=").decode("ascii")
        digest = hashlib.sha256(verifier.encode("ascii")).digest()
        challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
        state = str(uuid.uuid4())
        client_id = "1666fbe22f3749c581002a4f97b2592d"
        redirect_uri = "https://oauth.yandex.ru/verification_code"

        params = urllib.parse.urlencode({
            "client_id": client_id,
            "response_type": "code",
            "redirect_uri": redirect_uri,
            "et": str(int(time.time() * 1000)),
            "force_confirm": "1",
            "state": state,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
        })
        webbrowser.open(f"https://oauth.yandex.ru/authorize?{params}")

        raw = simpledialog.askstring(
            "Вход через Яндекс ID",
            "Браузер открыл страницу Яндекс OAuth.\n"
            "Нажмите 'Разрешить' и вставьте сюда цифровой код с экрана\n"
            "(или полную ссылку из адресной строки):",
            parent=self.root,
        )
        if not raw or not raw.strip():
            return
        code = raw.strip()
        if "code=" in code or "state=" in code:
            parsed = urllib.parse.urlparse(code)
            qs = urllib.parse.parse_qs(parsed.query)
            if "state" in qs and qs["state"] and qs["state"][0] != state:
                messagebox.showerror("StreamDub", "Несоответствие параметра state в ответе OAuth (проверьте ссылку).")
                return
            code = (qs.get("code") or [""])[0]
        if not code:
            messagebox.showerror("StreamDub", "Не удалось извлечь код подтверждения.")
            return

        def exchange_worker() -> None:
            try:
                body = urllib.parse.urlencode({
                    "grant_type": "authorization_code",
                    "code": code,
                    "client_id": client_id,
                    "redirect_uri": redirect_uri,
                    "code_verifier": verifier,
                }).encode("utf-8")
                req = urllib.request.Request(
                    "https://oauth.yandex.ru/token",
                    data=body,
                    headers={"Content-Type": "application/x-www-form-urlencoded"},
                )
                with urllib.request.urlopen(req, timeout=15) as r:
                    resp = json.loads(r.read().decode("utf-8"))
                tok = str(resp.get("access_token") or "").strip()
                if not tok:
                    raise RuntimeError("Пустой access_token в ответе Яндекса.")

                def apply_ok() -> None:
                    self.wiz_token.set(tok)
                    self._save_token()
                    messagebox.showinfo("StreamDub", "OAuth-токен успешно получен и сохранен!")

                self._ui(apply_ok)
            except Exception as exc:
                self._ui(lambda msg=str(exc): messagebox.showerror("StreamDub", f"Ошибка обмена кода на токен:\n{msg}"))

        threading.Thread(target=exchange_worker, daemon=True).start()

    def _clear_probe_state(self, message: str = "Вставьте ссылку YouTube (или выберите локальный файл) и нажмите 'Проверить'.") -> None:
        self.probe_data = None
        self.probed_source = ""
        self.probed_downloads_dir = ""
        self.merge_ready_data = None
        if hasattr(self, "ranges_frame"):
            for w in self.ranges_frame.winfo_children():
                w.destroy()
        self.range_vars.clear()
        if hasattr(self, "merge_banner"):
            self.merge_banner.grid_remove()
        if hasattr(self, "chk_custom_range"):
            self.chk_custom_range.configure(state="normal")
        if hasattr(self, "probe_title_lbl"):
            self.probe_title_lbl.configure(text=message, style="CardMuted.TLabel")

    def _on_src_changed(self, *_args) -> None:
        cur = self.src_var.get().strip()
        if (self.probe_data is not None or self.range_vars or self.merge_ready_data is not None) and cur != self.probed_source:
            self._clear_probe_state("Источник изменен - нажмите 'Проверить' для выбора частей или сразу 'Запустить обработку' (весь ролик).")

    def _run_probe(self) -> None:
        self._sync_cookies_if_changed()
        self._sync_route_mode_if_changed()
        dl_dir = self._sync_downloads_dir_if_changed(strict=True)
        if dl_dir is None:
            return
        src = self.src_var.get().strip()
        if not src:
            messagebox.showerror("StreamDub", "Вставьте ссылку на YouTube или выберите файл.")
            return
        self._probe_req_source = src
        self._set_busy(True, "Анализ ссылки / файла...")
        self._set_bg_progress(None)
        self._set_stage_progress(-1, "Получаем данные о видео и форматах...")
        self._spawn_engine(
            ["probe", "--url", src, "--route-mode", self._get_route_mode_val(), "--downloads-dir", str(dl_dir)],
            on_probe=self._on_probe_result,
        )

    def _on_probe_result(self, data: dict) -> None:
        req_src = self._probe_req_source
        self._probe_req_source = ""
        cur_src = self.src_var.get().strip()
        if req_src and cur_src != req_src:
            self._log("[Warn] Результат проверки устарел (источник уже изменен), пропускаю обновление карточки.")
            return
        self.probe_data = data
        self.probed_source = cur_src
        self.probed_downloads_dir = str(self._downloads_dir())
        dur_s = float(data.get("duration_sec") or 0.0)
        h = int(dur_s // 3600)
        m = int((dur_s % 3600) // 60)
        status_str = f"В ЭФИРЕ (LIVE, ~{h}ч {m:02d}м)" if data.get("is_live") else (f"Запись VOD ({h}ч {m:02d}м)" if data.get("kind") == "youtube" else f"Локальный файл ({h}ч {m:02d}м)")
        ex_count = len(data.get("existing") or [])
        ex_note = f" | На диске найдено папок: {ex_count}" if ex_count else ""
        date_str = f"[{data['stream_date']}] " if data.get("stream_date") else ""
        self.probe_title_lbl.configure(text=f"{date_str}{data.get('title', '')[:70]}  |  {status_str}{ex_note}", style="Card.TLabel")
        if hasattr(self, "chk_custom_range"):
            if data.get("kind") == "local":
                self.use_custom_range.set(False)
                self.chk_custom_range.configure(state="disabled")
            else:
                self.chk_custom_range.configure(state="normal")

        # Update quality options
        quals = [q["label"] for q in (data.get("qualities") or [])]
        if quals:
            self.cb_quality.configure(values=quals)
            pref = next((q for q in quals if q.startswith("1440")), quals[0])
            self.wiz_quality.set(pref)

        # Render selectable range checkboxes
        for w in self.ranges_frame.winfo_children():
            w.destroy()
        self.range_vars.clear()

        for idx, r in enumerate(data.get("suggested_ranges") or []):
            var = tk.BooleanVar(value=bool(r.get("default_checked", True)))
            ex = r.get("existing")
            suffix = ""
            if ex:
                if ex.get("ru_mkv"):
                    suffix = f"  [ГОТОВ _RU.mkv ({ex['ru_gb']} ГБ) - будет переиспользован]"
                elif ex.get("has_orig"):
                    suffix = f"  [orig.mkv уже скачан ({ex['orig_gb']} ГБ) - без перекачки!]"
                    var.set(True)
            cb = ttk.Checkbutton(self.ranges_frame, text=r["label"] + suffix, variable=var, style="Card.TCheckbutton")
            cb.grid(row=idx, column=0, sticky="w", pady=1)
            self.range_vars.append((r, var))

        self._update_merge_banner(data.get("merge_status"), prompt_dialog=True)
        self._log(f"[Probe OK] {date_str}{data.get('title')} | {status_str}")

    def _update_merge_banner(self, ms: dict | None, prompt_dialog: bool = False) -> None:
        if not ms or not isinstance(ms, dict):
            self.merge_ready_data = None
            self.merge_banner.grid_remove()
            return
        low_disk = (ms.get("enough_disk") is False)
        free_gb = ms.get("free_gb")
        req_gb = ms.get("required_gb")
        disk_note = f" (свободно {free_gb} ГБ < нужно {req_gb} ГБ)" if (free_gb is not None and req_gb is not None) else ""
        if ms.get("can_prompt_merge"):
            self.merge_ready_data = ms
            if low_disk:
                self.merge_banner_lbl.configure(
                    text=f"Трансляция завершена ({ms.get('part_count', len(ms.get('parts') or []))} ч.); для склейки мало места{disk_note}."
                )
                self.btn_merge_now.configure(text="Создать VLC-плейлист (.xspf)", state="normal")
            else:
                self.merge_banner_lbl.configure(text=f"Трансляция завершена: найдены все {ms.get('part_count', len(ms.get('parts') or []))} готовых частей.")
                self.btn_merge_now.configure(text="Объединить все части в 1 MKV", state="normal")
            self.btn_merge_now.pack(side="right", padx=(10, 0))
            self.merge_banner.grid(row=3, column=0, sticky="ew", pady=(8, 0))
            if prompt_dialog and (not low_disk):
                self.root.after(150, lambda d=ms: self._prompt_merge_ready(d))
        elif ms.get("already_merged"):
            self.merge_ready_data = None
            m_path = Path(str(ms["already_merged"]))
            self.merge_banner_lbl.configure(text=f"Уже объединено: {m_path.name}")
            self.btn_merge_now.pack_forget()
            self.merge_banner.grid(row=3, column=0, sticky="ew", pady=(8, 0))
            if m_path.exists():
                self.last_ready_mkv = m_path
                self.btn_open_vlc.configure(state="normal")
        elif len(ms.get("parts") or []) >= 2:
            self.merge_ready_data = ms
            if low_disk:
                self.merge_banner_lbl.configure(
                    text=f"Найдено частей: {len(ms['parts'])} из {ms.get('total_blocks', '?')}; для склейки мало места{disk_note}."
                )
                self.btn_merge_now.configure(text="Создать VLC-плейлист (.xspf)", state="normal")
            else:
                self.merge_banner_lbl.configure(
                    text=f"На диске найдено готовых частей: {len(ms['parts'])} из {ms.get('total_blocks', '?')}."
                )
                self.btn_merge_now.configure(text="Склеить найденные части", state="normal")
            self.btn_merge_now.pack(side="right", padx=(10, 0))
            self.merge_banner.grid(row=3, column=0, sticky="ew", pady=(8, 0))
        else:
            self.merge_ready_data = None
            self.merge_banner.grid_remove()

    def _prompt_merge_ready(self, ms: dict) -> None:
        if self.closing or (self.proc is not None and self.proc.poll() is None):
            return
        if ms.get("enough_disk") is False:
            return
        parts = [p for p in (ms.get("parts") or []) if Path(p).exists()]
        if len(parts) < 2:
            return
        out_name = Path(str(ms.get("output_path") or "full_stream_RU.mkv")).name
        if messagebox.askyesno(
            "StreamDub - Объединение частей",
            f"Трансляция завершена, все {ms.get('part_count', len(parts))} части переведены и готовы.\n\n"
            f"Итоговый файл:\n{out_name}\n\n"
            "Объединить их в один MKV сейчас?",
        ):
            self._start_auto_merge(ms)

    def _trigger_banner_merge(self) -> None:
        if not self.merge_ready_data:
            return
        if self.merge_ready_data.get("enough_disk") is False:
            self._create_playlist_from_banner(self.merge_ready_data)
        else:
            self._start_auto_merge(self.merge_ready_data)

    def _create_playlist_from_banner(self, ms: dict) -> None:
        parts = [str(p) for p in (ms.get("parts") or []) if Path(str(p)).exists()]
        if len(parts) < 2:
            messagebox.showerror("StreamDub", "Найдено меньше 2 готовых MKV-частей для плейлиста.")
            return
        out_mkv = str(ms.get("output_path") or (self._downloads_dir() / "full_stream_RU.mkv"))
        pl_path = str(ms.get("playlist_path") or Path(out_mkv).with_suffix(".xspf"))
        self._set_busy(True, "Создание VLC-плейлиста (.xspf)...")
        self._set_overall_progress(50, "Создание VLC-плейлиста...")
        self._set_stage_progress(50, f"XSPF ({len(parts)} частей)...")
        self._spawn_engine(
            ["merge", "--playlist-only", "--output", pl_path, "--", *parts],
            on_done=lambda p=pl_path: self._after_playlist_created(p),
        )

    def _after_playlist_created(self, playlist_path: str) -> None:
        pl = Path(playlist_path)
        if pl.exists():
            self.last_ready_mkv = pl
            self.btn_open_vlc.configure(state="normal")
            self.merge_banner_lbl.configure(text=f"VLC-плейлист готов: {pl.name}")

    def _handle_playlist_fallback(self, info: dict) -> None:
        if self.closing:
            return
        pl_s = str(info.get("playlist_path") or info.get("output_path") or "")
        if not pl_s:
            return
        pl_p = Path(pl_s)
        if not pl_p.exists():
            return
        self.last_ready_mkv = pl_p
        self.btn_open_vlc.configure(state="normal")
        self.merge_ready_data = None
        self.merge_banner_lbl.configure(
            text=f"Склейка пропущена (свободно {info.get('free_gb', '?')} ГБ < нужно {info.get('required_gb', '?')} ГБ). Плейлист: {pl_p.name}"
        )
        self.btn_merge_now.pack_forget()
        self.merge_banner.grid(row=3, column=0, sticky="ew", pady=(8, 0))

    def _start_auto_merge(self, ms: dict) -> None:
        parts = [str(p) for p in (ms.get("parts") or []) if Path(str(p)).exists()]
        if len(parts) < 2:
            messagebox.showerror("StreamDub", "Найдено меньше 2 готовых MKV-частей для склейки.")
            return
        out_path = str(ms.get("output_path") or (self._downloads_dir() / "full_stream_RU.mkv"))
        self.merge_list.delete(0, "end")
        for p in parts:
            self.merge_list.insert("end", p)
        self.merge_out.set(out_path)
        self._pending_merge_cleanup = dict(ms) if ms.get("complete") else None
        self._set_busy(True, "Склейка всех частей MKV...")
        self._set_overall_progress(20, "Подготовка склейки...")
        self._set_stage_progress(20, f"Склейка {len(parts)} частей...")
        self._spawn_engine(["merge", "--output", out_path, "--", *parts], on_done=self._after_auto_merge_done)

    def _after_auto_merge_done(self) -> None:
        self._preload_latest()
        info = self._pending_merge_cleanup
        self._pending_merge_cleanup = None
        if info:
            self._prompt_delete_part_sources(info)

    def _prompt_delete_part_sources(self, info: dict) -> None:
        if self.closing or not info.get("complete"):
            return
        out_s = str(info.get("output_path") or "")
        if not out_s:
            return
        out_p = Path(out_s)
        if not out_p.exists() or out_p.stat().st_size <= 1024 * 1024:
            return
        self.last_ready_mkv = out_p
        self.btn_open_vlc.configure(state="normal")
        self.merge_ready_data = None
        self.merge_banner_lbl.configure(text=f"Уже объединено: {out_p.name}")
        self.btn_merge_now.pack_forget()
        self.merge_banner.grid(row=3, column=0, sticky="ew", pady=(8, 0))

        dl_root = self._downloads_dir().resolve()
        out_res = out_p.resolve()
        valid_dirs: list[Path] = []
        seen_dirs: set[Path] = set()
        for wd_s in (info.get("part_workdirs") or []):
            try:
                wd = Path(str(wd_s)).resolve()
            except OSError:
                continue
            if wd in seen_dirs or not wd.is_dir():
                continue
            if wd == dl_root or dl_root not in wd.parents:
                continue
            if wd == out_res.parent or wd in out_res.parents:
                continue
            seen_dirs.add(wd)
            valid_dirs.append(wd)

        if not valid_dirs:
            return
        total_bytes = 0
        for wd in valid_dirs:
            for f in wd.rglob("*"):
                if f.is_file():
                    try:
                        total_bytes += f.stat().st_size
                    except OSError:
                        pass
        gb = total_bytes / (1024 ** 3)
        if messagebox.askyesno(
            "StreamDub - Удаление исходных частей",
            f"Полный файл успешно собран и проверен:\n{out_p.name}\n\n"
            f"Удалить {len(valid_dirs)} папок отдельных частей (~{gb:.2f} ГБ), чтобы не занимали место на диске?",
        ):
            for wd in valid_dirs:
                shutil.rmtree(wd, ignore_errors=True)
            self._log(f"[Cleanup] Удалены папки исходных частей: {len(valid_dirs)} шт.")
            self._update_disk_label_now()
        else:
            self._log("[Merge] Исходные части сохранены на диске.")

    def _run_wizard(self) -> None:
        src = self.src_var.get().strip()
        if not src:
            messagebox.showerror("StreamDub", "Сначала вставьте ссылку или выберите файл.")
            return

        dl_dir = self._sync_downloads_dir_if_changed(strict=True)
        if dl_dir is None:
            return
        dl_root_resolved = dl_dir.resolve()

        if self.range_vars and src != self.probed_source:
            self._clear_probe_state("Источник изменен - запускаю без старого кэша проверки.")

        selected_ranges: list[dict] = []
        if self.use_custom_range.get():
            selected_ranges.append({"start": self.custom_start.get().strip() or "00:00:00", "end": self.custom_end.get().strip() or "end"})
        elif self.range_vars:
            for r, var in self.range_vars:
                if var.get():
                    item = {"start": r["start"], "end": r["end"]}
                    if r.get("part_num") is not None:
                        item["part_num"] = int(r["part_num"])
                    ex_wd = r.get("existing", {}).get("workdir") if r.get("existing") else None
                    if ex_wd:
                        try:
                            Path(str(ex_wd)).resolve().relative_to(dl_root_resolved)
                            item["existing_workdir"] = ex_wd
                        except (ValueError, OSError):
                            pass
                    selected_ranges.append(item)
            if not selected_ranges:
                messagebox.showwarning("StreamDub", "Выберите хотя бы одну часть для обработки.")
                return
        else:
            selected_ranges.append({"start": "00:00:00", "end": "end"})

        tok = self.wiz_token.get().strip()
        if tok != self.cfg.get("yandex_oauth_token", ""):
            self.raw_cfg = update_raw_config({"yandex_oauth_token": tok})
            self.cfg["yandex_oauth_token"] = tok
        self._sync_cookies_if_changed()
        self._sync_route_mode_if_changed()

        if self.wiz_do_dub.get() and self.wiz_cloud_mode.get() == "auto" and self.wiz_lively.get() and not tok:
            if not messagebox.askyesno(
                "StreamDub",
                "Токен Яндекса не заполнен, поэтому озвучка пойдет обычным голосом Яндекса (без живых голосов). Продолжить?",
            ):
                return

        q_digits = "".join(ch for ch in self.wiz_quality.get().split("p")[0] if ch.isdigit()) or "1440"
        cloud_mode = self.wiz_cloud_mode.get()
        do_dub = self.wiz_do_dub.get() and (cloud_mode == "auto")

        spec = {
            "source": src,
            "quality": int(q_digits),
            "chunk_sec": int(self.cfg.get("cloud_chunk_sec", 14400)),
            "workers": int(self.cfg.get("workers", 12)),
            "ranges": selected_ranges,
            "cloud_mode": cloud_mode,
            "do_dub": do_dub,
            "lively": bool(self.wiz_lively.get()),
            "lang": self.cfg.get("source_lang", "en"),
            "reslang": self.cfg.get("target_lang", "ru"),
            "merge": bool(self.wiz_merge.get()),
            "delete_orig": bool(self.wiz_del_orig.get()),
            "route_mode": self._get_route_mode_val(),
            "downloads_dir": str(dl_dir),
        }
        spec_path = BASE_DIR / "_last_job.json"
        tmp_spec = spec_path.with_suffix(".tmp")
        tmp_spec.write_text(json.dumps(spec, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp_spec, spec_path)

        self._set_busy(True, "Запуск автоматического конвейера...")
        self._set_bg_progress(None)
        self._set_overall_progress(0, "Старт...")
        self._set_stage_progress(0, "Подготовка...")
        self._spawn_engine(["pipeline", "--spec-json", str(spec_path)], on_done=self._after_pipeline_done)

    def _after_pipeline_done(self) -> None:
        self._preload_latest()
        if self.wiz_cloud_mode.get() == "download_only":
            self.notebook.select(self.tab_manual)

    def _browse_manual_workdir(self) -> None:
        d = filedialog.askdirectory(initialdir=str(self._default_browse_dir()))
        if d:
            self.man_workdir.set(d)
            if self._loaded_manual_workdir != d:
                self._load_manual_chunks(Path(d))

    def _on_man_workdir_changed(self, *_args) -> None:
        cur = self.man_workdir.get().strip()
        if cur == self._loaded_manual_workdir:
            return
        self._loaded_manual_workdir = ""
        if hasattr(self, "manual_chunks_box"):
            for w in self.manual_chunks_box.winfo_children():
                w.destroy()
        self.manual_entries.clear()
        if cur and (Path(cur) / "manifest.json").is_file():
            self._load_manual_chunks(Path(cur))
        elif hasattr(self, "manual_chunks_box"):
            ttk.Label(self.manual_chunks_box, text="Выберите папку с manifest.json", style="Muted.TLabel").grid(row=0, column=0, sticky="w")

    def _open_upload_cloud(self) -> None:
        wd = self.man_workdir.get().strip()
        if wd:
            self._open_path(Path(wd) / "upload_to_cloud")

    def _load_manual_chunks(self, workdir: Path) -> None:
        self._loaded_manual_workdir = str(workdir)
        for w in self.manual_chunks_box.winfo_children():
            w.destroy()
        self.manual_entries.clear()
        mp = workdir / "manifest.json"
        if not mp.exists():
            ttk.Label(self.manual_chunks_box, text="В этой папке нет manifest.json", style="Muted.TLabel").grid(row=0, column=0, sticky="w")
            return
        try:
            manifest = json.loads(mp.read_text(encoding="utf-8"))
            if not isinstance(manifest, dict):
                raise ValueError("manifest.json должен содержать JSON-объект")
            chunks = manifest.get("chunks", [])
            if not isinstance(chunks, list):
                raise ValueError("Поле chunks повреждено")
        except Exception as exc:
            ttk.Label(
                self.manual_chunks_box,
                text=f"Поврежден manifest.json ({exc})",
                style="Muted.TLabel",
            ).grid(row=0, column=0, sticky="w")
            return
        for idx, ch in enumerate(chunks):
            if not isinstance(ch, dict):
                continue
            ch_idx = ch.get("index", idx + 1)
            stub_name = Path(str(ch.get("stub_file") or f"part_{idx + 1}.mp4")).name
            stub = workdir / stub_name
            mins = int(round(float(ch.get("duration_sec") or 0.0) / 60.0))
            ttk.Label(self.manual_chunks_box, text=f"Кусок {ch_idx} ({stub.name}, {mins} мин):").grid(row=idx, column=0, sticky="w", pady=2)
            ent = ttk.Entry(self.manual_chunks_box)
            if ch.get("uploaded_url"):
                ent.insert(0, str(ch["uploaded_url"]))
            ent.grid(row=idx, column=1, sticky="ew", padx=6, pady=2)
            bf = ttk.Frame(self.manual_chunks_box)
            bf.grid(row=idx, column=2, pady=2)
            ttk.Button(bf, text="Ссылка", command=lambda e=ent: self._paste_entry(e)).pack(side="left", padx=(0, 3))
            ttk.Button(bf, text=".mp3...", command=lambda e=ent: self._pick_mp3_for_entry(e)).pack(side="left")
            self.manual_entries.append((ch, ent))

    def _paste_entry(self, ent: ttk.Entry) -> None:
        try:
            txt = self.root.clipboard_get().strip()
            ent.delete(0, "end")
            ent.insert(0, txt)
        except tk.TclError:
            pass

    def _pick_mp3_for_entry(self, ent: ttk.Entry) -> None:
        p = filedialog.askopenfilename(initialdir=str(self._default_browse_dir(self.man_workdir.get())), filetypes=[("Audio", "*.mp3 *.m4a *.wav"), ("All", "*.*")])
        if p:
            ent.delete(0, "end")
            ent.insert(0, p)

    def _run_manual_dub(self) -> None:
        wd = self.man_workdir.get().strip()
        if not wd or not (Path(wd) / "manifest.json").exists():
            messagebox.showerror("StreamDub", "Выберите папку с manifest.json.")
            return
        if not self.manual_entries:
            self._load_manual_chunks(Path(wd))
        if not self.manual_entries:
            messagebox.showerror("StreamDub", "В выбранной папке нет кусков для озвучки (проверьте manifest.json).")
            return
        vals = [ent.get().strip() for _, ent in self.manual_entries]
        if any(not v for v in vals):
            messagebox.showerror("StreamDub", "Заполните ссылки или локальные .mp3 для всех кусков.")
            return
        tok = self.wiz_token.get().strip()
        if tok != self.cfg.get("yandex_oauth_token", ""):
            self.raw_cfg = update_raw_config({"yandex_oauth_token": tok})
            self.cfg["yandex_oauth_token"] = tok
        args = ["dub", "--workdir", str(Path(wd).resolve())]
        is_http = [v.lower().startswith(("http://", "https://")) for v in vals]
        if all(is_http):
            args.extend(["--urls", *vals])
        elif not any(is_http):
            missing = [v for v in vals if not Path(v).is_file()]
            if missing:
                messagebox.showerror("StreamDub", f"Локальный аудиофайл не найден:\n{missing[0]}")
                return
            args.extend(["--local-mp3", *[str(Path(v).resolve()) for v in vals]])
        else:
            messagebox.showerror("StreamDub", "Нельзя смешивать http-ссылки и локальные файлы: выберите один тип для всех кусков.")
            return
        extra_env: dict[str, str] = {}
        if not self.wiz_lively.get() or not tok:
            args.append("--no-lively")
        else:
            extra_env["STREAMDUB_YANDEX_TOKEN"] = tok
        if self.wiz_del_orig.get():
            args.append("--delete-orig")
        self._set_busy(True, "Сборка озвучки...")
        self._set_overall_progress(0, "Старт сборки...")
        self._set_stage_progress(0, "Подготовка...")
        self._spawn_engine(args, on_done=self._preload_latest, extra_env=extra_env)

    def _run_manual_auto_dub(self) -> None:
        wd = self.man_workdir.get().strip()
        if not wd or not (Path(wd) / "manifest.json").exists():
            messagebox.showerror("StreamDub", "Выберите папку с manifest.json.")
            return
        tok = self.wiz_token.get().strip()
        if tok != self.cfg.get("yandex_oauth_token", ""):
            self.raw_cfg = update_raw_config({"yandex_oauth_token": tok})
            self.cfg["yandex_oauth_token"] = tok
        args = ["dub", "--workdir", str(Path(wd).resolve()), "--auto-upload"]
        extra_env: dict[str, str] = {}
        if not self.wiz_lively.get() or not tok:
            args.append("--no-lively")
        else:
            extra_env["STREAMDUB_YANDEX_TOKEN"] = tok
        if self.wiz_del_orig.get():
            args.append("--delete-orig")
        self._set_busy(True, "Авто-загрузка и озвучка...")
        self._set_overall_progress(0, "Старт авто-загрузки...")
        self._set_stage_progress(0, "Подготовка...")
        self._spawn_engine(args, on_done=self._preload_latest, extra_env=extra_env)

    def _add_merge_files(self) -> None:
        files = filedialog.askopenfilenames(initialdir=str(self._default_browse_dir()), filetypes=[("MKV", "*.mkv"), ("All", "*.*")])
        for p in files:
            self.merge_list.insert("end", p)

    def _browse_merge_out(self) -> None:
        p = filedialog.asksaveasfilename(initialdir=str(self._default_browse_dir()), defaultextension=".mkv", filetypes=[("MKV", "*.mkv")])
        if p:
            self.merge_out.set(p)

    def _run_merge(self) -> None:
        items = [str(Path(p).resolve()) for p in self.merge_list.get(0, "end")]
        if len(items) < 2:
            messagebox.showerror("StreamDub", "Добавьте минимум 2 MKV-файла.")
            return
        out = self.merge_out.get().strip()
        if not out:
            messagebox.showerror("StreamDub", "Укажите путь для итогового файла.")
            return
        self._set_busy(True, "Склейка MKV...")
        self._set_overall_progress(0, "Старт склейки...")
        self._set_stage_progress(0, "Анализ частей...")
        self._spawn_engine(["merge", "--output", str(Path(out).resolve()), "--", *items], on_done=self._preload_latest)

    def _spawn_engine(self, args: list[str], on_done=None, on_probe=None, extra_env: dict[str, str] | None = None) -> None:
        env = os.environ.copy()
        env["PYTHONIOENCODING"] = "utf-8"
        env["PYTHONUNBUFFERED"] = "1"
        if extra_env:
            env.update(extra_env)

        with self._spawn_lock:
            if self.proc is not None and self.proc.poll() is None:
                messagebox.showwarning("StreamDub", "Уже выполняется операция. Дождитесь окончания или нажмите Остановить.")
                return
            self._stop_requested = False
            log_fh = None
            try:
                try:
                    if RUN_LOG_PATH.exists() and RUN_LOG_PATH.stat().st_size > 10 * 1024 * 1024:
                        rot = RUN_LOG_PATH.with_name("last_run.log.1")
                        shutil.copy2(RUN_LOG_PATH, rot)
                        RUN_LOG_PATH.unlink(missing_ok=True)
                    log_fh = RUN_LOG_PATH.open("a", encoding="utf-8", errors="replace")
                    log_fh.write(f"\n=== {time.strftime('%Y-%m-%d %H:%M:%S')} | {_redact_args_for_log(args)} ===\n")
                    log_fh.flush()
                except Exception:
                    log_fh = None

                popen_kwargs: dict[str, object] = {}
                if os.name == "nt":
                    popen_kwargs["creationflags"] = (
                        subprocess.CREATE_NO_WINDOW if hasattr(subprocess, "CREATE_NO_WINDOW") else 0
                    )
                else:
                    popen_kwargs["start_new_session"] = True

                proc = subprocess.Popen(
                    [resolve_python_console(), str(ENGINE_PATH)] + args,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    env=env,
                    **popen_kwargs,
                )
                self.proc = proc
            except Exception as exc:
                if log_fh is not None:
                    try:
                        log_fh.close()
                    except Exception:
                        pass
                self._set_busy(False)
                self.log_queue.put(f"[ERROR] Не удалось запустить процесс: {exc}")
                return

        if args and args[0] in ("pipeline", "download", "dub"):
            self._log(f"[Log] Полный журнал сохраняется в {RUN_LOG_PATH.name}")

        def worker() -> None:
            probe_payload = None
            merge_ready_payload = None
            merged_info_payload = None
            nonlocal log_fh
            try:
                assert proc.stdout is not None
                for raw in proc.stdout:
                    line = raw.rstrip("\r\n")
                    if log_fh is not None:
                        try:
                            log_fh.write(line + "\n")
                            log_fh.flush()
                        except Exception:
                            pass
                    if line.startswith("@@PROBE_JSON "):
                        try:
                            probe_payload = json.loads(line[len("@@PROBE_JSON "):])
                        except Exception:
                            pass
                        continue
                    if line.startswith("@@MERGE_READY "):
                        try:
                            merge_ready_payload = json.loads(line[len("@@MERGE_READY "):])
                        except Exception:
                            pass
                        continue
                    if line.startswith("@@MERGED_INFO "):
                        try:
                            merged_info_payload = json.loads(line[len("@@MERGED_INFO "):])
                        except Exception:
                            pass
                        continue
                    if line.startswith("@@PROGRESS "):
                        try:
                            pg = json.loads(line[len("@@PROGRESS "):])
                            self._ui(lambda d=pg: self._apply_progress(d))
                        except Exception:
                            pass
                        continue
                    if line.startswith("File: ") and line.lower().endswith((".mkv", ".xspf")):
                        self.last_ready_mkv = Path(line[6:].strip())
                    self.log_queue.put(line)
                rc = proc.wait()
                if log_fh is not None:
                    try:
                        log_fh.write(f"=== END (rc={rc}) ===\n")
                        log_fh.flush()
                        log_fh.close()
                    except Exception:
                        pass
                    log_fh = None
                if not self.closing:
                    self._ui(lambda: self._finish_engine(rc, on_done, on_probe, probe_payload, merge_ready_payload, merged_info_payload))
            except Exception as exc:
                if log_fh is not None:
                    try:
                        log_fh.write(f"[ERROR] {exc}\n")
                        log_fh.flush()
                        log_fh.close()
                    except Exception:
                        pass
                    log_fh = None
                if not self._stop_requested:
                    self.log_queue.put(f"[ERROR] {exc}")
                if not self.closing:
                    self._ui(lambda: self._finish_engine(1, None, None, None))
            finally:
                if log_fh is not None:
                    try:
                        log_fh.close()
                    except Exception:
                        pass
                    log_fh = None

        threading.Thread(target=worker, daemon=True).start()

    def _apply_progress(self, pg: dict) -> None:
        pct = float(pg.get("pct", 0.0))
        detail = str(pg.get("detail", ""))
        self._set_stage_progress(pct, detail)
        if "overall_pct" in pg:
            self._set_overall_progress(float(pg["overall_pct"]), str(pg.get("overall_detail") or ""))
        self._set_bg_progress(pg.get("bg"))

    def _set_stage_progress(self, pct: float, detail: str) -> None:
        if pct < 0:
            if not self.stage_indeterminate:
                self.pb_stage.configure(mode="indeterminate")
                self.pb_stage.start(14)
                self.stage_indeterminate = True
        else:
            if self.stage_indeterminate:
                self.pb_stage.stop()
                self.pb_stage.configure(mode="determinate")
                self.stage_indeterminate = False
            self.pb_stage["value"] = max(0.0, min(100.0, pct))
        self.lbl_stage.configure(text=detail[:50])

    def _set_overall_progress(self, pct: float, detail: str) -> None:
        self.pb_overall["value"] = max(0.0, min(100.0, pct))
        if detail:
            self.lbl_overall.configure(text=f"{pct:.0f}% | {detail[:44]}")

    def _set_bg_progress(self, bg: dict | None) -> None:
        if not isinstance(bg, dict):
            if getattr(self, "bg_indeterminate", False) and hasattr(self, "pb_bg"):
                self.pb_bg.stop()
                self.pb_bg.configure(mode="determinate")
                self.bg_indeterminate = False
            if getattr(self, "_bg_visible", False) and hasattr(self, "pb_bg"):
                self.lbl_bg_title.grid_remove()
                self.pb_bg.grid_remove()
                self.lbl_bg.grid_remove()
                self._bg_visible = False
            return

        if not hasattr(self, "pb_bg"):
            return

        if not getattr(self, "_bg_visible", False):
            self.lbl_bg_title.grid(row=2, column=0, sticky="w", padx=(0, 10), pady=2)
            self.pb_bg.grid(row=2, column=1, sticky="ew", pady=2)
            self.lbl_bg.grid(row=2, column=2, sticky="e", padx=(10, 0), pady=2)
            self._bg_visible = True

        pct = float(bg.get("pct", 0.0))
        if pct < 0:
            if not self.bg_indeterminate:
                self.pb_bg.configure(mode="indeterminate")
                self.pb_bg.start(14)
                self.bg_indeterminate = True
        else:
            if self.bg_indeterminate:
                self.pb_bg.stop()
                self.pb_bg.configure(mode="determinate")
                self.bg_indeterminate = False
            self.pb_bg["value"] = max(0.0, min(100.0, pct))

        od = str(bg.get("overall_detail") or "").strip()
        det = str(bg.get("detail") or "").strip()
        if ": " in od:
            part_pfx = od.split(": ", 1)[0]
            lbl_txt = f"{part_pfx}: {det}" if det else od
        else:
            lbl_txt = det or od
        self.lbl_bg.configure(text=lbl_txt[:50])

    def _set_busy(self, busy: bool, status_text: str = "") -> None:
        self._is_busy_state = busy
        state_btn = "disabled" if busy else "normal"
        for btn_attr in (
            "btn_probe",
            "btn_paste_probe",
            "btn_pick_file",
            "btn_start",
            "btn_man_dub",
            "btn_man_auto_dub",
            "btn_man_merge",
            "btn_downloads_browse",
            "btn_downloads_default",
            "ent_downloads_dir",
        ):
            btn = getattr(self, btn_attr, None)
            if btn is not None:
                btn.configure(state=state_btn)
        if hasattr(self, "btn_merge_now"):
            self.btn_merge_now.configure(state=state_btn if self.merge_ready_data else "disabled")
        self.btn_stop.configure(state="normal" if busy else "disabled")
        if status_text:
            self.lbl_overall.configure(text=status_text)

    def _finish_engine(
        self,
        rc: int,
        on_done,
        on_probe,
        probe_payload,
        merge_ready_payload=None,
        merged_info_payload=None,
    ) -> None:
        self._set_busy(False)
        self._set_bg_progress(None)
        if self._stop_requested:
            self._set_stage_progress(0.0, "Остановлено")
            self.lbl_overall.configure(text="Остановлено пользователем")
        elif rc == 0:
            if on_probe and not probe_payload:
                self._set_stage_progress(0.0, "Нет данных")
                self.lbl_overall.configure(text="Анализ завершен без данных о видео")
            else:
                self._set_stage_progress(100.0, "Готово")
                self._set_overall_progress(100.0, "Завершено успешно")
            if on_probe and probe_payload:
                on_probe(probe_payload)
            if on_done:
                on_done()
            if merged_info_payload:
                if merged_info_payload.get("skipped_merge_low_disk"):
                    self.root.after(150, lambda d=merged_info_payload: self._handle_playlist_fallback(d))
                else:
                    self.root.after(150, lambda d=merged_info_payload: self._prompt_delete_part_sources(d))
            elif merge_ready_payload and merge_ready_payload.get("can_prompt_merge"):
                self._update_merge_banner(merge_ready_payload, prompt_dialog=True)
        else:
            self._set_stage_progress(0.0, f"Ошибка (код {rc})")
            self.lbl_overall.configure(text=f"Остановлено / ошибка (код {rc})")
        if self.last_ready_mkv and self.last_ready_mkv.exists():
            self.btn_open_vlc.configure(state="normal")

    def _stop_process(self) -> None:
        if self.proc and self.proc.poll() is None:
            self._stop_requested = True
            _kill_process_tree(self.proc)
            self._log("[Остановлено пользователем]")

    def _open_path(self, path: Path) -> None:
        path.mkdir(parents=True, exist_ok=True)
        _open_in_os(path)

    def _open_last_mkv(self) -> None:
        if not self.last_ready_mkv or not self.last_ready_mkv.exists():
            return
        vlc = resolve_vlc(self.raw_cfg)
        if vlc and vlc.exists():
            subprocess.Popen([str(vlc), str(self.last_ready_mkv)])
        else:
            _open_in_os(self.last_ready_mkv)

    def _ui(self, fn) -> None:
        if self.closing:
            return
        try:
            self.root.after(0, fn)
        except (RuntimeError, tk.TclError):
            pass

    def _update_disk_label_now(self) -> None:
        if self.closing:
            return
        try:
            target = self._downloads_dir()
            drive = target.drive or (BASE_DIR.drive if os.name == "nt" else "")
            if drive:
                root_path = drive + "\\"
                lbl = drive + "\\"
            else:
                cand = target
                while not cand.exists() and cand != cand.parent:
                    cand = cand.parent
                root_path = str(cand if cand.exists() else BASE_DIR)
                lbl = str(target)
            free_gb = shutil.disk_usage(root_path).free / (1024 ** 3)
            self.disk_label.configure(text=f"Свободно на {lbl}: {free_gb:.1f} ГБ")
        except Exception:
            pass

    def _refresh_disk_label(self) -> None:
        if self._disk_timer_id is not None:
            try:
                self.root.after_cancel(self._disk_timer_id)
            except tk.TclError:
                pass
            self._disk_timer_id = None
        if self.closing:
            return
        self._update_disk_label_now()
        if not self.closing:
            self._disk_timer_id = self.root.after(4000, self._refresh_disk_label)

    def _start_async_env_check(self) -> None:
        if self.closing:
            return

        def worker() -> None:
            try:
                resolved = resolve_runtime_config(self.raw_cfg)
                diag = collect_diagnostics(self.raw_cfg)
                _trace_startup("env_ready")
                missing_req = diag.get("missing_required") or []
                missing_pkg = diag.get("missing_packages") or []
                if not missing_req and not missing_pkg:
                    ff_p = diag["tools"]["ffmpeg"]["path"]
                    yt_p = diag["tools"]["yt_dlp"]["path"]
                    yt_lbl = diag.get("yt_cookies_label") or "анонимно"
                    msg = f"[Env OK] Python {diag['python_version']} | ffmpeg: {ff_p} | yt-dlp: {yt_p} | YouTube: {yt_lbl}"
                else:
                    items = missing_pkg + missing_req
                    msg = f"[Env WARN] Отсутствуют компоненты: {', '.join(items)}. Нажмите кнопку 'Окружение' для диагностики."
                self._ui(lambda r=resolved, m=msg: self._apply_async_env(r, m))
            except Exception as exc:
                _trace_startup(f"env_error:{exc}")
                self._log(f"[Env WARN] Ошибка проверки окружения: {exc}")

        threading.Thread(target=worker, daemon=True).start()

    def _apply_async_env(self, resolved: dict, msg: str) -> None:
        if self.closing:
            return
        tok = self.cfg.get("yandex_oauth_token")
        dl_cur = self.cfg.get("downloads_dir")
        self.cfg.update(resolved)
        if tok is not None:
            self.cfg["yandex_oauth_token"] = tok
        if dl_cur is not None:
            self.cfg["downloads_dir"] = dl_cur
        self._log(msg)

    def _show_env_dialog(self) -> None:
        unsaved_tok = self.wiz_token.get()
        cfg_tok = self.cfg.get("yandex_oauth_token")
        unsaved_dl = self.wiz_downloads_dir.get() if hasattr(self, "wiz_downloads_dir") else ""
        cfg_dl = self.cfg.get("downloads_dir")
        self.raw_cfg = load_raw_config()
        self.cfg = resolve_runtime_config(self.raw_cfg)
        if cfg_tok is not None:
            self.cfg["yandex_oauth_token"] = cfg_tok
        if cfg_dl is not None:
            self.cfg["downloads_dir"] = cfg_dl
        self.wiz_token.set(unsaved_tok)
        if hasattr(self, "wiz_downloads_dir") and unsaved_dl:
            self.wiz_downloads_dir.set(unsaved_dl)
        self._update_disk_label_now()
        diag = collect_diagnostics(self.raw_cfg)
        report = format_diagnostics_text(diag)
        self._log("[Окружение]\n" + report)

        win = tk.Toplevel(self.root)
        win.title("StreamDub - Диагностика окружения")
        win.geometry("760x440")
        win.configure(bg=self.colors["bg"])
        win.transient(self.root)
        win.grab_set()

        _, mono_font = _platform_fonts()
        box = scrolledtext.ScrolledText(
            win,
            bg="#0f1218",
            fg="#d8e1f0",
            font=(mono_font, 9),
            relief="flat",
            wrap="word",
        )
        box.pack(fill="both", expand=True, padx=12, pady=(12, 8))
        box.insert("1.0", report)
        box.configure(state="disabled")

        btn_row = ttk.Frame(win, style="Bg.TFrame")
        btn_row.pack(fill="x", padx=12, pady=(0, 12))
        ttk.Button(btn_row, text="Закрыть", style="Accent.TButton", command=win.destroy).pack(side="right")

    def _log(self, msg: str) -> None:
        self.log_queue.put(msg)

    def _poll_logs(self) -> None:
        if self.closing:
            return
        batch: list[str] = []
        try:
            for _ in range(200):
                batch.append(self.log_queue.get_nowait())
        except queue.Empty:
            pass
        if batch:
            self.log_box.insert("end", "\n".join(batch) + "\n")
            try:
                line_cnt = int(float(self.log_box.index("end-1c")))
                if line_cnt > 2000:
                    self.log_box.delete("1.0", f"{line_cnt - 2000}.0")
            except tk.TclError:
                pass
            self.log_box.see("end")
        if not self.closing:
            delay = 15 if len(batch) == 200 else 100
            self.root.after(delay, self._poll_logs)

    def _on_close(self) -> None:
        if self.proc and self.proc.poll() is None:
            if not messagebox.askyesno("StreamDub", "Процесс еще выполняется. Остановить и закрыть окно?"):
                return
            self._stop_requested = True
            _kill_process_tree(self.proc)
        self.closing = True
        if self._disk_timer_id is not None:
            try:
                self.root.after_cancel(self._disk_timer_id)
            except tk.TclError:
                pass
            self._disk_timer_id = None
        try:
            self.root.destroy()
        finally:
            self.root.quit()


def _show_fatal_error(msg: str) -> None:
    try:
        messagebox.showerror("StreamDub - Ошибка запуска", msg)
        return
    except Exception:
        pass
    if os.name == "nt":
        try:
            import ctypes

            ctypes.windll.user32.MessageBoxW(0, msg, "StreamDub - Ошибка запуска", 0x10)
            return
        except Exception:
            pass
    print(msg, file=sys.stderr)


if __name__ == "__main__":
    try:
        _trace_startup("launch", reset=True)
        root = tk.Tk()
        _trace_startup("tk_ready")
        StreamDubApp(root)
        _trace_startup("app_ready")
        _trace_startup("mainloop_enter")
        root.mainloop()
    except Exception:
        tb = traceback.format_exc()
        _trace_startup("crash")
        crash_log = BASE_DIR / "StreamDub_crash.log"
        try:
            crash_log.write_text(tb, encoding="utf-8")
        except Exception:
            pass
        _show_fatal_error(f"Критическая ошибка запуска StreamDub.\nПодробности сохранены в {crash_log}:\n\n{tb[-1200:]}")
        raise
