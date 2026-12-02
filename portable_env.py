from __future__ import annotations

import importlib.metadata
import importlib.util
import json
import os
import platform
import re
import shutil
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

try:
    import msvcrt
except ImportError:
    msvcrt = None  # type: ignore[assignment]

try:
    import fcntl
except ImportError:
    fcntl = None  # type: ignore[assignment]

try:
    import winreg
except ImportError:
    winreg = None


BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "config.json"
REQUIREMENTS_PATH = BASE_DIR / "requirements.txt"

DEFAULT_CONFIG: dict[str, Any] = {
    "ffmpeg": "",
    "ffprobe": "",
    "yt_dlp": "",
    "node": "",
    "vot_cli": "",
    "vlc": "",
    "downloads_dir": "downloads",
    "default_quality": 1440,
    "cloud_chunk_sec": 14400,
    "workers": 12,
    "source_lang": "en",
    "target_lang": "ru",
    "yandex_oauth_token": "",
    "yt_cookies_mode": "auto",
    "yt_cookies_file": "cookies.txt",
    "yt_cookies_browser": "",
    "route_mode": "auto",
}


def _exe_name(stem: str) -> str:
    return f"{stem}.exe" if os.name == "nt" else stem


def _platform_vot_names() -> list[str]:
    if os.name == "nt":
        return ["vot-windows-x64.exe", "vot-cli.exe", "vot-cli"]
    arch = platform.machine().lower()
    is_arm = arch in ("arm64", "aarch64")
    if sys.platform == "darwin":
        return ["vot-darwin-arm64", "vot-darwin-x64", "vot-cli"] if is_arm else ["vot-darwin-x64", "vot-darwin-arm64", "vot-cli"]
    return ["vot-linux-arm64", "vot-linux-x64", "vot-cli"] if is_arm else ["vot-linux-x64", "vot-linux-arm64", "vot-cli"]


def _build_tool_hints() -> dict[str, str]:
    py_cmd = "python" if os.name == "nt" else "python3"
    if os.name == "nt":
        return {
            "ffmpeg": "Установите FFmpeg (winget install -e --id Gyan.FFmpeg) или положите ffmpeg.exe в папку bin/",
            "ffprobe": "Положите ffprobe.exe рядом с ffmpeg.exe, в папку bin/ или добавьте FFmpeg в PATH",
            "yt_dlp": "Выполните pip install -r requirements.txt или положите yt-dlp.exe в папку bin/",
            "vot_cli": f"Выполните {py_cmd} bootstrap.py --install-vot или положите vot-windows-x64.exe в папку bin/",
            "js_runtime": "Опционально для YouTube: установите Node.js (winget install OpenJS.NodeJS.LTS) или положите node.exe в bin/",
            "vlc": "Опционально: установите VLC media player (winget install VideoLAN.VLC); иначе MKV откроется системным плеером",
        }
    if sys.platform == "darwin":
        return {
            "ffmpeg": "Установите FFmpeg (brew install ffmpeg) или положите бинарник ffmpeg в папку bin/",
            "ffprobe": "Установите FFmpeg (brew install ffmpeg) или положите ffprobe в папку bin/",
            "yt_dlp": "Выполните pip install -r requirements.txt (или brew install yt-dlp) либо положите yt-dlp в bin/",
            "vot_cli": f"Выполните {py_cmd} bootstrap.py --install-vot или положите vot-darwin-* / vot-cli в папку bin/",
            "js_runtime": "Опционально для YouTube: установите Node.js (brew install node) или добавьте node/deno/bun в PATH",
            "vlc": "Опционально: установите VLC (/Applications/VLC.app или brew install --cask vlc); иначе MKV откроется системным плеером",
        }
    return {
        "ffmpeg": "Установите FFmpeg через менеджер пакетов (sudo apt install ffmpeg / dnf / pacman) или положите ffmpeg в папку bin/",
        "ffprobe": "Установите FFmpeg или положите ffprobe рядом с ffmpeg в папку bin/",
        "yt_dlp": "Выполните pip install -r requirements.txt или положите yt-dlp в папку bin/",
        "vot_cli": f"Выполните {py_cmd} bootstrap.py --install-vot или положите vot-linux-* / vot-cli в папку bin/",
        "js_runtime": "Опционально для YouTube: установите Node.js, Deno или Bun и добавьте в PATH",
        "vlc": "Опционально: установите VLC (sudo apt install vlc); иначе MKV откроется системным плеером",
    }


TOOL_HINTS: dict[str, str] = _build_tool_hints()


_CONFIG_THREAD_LOCK = threading.RLock()
_CONFIG_LOCK_PATH = CONFIG_PATH.with_suffix(".lock")

_DIST_TO_IMPORT_MAP: dict[str, str] = {
    "yt-dlp": "yt_dlp",
    "yt-dlp-ejs": "yt_dlp_ejs",
    "pillow": "PIL",
    "beautifulsoup4": "bs4",
    "pyyaml": "yaml",
    "python-dateutil": "dateutil",
    "pycryptodome": "Crypto",
    "pywin32": "win32api",
}


@contextmanager
def _config_file_lock() -> Iterator[None]:
    """Serialize config.json access across threads and child/parent processes."""
    with _CONFIG_THREAD_LOCK:
        CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
        lock_path = CONFIG_PATH.with_suffix(".lock")
        fh = lock_path.open("a+b")
        locked = False
        try:
            if msvcrt is not None:
                deadline = time.monotonic() + 5.0
                while True:
                    try:
                        fh.seek(0)
                        msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
                        locked = True
                        break
                    except OSError:
                        if time.monotonic() >= deadline:
                            break
                        time.sleep(0.02)
                if not locked:
                    raise TimeoutError(f"Таймаут ожидания блокировки {CONFIG_PATH.name} (>5с)")
            elif fcntl is not None:
                deadline = time.monotonic() + 5.0
                while True:
                    try:
                        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                        locked = True
                        break
                    except OSError:
                        if time.monotonic() >= deadline:
                            break
                        time.sleep(0.02)
                if not locked:
                    raise TimeoutError(f"Таймаут ожидания блокировки {CONFIG_PATH.name} (>5с)")
            yield
        finally:
            if locked and msvcrt is not None:
                try:
                    fh.seek(0)
                    msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            elif locked and fcntl is not None:
                try:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
            try:
                fh.close()
            except OSError:
                pass


def _backup_corrupt_config(reason: str) -> None:
    """Save a backup copy of invalid config.json to config.json.corrupt."""
    try:
        if CONFIG_PATH.is_file() and CONFIG_PATH.stat().st_size > 0:
            corrupt_bak = CONFIG_PATH.with_suffix(".json.corrupt")
            shutil.copy2(CONFIG_PATH, corrupt_bak)
            print(
                f"[Warn] config.json поврежден ({reason}); резервная копия сохранена в {corrupt_bak.name}",
                file=sys.stderr,
                flush=True,
            )
    except OSError:
        pass


def _load_raw_config_unlocked() -> tuple[dict[str, Any], bool]:
    """Load config.json without acquiring the lock; returns (cfg, parsed_ok)."""
    cfg = dict(DEFAULT_CONFIG)
    if not CONFIG_PATH.is_file():
        return cfg, True
    try:
        loaded = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            for k, v in loaded.items():
                if not str(k).startswith("_"):
                    cfg[k] = v
            return cfg, True
        _backup_corrupt_config(f"корневой JSON должен быть объектом, получено {type(loaded).__name__}")
        return cfg, False
    except Exception as exc:
        _backup_corrupt_config(str(exc))
        return cfg, False


def load_raw_config() -> dict[str, Any]:
    """Load config.json merged over DEFAULT_CONFIG under cross-process lock."""
    with _config_file_lock():
        cfg, _ = _load_raw_config_unlocked()
        return cfg


def _save_raw_config_unlocked(raw_cfg: dict[str, Any]) -> None:
    """Atomically write clean user settings to config.json using temp file and os.replace."""
    clean = {k: v for k, v in raw_cfg.items() if not str(k).startswith("_")}
    payload = json.dumps(clean, ensure_ascii=False, indent=2) + "\n"
    tmp_path = CONFIG_PATH.with_name(f".{CONFIG_PATH.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    try:
        with tmp_path.open("w", encoding="utf-8") as f:
            f.write(payload)
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        for attempt in range(5):
            try:
                os.replace(tmp_path, CONFIG_PATH)
                return
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(0.02 * (attempt + 1))
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def save_raw_config(raw_cfg: dict[str, Any]) -> None:
    """Persist only clean user settings atomically under lock."""
    with _config_file_lock():
        _save_raw_config_unlocked(raw_cfg)


def update_raw_config(updates: dict[str, Any]) -> dict[str, Any]:
    """Atomically load, merge persistent updates, and save config.json under lock."""
    with _config_file_lock():
        raw, parsed_ok = _load_raw_config_unlocked()
        if CONFIG_PATH.is_file() and not parsed_ok:
            raise RuntimeError(
                f"Отказ перезаписи поврежденного {CONFIG_PATH.name} во избежание потери настроек; "
                f"проверьте {CONFIG_PATH.with_suffix('.json.corrupt').name}"
            )
        for k, v in updates.items():
            if not str(k).startswith("_"):
                raw[k] = v
        _save_raw_config_unlocked(raw)
        return raw


def _expand_path(raw_value: Any) -> Path | None:
    if not isinstance(raw_value, str):
        return None
    val = raw_value.strip()
    if not val or val.lower() == "auto":
        return None
    expanded = os.path.expanduser(os.path.expandvars(val))
    p = Path(expanded)
    if not p.is_absolute():
        p = BASE_DIR / p
    return p


def _resolve_configured_file(raw_value: Any) -> Path | None:
    p = _expand_path(raw_value)
    if p is None:
        return None
    try:
        if p.is_file():
            return p.resolve()
    except OSError:
        return None
    return None


def _first_existing_file(candidates: list[Path]) -> Path | None:
    for cand in candidates:
        try:
            if cand.is_file():
                return cand.resolve()
        except OSError:
            continue
    return None


def _which_exe(name: str) -> Path | None:
    hit = shutil.which(name)
    if not hit:
        return None
    p = Path(hit)
    try:
        if p.is_file():
            return p.resolve()
    except OSError:
        return None
    return None


def _winget_ffmpeg_candidates(exe_name: str) -> list[Path]:
    local_app = os.environ.get("LOCALAPPDATA", "").strip()
    if not local_app:
        return []
    out: list[Path] = [Path(local_app) / "Microsoft" / "WinGet" / "Links" / exe_name]
    pkgs = Path(local_app) / "Microsoft" / "WinGet" / "Packages"
    try:
        if pkgs.is_dir():
            for pattern in (f"Gyan.FFmpeg*/*/bin/{exe_name}", f"Gyan.FFmpeg*/bin/{exe_name}"):
                hits = sorted(pkgs.glob(pattern), reverse=True)
                out.extend(hits)
    except OSError:
        pass
    return out


def _common_ffmpeg_candidates(exe_name: str) -> list[Path]:
    if os.name == "nt":
        cands: list[Path] = _winget_ffmpeg_candidates(exe_name)
        cands.append(Path("C:/ffmpeg/bin") / exe_name)
        for env_var in ("ProgramFiles", "ProgramFiles(x86)"):
            base = os.environ.get(env_var, "").strip()
            if base:
                cands.append(Path(base) / "ffmpeg" / "bin" / exe_name)
        return cands
    return [
        Path("/opt/homebrew/bin") / exe_name,
        Path("/usr/local/bin") / exe_name,
        Path("/usr/bin") / exe_name,
        Path.home() / ".local" / "bin" / exe_name,
    ]


def resolve_python_console() -> str:
    """Return python.exe sibling when running under pythonw.exe so CLI subprocesses can attach pipes."""
    exe = Path(sys.executable)
    if exe.name.lower() == "pythonw.exe":
        sibling = exe.with_name("python.exe")
        try:
            if sibling.is_file():
                return str(sibling)
        except OSError:
            pass
    return sys.executable


def resolve_pythonw(python_exe: str | Path) -> Path:
    """Return sibling pythonw.exe for windowless GUI launch, falling back to python_exe."""
    p = Path(python_exe)
    if p.name.lower() == "pythonw.exe":
        return p
    sibling = p.with_name("pythonw.exe")
    try:
        if sibling.is_file():
            return sibling
    except OSError:
        pass
    return p


def resolve_downloads_dir(raw_cfg: dict[str, Any]) -> Path:
    """Resolve downloads directory portably, falling back to BASE_DIR/downloads if drive is missing."""
    raw = str(raw_cfg.get("downloads_dir") or "").strip()
    if not raw or raw.lower() == "auto":
        return (BASE_DIR / "downloads").resolve()
    expanded = os.path.expanduser(os.path.expandvars(raw))
    p = Path(expanded)
    if not p.is_absolute():
        return (BASE_DIR / p).resolve()
    try:
        if p.anchor and Path(p.anchor).exists():
            return Path(os.path.abspath(str(p)))
    except OSError:
        pass
    return (BASE_DIR / "downloads").resolve()


def resolve_ffmpeg(raw_cfg: dict[str, Any]) -> Path | None:
    """Find ffmpeg via config, bundled bin/, PATH, or common OS installation paths."""
    configured = _resolve_configured_file(raw_cfg.get("ffmpeg"))
    if configured:
        return configured
    exe = _exe_name("ffmpeg")
    bundled = _first_existing_file([
        BASE_DIR / "bin" / exe,
        BASE_DIR / "bin" / "ffmpeg" / exe,
        BASE_DIR / "bin" / "ffmpeg" / "bin" / exe,
    ])
    if bundled:
        return bundled
    from_path = _which_exe("ffmpeg")
    if from_path:
        return from_path
    return _first_existing_file(_common_ffmpeg_candidates(exe))


def resolve_ffprobe(raw_cfg: dict[str, Any], ffmpeg_path: Path | None = None) -> Path | None:
    """Find ffprobe via config, alongside ffmpeg, bundled bin/, PATH, or common OS paths."""
    configured = _resolve_configured_file(raw_cfg.get("ffprobe"))
    if configured:
        return configured
    exe = _exe_name("ffprobe")
    if ffmpeg_path is not None:
        sibling = _first_existing_file([ffmpeg_path.parent / exe])
        if sibling:
            return sibling
    bundled = _first_existing_file([
        BASE_DIR / "bin" / exe,
        BASE_DIR / "bin" / "ffmpeg" / exe,
        BASE_DIR / "bin" / "ffmpeg" / "bin" / exe,
    ])
    if bundled:
        return bundled
    from_path = _which_exe("ffprobe")
    if from_path:
        return from_path
    return _first_existing_file(_common_ffmpeg_candidates(exe))


def resolve_yt_dlp(raw_cfg: dict[str, Any]) -> list[str] | None:
    """Find yt-dlp as an executable command list ([exe] or [python, -m, yt_dlp])."""
    configured = _resolve_configured_file(raw_cfg.get("yt_dlp"))
    if configured:
        return [str(configured)]
    yt_bin = _exe_name("yt-dlp")
    bundled = _first_existing_file([BASE_DIR / "bin" / yt_bin])
    if bundled:
        return [str(bundled)]
    py_dir = Path(sys.executable).resolve().parent
    scripts_sub = "Scripts" if os.name == "nt" else "bin"
    py_sibling = _first_existing_file([
        py_dir / scripts_sub / yt_bin,
        py_dir / yt_bin,
    ])
    if py_sibling:
        return [str(py_sibling)]
    from_path = _which_exe("yt-dlp")
    if from_path:
        return [str(from_path)]
    if importlib.util.find_spec("yt_dlp") is not None:
        return [resolve_python_console(), "-m", "yt_dlp"]
    return None


def resolve_js_runtime(raw_cfg: dict[str, Any]) -> tuple[str | None, Path | None]:
    """Find Node.js, Deno, or Bun for yt-dlp --js-runtimes."""
    configured = _resolve_configured_file(raw_cfg.get("node"))
    if configured:
        return (f"node:{configured}", configured)
    node_bin = _exe_name("node")
    bundled = _first_existing_file([BASE_DIR / "bin" / node_bin])
    if bundled:
        return (f"node:{bundled}", bundled)
    from_path = _which_exe("node")
    if from_path:
        return (f"node:{from_path}", from_path)
    common_node: list[Path] = []
    if os.name == "nt":
        for env_var in ("ProgramFiles", "ProgramFiles(x86)"):
            base = os.environ.get(env_var, "").strip()
            if base:
                common_node.append(Path(base) / "nodejs" / node_bin)
        local_app = os.environ.get("LOCALAPPDATA", "").strip()
        if local_app:
            common_node.append(Path(local_app) / "Programs" / "nodejs" / node_bin)
    else:
        common_node.extend([
            Path("/opt/homebrew/bin/node"),
            Path("/usr/local/bin/node"),
            Path("/usr/bin/node"),
        ])
    node_hit = _first_existing_file(common_node)
    if node_hit:
        return (f"node:{node_hit}", node_hit)
    for rt_name in ("deno", "bun"):
        rt_bundled = _first_existing_file([BASE_DIR / "bin" / _exe_name(rt_name)])
        if rt_bundled:
            return (f"{rt_name}:{rt_bundled}", rt_bundled)
        rt_hit = _which_exe(rt_name)
        if rt_hit:
            return (f"{rt_name}:{rt_hit}", rt_hit)
    return (None, None)


def resolve_vot_cli(raw_cfg: dict[str, Any]) -> Path | None:
    """Find vot-cli executable via config, bundled bin/, PATH, or user bin dirs."""
    configured = _resolve_configured_file(raw_cfg.get("vot_cli"))
    if configured:
        return configured
    plat_names = _platform_vot_names()
    bundled = _first_existing_file([BASE_DIR / "bin" / name for name in plat_names])
    if bundled:
        return bundled
    seen: list[str] = []
    for cand_name in ("vot-cli", "vot-cli-live", *plat_names):
        if cand_name not in seen:
            seen.append(cand_name)
            hit = _which_exe(cand_name)
            if hit:
                return hit
    if os.name != "nt":
        posix_cands = [
            Path.home() / ".bun" / "bin" / "vot-cli",
            Path.home() / ".npm-global" / "bin" / "vot-cli",
            Path("/usr/local/bin/vot-cli"),
        ]
        hit = _first_existing_file(posix_cands)
        if hit:
            return hit
    return None


def resolve_vlc(raw_cfg: dict[str, Any]) -> Path | None:
    """Find VLC media player via config, PATH, standard install dirs, or Windows registry."""
    configured = _resolve_configured_file(raw_cfg.get("vlc"))
    if configured:
        return configured
    from_path = _which_exe("vlc")
    if from_path:
        return from_path
    if os.name == "nt":
        cands: list[Path] = []
        for env_var in ("ProgramFiles", "ProgramFiles(x86)"):
            base = os.environ.get(env_var, "").strip()
            if base:
                cands.append(Path(base) / "VideoLAN" / "VLC" / "vlc.exe")
        hit = _first_existing_file(cands)
        if hit:
            return hit
        if winreg is not None:
            for subkey in (r"SOFTWARE\VideoLAN\VLC", r"SOFTWARE\WOW6432Node\VideoLAN\VLC"):
                try:
                    with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, subkey) as key:
                        install_dir, _ = winreg.QueryValueEx(key, "InstallDir")
                        if isinstance(install_dir, str) and install_dir.strip():
                            reg_vlc = Path(install_dir.strip()) / "vlc.exe"
                            if reg_vlc.is_file():
                                return reg_vlc.resolve()
                except OSError:
                    continue
        return None
    if sys.platform == "darwin":
        return _first_existing_file([
            Path("/Applications/VLC.app/Contents/MacOS/VLC"),
            Path.home() / "Applications" / "VLC.app" / "Contents" / "MacOS" / "VLC",
        ])
    return _first_existing_file([
        Path("/usr/bin/vlc"),
        Path("/snap/bin/vlc"),
        Path("/var/lib/flatpak/exports/bin/org.videolan.VLC"),
    ])


def _eval_env_marker(marker_str: str) -> bool:
    """Evaluate common PEP 508 environment markers cleanly without requiring external libs."""
    m_txt = marker_str.strip()
    if not m_txt:
        return True
    try:
        from packaging.markers import Marker  # type: ignore

        return bool(Marker(m_txt).evaluate())
    except Exception:
        pass
    py_ver = f"{sys.version_info.major}.{sys.version_info.minor}"
    py_full = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    env_vars = {
        "sys_platform": sys.platform,
        "os_name": os.name,
        "platform_system": platform.system(),
        "python_version": py_ver,
        "python_full_version": py_full,
    }
    m = re.match(r"^(sys_platform|os_name|platform_system|python_version|python_full_version)\s*(==|!=|>=|<=|>|<)\s*['\"]([^'\"]+)['\"]$", m_txt)
    if not m:
        return True
    key, op, rhs = m.groups()
    lhs = env_vars[key]
    if key.startswith("python_"):
        lt = _parse_ver_tuple(lhs)
        rt = _parse_ver_tuple(rhs)
        ops = {"==": lt == rt, "!=": lt != rt, ">=": lt >= rt, "<=": lt <= rt, ">": lt > rt, "<": lt < rt}
        return ops.get(op, True)
    ops_s = {"==": lhs == rhs, "!=": lhs != rhs, ">=": lhs >= rhs, "<=": lhs <= rhs, ">": lhs > rhs, "<": lhs < rhs}
    return ops_s.get(op, True)


def parse_requirements(req_path: Path = REQUIREMENTS_PATH) -> list[tuple[str, str, str]]:
    """Parse requirements.txt into (raw_spec, dist_name, import_name) tuples, honoring PEP 508 markers."""
    if not req_path.is_file():
        return []
    entries: list[tuple[str, str, str]] = []
    for raw_line in req_path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line or line.startswith("-"):
            continue
        if ";" in line:
            spec_part, marker_part = line.split(";", 1)
            if not _eval_env_marker(marker_part):
                continue
        else:
            spec_part = line
        base_part = re.split(r"[<>=!~;\s]", spec_part.strip(), maxsplit=1)[0].strip()
        dist_name = base_part.split("[", 1)[0].strip()
        if not dist_name:
            continue
        norm_dist = dist_name.lower()
        import_name = _DIST_TO_IMPORT_MAP.get(norm_dist) or re.sub(r"[-.]+", "_", norm_dist)
        entries.append((spec_part.strip(), dist_name, import_name))
    return entries


def _parse_ver_tuple(ver: str) -> tuple[int, ...]:
    m = re.match(r"\s*(\d+(?:\.\d+)*)", ver)
    if not m:
        return ()
    return tuple(int(p) for p in m.group(1).split("."))


def _extract_min_version(raw_spec: str) -> str:
    m = re.search(r">=\s*([0-9][0-9.]*)", raw_spec)
    return m.group(1) if m else ""


def check_python_requirements(req_path: Path = REQUIREMENTS_PATH) -> list[dict[str, Any]]:
    """Check whether packages listed in requirements.txt are importable and meet minimum versions."""
    results: list[dict[str, Any]] = []
    for raw_spec, dist_name, import_name in parse_requirements(req_path):
        spec_found = importlib.util.find_spec(import_name) is not None
        version_str = ""
        for cand_name in (dist_name, import_name):
            try:
                version_str = importlib.metadata.version(cand_name)
                break
            except importlib.metadata.PackageNotFoundError:
                continue
        installed = spec_found or bool(version_str)
        min_ver = _extract_min_version(raw_spec)
        version_ok = installed and (
            not min_ver
            or (bool(version_str) and _parse_ver_tuple(version_str) >= _parse_ver_tuple(min_ver))
        )
        results.append({
            "spec": raw_spec,
            "package": dist_name,
            "import_name": import_name,
            "installed": installed,
            "version": version_str,
            "min_version": min_ver,
            "ok": version_ok,
        })
    return results


def resolve_yt_cookies_args(cfg: dict[str, Any]) -> tuple[list[str], str]:
    """Resolve portable yt-dlp cookie flags and a human-readable status label."""
    mode = str(cfg.get("yt_cookies_mode") or "auto").strip().lower()
    browser = str(cfg.get("yt_cookies_browser") or "").strip()
    raw_file = str(cfg.get("yt_cookies_file") or "cookies.txt").strip() or "cookies.txt"

    if mode == "none":
        return [], "выкл (анонимно)"
    if mode == "browser":
        if browser:
            return ["--cookies-from-browser", browser], f"браузер ({browser})"
        return [], "браузер не указан (анонимно)"
    if mode == "file":
        p = _resolve_configured_file(raw_file)
        if p is not None:
            return ["--cookies", str(p)], f"файл ({p.name})"
        return [], f"файл {raw_file} не найден (анонимно)"

    p = _resolve_configured_file(raw_file)
    if p is not None:
        return ["--cookies", str(p)], f"авто: файл ({p.name})"
    if browser:
        return ["--cookies-from-browser", browser], f"авто: браузер ({browser})"
    return [], "анонимно (положите cookies.txt рядом с программой)"


def resolve_runtime_config(raw_cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    """Build runtime configuration with dynamically resolved binary and directory paths."""
    cfg = dict(DEFAULT_CONFIG)
    if raw_cfg is not None:
        for k, v in raw_cfg.items():
            if not str(k).startswith("_"):
                cfg[k] = v

    downloads_dir = resolve_downloads_dir(cfg)
    ffmpeg = resolve_ffmpeg(cfg)
    ffprobe = resolve_ffprobe(cfg, ffmpeg_path=ffmpeg)
    yt_dlp_cmd = resolve_yt_dlp(cfg)
    js_runtime, js_path = resolve_js_runtime(cfg)
    vot_cli = resolve_vot_cli(cfg)
    vlc = resolve_vlc(cfg)
    yt_cookie_args, yt_cookie_label = resolve_yt_cookies_args(cfg)

    cfg["downloads_dir"] = str(downloads_dir)
    cfg["ffmpeg"] = str(ffmpeg) if ffmpeg else ""
    cfg["ffprobe"] = str(ffprobe) if ffprobe else ""
    cfg["yt_dlp"] = yt_dlp_cmd[0] if yt_dlp_cmd else ""
    cfg["_yt_dlp_cmd"] = yt_dlp_cmd or []
    cfg["node"] = str(js_path) if (js_path and js_runtime and js_runtime.startswith("node:")) else ""
    cfg["_js_runtime"] = js_runtime or ""
    cfg["vot_cli"] = str(vot_cli) if vot_cli else ""
    cfg["vlc"] = str(vlc) if vlc else ""
    cfg["_yt_cookies_args"] = yt_cookie_args
    cfg["_yt_cookies_label"] = yt_cookie_label
    return cfg


def collect_diagnostics(raw_cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    """Collect full diagnostics for Python, requirements.txt, and external CLI tools."""
    raw = load_raw_config() if raw_cfg is None else dict(raw_cfg)
    cfg = resolve_runtime_config(raw)

    py_ok = sys.version_info >= (3, 9)
    py_ver = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    tk_ok = importlib.util.find_spec("tkinter") is not None
    reqs = check_python_requirements(REQUIREMENTS_PATH)
    missing_packages = [r["spec"] for r in reqs if not r.get("ok", r["installed"])]

    tools: dict[str, dict[str, Any]] = {
        "ffmpeg": {
            "required": True,
            "ok": bool(cfg["ffmpeg"]),
            "path": cfg["ffmpeg"],
            "hint": TOOL_HINTS["ffmpeg"],
        },
        "ffprobe": {
            "required": True,
            "ok": bool(cfg["ffprobe"]),
            "path": cfg["ffprobe"],
            "hint": TOOL_HINTS["ffprobe"],
        },
        "yt_dlp": {
            "required": True,
            "ok": bool(cfg["_yt_dlp_cmd"]),
            "cmd": cfg["_yt_dlp_cmd"],
            "path": " ".join(cfg["_yt_dlp_cmd"]),
            "hint": TOOL_HINTS["yt_dlp"],
        },
        "vot_cli": {
            "required": True,
            "ok": bool(cfg["vot_cli"]),
            "path": cfg["vot_cli"],
            "hint": TOOL_HINTS["vot_cli"],
        },
        "js_runtime": {
            "required": False,
            "ok": bool(cfg["_js_runtime"]),
            "path": cfg["_js_runtime"],
            "hint": TOOL_HINTS["js_runtime"],
        },
        "vlc": {
            "required": False,
            "ok": bool(cfg["vlc"]),
            "path": cfg["vlc"],
            "hint": TOOL_HINTS["vlc"],
        },
    }

    missing_required: list[str] = []
    if not py_ok:
        missing_required.append("python")
    if not tk_ok:
        missing_required.append("tkinter")
    for name, info in tools.items():
        if info["required"] and not info["ok"]:
            missing_required.append(name)

    return {
        "base_dir": str(BASE_DIR),
        "config_path": str(CONFIG_PATH),
        "requirements_path": str(REQUIREMENTS_PATH),
        "downloads_dir": cfg["downloads_dir"],
        "python_ok": py_ok,
        "python_version": py_ver,
        "python_executable": sys.executable,
        "tkinter_ok": tk_ok,
        "requirements": reqs,
        "missing_packages": missing_packages,
        "tools": tools,
        "missing_required": missing_required,
        "ready": py_ok and tk_ok and (not missing_packages) and (not missing_required),
        "yt_cookies_active": bool(cfg.get("_yt_cookies_args")),
        "yt_cookies_label": str(cfg.get("_yt_cookies_label") or "анонимно"),
    }


def require_tools(cfg: dict[str, Any], names: list[str]) -> None:
    """Validate that required tools exist on disk before starting a stage, else raise RuntimeError."""
    missing: list[str] = []
    for name in names:
        if name == "yt_dlp":
            cmd = cfg.get("_yt_dlp_cmd")
            if cmd and len(cmd) > 0:
                if Path(cmd[0]).is_file() or shutil.which(cmd[0]):
                    continue
            raw_yt = str(cfg.get("yt_dlp") or "").strip()
            if raw_yt and Path(raw_yt).is_file():
                continue
            missing.append("yt_dlp")
        else:
            val = str(cfg.get(name) or "").strip()
            if not val:
                missing.append(name)
                continue
            try:
                if not Path(val).is_file():
                    missing.append(name)
            except OSError:
                missing.append(name)

    if not missing:
        return

    hints = [f"- {m}: {TOOL_HINTS.get(m, 'Установите инструмент и добавьте его в PATH')}" for m in missing]
    raise RuntimeError(
        "Не найдены обязательные компоненты: "
        + ", ".join(missing)
        + ".\nПоиск выполнялся в config.json, папке bin/ и системном PATH.\n"
        + "\n".join(hints)
    )


def format_diagnostics_text(diag: dict[str, Any]) -> str:
    """Format collect_diagnostics() output as a concise plain-text report."""
    lines: list[str] = [
        f"Рабочая папка: {diag['base_dir']}",
        f"Папка загрузок: {diag['downloads_dir']}",
        f"[{'OK' if diag['python_ok'] else 'MISSING'}] Python {diag['python_version']} ({diag['python_executable']})",
        f"[{'OK' if diag['tkinter_ok'] else 'MISSING'}] tkinter (GUI)",
    ]
    for req in diag.get("requirements", []):
        if req.get("ok", req["installed"]):
            ver = f" {req['version']}" if req.get("version") else ""
            lines.append(f"[OK] Python-модуль {req['package']}{ver}")
        elif req["installed"]:
            ver = req.get("version") or "?"
            lines.append(f"[MISSING] Python-модуль {req['package']} {ver} устарел (требуется {req['spec']})")
        else:
            lines.append(f"[MISSING] Python-модуль {req['spec']} (pip install -r requirements.txt)")

    for name, info in diag.get("tools", {}).items():
        if info["ok"]:
            lines.append(f"[OK] {name}: {info['path']}")
        else:
            tag = "MISSING" if info["required"] else "WARN"
            lines.append(f"[{tag}] {name}: не найден. {info['hint']}")

    lines.append(
        f"[{'OK' if diag.get('yt_cookies_active') else 'INFO'}] YouTube cookies: {diag.get('yt_cookies_label', 'анонимно')}"
    )
    return "\n".join(lines)
