from __future__ import annotations

import argparse
from collections import deque
import concurrent.futures
import contextlib
import copy
import errno
import hashlib
import http.client
import json
import math
import os
import random
import re
import shutil
import ssl
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

try:
    import requests
except ImportError:
    requests = None

from portable_env import (
    BASE_DIR,
    CONFIG_PATH,
    collect_diagnostics,
    format_diagnostics_text,
    load_raw_config,
    require_tools,
    resolve_runtime_config,
    update_raw_config,
)

VOD_CLIENT_ROTATION: List[str] = [
    "",
    "youtube:player_client=tv_samsung",
    "youtube:player_client=web_embedded",
    "youtube:player_client=android_vr",
    "youtube:player_client=tv_simply;formats=missing_pot",
]

VOD_COOKIE_CLIENT_ROTATION: List[str] = [
    "",
    "youtube:player_client=tv_samsung",
    "youtube:player_client=tv",
    "youtube:player_client=web_safari;formats=missing_pot",
    "youtube:player_client=web_embedded",
    "youtube:player_client=tv_downgraded",
]

LIVE_CLIENT_ROTATION: List[str] = [
    "",
    "youtube:player_client=tv_samsung;formats=missing_pot",
    "youtube:player_client=ios,web_safari,android_vr;formats=missing_pot",
    "youtube:player_client=web_embedded,ios;formats=missing_pot",
]

LIVE_COOKIE_CLIENT_ROTATION: List[str] = [
    "",
    "youtube:player_client=tv_samsung;formats=missing_pot",
    "youtube:player_client=tv;formats=missing_pot",
    "youtube:player_client=web_safari;formats=missing_pot",
    "youtube:player_client=web_embedded;formats=missing_pot",
]


class YtDlpAuthError(RuntimeError):
    pass


def _yt_cookies_args(cfg: Dict[str, Any]) -> List[str]:
    return list(cfg.get("_yt_cookies_args") or [])


def _live_clients(cfg: Dict[str, Any]) -> List[str]:
    return list(LIVE_COOKIE_CLIENT_ROTATION) if _yt_cookies_args(cfg) else list(LIVE_CLIENT_ROTATION)


def _vod_clients(cfg: Dict[str, Any]) -> List[str]:
    return list(VOD_COOKIE_CLIENT_ROTATION) if _yt_cookies_args(cfg) else list(VOD_CLIENT_ROTATION)


def _classify_ytdlp_error(exc: Exception, has_cookies: bool = False) -> Tuple[str, str]:
    parts = [
        str(getattr(exc, "stderr", None) or ""),
        str(getattr(exc, "stdout", None) or ""),
        str(exc or ""),
    ]
    combined = "\n".join(p for p in parts if p).strip()
    lines = [ln.strip() for ln in combined.splitlines() if ln.strip()]
    err_lines = [ln for ln in lines if "ERROR:" in ln]
    detail = (err_lines[-1] if err_lines else (lines[-1] if lines else str(exc)))[:220]
    low = combined.lower()
    if any(k in low for k in ("sign in to confirm", "not a bot", "too many requests", "http error 429", "confirm you")):
        if has_cookies:
            base_msg = "YouTube отклонил текущие cookies (антибот / ротация сессии Sign in / 429). Запросы yt-dlp остановлены. Экспортируйте свежий cookies.txt через окно инкогнито (и сразу закройте окно) или переключитесь на Firefox cookies / сделайте паузу."
        else:
            base_msg = "YouTube включил антибот-ограничение (Sign in / 429). Запросы yt-dlp остановлены для защиты IP/аккаунта. Подключите cookies.txt или Firefox cookies либо сделайте паузу."
        return (
            "antibot",
            f"{base_msg} [{detail}]" if detail else base_msg,
        )
    if any(k in low for k in ("could not copy", "dpapi", "failed to decrypt", "cookie database")) or (
        "permission denied" in low and "cookie" in low
    ):
        return (
            "cookie_err",
            "Не удалось прочитать cookies браузера (Chrome/Edge на Windows блокирует или шифрует базу через DPAPI). Используйте файл cookies.txt или Firefox.",
        )
    if any(
        k in low
        for k in (
            "requested format is not available",
            "no video formats found",
            "only images are available",
            "n challenge solving failed",
            "signature solving failed",
            "addondisposecallback",
        )
    ):
        base_msg = "YouTube не вернул видеоформаты (возможно, сломан JS-плеер yt-dlp - обновите yt-dlp / yt-dlp-ejs)."
        return (
            "format_err",
            f"{base_msg} [{detail}]" if detail else base_msg,
        )
    if any(
        k in low
        for k in (
            "getaddrinfo failed",
            "failed to resolve",
            "unable to download webpage",
            "connection refused",
            "connection reset",
            "network is unreachable",
            "timed out",
            "proxyerror",
            "name or service not known",
            "temporary failure in name resolution",
        )
    ):
        return ("offline", detail)
    return ("other", detail)

MAX_VOT_CHUNK_SEC: float = 14400.0
TAIL_GOP_ABSORB_SEC: float = 5.0
_PROGRESS_SINK_TLS = threading.local()
_PROGRESS_PRINT_LOCK = threading.Lock()


class _ProgressMuxer:
    """Thread-safe multiplexer keeping primary/background progress separated and monotonic."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._max_overall = 0.0
        self._seq = 0
        self._slots: Dict[str, Dict[str, Any]] = {}

    @staticmethod
    def _slot_priority(slot_key: str, seq: int) -> Tuple[int, int]:
        is_bg = 1 if slot_key.startswith("dub_") else 0
        return (is_bg, seq)

    def _build_payload_locked(self) -> Optional[Dict[str, Any]]:
        if not self._slots:
            return None
        ordered = sorted(
            self._slots.values(),
            key=lambda it: self._slot_priority(str(it["slot"]), int(it["seq"])),
        )
        p = ordered[0]
        s = ordered[1] if len(ordered) >= 2 else None
        payload: Dict[str, Any] = {
            "stage": p["stage"],
            "pct": p["pct"],
            "detail": p["detail"],
        }
        if self._max_overall > 0.0 or p["overall_pct"] is not None:
            payload["overall_pct"] = round(self._max_overall, 1)
        if p["overall_detail"] is not None:
            payload["overall_detail"] = p["overall_detail"]
        if s is not None:
            payload["bg"] = {
                "slot": s["slot"],
                "stage": s["stage"],
                "pct": s["pct"],
                "detail": s["detail"],
                "overall_detail": s["overall_detail"] or "",
            }
        else:
            payload["bg"] = None
        return payload

    def _emit(
        self,
        slot_key: str,
        stage: str,
        pct: float,
        detail: str,
        overall_pct: Optional[float],
        overall_detail: Optional[str],
    ) -> None:
        with self._lock:
            existing = self._slots.get(slot_key)
            if existing is not None:
                seq = int(existing["seq"])
            else:
                self._seq += 1
                seq = self._seq
            self._slots[slot_key] = {
                "slot": slot_key,
                "seq": seq,
                "stage": stage,
                "pct": round(float(pct), 1),
                "detail": detail,
                "overall_pct": overall_pct,
                "overall_detail": overall_detail,
            }
            if overall_pct is not None:
                self._max_overall = max(self._max_overall, min(100.0, float(overall_pct)))
            payload = self._build_payload_locked()
        if payload is not None:
            with _PROGRESS_PRINT_LOCK:
                print("@@PROGRESS " + json.dumps(payload, ensure_ascii=False), flush=True)

    @contextlib.contextmanager
    def bind(self, slot_key: str):
        prev_sink = getattr(_PROGRESS_SINK_TLS, "sink", None)

        def _slot_sink(
            stage: str,
            pct: float,
            detail: str,
            overall_pct: Optional[float],
            overall_detail: Optional[str],
        ) -> None:
            self._emit(slot_key, stage, pct, detail, overall_pct, overall_detail)

        _PROGRESS_SINK_TLS.sink = _slot_sink
        try:
            yield
        finally:
            _PROGRESS_SINK_TLS.sink = prev_sink
            with self._lock:
                self._slots.pop(slot_key, None)
                payload = self._build_payload_locked()
            if payload is not None:
                with _PROGRESS_PRINT_LOCK:
                    print("@@PROGRESS " + json.dumps(payload, ensure_ascii=False), flush=True)


class _AbortCoordinator:
    """Fast-abort coordinator propagating cancellation immediately to active gates and workers."""

    def __init__(self) -> None:
        self.event = threading.Event()
        self._lock = threading.Lock()
        self._hooks: List[Callable[[], None]] = []

    def is_set(self) -> bool:
        return self.event.is_set()

    def register(self, fn: Callable[[], None]) -> None:
        run_now = False
        with self._lock:
            if self.event.is_set():
                run_now = True
            elif fn not in self._hooks:
                self._hooks.append(fn)
        if run_now:
            try:
                fn()
            except Exception:
                pass

    def unregister(self, fn: Callable[[], None]) -> None:
        with self._lock:
            if fn in self._hooks:
                self._hooks.remove(fn)

    def trigger(self) -> None:
        with self._lock:
            self.event.set()
            hooks = list(self._hooks)
        for fn in hooks:
            try:
                fn()
            except Exception:
                pass


ADAPTIVE_DUCKING_FILTER = (
    "[0:a:0]aresample=44100:async=1:first_pts=0,aformat=channel_layouts=stereo,asplit=2[bg_a][bg_b];"
    "[bg_a]volume=0.30[bg_floor];"
    "[bg_b]volume=0.70[bg_top];"
    "[1:a:0]aresample=44100:async=1:first_pts=0,aformat=channel_layouts=stereo,asplit=2[vo_sc][vo_mix];"
    "[bg_top][vo_sc]sidechaincompress=threshold=0.012:ratio=20:attack=30:release=320:knee=2.5:level_sc=8[bg_top_d];"
    "[bg_floor][bg_top_d]amix=inputs=2:duration=first:normalize=0[bg_final];"
    "[bg_final][vo_mix]amix=inputs=2:duration=first:normalize=0,"
    "alimiter=limit=0.95:attack=5:release=50:level=disabled[out]"
)


def emit_progress(
    stage: str,
    pct: float,
    detail: str,
    overall_pct: Optional[float] = None,
    overall_detail: Optional[str] = None,
    sink: Optional[Callable[..., None]] = None,
) -> None:
    eff_sink = sink if sink is not None else getattr(_PROGRESS_SINK_TLS, "sink", None)
    if eff_sink is not None:
        eff_sink(stage, pct, detail, overall_pct, overall_detail)
        return
    payload: Dict[str, Any] = {
        "stage": stage,
        "pct": round(pct, 1),
        "detail": detail,
    }
    if overall_pct is not None:
        payload["overall_pct"] = round(overall_pct, 1)
    if overall_detail is not None:
        payload["overall_detail"] = overall_detail
    with _PROGRESS_PRINT_LOCK:
        print("@@PROGRESS " + json.dumps(payload, ensure_ascii=False), flush=True)


def load_config() -> Dict[str, Any]:
    return resolve_runtime_config(load_raw_config())


def save_config(cfg: Dict[str, Any]) -> None:
    persistent_keys = (
        "default_quality",
        "cloud_chunk_sec",
        "workers",
        "source_lang",
        "target_lang",
        "yandex_oauth_token",
        "route_mode",
        "downloads_dir",
    )
    updates: Dict[str, Any] = {}
    for k in persistent_keys:
        if k not in cfg:
            continue
        if k == "downloads_dir":
            raw_dl = str(cfg[k] or "").strip()
            default_dl = (BASE_DIR / "downloads").resolve()
            if not raw_dl or raw_dl.lower() == "auto":
                updates[k] = "downloads"
            else:
                try:
                    resolved_dl = Path(os.path.abspath(os.path.expanduser(os.path.expandvars(raw_dl))))
                    if resolved_dl == default_dl:
                        updates[k] = "downloads"
                    else:
                        updates[k] = str(resolved_dl)
                except OSError:
                    updates[k] = raw_dl
        else:
            updates[k] = cfg[k]
    if updates:
        update_raw_config(updates)


def _apply_downloads_dir_override(cfg: Dict[str, Any], raw_dir: Optional[str]) -> Optional[Path]:
    """Validate and apply an explicit downloads directory override without silent fallback."""
    if raw_dir is None:
        return None
    text = str(raw_dir).strip()
    if not text or text.lower() == "auto":
        target = (BASE_DIR / "downloads").resolve()
    else:
        expanded = os.path.expanduser(os.path.expandvars(text))
        p = Path(expanded)
        if not p.is_absolute():
            target = (BASE_DIR / p).resolve()
        else:
            try:
                anchor_ok = bool(p.anchor) and Path(p.anchor).exists()
            except OSError:
                anchor_ok = False
            if not anchor_ok:
                raise RuntimeError(f"Диск или корень пути сохранения недоступен: {text}")
            target = Path(os.path.abspath(str(p)))
    if target.exists() and not target.is_dir():
        raise RuntimeError(f"Путь сохранения указывает на файл, а не на папку: {target}")
    cfg["downloads_dir"] = str(target)
    return target


def parse_time_sec(value: str) -> Optional[float]:
    raw = value.strip().lower()
    if raw in ("", "end", "full", "all", "none", "inf"):
        return None
    if re.fullmatch(r"\d+(\.\d+)?", raw):
        res = float(raw)
        if not math.isfinite(res) or res < 0:
            raise ValueError(f"Некорректное значение времени '{value}'")
        return res
    parts = raw.split(":")
    if not (2 <= len(parts) <= 3):
        raise ValueError(f"Некорректное время '{value}'. Ожидается ЧЧ:ММ:СС, ММ:СС или секунды.")
    nums: List[float] = []
    for p in parts:
        v = float(p)
        if not math.isfinite(v) or v < 0:
            raise ValueError(f"Некорректное число в времени '{value}'")
        nums.append(v)
    if len(nums) == 2:
        return nums[0] * 60.0 + nums[1]
    return nums[0] * 3600.0 + nums[1] * 60.0 + nums[2]


def fmt_hms(seconds: float, sep: str = "-") -> str:
    sec = max(0, int(round(seconds)))
    h = sec // 3600
    m = (sec % 3600) // 60
    s = sec % 60
    return f"{h:02d}{sep}{m:02d}{sep}{s:02d}"


def sanitize_filename(name: str, max_len: int = 80) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\r\n]+', "_", name).strip(" .")
    if len(cleaned) > max_len:
        cleaned = cleaned[:max_len].rstrip(" ._")
    return cleaned or "video"


def no_window_flags() -> int:
    return subprocess.CREATE_NO_WINDOW if hasattr(subprocess, "CREATE_NO_WINDOW") else 0


def run_cmd(cmd: List[str], capture: bool = False, timeout: Optional[float] = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        check=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=capture,
        timeout=timeout,
        creationflags=no_window_flags(),
    )


def ffprobe_info(cfg: Dict[str, Any], media_path: Path) -> Dict[str, Any]:
    res = run_cmd(
        [
            cfg["ffprobe"],
            "-v",
            "error",
            "-show_entries",
            "format=duration,start_time,size",
            "-show_entries",
            "stream=index,codec_type,codec_name,width,height,pix_fmt,r_frame_rate,channels,sample_rate",
            "-of",
            "json",
            str(media_path),
        ],
        capture=True,
        timeout=60.0,
    )
    return json.loads(res.stdout)


def get_duration(cfg: Dict[str, Any], media_path: Path) -> float:
    info = ffprobe_info(cfg, media_path)
    return float(info["format"]["duration"])


def _probe_media_valid(cfg: Dict[str, Any], media_path: Path, min_streams: int = 1) -> float:
    """Return duration > 1.0s if media_path is a valid intact file per ffprobe, else 0.0."""
    try:
        if (not media_path.is_file()) or media_path.stat().st_size < 64 * 1024:
            return 0.0
        info = ffprobe_info(cfg, media_path)
        streams = info.get("streams") or []
        if len(streams) < min_streams:
            return 0.0
        dur = float((info.get("format") or {}).get("duration") or 0.0)
        return dur if (math.isfinite(dur) and dur > 1.0) else 0.0
    except Exception:
        return 0.0


def _resolve_safe_child(base_dir: Path, raw_rel: Any, fallback_name: str = "") -> Path:
    """Resolve a relative filename safely strictly inside base_dir (prevents path traversal)."""
    base_res = base_dir.resolve()
    raw_s = str(raw_rel or "").replace("\\", "/").strip()
    if raw_s:
        cand = Path(raw_s)
        if not cand.is_absolute():
            res = (base_res / cand).resolve()
            try:
                res.relative_to(base_res)
                if res != base_res:
                    return res
            except ValueError:
                pass
    safe_name = sanitize_filename(Path(raw_s).name if raw_s else fallback_name, 120)
    return base_res / safe_name


def _temp_output_path(final_path: Path) -> Path:
    """Build temporary output path retaining the container extension so ffmpeg detects format cleanly."""
    return final_path.with_name(f".{final_path.stem}.tmp_{os.getpid()}{final_path.suffix}")


_META_CACHE_LOCK = threading.Lock()
_META_CACHE: Dict[Tuple[str, str, bool, Tuple[str, ...], str], Tuple[float, Dict[str, Any]]] = {}
_META_EXPIRE_RE = re.compile(r"(?:[?&/]|%2F)expire(?:=|%3D|/)(\d{9,12})")
_PREFER_TV_PLAYER_JS = False


def _normalize_route_mode(route_mode: Any) -> str:
    val = str(route_mode or "auto").strip().lower()
    return val if val in ("auto", "proxy", "direct") else "auto"


def _with_player_js_variant(client_args: str, variant: str = "tv") -> str:
    raw = (client_args or "").strip()
    if "player_js_variant=" in raw:
        return raw
    if not raw:
        return f"youtube:player_js_variant={variant}"
    if raw.startswith("youtube:"):
        return f"{raw};player_js_variant={variant}"
    return raw


def _has_playable_formats(meta: Dict[str, Any]) -> bool:
    fmts = meta.get("formats")
    if not isinstance(fmts, list) or not fmts:
        return bool(meta.get("url"))
    for f in fmts:
        if not isinstance(f, dict):
            continue
        if str(f.get("ext") or "").lower() == "mhtml" or str(f.get("protocol") or "").lower() == "mhtml":
            continue
        if str(f.get("format_id") or "").startswith("sb"):
            continue
        if f.get("vcodec") == "none" and f.get("acodec") == "none":
            continue
        return True
    return False


def _compute_meta_cache_ttl(meta: Dict[str, Any], now: float) -> float:
    if bool(meta.get("is_live")):
        return now + 60.0
    exps: List[int] = []
    for fmt in meta.get("formats") or []:
        if not isinstance(fmt, dict):
            continue
        u = str(fmt.get("url") or "")
        if not u:
            continue
        m = _META_EXPIRE_RE.search(u)
        if m:
            try:
                exp_ts = int(m.group(1))
                if exp_ts > now + 60.0:
                    exps.append(exp_ts)
            except (TypeError, ValueError):
                pass
    if exps:
        min_exp = min(exps)
        return max(now + 60.0, min(now + 14400.0, float(min_exp) - 1800.0))
    return now + 1800.0


def _meta_cache_key(
    cfg: Dict[str, Any],
    url: str,
    client_args: str,
    live_from_start: bool,
    route_mode: Optional[str] = None,
) -> Tuple[str, str, bool, Tuple[str, ...], str]:
    eff_route = _normalize_route_mode(route_mode if route_mode is not None else cfg.get("route_mode", "auto"))
    return (url, client_args, bool(live_from_start), tuple(_yt_cookies_args(cfg)), eff_route)


def _meta_cache_has(
    cfg: Dict[str, Any],
    url: str,
    client_args: str,
    live_from_start: bool,
    route_mode: Optional[str] = None,
) -> bool:
    key = _meta_cache_key(cfg, url, client_args, live_from_start, route_mode=route_mode)
    now = time.time()
    with _META_CACHE_LOCK:
        entry = _META_CACHE.get(key)
        if entry is None:
            return False
        if now < entry[0]:
            return True
        _META_CACHE.pop(key, None)
        return False


def _invalidate_meta_cache(
    url: Optional[str] = None,
    client_args: Optional[str] = None,
    route_mode: Optional[str] = None,
) -> None:
    global _PREFER_TV_PLAYER_JS
    eff_route = _normalize_route_mode(route_mode) if route_mode is not None else None
    with _META_CACHE_LOCK:
        if url is None:
            _META_CACHE.clear()
            _PREFER_TV_PLAYER_JS = False
            return
        to_del = [
            k
            for k in _META_CACHE
            if k[0] == url
            and (client_args is None or k[1] == client_args)
            and (eff_route is None or k[4] == eff_route)
        ]
        for k in to_del:
            _META_CACHE.pop(k, None)


def get_ytdlp_metadata(
    cfg: Dict[str, Any],
    url: str,
    client_args: str,
    live_from_start: bool,
    route_mode: Optional[str] = None,
) -> Dict[str, Any]:
    global _PREFER_TV_PLAYER_JS
    cookie_args = _yt_cookies_args(cfg)
    eff_route = _normalize_route_mode(route_mode if route_mode is not None else cfg.get("route_mode", "auto"))
    cache_key = (url, client_args, bool(live_from_start), tuple(cookie_args), eff_route)
    now = time.time()
    with _META_CACHE_LOCK:
        entry = _META_CACHE.get(cache_key)
        if entry is not None:
            if now < entry[0]:
                return copy.deepcopy(entry[1])
            _META_CACHE.pop(cache_key, None)
        prefer_tv = _PREFER_TV_PLAYER_JS

    require_tools(cfg, ["yt_dlp"])
    yt_cmd = list(cfg.get("_yt_dlp_cmd") or ([cfg["yt_dlp"]] if cfg.get("yt_dlp") else []))

    def _invoke(eff_client_args: str) -> Dict[str, Any]:
        cmd = [
            *yt_cmd,
            "-J",
            "--socket-timeout",
            "15",
        ]
        if eff_route == "direct":
            cmd.extend(["--proxy", ""])
        if cfg.get("_js_runtime"):
            cmd.extend(["--js-runtimes", cfg["_js_runtime"], "--remote-components", "ejs:github"])
        if live_from_start:
            cmd.append("--live-from-start")
        if eff_client_args:
            cmd.extend(["--extractor-args", eff_client_args])
        if cookie_args:
            cmd.extend(cookie_args)
        cmd.extend(["--", url])
        res = run_cmd(cmd, capture=True, timeout=90.0)
        return json.loads(res.stdout)

    first_args = (
        _with_player_js_variant(client_args, "tv")
        if (prefer_tv and "player_js_variant=" not in client_args)
        else client_args
    )
    try:
        data = _invoke(first_args)
    except subprocess.CalledProcessError as exc:
        cat, msg = _classify_ytdlp_error(exc, has_cookies=bool(cookie_args))
        if cat in ("antibot", "cookie_err"):
            raise YtDlpAuthError(msg) from exc
        if cat == "format_err" and "player_js_variant=" not in first_args:
            tv_args = _with_player_js_variant(client_args, "tv")
            if tv_args != first_args:
                print("[Warn] JS-плеер YouTube (main) не отдал форматы - повторяю с player_js_variant=tv...", flush=True)
                try:
                    data = _invoke(tv_args)
                except subprocess.CalledProcessError as exc2:
                    cat2, msg2 = _classify_ytdlp_error(exc2, has_cookies=bool(cookie_args))
                    if cat2 in ("antibot", "cookie_err"):
                        raise YtDlpAuthError(msg2) from exc2
                    raise RuntimeError(f"yt-dlp rc={exc2.returncode}: {msg2}") from exc2
                if _has_playable_formats(data):
                    with _META_CACHE_LOCK:
                        _PREFER_TV_PLAYER_JS = True
            else:
                raise RuntimeError(f"yt-dlp rc={exc.returncode}: {msg}") from exc
        else:
            raise RuntimeError(f"yt-dlp rc={exc.returncode}: {msg}") from exc
    else:
        if (
            (not _has_playable_formats(data))
            and (not bool(data.get("is_upcoming")))
            and ("player_js_variant=" not in first_args)
        ):
            tv_args = _with_player_js_variant(client_args, "tv")
            if tv_args != first_args:
                print("[Warn] JS-плеер YouTube (main) вернул только миниатюры - повторяю с player_js_variant=tv...", flush=True)
                try:
                    tv_data = _invoke(tv_args)
                except subprocess.CalledProcessError as exc2:
                    cat2, msg2 = _classify_ytdlp_error(exc2, has_cookies=bool(cookie_args))
                    if cat2 in ("antibot", "cookie_err"):
                        raise YtDlpAuthError(msg2) from exc2
                else:
                    if _has_playable_formats(tv_data):
                        data = tv_data
                        with _META_CACHE_LOCK:
                            _PREFER_TV_PLAYER_JS = True

    store_now = time.time()
    expires_at = _compute_meta_cache_ttl(data, store_now)
    with _META_CACHE_LOCK:
        stale_keys = [k for k, v in _META_CACHE.items() if store_now >= v[0]]
        for k in stale_keys:
            _META_CACHE.pop(k, None)
        while len(_META_CACHE) >= 32:
            oldest_key = min(_META_CACHE.items(), key=lambda item: item[1][0])[0]
            _META_CACHE.pop(oldest_key, None)
        _META_CACHE[cache_key] = (expires_at, copy.deepcopy(data))
    return data


def extract_video_id(url: str) -> Optional[str]:
    m = re.search(r"(?:v=|youtu\.be/|youtube\.com/(?:live|shorts|embed)/)([A-Za-z0-9_-]{11})", url)
    return m.group(1) if m else None


def extract_stream_date(meta: Dict[str, Any]) -> str:
    for key in ("release_timestamp", "timestamp"):
        val = meta.get(key)
        if val is not None:
            try:
                ts = float(val)
                if ts > 0:
                    return time.strftime("%Y-%m-%d", time.localtime(ts))
            except (TypeError, ValueError, OSError):
                pass
        if key == "release_timestamp":
            ud = str(meta.get("upload_date") or "").strip()
            if re.fullmatch(r"\d{8}", ud):
                return f"{ud[0:4]}-{ud[4:6]}-{ud[6:8]}"
    return time.strftime("%Y-%m-%d")


def format_date_prefix(stream_date: str) -> str:
    s = (stream_date or "").strip()
    return f"{s}_" if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s) else ""


def format_part_label(
    start_sec: float,
    end_sec: Optional[float],
    block_sec: int = 14400,
    is_full: bool = False,
    part_num: Optional[int] = None,
    total_dur: float = 0.0,
) -> str:
    """Format short _partN label for standard 4h blocks or _HH-MM-SS_HH-MM-SS for custom slices."""
    if is_full:
        return "full"
    if part_num is not None and int(part_num) >= 1:
        return f"part{int(part_num)}"
    if block_sec > 0 and start_sec >= 0:
        blk_idx_f = start_sec / float(block_sec)
        blk_idx = int(round(blk_idx_f))
        if abs(start_sec - blk_idx * block_sec) <= 5.0:
            if end_sec is None:
                return f"part{blk_idx + 1}"
            span = end_sec - start_sec
            if abs(span - block_sec) <= 120.0:
                return f"part{blk_idx + 1}"
            if total_dur > 0 and abs(end_sec - total_dur) <= 120.0 and 0 < span <= block_sec + 120.0:
                return f"part{blk_idx + 1}"
    return f"{fmt_hms(start_sec)}_{fmt_hms(end_sec) if end_sec is not None else 'end'}"


def parse_range_label_bounds(range_label: str) -> Tuple[Optional[float], Optional[float]]:
    rl = (range_label or "").strip()
    if rl in ("full", "00-00-00_end", "local"):
        return 0.0, None
    m_part = re.fullmatch(r"part(\d+)", rl)
    if m_part:
        idx = int(m_part.group(1))
        if idx >= 1:
            return float((idx - 1) * 14400), None
    m = re.fullmatch(r"(\d{2})-(\d{2})-(\d{2})_(?:(\d{2})-(\d{2})-(\d{2})|end)", rl)
    if not m:
        return None, None
    s_sec = int(m.group(1)) * 3600 + int(m.group(2)) * 60 + int(m.group(3))
    if m.group(4) is None:
        return float(s_sec), None
    e_sec = int(m.group(4)) * 3600 + int(m.group(5)) * 60 + int(m.group(6))
    return float(s_sec), float(e_sec)


def existing_covers_block(
    item: Dict[str, Any],
    start_sec: float,
    expected_dur_sec: float,
    max_height: Optional[int] = None,
) -> bool:
    if max_height is not None and item.get("max_height") is not None:
        try:
            if int(item["max_height"]) != int(max_height):
                return False
        except (TypeError, ValueError):
            pass

    item_start = item.get("range_start_sec")
    item_end = item.get("range_end_sec")
    rlabel = str(item.get("range_label") or "")
    if item_start is None:
        parsed_s, parsed_e = parse_range_label_bounds(rlabel)
        item_start = parsed_s
        if item_end is None:
            item_end = parsed_e
    if item_start is None:
        return False
    if abs(float(item_start) - float(start_sec)) > 60.0:
        return False

    orig_dur = item.get("orig_dur_sec")
    covered_dur: Optional[float] = None
    if orig_dur is not None and float(orig_dur) > 0:
        covered_dur = float(orig_dur)
    elif item_end is not None:
        covered_dur = max(0.0, float(item_end) - float(item_start))

    is_full_mark = bool(item.get("is_full")) or rlabel in ("full", "00-00-00_end")
    if expected_dur_sec > 0 and covered_dur is not None:
        tol_low = min(150.0, max(20.0, expected_dur_sec * 0.15))
        tol_high = min(180.0, max(30.0, expected_dur_sec * 0.20)) if expected_dur_sec < 1800.0 else max(180.0, expected_dur_sec * 0.10)
        return (expected_dur_sec - tol_low) <= covered_dur <= (expected_dur_sec + tol_high)
    if is_full_mark and start_sec <= 0.5 and expected_dur_sec <= 0:
        return True
    return False


def _dir_matches_video_id(dir_name: str, vid: str) -> bool:
    """Match a video ID strictly at folder-token boundaries instead of arbitrary substring."""
    if not vid:
        return False
    if dir_name == vid or f"[{vid}]" in dir_name or f"_{vid}_" in dir_name or dir_name.endswith(f"_{vid}"):
        return True
    return False


def _workdir_matches_video(
    cfg: Dict[str, Any],
    wd: Path,
    vid: str,
    allow_external_empty: bool = False,
) -> bool:
    """Verify workdir belongs to target YouTube video_id via manifest.json or bounded folder name."""
    if not wd or not wd.exists() or not wd.is_dir() or not vid:
        return False
    mp = wd / "manifest.json"
    if mp.exists():
        try:
            m = json.loads(mp.read_text(encoding="utf-8"))
            if isinstance(m, dict) and str(m.get("video_id") or "").strip():
                return str(m["video_id"]).strip() == str(vid).strip()
        except Exception:
            pass
    if _dir_matches_video_id(wd.name, vid):
        return True
    if allow_external_empty:
        try:
            dl_root = Path(cfg.get("downloads_dir", BASE_DIR / "downloads")).resolve()
            wd_res = wd.resolve()
            if wd_res != dl_root and dl_root not in wd_res.parents:
                return True
        except OSError:
            pass
    return False


def _workdir_matches_local(wd: Path, src_p: Path) -> bool:
    """Verify workdir belongs to target local video file."""
    if not wd or not wd.exists() or not wd.is_dir():
        return False
    mp = wd / "manifest.json"
    if mp.exists():
        try:
            m = json.loads(mp.read_text(encoding="utf-8"))
            if isinstance(m, dict):
                cand_src = m.get("source_abs_path") or m.get("orig_abs_path")
                if cand_src:
                    return os.path.normcase(str(Path(str(cand_src)).resolve())) == os.path.normcase(str(src_p.resolve()))
                if (m.get("video_url") == "local" or m.get("video_id") == "local") and m.get("title"):
                    return str(m["title"]) == src_p.stem
        except Exception:
            pass
    return False


def find_merged_full_for_id(cfg: Dict[str, Any], vid: str) -> str:
    dl_dir = Path(cfg.get("downloads_dir", BASE_DIR / "downloads"))
    if not dl_dir.exists() or not vid:
        return ""
    cands: List[Path] = []
    for p in dl_dir.iterdir():
        if not p.is_file():
            continue
        if p.name.endswith("_FULL_RU.mkv") and (f"[{vid}]" in p.name or f"_{vid}_" in p.name):
            try:
                if p.stat().st_size > 1024 * 1024:
                    cands.append(p)
            except OSError:
                pass
    if not cands:
        return ""
    cands.sort(key=lambda x: x.stat().st_mtime, reverse=True)
    return str(cands[0])


def find_existing_for_local(cfg: Dict[str, Any], src_p: Path) -> List[Dict[str, Any]]:
    """Find cached workdirs belonging specifically to the given local source file path."""
    dl_dir = Path(cfg.get("downloads_dir", BASE_DIR / "downloads"))
    if not dl_dir.exists():
        return []
    found: List[Tuple[float, float, Dict[str, Any]]] = []
    for d in sorted(dl_dir.iterdir(), key=lambda x: x.stat().st_mtime, reverse=True):
        if not d.is_dir():
            continue
        manifest_path = d / "manifest.json"
        if not manifest_path.exists():
            continue
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(manifest, dict):
            continue
        is_loc_mf = (manifest.get("video_url") == "local") or (manifest.get("video_id") == "local") or bool(manifest.get("source_abs_path"))
        if not is_loc_mf:
            continue
        if not _workdir_matches_local(d, src_p):
            continue
        orig_name = str(manifest.get("orig_file") or "orig.mkv")
        orig_p = d / orig_name
        has_orig = orig_p.exists() and orig_p.stat().st_size > 64 * 1024
        if not has_orig and manifest.get("orig_abs_path"):
            cand_abs = Path(str(manifest["orig_abs_path"]))
            has_orig = cand_abs.is_file() and cand_abs.stat().st_size > 64 * 1024
            orig_p = cand_abs if has_orig else orig_p
        ru_mkvs = sorted(
            p for p in d.glob("*_RU.mkv")
            if p.is_file() and (not p.name.endswith("_FULL_RU.mkv")) and p.stat().st_size > 1024 * 1024
        )
        rlabel = str(manifest.get("range_label") or "")
        rs = manifest.get("range_start_sec")
        re_ = manifest.get("range_end_sec")
        is_full = bool(manifest.get("is_full")) or rlabel in ("local", "full", "00-00-00_end")
        mtime = d.stat().st_mtime
        item = {
            "workdir": str(d),
            "folder_name": d.name,
            "stream_date": str(manifest.get("stream_date") or ""),
            "range_label": rlabel,
            "range_start_sec": rs if rs is not None else 0.0,
            "range_end_sec": re_,
            "max_height": manifest.get("max_height"),
            "is_full": is_full,
            "has_orig": has_orig,
            "has_cache": False,
            "orig_gb": round(orig_p.stat().st_size / (1024 ** 3), 2) if (has_orig and orig_p.exists()) else 0.0,
            "orig_dur_sec": manifest.get("orig_duration_sec"),
            "has_manifest": True,
            "ru_mkv": str(ru_mkvs[0]) if ru_mkvs else "",
            "ru_gb": round(ru_mkvs[0].stat().st_size / (1024 ** 3), 2) if ru_mkvs else 0.0,
        }
        sort_start = float(item["range_start_sec"] or 0.0)
        found.append((sort_start, -mtime, item))
    found.sort(key=lambda t: (t[0], t[1]))
    return [t[2] for t in found]


def find_existing_for_id(cfg: Dict[str, Any], vid: str) -> List[Dict[str, Any]]:
    dl_dir = Path(cfg.get("downloads_dir", BASE_DIR / "downloads"))
    if not dl_dir.exists():
        return []
    found: List[Tuple[float, float, Dict[str, Any]]] = []
    for d in sorted(dl_dir.iterdir(), key=lambda x: x.stat().st_mtime, reverse=True):
        if not d.is_dir():
            continue
        matched = _dir_matches_video_id(d.name, vid)
        manifest_path = d / "manifest.json"
        manifest: Optional[Dict[str, Any]] = None
        if manifest_path.exists():
            try:
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                if isinstance(manifest, dict) and manifest.get("video_id") == vid:
                    matched = True
            except Exception:
                manifest = None
        if not matched:
            continue
        orig_mkv = d / "orig.mkv"
        raw_meta_d = _load_raw_meta(d)
        has_raw_av = False
        raw_bytes_total = 0
        if raw_meta_d and raw_meta_d.get("raw_mode") is True:
            rv_p = _resolve_safe_child(d, raw_meta_d.get("raw_video_file"), "raw_video.webm")
            ra_p = _resolve_safe_child(d, raw_meta_d.get("raw_audio_file"), "raw_audio.m4a")
            if rv_p.is_file() and ra_p.is_file():
                try:
                    rv_sz = rv_p.stat().st_size
                    ra_sz = ra_p.stat().st_size
                    exp_rv = int(raw_meta_d.get("raw_video_size") or 0)
                    exp_ra = int(raw_meta_d.get("raw_audio_size") or 0)
                    if rv_sz > 65536 and ra_sz > 65536 and (exp_rv == 0 or rv_sz == exp_rv) and (exp_ra == 0 or ra_sz == exp_ra):
                        has_raw_av = True
                        raw_bytes_total = rv_sz + ra_sz
                except OSError:
                    has_raw_av = False
        ru_mkvs = sorted(
            p for p in d.glob("*_RU.mkv")
            if p.is_file() and (not p.name.endswith("_FULL_RU.mkv")) and p.stat().st_size > 1024 * 1024
        )
        has_cache = (d / "_cache").exists() or (d / "_vod_cache").exists() or (d / "_hls_cache").exists()
        rlabel = str(manifest.get("range_label") or "") if manifest else ""
        rs = manifest.get("range_start_sec") if manifest else None
        re_ = manifest.get("range_end_sec") if manifest else None
        if rs is None:
            p_s, p_e = parse_range_label_bounds(rlabel)
            if p_s is None:
                m_dir = re.search(r"_(\d{2}-\d{2}-\d{2}_(?:\d{2}-\d{2}-\d{2}|end))$", d.name)
                if m_dir:
                    rlabel = rlabel or m_dir.group(1)
                    p_s, p_e = parse_range_label_bounds(rlabel)
                else:
                    m_part = re.search(r"_(part\d+)$", d.name)
                    if m_part:
                        rlabel = rlabel or m_part.group(1)
                        p_s, p_e = parse_range_label_bounds(rlabel)
                    elif _dir_matches_video_id(d.name, vid) and not re.search(r"_\d{2}-\d{2}-\d{2}_", d.name) and not re.search(r"_part\d+$", d.name) and (ru_mkvs or orig_mkv.exists() or has_raw_av or has_cache):
                        rlabel = rlabel or "full"
                        p_s, p_e = 0.0, None
            rs = p_s
            if re_ is None:
                re_ = p_e
        is_full = bool(manifest.get("is_full")) if (manifest and "is_full" in manifest) else (rlabel in ("full", "00-00-00_end", "local"))
        mtime = d.stat().st_mtime
        has_orig_mkv = orig_mkv.exists() and orig_mkv.stat().st_size > 1024 * 1024
        orig_dur_val = manifest.get("orig_duration_sec") if manifest else (raw_meta_d.get("sidx_duration_sec") if raw_meta_d else None)
        orig_gb_val = (
            round(orig_mkv.stat().st_size / (1024 ** 3), 2)
            if orig_mkv.exists()
            else (round(raw_bytes_total / (1024 ** 3), 2) if has_raw_av else 0.0)
        )
        item = {
            "workdir": str(d),
            "folder_name": d.name,
            "stream_date": str(manifest.get("stream_date") or "") if manifest else "",
            "range_label": rlabel,
            "range_start_sec": rs,
            "range_end_sec": re_,
            "max_height": manifest.get("max_height") if manifest else (raw_meta_d.get("max_height") if raw_meta_d else None),
            "is_full": is_full,
            "has_orig": has_orig_mkv or has_raw_av,
            "has_raw_av": has_raw_av,
            "has_cache": has_cache,
            "orig_gb": orig_gb_val,
            "orig_dur_sec": orig_dur_val,
            "has_manifest": manifest_path.exists(),
            "ru_mkv": str(ru_mkvs[0]) if ru_mkvs else "",
            "ru_gb": round(ru_mkvs[0].stat().st_size / (1024 ** 3), 2) if ru_mkvs else 0.0,
        }
        sort_start = float(rs) if rs is not None else 1e12
        found.append((sort_start, -mtime, item))
    found.sort(key=lambda t: (t[0], t[1]))
    return [t[2] for t in found]


def pick_live_dash_formats(
    cfg: Dict[str, Any],
    url: str,
    max_height: int,
    client_args: Optional[str] = None,
    prefer_v_id: Optional[str] = None,
    prefer_a_id: Optional[str] = None,
    require_v_id: Optional[str] = None,
    require_a_id: Optional[str] = None,
    rate_guard: Optional[Any] = None,
    route_mode: Optional[str] = None,
) -> Tuple[Dict[str, Any], Dict[str, Any], Dict[str, Any]]:
    eff_route = _normalize_route_mode(route_mode if route_mode is not None else cfg.get("route_mode", "auto"))

    def _filter_v(fmts: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        cands = [
            f
            for f in fmts
            if f.get("protocol") == "http_dash_segments_generator"
            and f.get("vcodec") not in (None, "none")
            and f.get("height")
            and int(f["height"]) <= max_height
            and f.get("url")
        ]
        if require_v_id:
            exact = [f for f in cands if str(f.get("format_id")) == str(require_v_id)]
            return exact
        return cands

    def _filter_a(fmts: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        cands = [
            f
            for f in fmts
            if f.get("protocol") == "http_dash_segments_generator"
            and f.get("acodec") not in (None, "none")
            and f.get("vcodec") in (None, "none")
            and f.get("url")
        ]
        if require_a_id:
            exact = [f for f in cands if str(f.get("format_id")) == str(require_a_id)]
            return exact
        return cands

    last_exc: Optional[Exception] = None
    if client_args is not None:
        meta = get_ytdlp_metadata(cfg, url, client_args, live_from_start=True, route_mode=eff_route)
        formats = meta.get("formats", [])
        dash_v = _filter_v(formats)
    else:
        meta = {}
        formats = []
        dash_v = []
        fallback_v_only: Optional[Tuple[Dict[str, Any], List[Dict[str, Any]], List[Dict[str, Any]]]] = None
        for c_arg in _live_clients(cfg):
            try:
                cand_meta = get_ytdlp_metadata(cfg, url, c_arg, live_from_start=True, route_mode=eff_route)
            except YtDlpAuthError:
                raise
            except Exception as exc:
                last_exc = exc
                continue
            cand_fmts = cand_meta.get("formats", [])
            cand_v = _filter_v(cand_fmts)
            if not cand_v:
                continue
            if _filter_a(cand_fmts):
                meta, formats, dash_v = cand_meta, cand_fmts, cand_v
                break
            if fallback_v_only is None:
                fallback_v_only = (cand_meta, cand_fmts, cand_v)
        if not dash_v and fallback_v_only is not None:
            meta, formats, dash_v = fallback_v_only
    if not dash_v:
        req_note = f" (itag={require_v_id})" if require_v_id else f" до {max_height}p"
        raise RuntimeError(f"Не найдены совместимые live DASH видеопотоки{req_note}") from last_exc

    dash_v.sort(
        key=lambda f: (
            1 if (prefer_v_id and str(f.get("format_id")) == str(prefer_v_id)) else 0,
            int(f.get("height") or 0),
            float(f.get("fps") or 0),
            1 if str(f.get("vcodec") or "").startswith(("vp9", "vp09")) else 0,
            float(f.get("tbr") or 0),
        ),
        reverse=True,
    )
    video_fmt = dash_v[0]

    def _pick_best_a(cands: List[Dict[str, Any]]) -> Dict[str, Any]:
        cands.sort(
            key=lambda f: (
                1 if (prefer_a_id and str(f.get("format_id")) == str(prefer_a_id)) else 0,
                f.get("format_id") == "140",
                float(f.get("abr") or f.get("tbr") or 0),
            ),
            reverse=True,
        )
        return cands[0]

    audio_fmt = None
    dash_a = _filter_a(formats)
    if dash_a:
        audio_fmt = _pick_best_a(dash_a)

    if audio_fmt is None and (rate_guard is None or rate_guard.allow_ytdlp_call()):
        try:
            meta_vr = get_ytdlp_metadata(
                cfg,
                url,
                "youtube:player_client=android_vr;formats=missing_pot",
                live_from_start=True,
                route_mode=eff_route,
            )
            vr_a = _filter_a(meta_vr.get("formats", []))
            if vr_a:
                audio_fmt = _pick_best_a(vr_a)
        except YtDlpAuthError:
            raise
        except Exception:
            audio_fmt = None

    if audio_fmt is None:
        raise RuntimeError("Не найден совместимый live DASH аудиопоток")

    return meta, video_fmt, audio_fmt


@contextlib.contextmanager
def _closing_http(resp: Any):
    """Deterministically close an HTTP response even if it lacks __enter__/__exit__."""
    try:
        yield resp
    finally:
        close_fn = getattr(resp, "close", None)
        if callable(close_fn):
            try:
                close_fn()
            except Exception:
                pass


def _is_fatal_disk_oserror(exc: BaseException) -> bool:
    """Return True if exc indicates local filesystem/disk failure rather than transient network error."""
    if not isinstance(exc, OSError):
        return False
    fatal_errnos = {errno.ENOSPC, errno.EACCES, errno.EROFS, errno.EPERM}
    if hasattr(errno, "EDQUOT"):
        fatal_errnos.add(errno.EDQUOT)
    return getattr(exc, "errno", None) in fatal_errnos


def _content_length_valid(resp_hdrs: Any, data: bytes) -> bool:
    """Validate Content-Length only when transfer was not transparently decompressed (e.g. gzip)."""
    if not resp_hdrs:
        return True
    ce = str(resp_hdrs.get("Content-Encoding") or "").strip().lower()
    if ce and ce != "identity":
        return True
    cl = resp_hdrs.get("Content-Length")
    if not cl:
        return True
    try:
        return len(data) == int(cl)
    except (TypeError, ValueError):
        return True


def _validate_mp3_file(cfg: Dict[str, Any], mp3_path: Path) -> bool:
    """Verify MP3 has valid audio frames/stream via header + ffprobe before caching or muxing."""
    try:
        if (not mp3_path.is_file()) or mp3_path.stat().st_size < 256:
            return False
        head = mp3_path.read_bytes()[:16]
        if _looks_like_html(head):
            return False
        info = ffprobe_info(cfg, mp3_path)
        streams = [s for s in (info.get("streams") or []) if s.get("codec_type") == "audio"]
        dur = float((info.get("format") or {}).get("duration") or 0.0)
        return bool(streams) and math.isfinite(dur) and dur > 0.2
    except Exception:
        return False


def _mux_synced_av_to_orig(
    cfg: Dict[str, Any],
    v_raw: Path,
    a_raw: Path,
    orig_mkv: Path,
    v_start_t: float,
    a_start_t: float,
    start_sec: float,
    end_sec: Optional[float],
) -> float:
    """Mux raw video+audio cleanly aligned to 0-base timeline into atomic temp MKV and verify PTS sync."""
    tmp_out = _temp_output_path(orig_mkv)
    try:
        delta = v_start_t - a_start_t
        ff_cmd = [cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "warning"]
        if delta >= -0.05:
            a_seek = max(0.0, delta)
            if a_seek > 0.05 or start_sec > 0.5 or end_sec is not None:
                ff_cmd.extend(["-ss", "0.000", "-i", str(v_raw), "-ss", f"{a_seek:.3f}", "-i", str(a_raw)])
            else:
                ff_cmd.extend(["-i", str(v_raw), "-i", str(a_raw)])
        else:
            # Rare inverse case: audio begins after video start; delay audio cleanly with -itsoffset
            a_delay = abs(delta)
            ff_cmd.extend(["-ss", "0.000", "-i", str(v_raw), "-itsoffset", f"{a_delay:.3f}", "-i", str(a_raw)])
        if end_sec is not None:
            ff_cmd.extend(["-t", f"{max(1.0, end_sec - v_start_t):.3f}"])
        ff_cmd.extend([
            "-map", "0:v:0", "-map", "1:a:0",
            "-c", "copy", "-avoid_negative_ts", "make_zero", "-shortest",
            str(tmp_out),
        ])
        run_cmd(ff_cmd, timeout=7200.0)
        info = ffprobe_info(cfg, tmp_out)
        streams = info.get("streams") or []
        v_s = next((s for s in streams if s.get("codec_type") == "video"), None)
        a_s = next((s for s in streams if s.get("codec_type") == "audio"), None)
        dur = float((info.get("format") or {}).get("duration") or 0.0)
        if (not v_s) or (not a_s) or (not math.isfinite(dur)) or dur <= 1.0:
            raise RuntimeError(f"Некорректная длительность/потоки собранного {orig_mkv.name}: dur={dur}")
        os.replace(tmp_out, orig_mkv)
        return dur
    finally:
        if tmp_out.exists():
            try:
                tmp_out.unlink()
            except OSError:
                pass


def is_valid_segment_bytes(data: bytes, expect_webm: Optional[bool] = None) -> bool:
    if len(data) < 32:
        return False
    is_webm = data.startswith(b"\x1a\x45\xdf\xa3")
    is_mp4 = (b"ftyp" in data[:32]) or (b"styp" in data[:32]) or (b"moof" in data[:64]) or (b"sidx" in data[:64])
    if expect_webm is True:
        return is_webm
    if expect_webm is False:
        return is_mp4
    return is_webm or is_mp4


def _make_urllib_opener(trust_env: bool = True) -> urllib.request.OpenerDirector:
    """Build URL opener respecting proxy bypass when trust_env is False."""
    if not trust_env:
        return urllib.request.build_opener(urllib.request.ProxyHandler({}))
    return urllib.request.build_opener()


def probe_head_seq(url_base: str, sample_sq: int = 0, trust_env: bool = True) -> int:
    opener = _make_urllib_opener(trust_env)
    for attempt in range(4):
        req = urllib.request.Request(f"{url_base}&sq={sample_sq}", headers={"User-Agent": "Mozilla/5.0"})
        try:
            with opener.open(req, timeout=8) as r:
                _ = r.read(64)
                head = r.headers.get("X-Head-Seqnum")
                return int(head) if head is not None else -1
        except Exception:
            if attempt == 3:
                return -1
            time.sleep(min(2.0, 0.5 * (attempt + 1)))
    return -1


def cmd_probe(cfg: Dict[str, Any], args: argparse.Namespace) -> None:
    dl_override = getattr(args, "downloads_dir", None)
    if dl_override is not None:
        _apply_downloads_dir_override(cfg, dl_override)
    target = args.url.strip()
    route_mode = _normalize_route_mode(getattr(args, "route_mode", None) or cfg.get("route_mode", "auto"))
    trust_env = (route_mode != "direct")
    p = Path(target)
    if p.exists() and p.is_file():
        require_tools(cfg, ["ffprobe"])
        info = ffprobe_info(cfg, p)
        dur = float(info["format"]["duration"])
        vstreams = [s for s in info.get("streams", []) if s.get("codec_type") == "video"]
        h = int(vstreams[0].get("height") or 1080) if vstreams else 1080
        res_list = [{"label": f"{h}p", "height": h}]
        vid = p.stem
        existing = find_existing_for_local(cfg, p)
        full_ex = [e for e in existing if e.get("is_full")]
        blocks = [{
            "label": f"Весь файл целиком ({fmt_hms(dur, ':')})",
            "start": "00:00:00",
            "end": "end",
            "range_label": "local",
            "default_checked": True,
            "existing": full_ex[0] if full_ex else None,
        }]
        payload = {
            "kind": "local",
            "source": str(p),
            "id": vid,
            "title": p.stem,
            "is_live": False,
            "duration_sec": dur,
            "qualities": res_list,
            "suggested_ranges": blocks,
            "existing": existing,
        }
        print("@@PROBE_JSON " + json.dumps(payload, ensure_ascii=False), flush=True)
        return

    require_tools(cfg, ["yt_dlp"])
    probe_client = "" if _yt_cookies_args(cfg) else "youtube:player_client=ios,web_safari,android_vr;formats=missing_pot"
    base_meta = get_ytdlp_metadata(
        cfg,
        target,
        probe_client,
        live_from_start=False,
        route_mode=route_mode,
    )
    vid = base_meta["id"]
    title = base_meta.get("title") or vid
    is_live = bool(base_meta.get("is_live"))
    stream_date = extract_stream_date(base_meta)

    qualities_map: Dict[int, str] = {}
    dur = float(base_meta.get("duration") or 0.0)
    head_sq = -1

    if is_live:
        live_meta, video_fmt, audio_fmt = pick_live_dash_formats(cfg, target, 4320, route_mode=route_mode)
        head_sq = probe_head_seq(video_fmt["url"], 0, trust_env=trust_env)
        if head_sq < 0:
            head_sq = probe_head_seq(audio_fmt["url"], 0, trust_env=trust_env)
        if head_sq > 0:
            dur = head_sq * 5.0
        elif base_meta.get("release_timestamp"):
            dur = max(0.0, time.time() - float(base_meta["release_timestamp"]))
        for f in live_meta.get("formats", []):
            if f.get("protocol") == "http_dash_segments_generator" and f.get("height") and f.get("vcodec") not in (None, "none"):
                ht = int(f["height"])
                fps = int(round(float(f.get("fps") or 30)))
                lbl = f"{ht}p{fps}" if fps >= 50 else f"{ht}p"
                if ht not in qualities_map or fps >= 50:
                    qualities_map[ht] = lbl
    else:
        for f in base_meta.get("formats", []):
            if f.get("height") and f.get("vcodec") not in (None, "none"):
                ht = int(f["height"])
                fps = int(round(float(f.get("fps") or 30)))
                lbl = f"{ht}p{fps}" if fps >= 50 else f"{ht}p"
                if ht not in qualities_map or fps >= 50:
                    qualities_map[ht] = lbl

    qualities = [{"height": h, "label": qualities_map[h]} for h in sorted(qualities_map.keys(), reverse=True) if h >= 360]
    if not qualities:
        qualities = [{"height": 1440, "label": "1440p60"}, {"height": 1080, "label": "1080p60"}, {"height": 720, "label": "720p60"}]

    existing = find_existing_for_id(cfg, vid)
    blocks = build_suggested_ranges(dur, existing, is_live=is_live)
    merge_status = evaluate_merge_readiness(cfg, vid, title, stream_date, dur, is_live, blocks, existing)
    payload = {
        "kind": "youtube",
        "source": target,
        "id": vid,
        "title": title,
        "stream_date": stream_date,
        "is_live": is_live,
        "duration_sec": round(dur, 1),
        "head_sq": head_sq,
        "qualities": qualities,
        "suggested_ranges": blocks,
        "existing": existing,
        "merge_status": merge_status,
    }
    print("@@PROBE_JSON " + json.dumps(payload, ensure_ascii=False), flush=True)


def build_suggested_ranges(
    total_dur: float,
    existing: List[Dict[str, Any]],
    is_live: bool = False,
) -> List[Dict[str, Any]]:
    block_sec = 14400  # 4h max Yandex window

    def _pick_existing_for_block(start_s: float, exp_d: float) -> Optional[Dict[str, Any]]:
        cands = [e for e in existing if existing_covers_block(e, start_s, exp_d)]
        if not cands:
            return None
        cands.sort(key=lambda e: (bool(e.get("ru_mkv")), bool(e.get("has_orig")), float(e.get("orig_dur_sec") or 0.0)), reverse=True)
        return cands[0]

    ranges: List[Dict[str, Any]] = []
    if total_dur <= 0 or (total_dur <= block_sec and not is_live):
        ex = _pick_existing_for_block(0.0, total_dur)
        ranges.append({
            "label": "Весь ролик целиком",
            "start": "00:00:00",
            "end": "end",
            "range_label": "full",
            "expected_dur_sec": round(total_dur, 1),
            "default_checked": True,
            "existing": ex,
        })
        return ranges

    num_blocks = max(1, math.ceil(total_dur / block_sec))
    for i in range(num_blocks):
        part_num = i + 1
        s_sec = i * block_sec
        e_sec = min(total_dur, (i + 1) * block_sec)
        expected_dur = max(0.0, e_sec - s_sec)
        is_tail = (i == num_blocks - 1) and ((e_sec - s_sec) < block_sec - 120)
        s_hms = fmt_hms(s_sec, ":")
        e_hms = "end" if (not is_live and i == num_blocks - 1) else fmt_hms((i + 1) * block_sec, ":")
        if is_live and i == num_blocks - 1 and is_tail:
            # Show actual current live edge for tail slice
            e_hms = fmt_hms(total_dur, ":")
        rlabel = f"part{part_num}"
        ex = _pick_existing_for_block(float(s_sec), expected_dur)

        hours_s = s_sec // 3600
        if e_hms == "end":
            title_lbl = f"Часть {part_num} ({hours_s} ч - конец {fmt_hms(total_dur, ':')})"
        elif is_tail:
            title_lbl = f"Часть {part_num} ({hours_s} ч - текущий край {fmt_hms(total_dur, ':')})"
        else:
            title_lbl = f"Часть {part_num} ({hours_s} - {hours_s + 4} ч)"

        is_finished = bool(ex and ex.get("ru_mkv"))
        ranges.append({
            "part_num": part_num,
            "label": title_lbl,
            "start": s_hms,
            "end": e_hms,
            "range_label": rlabel,
            "expected_dur_sec": round(expected_dur, 1),
            "default_checked": (not is_finished) and ((not is_live) or (not is_tail) or (num_blocks == 1)),
            "existing": ex,
        })
    if ranges and all(r.get("existing") and r["existing"].get("ru_mkv") for r in ranges):
        for r in ranges:
            r["default_checked"] = True
    return ranges


def _merge_required_gb(total_parts_bytes: int, need_reencode: bool) -> float:
    """Unified O6 merge disk threshold shared between evaluate_merge_readiness and merge_mkvs."""
    mult = 1.15 if need_reencode else 1.05
    return round((max(0, int(total_parts_bytes)) * mult) / (1024 ** 3) + 5.0, 2)


def _get_free_gb(target_dir: Path) -> float:
    """Return free disk space in GiB for target_dir or its existing parent."""
    cand = target_dir
    while not cand.exists() and cand != cand.parent:
        cand = cand.parent
    usage = shutil.disk_usage(str(cand if cand.exists() else BASE_DIR))
    return round(usage.free / (1024 ** 3), 2)


def _probe_merge_signatures(
    cfg: Dict[str, Any],
    inputs: List[Path],
) -> Tuple[bool, List[List[Dict[str, Any]]], List[List[Dict[str, Any]]], float]:
    """Inspect MKV inputs to determine re-encode need, video/audio stream lists and sum duration."""
    probe_list = [ffprobe_info(cfg, p) for p in inputs]
    sigs: List[Tuple[Any, ...]] = []
    all_v: List[List[Dict[str, Any]]] = []
    all_a: List[List[Dict[str, Any]]] = []
    sum_in_durs = 0.0
    for info in probe_list:
        streams = info.get("streams", [])
        vs = [s for s in streams if s.get("codec_type") == "video"]
        aus = [s for s in streams if s.get("codec_type") == "audio"]
        all_v.append(vs)
        all_a.append(aus)
        sum_in_durs += float((info.get("format") or {}).get("duration") or 0.0)
        v_sig = tuple(
            (s.get("codec_name"), int(s.get("width") or 0), int(s.get("height") or 0), s.get("pix_fmt"), s.get("r_frame_rate"))
            for s in vs[:1]
        )
        a_sig = tuple(
            (s.get("codec_name"), int(s.get("sample_rate") or 0), int(s.get("channels") or 0))
            for s in aus
        )
        sigs.append((v_sig, a_sig))
    need_reencode = len(set(sigs)) > 1 or any(not vs or not aus for vs, aus in zip(all_v, all_a))
    return need_reencode, all_v, all_a, sum_in_durs


def _parts_need_reencode(cfg: Dict[str, Any], part_paths: List[Path]) -> bool:
    """Check whether multi-part MKVs require normalization/re-encode; fail-safe True on error."""
    if len(part_paths) < 2:
        return False
    if not str(cfg.get("ffprobe") or "").strip():
        return True
    try:
        need_reencode, _, _, _ = _probe_merge_signatures(cfg, part_paths)
        return need_reencode
    except Exception:
        return True


def write_xspf_playlist(parts: List[Path], out_path: Path, title: str = "") -> Path:
    """Write portable VLC XSPF playlist with RFC-compliant file:/// URIs atomically."""
    if not parts:
        raise RuntimeError("Список частей для XSPF плейлиста пуст.")
    out_res = out_path.resolve()
    out_res.parent.mkdir(parents=True, exist_ok=True)
    root = ET.Element("playlist", version="1", xmlns="http://xspf.org/ns/0/")
    t_el = ET.SubElement(root, "title")
    t_el.text = title or out_res.stem
    tlist = ET.SubElement(root, "trackList")
    for p in parts:
        tr = ET.SubElement(tlist, "track")
        loc = ET.SubElement(tr, "location")
        loc.text = Path(p).resolve().as_uri()
        tr_t = ET.SubElement(tr, "title")
        tr_t.text = Path(p).name
    xml_body = '<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(root, encoding="unicode")
    tmp_p = _temp_output_path(out_res)
    try:
        tmp_p.write_text(xml_body, encoding="utf-8")
        os.replace(tmp_p, out_res)
    finally:
        if tmp_p.exists():
            tmp_p.unlink(missing_ok=True)
    print(f"File: {out_res}", flush=True)
    print(f"[Playlist] Сохранен VLC-плейлист ({len(parts)} частей): {out_res}", flush=True)
    return out_res


def _estimate_range_bytes(
    meta: Dict[str, Any],
    max_height: int,
    part_dur_sec: float,
    total_dur_sec: float,
) -> int:
    """Estimate part byte size using format filesize -> tbr -> height fallback table."""
    dur = max(60.0, float(part_dur_sec))
    picked = _pick_compact_vod_formats(meta, max_height)
    if picked:
        vf, af = picked
        v_sz = int(vf.get("filesize") or vf.get("filesize_approx") or 0)
        a_sz = int(af.get("filesize") or af.get("filesize_approx") or 0)
        if v_sz > 0 and total_dur_sec > 1.0:
            est_total = v_sz + (a_sz if a_sz > 0 else int(v_sz * 0.04))
            return int(est_total * min(1.0, dur / float(total_dur_sec)) * 1.05)
        v_tbr = float(vf.get("tbr") or 0.0)
        a_tbr = float(af.get("abr") or af.get("tbr") or 128.0)
        if v_tbr > 0.0:
            return int(((v_tbr + a_tbr) * 1000.0 / 8.0) * dur * 1.10)
    gb_per_hour = {2160: 7.5, 1440: 3.6, 1080: 2.0, 720: 1.0}.get(
        2160 if max_height >= 2160 else (1440 if max_height >= 1440 else (1080 if max_height >= 1080 else 720)),
        2.0,
    )
    return int((gb_per_hour * (1024 ** 3)) * (dur / 3600.0))


def _compute_disk_plan(
    free_gb: float,
    part_sizes_gb: List[float],
    done_mask: List[bool],
    delete_orig: bool,
    want_merge: bool,
    want_o3_overlap: bool = True,
) -> Dict[str, Any]:
    """Compute O6 pre-flight disk budget with resume credit and non-blocking merge check."""
    rem_parts = sorted([float(sz) for sz, done in zip(part_sizes_gb, done_mask) if not done], reverse=True)
    total_all_gb = sum(float(sz) for sz in part_sizes_gb)
    rem_gb = sum(rem_parts)
    p1 = rem_parts[0] if rem_parts else 0.0
    p2 = rem_parts[1] if len(rem_parts) >= 2 else 0.0
    n_total = len(part_sizes_gb)

    if not rem_parts:
        allow_start = True
        allow_tail_audio = False
        allow_o3 = False
        peak_dl_gb = 0.0
        req_start = 0.0
    elif not delete_orig:
        peak_dl_gb = (2.0 * rem_gb) + p1 + 1.5
        req_start = peak_dl_gb + 4.0
        allow_start = free_gb >= req_start
        allow_tail_audio = False
        allow_o3 = False
    else:
        peak_no_o3 = rem_gb + p1 + 1.5
        req_start = peak_no_o3 + 4.0
        allow_start = free_gb >= req_start
        allow_tail_audio = allow_start and (len(rem_parts) >= 2) and (free_gb >= req_start + 1.0)
        if len(rem_parts) >= 2:
            peak_o3 = rem_gb + p1 + p2 + 1.5
            req_o3 = max(1.85 * rem_gb + 4.0, peak_o3 + 4.0)
            allow_o3 = allow_start and want_o3_overlap and (free_gb >= req_o3)
            peak_dl_gb = peak_o3 if allow_o3 else peak_no_o3
        else:
            allow_o3 = False
            peak_dl_gb = peak_no_o3

    req_merge_start = ((1.05 * total_all_gb) + rem_gb + 5.0) if delete_orig else ((1.05 * total_all_gb) + (2.0 * rem_gb) + 5.0)
    predicted_merge_ok = allow_start and want_merge and (n_total >= 2) and (free_gb >= req_merge_start)
    max_additional_peak = peak_dl_gb
    if predicted_merge_ok:
        merge_add = (1.05 * total_all_gb + rem_gb) if delete_orig else (1.05 * total_all_gb + 2.0 * rem_gb)
        max_additional_peak = max(peak_dl_gb, merge_add)

    return {
        "allow_start": allow_start,
        "allow_tail_audio": allow_tail_audio,
        "allow_o3_overlap": allow_o3,
        "predicted_merge_ok": predicted_merge_ok,
        "fallback_playlist": allow_start and want_merge and (n_total >= 2) and (not predicted_merge_ok),
        "req_start_gb": round(req_start, 2),
        "free_gb": round(free_gb, 2),
        "max_additional_peak_gb": round(max_additional_peak, 2),
    }


def evaluate_merge_readiness(
    cfg: Dict[str, Any],
    vid: str,
    title: str,
    stream_date: str,
    total_dur: float,
    is_live: bool,
    suggested_ranges: List[Dict[str, Any]],
    existing: List[Dict[str, Any]],
) -> Dict[str, Any]:
    already_merged = find_merged_full_for_id(cfg, vid)
    date_pfx = format_date_prefix(stream_date)
    safe_title = sanitize_filename(title or vid, 65)

    all_blocks_ready = (
        (not is_live)
        and len(suggested_ranges) >= 2
        and all(
            bool((r.get("existing") or {}).get("ru_mkv"))
            and Path(r["existing"]["ru_mkv"]).exists()
            for r in suggested_ranges
        )
    )

    parts: List[str] = []
    part_workdirs: List[str] = []
    seen_parts: set[str] = set()
    seen_wds: set[str] = set()

    if all_blocks_ready:
        for r in suggested_ranges:
            ex = r["existing"]
            ru_p = str(ex["ru_mkv"])
            wd_p = str(ex.get("workdir") or str(Path(ru_p).parent))
            if ru_p not in seen_parts:
                seen_parts.add(ru_p)
                parts.append(ru_p)
            if wd_p not in seen_wds:
                seen_wds.add(wd_p)
                part_workdirs.append(wd_p)
    else:
        finished = []
        for e in existing:
            ru_s = str(e.get("ru_mkv") or "")
            if not ru_s:
                continue
            p_ru = Path(ru_s)
            if p_ru.exists() and p_ru.stat().st_size > 1024 * 1024 and not p_ru.name.endswith("_FULL_RU.mkv"):
                if len(suggested_ranges) >= 2 and e.get("is_full"):
                    continue
                finished.append(e)
        finished.sort(key=lambda e: (e.get("range_start_sec") if e.get("range_start_sec") is not None else 0.0))
        for e in finished:
            ru_p = str(e["ru_mkv"])
            wd_p = str(e.get("workdir") or str(Path(ru_p).parent))
            if ru_p not in seen_parts:
                seen_parts.add(ru_p)
                parts.append(ru_p)
            if wd_p not in seen_wds:
                seen_wds.add(wd_p)
                part_workdirs.append(wd_p)

    is_complete = all_blocks_ready and len(parts) >= 2
    out_suffix = "_FULL_RU.mkv" if is_complete else f"_PARTIAL_{len(parts)}of{max(len(suggested_ranges), len(parts))}_RU.mkv"
    dl_dir = Path(cfg.get("downloads_dir", BASE_DIR / "downloads"))
    output_path = str(dl_dir / f"{date_pfx}{safe_title} [{vid}]{out_suffix}")
    part_paths = [Path(p) for p in parts]
    total_parts_bytes = 0
    for pp in part_paths:
        try:
            if pp.exists():
                total_parts_bytes += pp.stat().st_size
        except OSError:
            pass
    need_reencode = _parts_need_reencode(cfg, part_paths) if len(part_paths) >= 2 else False
    required_gb = _merge_required_gb(total_parts_bytes, need_reencode) if len(part_paths) >= 2 else 0.0
    free_gb = _get_free_gb(dl_dir)
    enough_disk = (free_gb >= required_gb) if len(part_paths) >= 2 else True
    playlist_path = str(Path(output_path).with_suffix(".xspf"))
    return {
        "video_id": vid,
        "title": title,
        "stream_date": stream_date,
        "is_live": is_live,
        "complete": is_complete,
        "can_prompt_merge": is_complete and (not bool(already_merged)),
        "already_merged": already_merged,
        "parts": parts,
        "part_workdirs": part_workdirs,
        "part_count": len(parts),
        "total_blocks": len(suggested_ranges),
        "output_path": output_path,
        "playlist_path": playlist_path,
        "total_parts_bytes": total_parts_bytes,
        "need_reencode": need_reencode,
        "required_gb": required_gb,
        "free_gb": free_gb,
        "enough_disk": enough_disk,
    }


def _make_http_session(pool_size: int = 8, trust_env: bool = True):
    if requests is None:
        return None
    sess = requests.Session()
    sess.trust_env = bool(trust_env)
    adapter = requests.adapters.HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
    sess.mount("https://", adapter)
    sess.mount("http://", adapter)
    return sess


def _is_http_403(exc: Exception) -> bool:
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code == 403
    resp = getattr(exc, "response", None)
    return getattr(resp, "status_code", None) == 403


def _is_http_503(exc: Exception) -> bool:
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code == 503
    resp = getattr(exc, "response", None)
    return getattr(resp, "status_code", None) == 503


def _is_refreshable_http_err(exc: Exception) -> bool:
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code in (403, 429, 503)
    resp = getattr(exc, "response", None)
    return getattr(resp, "status_code", None) in (403, 429, 503)


def _url_host(u: str) -> str:
    try:
        return (urllib.parse.urlparse(u).hostname or "").lower()
    except Exception:
        return ""


def _is_web_client_url(u: str) -> bool:
    try:
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(u).query)
        return any(v.upper().startswith("WEB") for v in qs.get("c", []))
    except Exception:
        return False


def _url_ip(u: str) -> str:
    try:
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(u).query)
        return str((qs.get("ip") or [""])[0]).strip()
    except Exception:
        return ""


def _trim_err(exc: Exception) -> str:
    return re.sub(r"\?[^\s'\"]+", "?...", str(exc))


class _RollingSpeedTracker:
    """Thread-safe 15-second rolling network throughput meter and throttling detector."""

    def __init__(self, start_t: Optional[float] = None) -> None:
        self.net_lock = threading.Lock()
        self.net_bytes = 0
        self.net_t0 = 0.0
        self.start_t = time.time() if start_t is None else start_t
        self.speed_win: deque[Tuple[float, int]] = deque()
        self.peak_spd = 0.0
        self.last_speed = 0.0
        self.slow_since = 0.0
        self.last_seen_gen = 0
        self.initial_probe_done = False

    def record_bytes(self, n_bytes: int, now: Optional[float] = None) -> None:
        with self.net_lock:
            if self.net_t0 == 0.0:
                self.net_t0 = time.time() if now is None else now
            self.net_bytes += n_bytes

    def sample(self, now: Optional[float] = None) -> Tuple[float, float, int, float]:
        t = time.time() if now is None else now
        with self.net_lock:
            cur_b = self.net_bytes
            cur_t0 = self.net_t0
            self.speed_win.append((t, cur_b))
            while len(self.speed_win) > 1 and (t - self.speed_win[0][0]) > 15.0:
                self.speed_win.popleft()
            win_dt = t - self.speed_win[0][0]
            win_db = cur_b - self.speed_win[0][1]
            if cur_b > 0 and cur_t0 > 0.0:
                if win_dt >= 0.5 and win_db > 0:
                    spd = (win_db / (1024 * 1024)) / win_dt
                else:
                    spd = (cur_b / (1024 * 1024)) / max(0.25, t - cur_t0)
            else:
                spd = 0.0
            if cur_b >= 15 * 1024 * 1024 and win_dt >= 3.0 and spd > self.peak_spd:
                self.peak_spd = spd
            self.last_speed = spd
        return spd, win_dt, cur_b, cur_t0

    def reset_for_network_change(self, now: Optional[float] = None) -> None:
        t = time.time() if now is None else now
        with self.net_lock:
            self.net_bytes = 0
            self.net_t0 = 0.0
            self.start_t = t
            self.speed_win.clear()
            self.peak_spd = 0.0
            self.last_speed = 0.0
            self.slow_since = 0.0
            self.initial_probe_done = False

    def check_throttle(
        self,
        now: float,
        done: int,
        n_total: int,
        workers: int,
        cur_gen: int,
        last_refresh: float,
        refreshing: bool,
        spd: float,
        cur_t0: float,
    ) -> bool:
        with self.net_lock:
            if cur_gen != self.last_seen_gen:
                self.last_seen_gen = cur_gen
                self.slow_since = 0.0
            if (
                done < (n_total - workers)
                and cur_t0 > 0.0
                and not refreshing
                and (now - max(self.start_t, last_refresh)) >= 60.0
            ):
                case_a = self.peak_spd >= 4.5 and spd < min(1.8, self.peak_spd * 0.25)
                case_b = (not self.initial_probe_done) and cur_gen == 0 and (now - cur_t0) >= 25.0 and spd < 2.5
                if case_a or case_b:
                    if self.slow_since == 0.0:
                        self.slow_since = now
                    elif (now - self.slow_since) >= 45.0:
                        self.slow_since = 0.0
                        if case_b:
                            self.initial_probe_done = True
                        return True
                else:
                    self.slow_since = 0.0
            else:
                self.slow_since = 0.0
            return False


class _ChunkLedger:
    """Portable append-only JSONL SHA-256 ledger for torrent-style block integrity and resume."""

    def __init__(self, cache_dir: Path) -> None:
        self.path = cache_dir / "_ledger.jsonl"
        self._lock = threading.Lock()
        self._entries: Dict[str, Tuple[int, str]] = {}
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        total_lines = 0
        try:
            with self.path.open("r", encoding="utf-8", errors="replace") as f:
                for raw in f:
                    line = raw.strip()
                    if not line:
                        continue
                    total_lines += 1
                    try:
                        rec = json.loads(line)
                        if isinstance(rec, dict) and "k" in rec and "sz" in rec and "sha" in rec:
                            self._entries[str(rec["k"])] = (int(rec["sz"]), str(rec["sha"]))
                    except Exception:
                        continue
        except Exception:
            return
        if total_lines > len(self._entries) + 50:
            tmp_p = self.path.with_suffix(".tmp")
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                with tmp_p.open("w", encoding="utf-8") as out_f:
                    for k, (sz, sha) in self._entries.items():
                        out_f.write(json.dumps({"k": k, "sz": sz, "sha": sha}, ensure_ascii=False) + "\n")
                os.replace(tmp_p, self.path)
            except Exception:
                tmp_p.unlink(missing_ok=True)

    def record(self, key: str, data: bytes) -> str:
        sha = hashlib.sha256(data).hexdigest()
        self.record_precomputed(key, len(data), sha)
        return sha

    def record_precomputed(self, key: str, size: int, sha: str) -> None:
        with self._lock:
            self._entries[key] = (int(size), str(sha))
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                with self.path.open("a", encoding="utf-8") as f:
                    f.write(json.dumps({"k": key, "sz": int(size), "sha": str(sha)}, ensure_ascii=False) + "\n")
                    f.flush()
            except Exception:
                pass

    def get(self, key: str) -> Optional[Tuple[int, str]]:
        with self._lock:
            return self._entries.get(key)

    def remove(self, key: str) -> None:
        with self._lock:
            self._entries.pop(key, None)

    def verify_and_partition(
        self,
        jobs: List[Any],
        key_fn: Callable[[Any], str],
        path_fn: Callable[[Any], Path],
        validator_fn: Callable[[bytes], bool],
        expected_size_fn: Optional[Callable[[Any], int]] = None,
        cleanup_dirs: Optional[List[Path]] = None,
        log_fn: Optional[Callable[[str], None]] = None,
    ) -> Tuple[List[Any], int, int, int]:
        dirs = set(cleanup_dirs) if cleanup_dirs is not None else {path_fn(j).parent for j in jobs}
        for d in dirs:
            if d.exists():
                for tp in d.glob("*.tmp"):
                    tp.unlink(missing_ok=True)

        missing_jobs: List[Any] = []
        verified_cnt = 0
        verified_bytes = 0
        corrupted_cnt = 0

        for job in jobs:
            p = path_fn(job)
            key = key_fn(job)
            if not p.exists():
                missing_jobs.append(job)
                continue

            corrupt_reason: Optional[str] = None
            data = b""
            try:
                sz = p.stat().st_size
                if expected_size_fn is not None:
                    exp_sz = int(expected_size_fn(job))
                    if sz != exp_sz:
                        corrupt_reason = f"size {sz} != {exp_sz}"
                elif sz <= 32:
                    corrupt_reason = f"size {sz} <= 32"

                if corrupt_reason is None:
                    data = p.read_bytes()
                    if expected_size_fn is not None and len(data) != int(expected_size_fn(job)):
                        corrupt_reason = f"read len {len(data)}"
                    elif not validator_fn(data):
                        corrupt_reason = "invalid header/payload"
                    else:
                        actual_sha = hashlib.sha256(data).hexdigest()
                        rec = self.get(key)
                        if rec is not None:
                            if rec[0] != len(data) or rec[1] != actual_sha:
                                corrupt_reason = "sha256 mismatch"
                        else:
                            self.record_precomputed(key, len(data), actual_sha)
            except Exception as exc:
                corrupt_reason = f"io error: {exc}"

            if corrupt_reason is not None:
                p.unlink(missing_ok=True)
                self.remove(key)
                corrupted_cnt += 1
                if log_fn and corrupted_cnt <= 5:
                    log_fn(f"[Verify] Поврежден блок {key} ({corrupt_reason}), отправлен в докачку")
                missing_jobs.append(job)
            else:
                verified_cnt += 1
                verified_bytes += len(data)

        return missing_jobs, verified_cnt, verified_bytes, corrupted_cnt


class _AdaptiveSlot:
    """Context manager acquiring and releasing one concurrency slot in _AdaptiveConcurrencyGate."""

    def __init__(self, gate: "_AdaptiveConcurrencyGate") -> None:
        self._gate = gate

    def __enter__(self) -> "_AdaptiveSlot":
        self._gate._acquire()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self._gate._release()


class _AdaptiveConcurrencyGate:
    """Thread-safe AIMD concurrency gate held strictly around HTTP I/O."""

    def __init__(
        self,
        max_workers: int,
        stop_event: threading.Event,
        min_workers: Optional[int] = None,
        log_fn: Optional[Callable[[str], None]] = None,
        init_target: Optional[int] = None,
    ) -> None:
        self.max_workers = max(1, int(max_workers))
        min_w = 6 if min_workers is None else int(min_workers)
        self.min_workers = max(1, min(self.max_workers, min_w))
        init_w = self.max_workers if init_target is None else int(init_target)
        self.init_target = max(self.min_workers, min(self.max_workers, init_w))
        self.target = self.init_target
        self.active = 0
        self._cond = threading.Condition()
        self._win: deque[int] = deque(maxlen=24)
        self._win_503: deque[int] = deque(maxlen=16)
        self._ok_streak = 0
        self._last_adjust = 0.0
        self._pending_probe: Optional[Dict[str, Any]] = None
        self._rollback_lock_until = 0.0
        self._ramp_lock_until = 0.0
        self._stop = stop_event
        self._log = log_fn

    def slot(self) -> _AdaptiveSlot:
        return _AdaptiveSlot(self)

    def notify_abort(self) -> None:
        with self._cond:
            self._stop.set()
            self._cond.notify_all()

    def _acquire(self) -> None:
        with self._cond:
            while self.active >= self.target and not self._stop.is_set():
                self._cond.wait(timeout=0.5)
            self.active += 1

    def _release(self) -> None:
        with self._cond:
            self.active = max(0, self.active - 1)
            self._cond.notify_all()

    def on_success(self, now: Optional[float] = None) -> None:
        t = time.time() if now is None else now
        msg: Optional[str] = None
        with self._cond:
            self._win.append(1)
            self._win_503.append(0)
            self._ok_streak += 1
            can_step_up = (
                t >= self._ramp_lock_until
                and self.target < self.max_workers
                and (t - self._last_adjust) >= 15.0
                and (
                    self._ok_streak >= 20
                    or (len(self._win) >= 16 and (sum(self._win) / len(self._win)) >= 0.85)
                )
            )
            if can_step_up:
                old = self.target
                self.target = min(self.max_workers, self.target + 2)
                self._pending_probe = None
                self._ok_streak = 0
                self._last_adjust = t
                self._cond.notify_all()
                msg = f"[Adapt] Повышение параллельности: {old} -> {self.target} потоков (канал стабилен)"
        if msg and self._log:
            self._log(msg)

    def on_error(
        self,
        severe: bool = True,
        now: Optional[float] = None,
        cur_speed: float = 0.0,
        is_503: bool = False,
    ) -> None:
        t = time.time() if now is None else now
        msg: Optional[str] = None
        if is_503:
            with self._cond:
                self._ok_streak = 0
                self._win_503.append(1)
                if (
                    len(self._win_503) >= 8
                    and (sum(self._win_503) / len(self._win_503)) >= 0.25
                    and (t - self._last_adjust) >= 12.0
                ):
                    old = self.target
                    if self.target > self.min_workers:
                        self.target = max(self.min_workers, self.target - 2)
                    self._win_503.clear()
                    self._pending_probe = None
                    self._last_adjust = t
                    self._ramp_lock_until = t + 30.0
                    self._cond.notify_all()
                    if self.target != old:
                        msg = f"[Adapt] Снижение параллельности: {old} -> {self.target} потоков (частые HTTP 503)"
            if msg and self._log:
                self._log(msg)
        if not severe:
            return
        msg_sev: Optional[str] = None
        with self._cond:
            self._ok_streak = 0
            self._win.append(0)
            if len(self._win) >= 8:
                err_rate = 1.0 - (sum(self._win) / len(self._win))
                if (
                    err_rate >= 0.35
                    and self.target > self.min_workers
                    and (t - self._last_adjust) >= 12.0
                    and t >= self._rollback_lock_until
                ):
                    old = self.target
                    self.target = max(self.min_workers, self.target - 2)
                    self._win.clear()
                    self._last_adjust = t
                    self._pending_probe = {
                        "prev_target": old,
                        "new_target": self.target,
                        "prev_speed": float(cur_speed),
                        "started_at": t,
                    }
                    self._cond.notify_all()
                    msg_sev = f"[Adapt] Снижение параллельности: {old} -> {self.target} потоков (нагрузка/ошибки узла)"
        if msg_sev and self._log:
            self._log(msg_sev)

    def evaluate_speed(self, cur_speed: float, now: Optional[float] = None) -> None:
        t = time.time() if now is None else now
        msg: Optional[str] = None
        with self._cond:
            if self._pending_probe is not None and (t - self._pending_probe["started_at"]) >= 15.0:
                probe = self._pending_probe
                self._pending_probe = None
                if probe["prev_speed"] >= 0.8 and cur_speed < (probe["prev_speed"] * 0.92) and self.target < probe["prev_target"]:
                    old = self.target
                    self.target = min(self.max_workers, probe["prev_target"])
                    self._last_adjust = t
                    self._rollback_lock_until = t + 45.0
                    self._win.clear()
                    self._cond.notify_all()
                    msg = (
                        f"[Adapt] Откат параллельности: {old} -> {self.target} потоков "
                        f"(скорость упала {probe['prev_speed']:.2f} -> {cur_speed:.2f} МБ/с)"
                    )
            elif (
                self._pending_probe is None
                and self.target < self.max_workers
                and (t - self._last_adjust) >= 25.0
                and t >= self._ramp_lock_until
            ):
                err_rate = 0.0 if not self._win else (1.0 - (sum(self._win) / len(self._win)))
                if err_rate < 0.20:
                    old = self.target
                    self.target = min(self.max_workers, self.target + 2)
                    self._ok_streak = 0
                    self._last_adjust = t
                    self._cond.notify_all()
                    msg = f"[Adapt] Проба повышения параллельности: {old} -> {self.target} потоков"
        if msg and self._log:
            self._log(msg)

    def on_network_switch(self) -> None:
        with self._cond:
            self.target = min(self.max_workers, self.init_target)
            self._ok_streak = 0
            self._win.clear()
            self._win_503.clear()
            self._pending_probe = None
            self._rollback_lock_until = 0.0
            self._ramp_lock_until = 0.0
            self._last_adjust = time.time()
            self._cond.notify_all()


class _RefreshRateGuard:
    """Thread-safe anti-ban guard limiting yt-dlp refresh frequency, client fanout, and antibot loops."""

    def __init__(self, max_calls_10m: int = 8, window_sec: float = 600.0) -> None:
        self._lock = threading.Lock()
        self._call_ts: deque[float] = deque()
        self.max_calls = max_calls_10m
        self.window_sec = window_sec
        self.consec_empty = 0
        self.antibot_tripped = False
        self.antibot_reason = ""
        self._ok_since_empty = 0
        self._last_limit_log = 0.0

    def cooldown_for(self, force: bool) -> float:
        with self._lock:
            table = {0: (25.0, 3.0), 1: (60.0, 15.0), 2: (120.0, 30.0)}
            pair = table.get(self.consec_empty, (240.0, 60.0))
            return pair[1] if force else pair[0]

    def max_clients_this_refresh(self, force: bool, total_clients: int) -> int:
        if not force:
            return min(total_clients, 2)
        return total_clients

    def _claim_limit_log_locked(self, t: float) -> bool:
        if (t - self._last_limit_log) >= 60.0:
            self._last_limit_log = t
            return True
        return False

    def claim_limit_log(self, now: Optional[float] = None) -> bool:
        t = time.time() if now is None else now
        with self._lock:
            return self._claim_limit_log_locked(t)

    def can_start_refresh(self, now: Optional[float] = None) -> Tuple[bool, bool]:
        t = time.time() if now is None else now
        with self._lock:
            if self.antibot_tripped:
                return (False, False)
            while self._call_ts and (t - self._call_ts[0]) > self.window_sec:
                self._call_ts.popleft()
            if len(self._call_ts) >= self.max_calls:
                return (False, self._claim_limit_log_locked(t))
            return (True, False)

    def allow_ytdlp_call(self, now: Optional[float] = None) -> bool:
        t = time.time() if now is None else now
        with self._lock:
            if self.antibot_tripped:
                return False
            while self._call_ts and (t - self._call_ts[0]) > self.window_sec:
                self._call_ts.popleft()
            if len(self._call_ts) >= self.max_calls:
                return False
            self._call_ts.append(t)
            return True

    def note_success_new_node(self) -> None:
        with self._lock:
            self.consec_empty = 0
            self._ok_since_empty = 0

    def note_empty_or_failed(self) -> None:
        with self._lock:
            self.consec_empty = min(5, self.consec_empty + 1)
            self._ok_since_empty = 0

    def note_chunk_ok(self) -> None:
        with self._lock:
            if self.consec_empty > 0:
                self._ok_since_empty += 1
                if self._ok_since_empty >= 16:
                    self.consec_empty = 0
                    self._ok_since_empty = 0

    def trip_antibot(self, reason: str) -> None:
        with self._lock:
            self.antibot_tripped = True
            self.antibot_reason = reason


def _update_prev_good(
    state: Dict[str, Any],
    snapshot_fields: Dict[str, Any],
    old_host: str,
    new_host: str,
    changed: bool,
    cur_speed: float,
    reason: str,
    save_prev: bool,
) -> None:
    """Persist previous healthy endpoints before switching unless forced by 403 or IP rotation."""
    r_low = reason.lower()
    if (not save_prev) or ("403" in reason) or ("смена ip" in r_low):
        state["prev_good"] = None
        return
    if changed and cur_speed >= 1.5:
        state["prev_good"] = {
            "fields": snapshot_fields,
            "host": old_host,
            "_cur_host": new_host,
            "speed": float(cur_speed),
            "switched_at": time.time(),
        }


def _maybe_rollback_speed(
    state: Dict[str, Any],
    lock_obj: threading.Lock,
    gate: _AdaptiveConcurrencyGate,
    now: float,
    cur_speed: float,
    log_fn: Callable[[str], None],
) -> bool:
    """Restore previous fast endpoints without yt-dlp calls if throughput collapses after switch."""
    with lock_obj:
        prev = state.get("prev_good")
        is_ref = state.get("refreshing")
    if prev is None or is_ref:
        return False
    dt_sw = now - prev["switched_at"]
    if dt_sw >= 600.0 or (dt_sw >= 20.0 and cur_speed >= (prev["speed"] * 0.85)):
        with lock_obj:
            if state.get("prev_good") is prev:
                state["prev_good"] = None
        return False
    if dt_sw >= 25.0 and cur_speed < (prev["speed"] * 0.55):
        with lock_obj:
            if state.get("prev_good") is prev and not state.get("refreshing"):
                old_host = prev.get("_cur_host") or _url_host(state.get("v_url", ""))
                for k, v in prev["fields"].items():
                    state[k] = v
                state["gen"] += 1
                state["last_refresh"] = now
                state["prev_good"] = None
                gate.on_network_switch()
                log_fn(
                    f"[Rollback] Откат на прежний узел {prev['host'] or 'unknown'} "
                    f"(после смены на {old_host or 'unknown'} скорость упала {prev['speed']:.2f} -> {cur_speed:.2f} МБ/с)"
                )
                return True
    return False


def _run_pool_with_progress(
    workers: int,
    jobs: List[Any],
    submit_fn: Callable[[Any], Any],
    on_result: Callable[[int, int, int, float], None],
    stop_event: Optional[threading.Event] = None,
) -> None:
    """Execute jobs in a ThreadPoolExecutor, cancelling remaining queued tasks immediately on failure or stop."""
    ex = concurrent.futures.ThreadPoolExecutor(max_workers=workers)
    futs = [ex.submit(submit_fn, item) for item in jobs]
    done = 0
    total_b = 0
    t0 = time.time()
    try:
        for fut in concurrent.futures.as_completed(futs):
            if stop_event is not None and stop_event.is_set():
                for f in futs:
                    f.cancel()
                ex.shutdown(wait=False, cancel_futures=True)
                return
            res_b = int(fut.result())
            if stop_event is not None and stop_event.is_set():
                for f in futs:
                    f.cancel()
                ex.shutdown(wait=False, cancel_futures=True)
                return
            total_b += res_b
            done += 1
            on_result(done, len(jobs), total_b, t0)
    except Exception:
        for f in futs:
            f.cancel()
        ex.shutdown(wait=False, cancel_futures=True)
        raise
    else:
        ex.shutdown(wait=True)


def _join_segment_files(
    seg_paths: List[Path],
    out_path: Path,
    prefix_bytes: bytes = b"",
    unlink_each: bool = True,
) -> int:
    expected_bytes = len(prefix_bytes)
    buf_size = 4 * 1024 * 1024
    with out_path.open("wb") as out_f:
        if prefix_bytes:
            out_f.write(prefix_bytes)
        for seg_p in seg_paths:
            seg_size = seg_p.stat().st_size
            copied = 0
            with seg_p.open("rb") as in_f:
                while True:
                    chunk = in_f.read(buf_size)
                    if not chunk:
                        break
                    out_f.write(chunk)
                    copied += len(chunk)
            if copied != seg_size:
                raise RuntimeError(f"Сбой чтения сегмента {seg_p.name}: {copied} != {seg_size}")
            expected_bytes += seg_size
            if unlink_each:
                seg_p.unlink(missing_ok=True)
    actual = out_path.stat().st_size
    if actual != expected_bytes:
        raise RuntimeError(f"Сбой размера {out_path.name}: {actual} != {expected_bytes}")
    return actual


def download_dash_range(
    cfg: Dict[str, Any],
    yt_url: str,
    max_height: int,
    video_fmt: Dict[str, Any],
    audio_fmt: Dict[str, Any],
    sq_start: int,
    sq_end: int,
    cache_dir: Path,
    workers: int,
    keep_cache: bool = False,
    force: bool = False,
    progress_cb: Optional[Callable[[float, str], None]] = None,
    on_audio_ready: Optional[Callable[[Path, float, float, Optional[float]], None]] = None,
    route_mode: str = "auto",
    abort_coord: Optional[_AbortCoordinator] = None,
) -> Tuple[Path, Path]:
    eff_route = _normalize_route_mode(route_mode if route_mode is not None else cfg.get("route_mode", "auto"))
    trust_env = (eff_route != "direct")
    urllib_opener = _make_urllib_opener(trust_env)
    v_fmt_id = str(video_fmt["format_id"])
    a_fmt_id = str(audio_fmt["format_id"])
    v_dir = cache_dir / f"v_{v_fmt_id}"
    a_dir = cache_dir / f"a_{a_fmt_id}"
    if force:
        shutil.rmtree(v_dir, ignore_errors=True)
        shutil.rmtree(a_dir, ignore_errors=True)
        (cache_dir / "_ledger.jsonl").unlink(missing_ok=True)
    v_dir.mkdir(parents=True, exist_ok=True)
    a_dir.mkdir(parents=True, exist_ok=True)

    url_lock = threading.Lock()
    refresh_exec_lock = threading.Lock()
    err_lock = threading.Lock()
    log_lock = threading.Lock()
    throttle_lock = threading.Lock()
    sess_lock = threading.Lock()
    tls = threading.local()
    all_sessions: List[Any] = []
    throttle_threads: List[threading.Thread] = []
    stop_event = threading.Event()
    bad_hosts: Dict[str, float] = {}
    recent_errs: deque[float] = deque()
    tracker = _RollingSpeedTracker()
    v_expect_webm: Optional[bool] = True if video_fmt.get("ext") == "webm" else (False if video_fmt.get("ext") in ("mp4", "m4v") else None)
    a_expect_webm: Optional[bool] = True if audio_fmt.get("ext") == "webm" else (False if audio_fmt.get("ext") in ("m4a", "mp4") else None)

    def _log_line(msg: str) -> None:
        with log_lock:
            print(msg, flush=True)

    def _get_sess(cur_gen: int):
        if requests is None:
            return None
        s = getattr(tls, "sess", None)
        if s is not None and getattr(tls, "gen", -1) != cur_gen:
            try:
                s.close()
            except Exception:
                pass
            s = None
        if s is None:
            s = _make_http_session(4, trust_env=trust_env)
            tls.sess = s
            tls.gen = cur_gen
            with sess_lock:
                all_sessions.append(s)
        return s

    def _reset_sess() -> None:
        s = getattr(tls, "sess", None)
        if s is not None:
            try:
                s.close()
            except Exception:
                pass
            tls.sess = None

    live_workers = max(1, min(int(workers or 8), 12))
    pref_v_id = str(video_fmt.get("format_id") or "")
    pref_a_id = str(audio_fmt.get("format_id") or "")
    clients = _live_clients(cfg)
    ledger = _ChunkLedger(cache_dir)
    gate = _AdaptiveConcurrencyGate(live_workers, stop_event, log_fn=_log_line)

    def _on_global_abort() -> None:
        stop_event.set()
        gate.notify_abort()

    if abort_coord is not None:
        abort_coord.register(_on_global_abort)
    rate_guard = _RefreshRateGuard()
    recent_403: deque[float] = deque()
    state: Dict[str, Any] = {
        "v_url": video_fmt["url"],
        "a_url": audio_fmt["url"],
        "exit_ip": _url_ip(video_fmt["url"]),
        "client_idx": 0,
        "last_refresh": 0.0,
        "gen": 0,
        "refreshing": False,
        "prev_good": None,
    }

    def _apply_live(
        nv: Dict[str, Any],
        na: Dict[str, Any],
        c_idx: int,
        c_arg: str,
        reason: str,
        suffix: str = "",
        save_prev: bool = True,
    ) -> None:
        new_host = _url_host(nv["url"])
        c_label = c_arg or "default"
        _update_prev_good(
            state,
            {"v_url": state["v_url"], "a_url": state["a_url"], "client_idx": state["client_idx"]},
            _url_host(state["v_url"]),
            new_host,
            state["v_url"] != nv["url"],
            tracker.last_speed,
            reason,
            save_prev,
        )
        state["v_url"] = nv["url"]
        state["a_url"] = na["url"]
        state["exit_ip"] = _url_ip(nv["url"]) or state["exit_ip"]
        state["client_idx"] = c_idx
        state["gen"] += 1
        state["last_refresh"] = time.time()
        with err_lock:
            recent_errs.clear()
            recent_403.clear()
        _log_line(f"[Refresh OK] LIVE узел {new_host or 'unknown'} через клиент '{c_label}' ({reason}){suffix}")

    def refresh_urls(reason: str = "error", bad_host: str = "", force: bool = False) -> None:
        if stop_event.is_set():
            with throttle_lock:
                state["refreshing"] = False
            return
        with refresh_exec_lock:
            try:
                with url_lock:
                    if rate_guard.antibot_tripped:
                        if force:
                            stop_event.set()
                        return
                    now_ts = time.time()
                    cooldown = rate_guard.cooldown_for(force)
                    if stop_event.is_set() or (now_ts - state["last_refresh"] < cooldown):
                        return
                    can_ref, log_lim = rate_guard.can_start_refresh(now_ts)
                    if not can_ref:
                        if log_lim:
                            _log_line(
                                f"[AntiBan] Лимит обновлений yt-dlp ({rate_guard.max_calls}/10мин) достигнут - "
                                "пауза, работаем на текущих ссылках"
                            )
                        state["last_refresh"] = now_ts
                        return
                    with throttle_lock:
                        state["refreshing"] = True
                    for h_k in [h for h, exp in bad_hosts.items() if exp <= now_ts]:
                        bad_hosts.pop(h_k, None)
                    if bad_host:
                        bad_hosts[bad_host] = now_ts + 180.0
                    local_bad_hosts = set(bad_hosts.keys())
                    cur_cidx = state["client_idx"]
                    cur_exit_ip = state["exit_ip"]
                    cur_v_url = state["v_url"]
                _log_line(f"[Refresh] Обновляем временные ссылки YouTube LIVE DASH ({reason})...")
                n_clients = len(clients)
                max_steps = rate_guard.max_clients_this_refresh(force, n_clients)
                offline_streak = 0
                ip_switched = False
                new_exit_ip = cur_exit_ip
                local_bad_host = bad_host
                alt_web_cand = None
                same_non_web_cand = None
                same_web_cand = None
                for step in range(1, max_steps + 1):
                    if stop_event.is_set():
                        return
                    if not rate_guard.allow_ytdlp_call():
                        if rate_guard.claim_limit_log():
                            _log_line(
                                f"[AntiBan] Лимит обновлений yt-dlp ({rate_guard.max_calls}/10мин) достигнут - "
                                "пауза, работаем на текущих ссылках"
                            )
                        break
                    c_idx = (cur_cidx + step) % n_clients
                    c_arg = clients[c_idx]
                    c_label = c_arg or "default"
                    try:
                        _invalidate_meta_cache(yt_url, c_arg, route_mode=eff_route)
                        _, nv, na = pick_live_dash_formats(
                            cfg, yt_url, max_height,
                            client_args=c_arg,
                            prefer_v_id=pref_v_id, prefer_a_id=pref_a_id,
                            require_v_id=pref_v_id, require_a_id=pref_a_id,
                            rate_guard=rate_guard,
                            route_mode=eff_route,
                        )
                        offline_streak = 0
                        cand_host = _url_host(nv["url"])
                        cand_ip = _url_ip(nv["url"])
                        if cand_ip and new_exit_ip and cand_ip != new_exit_ip:
                            _log_line(
                                f"[Net] Смена выходного IP прокси: {new_exit_ip} -> {cand_ip} "
                                "(сброс черного списка узлов)"
                            )
                            new_exit_ip = cand_ip
                            local_bad_hosts.clear()
                            local_bad_host = ""
                            ip_switched = True
                            same_non_web_cand = None
                            same_web_cand = None
                            with url_lock:
                                bad_hosts.clear()
                                state["exit_ip"] = cand_ip
                                state["prev_good"] = None
                            tracker.reset_for_network_change()
                            gate.on_network_switch()
                        is_good_host = cand_host not in local_bad_hosts and (not local_bad_host or cand_host != local_bad_host)
                        is_web = _is_web_client_url(nv["url"])
                        if is_good_host and not is_web:
                            with url_lock:
                                _apply_live(nv, na, c_idx, c_arg, reason, save_prev=(not ip_switched))
                            rate_guard.note_success_new_node()
                            return
                        if is_good_host and is_web:
                            if alt_web_cand is None:
                                alt_web_cand = (nv, na, c_idx, c_arg)
                        elif not is_web:
                            if same_non_web_cand is None:
                                same_non_web_cand = (nv, na, c_idx, c_arg)
                        else:
                            if same_web_cand is None:
                                same_web_cand = (nv, na, c_idx, c_arg)
                    except YtDlpAuthError as auth_exc:
                        rate_guard.trip_antibot(str(auth_exc))
                        if force:
                            stop_event.set()
                            _log_line(f"[AntiBan] {auth_exc}")
                        else:
                            _log_line(
                                "[AntiBan] yt-dlp получил ограничение (Sign in / 429) при фоновом обновлении - "
                                "запросы yt-dlp отключены, докачиваем на текущих рабочих ссылках."
                            )
                        with url_lock:
                            state["last_refresh"] = time.time()
                        return
                    except Exception as exc:
                        cat, _ = _classify_ytdlp_error(exc)
                        _log_line(f"[Warn] Ошибка обновления LIVE URL ({c_label}): {_trim_err(exc)}")
                        if cat == "offline":
                            offline_streak += 1
                            if offline_streak >= 2:
                                _log_line("[Net] Сеть недоступна - останавливаю перебор клиентов (антибан-защита)")
                                break
                        else:
                            offline_streak = 0
                if alt_web_cand is not None:
                    with url_lock:
                        _apply_live(*alt_web_cand, reason, save_prev=(not ip_switched))
                    rate_guard.note_success_new_node()
                    return
                if same_non_web_cand is not None:
                    with url_lock:
                        _apply_live(*same_non_web_cand, reason, suffix=" [тот же узел]", save_prev=(not ip_switched))
                    rate_guard.note_empty_or_failed()
                    return
                if same_web_cand is not None:
                    if (not force) and (not _is_web_client_url(cur_v_url)):
                        _log_line("[Refresh] Пропускаем WEB-клиент на том же узле (сохраняем текущие быстрые ссылки)")
                        rate_guard.note_empty_or_failed()
                        with url_lock:
                            state["last_refresh"] = time.time()
                        return
                    with url_lock:
                        _apply_live(*same_web_cand, reason, suffix=" [тот же узел]", save_prev=(not ip_switched))
                    rate_guard.note_empty_or_failed()
                    return
                rate_guard.note_empty_or_failed()
                with url_lock:
                    state["last_refresh"] = time.time()
            finally:
                with throttle_lock:
                    state["refreshing"] = False

    def fetch_one(kind: str, sq: int, out_path: Path) -> int:
        if stop_event.is_set():
            return 0
        fmt_id = v_fmt_id if kind == "v" else a_fmt_id
        seg_key = f"{kind}_{fmt_id}_{sq:06d}"
        legacy_key = f"{kind}_{sq:06d}"
        exp_webm = v_expect_webm if kind == "v" else a_expect_webm
        if out_path.exists() and out_path.stat().st_size > 32:
            existing_bytes = out_path.read_bytes()
            if is_valid_segment_bytes(existing_bytes, expect_webm=exp_webm):
                rec = ledger.get(seg_key) or ledger.get(legacy_key)
                actual_sha = hashlib.sha256(existing_bytes).hexdigest()
                if rec is None:
                    ledger.record_precomputed(seg_key, len(existing_bytes), actual_sha)
                    return len(existing_bytes)
                if rec[0] == len(existing_bytes) and rec[1] == actual_sha:
                    return len(existing_bytes)

        tmp_path = out_path.with_suffix(".tmp")
        last_err: Optional[Exception] = None
        attempt = 0
        max_attempts = 24
        stale_retries = 0
        max_stale_retries = 12
        burst_thresh = max(6, live_workers // 2 + 2)
        while attempt < max_attempts:
            if stop_event.is_set():
                return 0
            with url_lock:
                my_gen = state["gen"]
                base_url = state["v_url"] if kind == "v" else state["a_url"]
            cur_host = _url_host(base_url)
            seg_url = f"{base_url}&sq={sq}"
            try:
                with gate.slot():
                    if stop_event.is_set():
                        return 0
                    if requests is not None:
                        sess = _get_sess(my_gen)
                        with _closing_http(sess.get(seg_url, headers={"User-Agent": "Mozilla/5.0"}, timeout=(10, 20))) as resp:
                            if resp.status_code != 200:
                                resp.raise_for_status()
                                raise IOError(f"HTTP {resp.status_code}")
                            resp_hdrs = getattr(resp, "headers", None)
                            data = resp.content
                    else:
                        req = urllib.request.Request(
                            seg_url,
                            headers={"User-Agent": "Mozilla/5.0", "Connection": "close"},
                        )
                        with urllib_opener.open(req, timeout=20) as resp:
                            resp_hdrs = getattr(resp, "headers", None)
                            data = resp.read()
                if not _content_length_valid(resp_hdrs, data):
                    cl_v = resp_hdrs.get("Content-Length") if resp_hdrs else "?"
                    raise IOError(f"Неполное чтение {kind} sq={sq}: {len(data)} != {cl_v}")
                if not is_valid_segment_bytes(data, expect_webm=exp_webm):
                    raise IOError(f"Поврежден заголовок {kind} sq={sq} ({len(data)} bytes)")
                try:
                    with tmp_path.open("wb") as f:
                        f.write(data)
                    os.replace(tmp_path, out_path)
                    ledger.record(seg_key, data)
                except OSError as disk_exc:
                    if _is_fatal_disk_oserror(disk_exc):
                        stop_event.set()
                        raise
                    raise
                tracker.record_bytes(len(data))
                gate.on_success()
                rate_guard.note_chunk_ok()
                return len(data)
            except Exception as e:
                if _is_fatal_disk_oserror(e):
                    raise
                last_err = e
                is_503 = _is_http_503(e)
                is_403 = _is_http_403(e)
                is_severe_err = (not is_503) or (attempt >= 4)
                gate.on_error(severe=is_severe_err, cur_speed=tracker.last_speed, is_503=is_503)
                if is_severe_err:
                    _reset_sess()
                if stop_event.is_set():
                    return 0
                if state["gen"] != my_gen and stale_retries < max_stale_retries:
                    stale_retries += 1
                    if stop_event.wait(0.15):
                        return 0
                    continue
                err_now = time.time()
                burst_cnt = 0
                burst_403 = 0
                if is_severe_err:
                    with err_lock:
                        recent_errs.append(err_now)
                        while recent_errs and (err_now - recent_errs[0]) > 15.0:
                            recent_errs.popleft()
                        burst_cnt = len(recent_errs)
                        if is_403:
                            recent_403.append(err_now)
                            while recent_403 and (err_now - recent_403[0]) > 5.0:
                                recent_403.popleft()
                            burst_403 = len(recent_403)
                if attempt in (3, 8, 15, 21):
                    _log_line(f"[Warn] Повтор LIVE {kind} sq={sq}: {_trim_err(e)}")
                with url_lock:
                    active_host = _url_host(state["v_url"] if kind == "v" else state["a_url"])
                bad_h = cur_host if (cur_host and cur_host == active_host) else ""
                try:
                    if is_403 and (attempt >= 1 or burst_403 >= 2):
                        refresh_urls(reason="смена IP / HTTP 403", bad_host=bad_h, force=True)
                    elif burst_cnt >= burst_thresh:
                        refresh_urls(reason=f"серия ошибок ({burst_cnt}/15с)", bad_host=bad_h, force=False)
                    elif (not is_503) and _is_refreshable_http_err(e) and attempt >= 1:
                        refresh_urls(reason=f"HTTP ошибка (повтор #{attempt})", bad_host=bad_h, force=False)
                    elif ((not is_503) and attempt in (5, 11, 17)) or (is_503 and attempt in (10, 18)):
                        refresh_urls(reason=f"повтор #{attempt}", bad_host=(bad_h if not is_503 else ""), force=False)
                except Exception:
                    pass
                base_delay = (
                    min(5.0, 0.35 * (1.45 ** min(attempt, 8)))
                    if is_503
                    else min(6.0, 0.5 * (1.5 ** min(attempt, 8)))
                )
                delay = base_delay * random.uniform(0.8, 1.25)
                if stop_event.wait(delay):
                    return 0
                attempt += 1
        err_note = _trim_err(last_err) if last_err else "unknown"
        raise RuntimeError(f"Ошибка загрузки {kind} sq={sq}: {err_note}")

    jobs: List[Tuple[str, int, Path]] = []
    for sq in range(sq_start, sq_end + 1):
        jobs.append(("a", sq, a_dir / f"{sq:06d}.seg"))
    for sq in range(sq_start, sq_end + 1):
        jobs.append(("v", sq, v_dir / f"{sq:06d}.seg"))

    total_jobs = len(jobs)

    def _live_job_key(j: Tuple[str, int, Path]) -> str:
        fid = v_fmt_id if j[0] == "v" else a_fmt_id
        nk = f"{j[0]}_{fid}_{j[1]:06d}"
        if ledger.get(nk) is not None:
            return nk
        lk = f"{j[0]}_{j[1]:06d}"
        return lk if ledger.get(lk) is not None else nk

    missing_jobs, verified_cnt, verified_bytes, corrupted_cnt = ledger.verify_and_partition(
        jobs,
        key_fn=_live_job_key,
        path_fn=lambda j: j[2],
        validator_fn=lambda d: is_valid_segment_bytes(d),
        cleanup_dirs=[v_dir, a_dir],
        log_fn=_log_line,
    )
    if verified_cnt > 0 or corrupted_cnt > 0:
        _log_line(
            f"[Resume] Кэш проверен (SHA-256): {verified_cnt}/{total_jobs} блоков OK "
            f"({verified_bytes / (1024 * 1024):.1f} МБ), повреждено {corrupted_cnt}, к докачке {len(missing_jobs)}"
        )

    last_emit = 0.0
    last_log_t = 0.0
    phase_done_base = 0
    phase_bytes_base = 0
    _log_line(
        f"[Download] Сегменты sq={sq_start}..{sq_end} ({sq_end - sq_start + 1} x 5с, {total_jobs} файлов, "
        f"Keep-Alive, потоков={live_workers}, узел={_url_host(state['v_url']) or 'unknown'})"
    )

    def _on_done(done_count: int, n_missing: int, total_bytes: int, start_t: float) -> None:
        nonlocal last_emit, last_log_t
        now = time.time()
        done_total = verified_cnt + phase_done_base + done_count
        bytes_total = verified_bytes + phase_bytes_base + total_bytes
        need_log = ((phase_done_base + done_count) == 1) or (done_total % 100 == 0) or ((now - last_log_t) >= 10.0) or (done_total == total_jobs)
        if (now - last_emit >= 0.8) or need_log:
            last_emit = now
            speed, _, _, cur_t0 = tracker.sample(now)
            gate.evaluate_speed(speed, now)
            if done_total < total_jobs:
                _maybe_rollback_speed(state, url_lock, gate, now, speed, _log_line)
            mb = bytes_total / (1024 * 1024)
            avg_seg_b = max(1.0, bytes_total / max(1, done_total))
            rem_mb = ((total_jobs - done_total) * avg_seg_b) / (1024 * 1024)
            eta_s = int(rem_mb / speed) if speed > 0.05 else 0
            if tracker.check_throttle(now, done_total, total_jobs, live_workers, state["gen"], state["last_refresh"], state["refreshing"], speed, cur_t0):
                should_spawn = False
                with throttle_lock:
                    if not state["refreshing"] and (not rate_guard.antibot_tripped) and (now - max(tracker.start_t, state["last_refresh"])) >= 60.0:
                        state["refreshing"] = True
                        should_spawn = True
                if should_spawn:
                    cur_v_host = _url_host(state["v_url"])
                    reason = f"низкая скорость {speed:.2f} МБ/с"
                    try:
                        th = threading.Thread(
                            target=refresh_urls,
                            kwargs={"reason": reason, "bad_host": cur_v_host, "force": False},
                            daemon=True,
                        )
                        throttle_threads.append(th)
                        th.start()
                    except Exception:
                        with throttle_lock:
                            state["refreshing"] = False
            pct = 100.0 * done_total / total_jobs
            detail = f"{done_total}/{total_jobs} сегм. | {mb:.1f} МБ | {speed:.2f} МБ/с | ETA ~{eta_s}с"
            if progress_cb:
                progress_cb(pct, detail)
            if need_log:
                last_log_t = now
                _log_line(f"  [Progress] {pct:.1f}% | {detail}")

    a_ext = audio_fmt.get("ext", "m4a")
    try:
        if not missing_jobs:
            detail_done = f"{total_jobs}/{total_jobs} сегм. | {verified_bytes / (1024 * 1024):.1f} МБ | 0.00 МБ/с | ETA ~0с"
            if progress_cb:
                progress_cb(100.0, detail_done)
            _log_line(f"  [Progress] 100.0% | {detail_done}")
        else:
            v_missing = [j for j in missing_jobs if j[0] == "v"]
            a_missing = [j for j in missing_jobs if j[0] == "a"]
            if on_audio_ready is not None and v_missing:
                if a_missing:
                    _run_pool_with_progress(live_workers, a_missing, lambda j: fetch_one(j[0], j[1], j[2]), _on_done, stop_event=stop_event)
                    if stop_event.is_set() and rate_guard.antibot_tripped:
                        raise YtDlpAuthError(rate_guard.antibot_reason)
                if not stop_event.is_set():
                    phase_done_base = len(a_missing)
                    phase_bytes_base = sum(j[2].stat().st_size for j in a_missing if j[2].exists())
                    try:
                        predub_dir = cache_dir.parent / "upload_to_cloud"
                        predub_dir.mkdir(parents=True, exist_ok=True)
                        predub_a = predub_dir / f"_predub_audio.{a_ext}"
                        a_seg_all = [a_dir / f"{sq:06d}.seg" for sq in range(sq_start, sq_end + 1)]
                        _join_segment_files(a_seg_all, predub_a, unlink_each=False)
                        on_audio_ready(predub_a, 0.0, 0.0, None)
                    except Exception as pd_exc:
                        _log_line(f"[PreDub][Warn] Не удалось запустить предперевод LIVE аудио ({pd_exc})")
                _run_pool_with_progress(live_workers, v_missing, lambda j: fetch_one(j[0], j[1], j[2]), _on_done, stop_event=stop_event)
                if stop_event.is_set() and rate_guard.antibot_tripped:
                    raise YtDlpAuthError(rate_guard.antibot_reason)
            else:
                _run_pool_with_progress(live_workers, missing_jobs, lambda j: fetch_one(j[0], j[1], j[2]), _on_done, stop_event=stop_event)
                if stop_event.is_set() and rate_guard.antibot_tripped:
                    raise YtDlpAuthError(rate_guard.antibot_reason)
    except Exception:
        stop_event.set()
        raise
    finally:
        if abort_coord is not None:
            abort_coord.unregister(_on_global_abort)
        stop_event.set()
        gate.notify_abort()
        for th in throttle_threads:
            if th.is_alive():
                th.join(timeout=2.0)
        with sess_lock:
            for s in all_sessions:
                try:
                    s.close()
                except Exception:
                    pass
            all_sessions.clear()

    v_ext = video_fmt.get("ext", "webm")
    v_raw = cache_dir / f"video_joined.{v_ext}"
    a_raw = cache_dir / f"audio_joined.{a_ext}"

    print("[Join] Склейка сегментов...", flush=True)
    for src_dir, raw_out in [(v_dir, v_raw), (a_dir, a_raw)]:
        seg_paths = [src_dir / f"{sq:06d}.seg" for sq in range(sq_start, sq_end + 1)]
        _join_segment_files(seg_paths, raw_out, unlink_each=(not keep_cache))
        if not keep_cache:
            shutil.rmtree(src_dir, ignore_errors=True)

    return v_raw, a_raw


def _parse_hls_playlist(
    url: str,
    hdrs: Dict[str, str],
    trust_env: bool = True,
) -> Tuple[Optional[str], List[Tuple[int, float, float, str]]]:
    txt = ""
    last_exc: Optional[Exception] = None
    opener = _make_urllib_opener(trust_env)
    for att in range(5):
        try:
            with opener.open(urllib.request.Request(url, headers=hdrs), timeout=20) as resp:
                txt = resp.read().decode("utf-8", "replace")
            break
        except Exception as exc:
            last_exc = exc
            if att < 4:
                time.sleep(min(4.0, 0.7 * (1.5 ** att)) * random.uniform(0.85, 1.15))
    else:
        assert last_exc is not None
        raise last_exc
    map_u: Optional[str] = None
    segs: List[Tuple[int, float, float, str]] = []
    cur = 0.0
    pending_dur: Optional[float] = None
    for raw_ln in txt.splitlines():
        ln = raw_ln.strip()
        if not ln:
            continue
        if ln.startswith("#EXT-X-MAP:"):
            m = re.search(r'URI="([^"]+)"', ln)
            if m:
                map_u = urllib.parse.urljoin(url, m.group(1))
        elif ln.startswith("#EXTINF:"):
            try:
                pending_dur = float(ln.split(":", 1)[1].split(",", 1)[0])
            except (ValueError, IndexError):
                pending_dur = None
        elif ln.startswith("#"):
            continue
        elif pending_dur is not None:
            segs.append((len(segs), cur, pending_dur, urllib.parse.urljoin(url, ln)))
            cur += pending_dur
            pending_dur = None
    return map_u, segs


def _looks_like_html(data: bytes, content_type: str = "") -> bool:
    ct = (content_type or "").lower()
    if "text/html" in ct or "application/xhtml" in ct:
        return True
    head = data[:128].lstrip().lower()
    return head.startswith((b"<!doctype html", b"<html", b"<head", b"<body", b"<?xml"))


def _http_range_get(
    url: str,
    hdrs: Dict[str, str],
    start_b: int,
    end_b: int,
    timeout: Union[int, float, Tuple[float, float]] = 20,
    session=None,
    fresh_conn: bool = False,
    trust_env: Optional[bool] = None,
) -> Tuple[bytes, Optional[int]]:
    """Fetch an exact byte slice with intra-chunk resumption across mid-stream TCP cuts."""
    if end_b < start_b:
        raise ValueError(f"Некорректный байтовый диапазон: {start_b}-{end_b}")
    eff_trust_env = (
        bool(trust_env)
        if trust_env is not None
        else (bool(getattr(session, "trust_env", True)) if session is not None else True)
    )
    opener = _make_urllib_opener(eff_trust_env)
    base_hdrs = {k: v for k, v in hdrs.items() if k.lower() != "range"}
    is_googlevideo = "googlevideo.com" in url.lower()

    total_size: Optional[int] = None
    if is_googlevideo:
        m_clen = re.search(r"[?&]clen=(\d+)", url)
        if m_clen:
            total_size = int(m_clen.group(1))

    assembled = bytearray()
    cur_start = start_b
    max_continuations = 16
    cont_count = 0
    sub_503_retries = 0

    def _target_end() -> int:
        return min(end_b, total_size - 1) if total_size is not None else end_b

    while cur_start <= _target_end():
        if cont_count > max_continuations:
            expected_now = _target_end() - start_b + 1
            raise IOError(f"Неполное чтение Range {start_b}-{end_b} после {max_continuations} докачек: {len(assembled)} != {expected_now}")

        cur_hdrs = dict(base_hdrs)
        use_fresh = fresh_conn or (cur_start > start_b)
        if use_fresh:
            cur_hdrs["Connection"] = "close"

        if is_googlevideo:
            sep = "&" if "?" in url else "?"
            req_url = f"{url}{sep}range={cur_start}-{end_b}"
        else:
            cur_hdrs["Range"] = f"bytes={cur_start}-{end_b}"
            req_url = url

        resp_hdrs: Any = None
        content_type = ""
        piece = bytearray()

        try:
            if (use_fresh or session is None) and requests is not None and use_fresh:
                ephem_sess = _make_http_session(2, trust_env=eff_trust_env)
                try:
                    try:
                        req_cm = _closing_http(ephem_sess.get(req_url, headers=cur_hdrs, timeout=timeout, stream=True))
                    except TypeError:
                        req_cm = _closing_http(ephem_sess.get(req_url, headers=cur_hdrs, timeout=timeout))
                    with req_cm as resp:
                        if resp.status_code not in (200, 206):
                            resp.raise_for_status()
                            raise IOError(f"Неожиданный HTTP статус {resp.status_code}")
                        resp_hdrs = getattr(resp, "headers", None) or {}
                        content_type = resp_hdrs.get("Content-Type", "")
                        cr_raw = resp_hdrs.get("Content-Range", "")
                        cl_raw = resp_hdrs.get("Content-Length", "")
                        m_cr = re.search(r"bytes\s+(\d+)-(\d+)/(\d+|\*)", cr_raw)
                        cr_start = int(m_cr.group(1)) if m_cr else None
                        if m_cr and m_cr.group(3) != "*":
                            total_size = int(m_cr.group(3))
                        cl_val: Optional[int] = None
                        if cl_raw and str(cl_raw).strip().isdigit():
                            cl_val = int(str(cl_raw).strip())
                        rem_expected = _target_end() - cur_start + 1
                        if cur_start > start_b:
                            if cr_start is not None:
                                if cr_start != cur_start:
                                    raise IOError(f"Смещение Content-Range {cr_start} != {cur_start}")
                            elif is_googlevideo and cl_val is not None:
                                if cl_val != rem_expected:
                                    raise IOError(f"Content-Length хвоста {cl_val} != {rem_expected}")
                            else:
                                raise IOError(f"Сервер не подтвердил смещение Range с {cur_start}")
                        iter_fn = getattr(resp, "iter_content", None)
                        if callable(iter_fn):
                            req_exc_types: Tuple[type, ...] = (http.client.IncompleteRead, TimeoutError, OSError)
                            req_mod_excs = getattr(requests, "exceptions", None)
                            if req_mod_excs is not None:
                                extra = tuple(
                                    getattr(req_mod_excs, n)
                                    for n in ("ChunkedEncodingError", "ConnectionError", "ReadTimeout")
                                    if hasattr(req_mod_excs, n)
                                )
                                req_exc_types = extra + req_exc_types
                            try:
                                for chunk in iter_fn(chunk_size=65536):
                                    if chunk:
                                        piece.extend(chunk)
                            except req_exc_types:
                                pass
                        else:
                            piece.extend(resp.content)
                finally:
                    if ephem_sess is not None:
                        try:
                            ephem_sess.close()
                        except Exception:
                            pass
            elif (not use_fresh) and (session is not None):
                try:
                    sess_cm = _closing_http(session.get(req_url, headers=cur_hdrs, timeout=timeout, stream=True))
                except TypeError:
                    sess_cm = _closing_http(session.get(req_url, headers=cur_hdrs, timeout=timeout))
                with sess_cm as resp:
                    if resp.status_code not in (200, 206):
                        resp.raise_for_status()
                        raise IOError(f"Неожиданный HTTP статус {resp.status_code}")
                    resp_hdrs = getattr(resp, "headers", None) or {}
                    content_type = resp_hdrs.get("Content-Type", "")
                    cr_raw = resp_hdrs.get("Content-Range", "")
                    cl_raw = resp_hdrs.get("Content-Length", "")
                    m_cr = re.search(r"bytes\s+(\d+)-(\d+)/(\d+|\*)", cr_raw)
                    cr_start = int(m_cr.group(1)) if m_cr else None
                    if m_cr and m_cr.group(3) != "*":
                        total_size = int(m_cr.group(3))
                    cl_val = None
                    if cl_raw and str(cl_raw).strip().isdigit():
                        cl_val = int(str(cl_raw).strip())
                    iter_fn = getattr(resp, "iter_content", None)
                    if callable(iter_fn):
                        req_exc_types = (http.client.IncompleteRead, TimeoutError, OSError)
                        req_mod_excs = getattr(requests, "exceptions", None) if requests is not None else None
                        if req_mod_excs is not None:
                            extra = tuple(
                                getattr(req_mod_excs, n)
                                for n in ("ChunkedEncodingError", "ConnectionError", "ReadTimeout")
                                if hasattr(req_mod_excs, n)
                            )
                            req_exc_types = extra + req_exc_types
                        try:
                            for chunk in iter_fn(chunk_size=65536):
                                if chunk:
                                    piece.extend(chunk)
                        except req_exc_types:
                            pass
                    else:
                        piece.extend(resp.content)
            else:
                url_timeout = float(max(timeout)) if isinstance(timeout, tuple) else float(timeout)
                req = urllib.request.Request(req_url, headers=cur_hdrs)
                with opener.open(req, timeout=url_timeout) as resp:
                    status = getattr(resp, "status", 200)
                    if status not in (200, 206):
                        raise IOError(f"Неожиданный HTTP статус {status}")
                    resp_hdrs = getattr(resp, "headers", None) or {}
                    content_type = resp_hdrs.get("Content-Type", "")
                    cr_raw = resp_hdrs.get("Content-Range", "")
                    cl_raw = resp_hdrs.get("Content-Length", "")
                    m_cr = re.search(r"bytes\s+(\d+)-(\d+)/(\d+|\*)", cr_raw)
                    cr_start = int(m_cr.group(1)) if m_cr else None
                    if m_cr and m_cr.group(3) != "*":
                        total_size = int(m_cr.group(3))
                    cl_val = None
                    if cl_raw and str(cl_raw).strip().isdigit():
                        cl_val = int(str(cl_raw).strip())
                    rem_expected = _target_end() - cur_start + 1
                    if cur_start > start_b:
                        if cr_start is not None:
                            if cr_start != cur_start:
                                raise IOError(f"Смещение Content-Range {cr_start} != {cur_start}")
                        elif is_googlevideo and cl_val is not None:
                            if cl_val != rem_expected:
                                raise IOError(f"Content-Length хвоста {cl_val} != {rem_expected}")
                        else:
                            raise IOError(f"Сервер не подтвердил смещение Range с {cur_start}")
                    try:
                        while True:
                            chunk = resp.read(65536)
                            if not chunk:
                                break
                            piece.extend(chunk)
                    except http.client.IncompleteRead as ir:
                        if ir.partial:
                            piece.extend(ir.partial)
                    except (TimeoutError, OSError):
                        pass
        except Exception as sub_exc:
            if cur_start > start_b and _is_http_503(sub_exc) and sub_503_retries < 2:
                sub_503_retries += 1
                cont_count += 1
                time.sleep(0.6 * sub_503_retries)
                continue
            raise

        if _looks_like_html(bytes(piece), content_type):
            raise IOError("Получен HTML вместо медиа-диапазона")

        if not piece:
            if cur_start > start_b and sub_503_retries < 2:
                sub_503_retries += 1
                cont_count += 1
                time.sleep(0.3 * sub_503_retries)
                continue
            expected_now = _target_end() - start_b + 1
            raise IOError(f"Неполное чтение Range {start_b}-{end_b}: {len(assembled)} != {expected_now}")

        assembled.extend(piece)
        cur_start = start_b + len(assembled)
        sub_503_retries = 0
        expected_now = _target_end() - start_b + 1
        if len(assembled) > expected_now:
            raise IOError(f"Избыточное чтение Range {start_b}-{end_b}: {len(assembled)} > {expected_now}")
        if cur_start <= _target_end():
            cont_count += 1
            time.sleep(0.05)

    expected = _target_end() - start_b + 1
    if len(assembled) != expected:
        raise IOError(f"Неполное чтение Range {start_b}-{end_b}: {len(assembled)} != {expected}")
    return bytes(assembled), total_size


def _read_ebml_id(buf: Union[bytes, bytearray], pos: int) -> Tuple[int, int]:
    if pos < 0 or pos >= len(buf):
        raise EOFError(f"Выход за буфер EBML ID в смещении {pos}")
    b0 = buf[pos]
    for w in range(1, 5):
        if b0 & (1 << (8 - w)):
            if pos + w > len(buf):
                raise EOFError(f"Усеченный EBML ID в смещении {pos}")
            return int.from_bytes(buf[pos:pos + w], "big"), pos + w
    raise ValueError(f"Неверный EBML ID в смещении {pos}")


def _read_ebml_size_ex(buf: Union[bytes, bytearray], pos: int) -> Tuple[int, int, bool]:
    if pos < 0 or pos >= len(buf):
        raise EOFError(f"Выход за буфер EBML size в смещении {pos}")
    b0 = buf[pos]
    for w in range(1, 9):
        if b0 & (1 << (8 - w)):
            if pos + w > len(buf):
                raise EOFError(f"Усеченный EBML size в смещении {pos}")
            val = int.from_bytes(buf[pos:pos + w], "big") & ((1 << (7 * w)) - 1)
            is_unk = val == ((1 << (7 * w)) - 1)
            return val, pos + w, is_unk
    raise ValueError(f"Неверный EBML size в смещении {pos}")


def _read_ebml_size(buf: Union[bytes, bytearray], pos: int) -> Tuple[int, int]:
    val, next_pos, _ = _read_ebml_size_ex(buf, pos)
    return val, next_pos


def _validate_webm_structure(webm_path: Path) -> Tuple[int, int, int]:
    """O(clusters) structural walk via seek(); returns (first_cluster, last_cluster_off, last_cluster_end)."""
    fsize = webm_path.stat().st_size
    if fsize <= 64:
        raise ValueError("WebM слишком мал")
    with webm_path.open("rb") as f:
        hdr = f.read(64)
        eid, p = _read_ebml_id(hdr, 0)
        if eid != 0x1A45DFA3:
            raise ValueError("Отсутствует EBML заголовок")
        esz, p, is_unk = _read_ebml_size_ex(hdr, p)
        if is_unk or p + esz >= fsize:
            raise ValueError("Некорректный размер EBML заголовка")
        seg_off = p + esz
        f.seek(seg_off)
        sh = f.read(16)
        seg_id, sp = _read_ebml_id(sh, 0)
        if seg_id != 0x18538067:
            raise ValueError("Отсутствует WebM Segment")
        _, sdata_rel, _ = _read_ebml_size_ex(sh, sp)
        pos = seg_off + sdata_rel
        first_cluster: Optional[int] = None
        last_cluster: Optional[Tuple[int, int]] = None
        clusters = 0
        while pos < fsize:
            f.seek(pos)
            eh = f.read(16)
            if not eh:
                raise ValueError("Неожиданный EOF внутри Segment")
            cid, np_rel = _read_ebml_id(eh, 0)
            csz, cp_rel, unk_child = _read_ebml_size_ex(eh, np_rel)
            if unk_child:
                raise ValueError(f"Неизвестный размер дочернего элемента Segment 0x{cid:X}")
            end_pos = pos + cp_rel + csz
            if end_pos > fsize:
                raise ValueError(f"Усеченный WebM элемент 0x{cid:X}: {end_pos} > {fsize}")
            if cid == 0x1F43B675:
                if first_cluster is None:
                    first_cluster = pos
                last_cluster = (pos, end_pos)
                clusters += 1
            pos = end_pos
        if pos != fsize or clusters < 1 or first_cluster is None or last_cluster is None:
            raise ValueError("В WebM отсутствуют кластеры или размер не сошелся с EOF")
        if first_cluster > 32 * 1024 * 1024 or (last_cluster[1] - last_cluster[0]) > 64 * 1024 * 1024:
            raise ValueError("Аномальный размер заголовка или кластера WebM")
        return first_cluster, last_cluster[0], last_cluster[1]


def _validate_fmp4_structure(mp4_path: Path) -> Tuple[int, int, int]:
    """O(fragments) structural walk via seek(); enforces ftyp, moov, moof->mdat pairing and EOF exactness."""
    fsize = mp4_path.stat().st_size
    if fsize <= 64:
        raise ValueError("fMP4 слишком мал")
    pos = 0
    has_ftyp = False
    moov_end: Optional[int] = None
    pending_moof: Optional[int] = None
    moof_cnt = 0
    mdat_cnt = 0
    last_frag: Optional[Tuple[int, int]] = None
    with mp4_path.open("rb") as f:
        while pos < fsize:
            if pos + 8 > fsize:
                raise ValueError("Неполный заголовок MP4 бокса в хвосте")
            f.seek(pos)
            hdr = f.read(16)
            sz, typ = struct.unpack(">I4s", hdr[:8])
            hlen = 8
            if sz == 1:
                if len(hdr) < 16:
                    raise ValueError("Усеченный extended MP4 бокс")
                sz = struct.unpack(">Q", hdr[8:16])[0]
                hlen = 16
            if sz < hlen or pos + sz > fsize:
                raise ValueError(f"Битый/усеченный MP4 бокс {typ!r}: {pos}+{sz} > {fsize}")
            tname = typ.decode("latin1", "replace")
            if tname == "ftyp":
                has_ftyp = True
            elif tname == "moov":
                if pending_moof is not None or moof_cnt > 0:
                    raise ValueError("moov встретился после moof")
                moov_end = pos + sz
            elif tname == "moof":
                if moov_end is None or pending_moof is not None:
                    raise ValueError("Осиротевший или внеочередной moof")
                pending_moof = pos
                moof_cnt += 1
            elif tname == "mdat":
                if pending_moof is None:
                    raise ValueError("mdat без предшествующего moof")
                mdat_cnt += 1
                last_frag = (pending_moof, pos + sz)
                pending_moof = None
            pos += sz
    if pos != fsize or not has_ftyp or moov_end is None or pending_moof is not None or moof_cnt < 1 or mdat_cnt != moof_cnt or last_frag is None:
        raise ValueError("Нарушен структурный инвариант fMP4")
    if moov_end > 16 * 1024 * 1024 or (last_frag[1] - last_frag[0]) > 64 * 1024 * 1024:
        raise ValueError("Аномальный размер moov или фрагмента fMP4")
    return moov_end, last_frag[0], last_frag[1]


def _pipe_framecrc_tail_ok(
    cfg: Dict[str, Any],
    media_path: Path,
    hdr_end: int,
    tail_off: int,
    tail_end: int,
) -> bool:
    """Stream container header + final block via pipe:0 -f framecrc - checking rc==0, empty stderr and >=1 frame."""
    ffmpeg_exe = str(cfg.get("ffmpeg") or "").strip()
    if not ffmpeg_exe:
        return False
    proc = subprocess.Popen(
        [ffmpeg_exe, "-v", "error", "-i", "pipe:0", "-f", "framecrc", "-"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        creationflags=no_window_flags(),
    )
    frame_lines: List[str] = []
    err_chunks: List[bytes] = []

    def _drain_out() -> None:
        if proc.stdout is None:
            return
        for raw in proc.stdout:
            s = raw.decode("utf-8", "replace").strip()
            if s and not s.startswith("#"):
                frame_lines.append(s)

    def _drain_err() -> None:
        if proc.stderr is None:
            return
        while True:
            b = proc.stderr.read(4096)
            if not b:
                break
            err_chunks.append(b)

    t_out = threading.Thread(target=_drain_out, daemon=True)
    t_err = threading.Thread(target=_drain_err, daemon=True)
    t_out.start()
    t_err.start()
    try:
        assert proc.stdin is not None
        with media_path.open("rb") as f:
            for start_off, end_off in [(0, hdr_end), (tail_off, tail_end)]:
                f.seek(start_off)
                rem = end_off - start_off
                while rem > 0:
                    buf = f.read(min(262144, rem))
                    if not buf:
                        break
                    try:
                        proc.stdin.write(buf)
                    except BrokenPipeError:
                        break
                    rem -= len(buf)
        try:
            proc.stdin.close()
        except Exception:
            pass
        rc = proc.wait(timeout=30.0)
        t_out.join(timeout=5.0)
        t_err.join(timeout=5.0)
        err_txt = b"".join(err_chunks).decode("utf-8", "replace").strip()
        return rc == 0 and err_txt == "" and len(frame_lines) >= 1
    except Exception:
        return False
    finally:
        if proc.poll() is None:
            try:
                proc.kill()
                proc.wait(timeout=5.0)
            except Exception:
                pass
        for strm in (proc.stdin, proc.stdout, proc.stderr):
            if strm is not None:
                try:
                    strm.close()
                except Exception:
                    pass
        t_out.join(timeout=1.0)
        t_err.join(timeout=1.0)


def _compute_sidx_effective_duration(
    a_sel: List[Tuple[float, float, int, int]],
    a_seek: float,
    a_delay: float,
    trim_end_sec: Optional[float],
    v_start_t: float,
) -> float:
    """Compute effective clip duration from selected MP4 sidx entries without reading 10.8h moov/mvhd."""
    raw_audio_span_dur = sum(max(0.0, float(r[1])) for r in a_sel)
    eff = max(0.0, raw_audio_span_dur - max(0.0, float(a_seek))) + max(0.0, float(a_delay))
    if trim_end_sec is not None:
        max_dur = max(1.0, float(trim_end_sec) - float(v_start_t))
        eff = min(eff, max_dur)
    return round(eff, 3)


def _load_raw_meta(work_dir: Path) -> Optional[Dict[str, Any]]:
    """Load O2 raw_mode metadata from _raw_meta.json or manifest.json."""
    for fname in ("_raw_meta.json", "manifest.json"):
        p = work_dir / fname
        if p.is_file():
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(data, dict) and data.get("raw_mode") is True:
                    return data
            except Exception:
                continue
    return None


def _cleanup_raw_av_files(work_dir: Path) -> None:
    """Remove O2 raw_mode streams and sidecar metadata."""
    for fname in ("raw_video.webm", "raw_audio.m4a", "_raw_meta.json"):
        try:
            (work_dir / fname).unlink(missing_ok=True)
        except OSError:
            pass


def _validate_raw_av_workdir(
    cfg: Dict[str, Any],
    work_dir: Path,
    expected_max_height: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    """Validate O2 raw_video.webm + raw_audio.m4a via size, stream presence, structural walk and pipe framecrc."""
    meta = _load_raw_meta(work_dir)
    if not meta or meta.get("raw_mode") is not True:
        return None
    if expected_max_height is not None:
        stored_h = meta.get("max_height")
        if stored_h is None:
            return None
        try:
            if int(stored_h) != int(expected_max_height):
                return None
        except (TypeError, ValueError):
            return None
    try:
        v_sz_exp = int(meta.get("raw_video_size") or 0)
        a_sz_exp = int(meta.get("raw_audio_size") or 0)
        sidx_dur = float(meta.get("sidx_duration_sec") or meta.get("orig_duration_sec") or 0.0)
    except (TypeError, ValueError):
        return None
    if v_sz_exp <= 65536 or a_sz_exp <= 65536 or (not math.isfinite(sidx_dur)) or sidx_dur <= 1.0:
        return None
    v_path = _resolve_safe_child(work_dir, meta.get("raw_video_file"), "raw_video.webm")
    a_path = _resolve_safe_child(work_dir, meta.get("raw_audio_file"), "raw_audio.m4a")
    if (not v_path.is_file()) or (not a_path.is_file()):
        return None
    try:
        if v_path.stat().st_size != v_sz_exp or a_path.stat().st_size != a_sz_exp:
            return None
    except OSError:
        return None
    try:
        v_info = ffprobe_info(cfg, v_path)
        a_info = ffprobe_info(cfg, a_path)
        if not any(s.get("codec_type") == "video" for s in (v_info.get("streams") or [])):
            return None
        if not any(s.get("codec_type") == "audio" for s in (a_info.get("streams") or [])):
            return None
    except Exception:
        return None
    try:
        v_hdr_end, v_tail_off, v_tail_end = _validate_webm_structure(v_path)
        a_hdr_end, a_tail_off, a_tail_end = _validate_fmp4_structure(a_path)
    except Exception:
        return None
    if not _pipe_framecrc_tail_ok(cfg, v_path, v_hdr_end, v_tail_off, v_tail_end):
        return None
    if not _pipe_framecrc_tail_ok(cfg, a_path, a_hdr_end, a_tail_off, a_tail_end):
        return None
    return meta


def _orig_sources_mtime(work_dir: Path, manifest: Optional[Dict[str, Any]] = None) -> float:
    """Return latest source mtime covering both standard orig.mkv and O2 raw_mode files."""
    if manifest is None:
        mp = work_dir / "manifest.json"
        if mp.is_file():
            try:
                manifest = json.loads(mp.read_text(encoding="utf-8"))
            except Exception:
                manifest = None
        if manifest is None:
            manifest = _load_raw_meta(work_dir)
    if isinstance(manifest, dict) and manifest.get("raw_mode") is True:
        rv = _resolve_safe_child(work_dir, manifest.get("raw_video_file"), "raw_video.webm")
        ra = _resolve_safe_child(work_dir, manifest.get("raw_audio_file"), "raw_audio.m4a")
        mtimes: List[float] = []
        for p in (rv, ra):
            if p.is_file():
                mtimes.append(p.stat().st_mtime)
        return max(mtimes) if mtimes else 0.0
    orig_p: Optional[Path] = None
    if isinstance(manifest, dict):
        orig_abs = manifest.get("orig_abs_path")
        if orig_abs:
            try:
                cand = Path(str(orig_abs))
                if cand.is_file():
                    orig_p = cand
            except OSError:
                pass
        if orig_p is None:
            orig_p = _resolve_safe_child(work_dir, manifest.get("orig_file"), "orig.mkv")
    else:
        orig_p = work_dir / "orig.mkv"
    return orig_p.stat().st_mtime if (orig_p is not None and orig_p.is_file()) else 0.0


def _resolve_workdir_media(work_dir: Path, manifest: Dict[str, Any]) -> Dict[str, Any]:
    """Resolve mix/mux media inputs transparently for either orig.mkv or O2 raw_mode."""
    if manifest.get("raw_mode") is True:
        rv = _resolve_safe_child(work_dir, manifest.get("raw_video_file"), "raw_video.webm")
        ra = _resolve_safe_child(work_dir, manifest.get("raw_audio_file"), "raw_audio.m4a")
        if not rv.is_file():
            raise FileNotFoundError(f"Исходное видео raw_mode не найдено: {rv}")
        if not ra.is_file():
            raise FileNotFoundError(f"Исходное аудио raw_mode не найдено: {ra}")
        v_start_t = float(manifest.get("v_start_t") or 0.0)
        a_start_t = float(manifest.get("a_start_t") or 0.0)
        trim_end = manifest.get("trim_end_sec")
        max_dur = max(1.0, float(trim_end) - v_start_t) if trim_end is not None else None
        return {
            "raw_mode": True,
            "video_path": rv,
            "audio_path": ra,
            "delta": v_start_t - a_start_t,
            "max_dur": max_dur,
        }
    orig_media: Optional[Path] = None
    orig_abs = manifest.get("orig_abs_path")
    if orig_abs:
        try:
            cand_abs = Path(orig_abs)
            if cand_abs.is_file():
                orig_media = cand_abs
        except OSError:
            pass
    if orig_media is None:
        orig_media = _resolve_safe_child(work_dir, manifest.get("orig_file"), "orig.mkv")
    if not orig_media.exists():
        raise FileNotFoundError(f"Исходное видео не найдено: {orig_media}")
    return {
        "raw_mode": False,
        "video_path": orig_media,
        "audio_path": orig_media,
        "delta": 0.0,
        "max_dur": None,
    }


def _build_mix_bg_input_and_filter(
    media_path: Path,
    is_raw_mode: bool,
    delta: float,
    base_filter: str,
) -> Tuple[List[str], str]:
    """Build aligned FFmpeg bg input flags (-ss reset on raw_mode tfdt) and adelay filter chain."""
    if not is_raw_mode:
        return ["-vn", "-sn", "-dn", "-i", str(media_path)], base_filter
    if delta >= -0.05:
        a_seek = max(0.0, float(delta))
        return ["-ss", f"{a_seek:.3f}", "-vn", "-sn", "-dn", "-i", str(media_path)], base_filter
    delay_ms = int(round(abs(float(delta)) * 1000.0))
    flt = base_filter
    if delay_ms > 0 and flt.startswith("[0:a:0]"):
        flt = f"[0:a:0]adelay={delay_ms}:all=1," + flt[len("[0:a:0]"):]
    return ["-ss", "0.000", "-vn", "-sn", "-dn", "-i", str(media_path)], flt


def _compute_chunk_spans(total_dur: float, chunk_sec: int = 14400) -> List[Dict[str, float]]:
    """Split duration into VOT-safe chunks capped at MAX_VOT_CHUNK_SEC while absorbing <= 5s GOP tail."""
    if (not math.isfinite(total_dur)) or total_dur <= 0.1:
        return []
    cs = min(MAX_VOT_CHUNK_SEC, max(60.0, float(chunk_sec)))
    if total_dur <= cs:
        return [{
            "index": 1,
            "start_sec": 0.0,
            "stub_duration_sec": round(total_dur, 3),
            "duration_sec": round(total_dur, 3),
        }]
    if cs < total_dur <= cs + TAIL_GOP_ABSORB_SEC:
        return [{
            "index": 1,
            "start_sec": 0.0,
            "stub_duration_sec": round(cs, 3),
            "duration_sec": round(total_dur, 3),
        }]
    n = max(1, math.ceil(total_dur / cs))
    out: List[Dict[str, float]] = []
    for i in range(n):
        s = i * cs
        rem = total_dur - s
        if rem <= 0.1:
            break
        if i == n - 1 and rem <= TAIL_GOP_ABSORB_SEC and i > 0:
            out[-1]["duration_sec"] = round(out[-1]["duration_sec"] + rem, 3)
            break
        d = min(cs, rem)
        out.append({
            "index": i + 1,
            "start_sec": round(s, 3),
            "stub_duration_sec": round(min(MAX_VOT_CHUNK_SEC, d), 3),
            "duration_sec": round(d, 3),
        })
    return out


def _chunks_match_spans(
    work_dir: Path,
    chunks: List[Dict[str, Any]],
    expected_spans: List[Dict[str, float]],
) -> bool:
    """Validate cached chunks against expected spans count, offsets, VOT cap and stub file sizes."""
    if not chunks or not expected_spans or len(chunks) != len(expected_spans):
        return False
    for ch, sp in zip(chunks, expected_spans):
        try:
            if abs(float(ch.get("start_sec", -1.0)) - sp["start_sec"]) >= 0.5:
                return False
            stub_d = float(ch.get("stub_duration_sec", ch.get("duration_sec", 0.0)))
            if stub_d <= 0.1 or stub_d > MAX_VOT_CHUNK_SEC + 0.1:
                return False
            stub_p = _resolve_safe_child(work_dir, ch.get("stub_file"))
            if (not stub_p.exists()) or stub_p.stat().st_size <= 10000:
                return False
        except Exception:
            return False
    return True


def _build_stub_slice_cmd(
    cfg: Dict[str, Any],
    audio_path: Path,
    start_s: float,
    stub_dur: float,
    a_seek: float,
    a_delay: float,
    out_path: Path,
) -> List[str]:
    """Unified O1/O2 stub slicing command with unconditional input -ss reset for container tfdt on Part 2+."""
    cmd = [cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "error"]
    if a_delay <= 0.05:
        in_seek = max(0.0, float(a_seek)) + max(0.0, float(start_s))
        cmd.extend(["-ss", f"{in_seek:.3f}", "-t", f"{stub_dur:.3f}", "-vn", "-sn", "-dn", "-i", str(audio_path)])
    else:
        cmd.extend(["-ss", "0.000", "-vn", "-sn", "-dn", "-i", str(audio_path)])
    cmd.extend(["-f", "lavfi", "-i", f"color=c=black:s=64x64:r=1:d={stub_dur:.3f}", "-map", "1:v:0"])
    if a_delay > 0.05:
        delay_ms = int(round(float(a_delay) * 1000.0))
        cmd.extend([
            "-filter_complex",
            f"[0:a:0]asetpts=PTS-STARTPTS,adelay={delay_ms}:all=1,atrim={start_s:.3f}:{start_s + stub_dur:.3f},asetpts=PTS-STARTPTS[aud]",
            "-map", "[aud]",
        ])
    else:
        cmd.extend(["-map", "0:a:0"])
    cmd.extend([
        "-c:v", "libx264", "-preset", "ultrafast", "-tune", "stillimage", "-pix_fmt", "yuv420p",
        "-c:a", "aac", "-b:a", "96k", "-ac", "2", "-ar", "44100",
        "-movflags", "+faststart", "-shortest",
        str(out_path),
    ])
    return cmd


def _resolve_workers_plan(user_workers: int, allow_ramp_up: bool = True) -> Tuple[int, int, bool]:
    """Respect explicit low workers (< 12) while allowing AIMD ramp-up 12->16..18 when workers >= 12."""
    uw = max(1, int(user_workers))
    if allow_ramp_up and uw >= 12:
        pool_max = min(18, max(uw, 16))
        init_target = min(pool_max, 12)
        return pool_max, init_target, True
    return uw, uw, False


def _patch_webm_segment_unknown(init_bytes: bytes) -> bytes:
    """Replace WebM Segment element size with VINT unknown-size so sliced muxes emit no EOF warning."""
    out = bytearray(init_bytes)
    p = 0
    _, p = _read_ebml_id(out, p)
    esz, p = _read_ebml_size(out, p)
    p += esz
    seg_id, sz_off = _read_ebml_id(out, p)
    if seg_id != 0x18538067:
        return init_bytes
    _, seg_data = _read_ebml_size(out, sz_off)
    w = seg_data - sz_off
    if 1 <= w <= 8:
        unk = ((1 << (7 * w + 1)) - 1).to_bytes(w, "big")
        out[sz_off:seg_data] = unk
    return bytes(out)


def _parse_webm_cues(buf: bytes) -> Tuple[int, List[Tuple[float, int]]]:
    """Parse initial WebM EBML header + Cues into (first_cluster_offset, [(time_sec, abs_offset)])."""
    p = 0
    _, p = _read_ebml_id(buf, p)
    esz, p = _read_ebml_size(buf, p)
    p += esz
    seg_id, p = _read_ebml_id(buf, p)
    if seg_id != 0x18538067:
        raise ValueError("WebM Segment не найден")
    _, seg_data = _read_ebml_size(buf, p)
    p = seg_data
    tc_scale = 1000000
    cues: List[Tuple[float, int]] = []
    first_cluster: Optional[int] = None
    while p < len(buf):
        cid, np = _read_ebml_id(buf, p)
        csz, cp = _read_ebml_size(buf, np)
        if cid == 0x1F43B675:
            first_cluster = p
            break
        if cp + csz > len(buf):
            raise EOFError(f"Буфер меньше элемента 0x{cid:X}: нужно {cp + csz}")
        if cid == 0x1549A966:
            ip = cp
            while ip < cp + csz:
                iid, inp = _read_ebml_id(buf, ip)
                isz, icp = _read_ebml_size(buf, inp)
                if icp + isz > cp + csz:
                    raise EOFError("Усеченный элемент Info в WebM")
                if iid == 0x2AD7B1 and isz > 0:
                    tc_scale = int.from_bytes(buf[icp:icp + isz], "big")
                ip = icp + isz
        elif cid == 0x1C53BB6B:
            up = cp
            while up < cp + csz:
                uid, unp = _read_ebml_id(buf, up)
                usz, ucp = _read_ebml_size(buf, unp)
                if ucp + usz > cp + csz:
                    raise EOFError("Усеченный CuePoint в WebM")
                if uid == 0xBB:
                    qp, pt_end, ctime, cpos = ucp, ucp + usz, None, None
                    while qp < pt_end:
                        qid, qnp = _read_ebml_id(buf, qp)
                        qsz, qcp = _read_ebml_size(buf, qnp)
                        if qcp + qsz > pt_end:
                            raise EOFError("Усеченный CueTrackPositions в WebM")
                        if qid == 0xB3 and qsz > 0:
                            ctime = int.from_bytes(buf[qcp:qcp + qsz], "big")
                        elif qid == 0xB7:
                            tp = qcp
                            while tp < qcp + qsz:
                                tid, tnp = _read_ebml_id(buf, tp)
                                tsz, tcp = _read_ebml_size(buf, tnp)
                                if tcp + tsz > qcp + qsz:
                                    raise EOFError("Усеченный CueClusterPosition в WebM")
                                if tid == 0xF1 and tsz > 0:
                                    cpos = int.from_bytes(buf[tcp:tcp + tsz], "big")
                                tp = tcp + tsz
                        qp = qcp + qsz
                    if ctime is not None and cpos is not None:
                        cues.append((ctime * tc_scale / 1e9, seg_data + cpos))
                up = ucp + usz
        p = cp + csz
    if first_cluster is None or not cues:
        raise ValueError("WebM Cues не найдены в начале файла")
    return first_cluster, cues


def _parse_mp4_sidx(buf: bytes) -> Tuple[int, List[Tuple[float, float, int, int]]]:
    """Parse initial MP4 ftyp+moov+sidx into (moov_end, [(t_sec, dur_sec, byte0, byte1)])."""
    pos = 0
    moov_end = 0
    refs: List[Tuple[float, float, int, int]] = []
    while pos + 8 <= len(buf):
        sz, typ = struct.unpack(">I4s", buf[pos:pos + 8])
        hdr_len = 8
        if sz == 1:
            if pos + 16 > len(buf):
                raise EOFError(f"Буфер обрезан на extended box ({len(buf)})")
            sz = struct.unpack(">Q", buf[pos + 8:pos + 16])[0]
            hdr_len = 16
        elif sz == 0:
            break
        if sz < hdr_len:
            raise ValueError(f"Некорректный размер MP4 бокса: {sz}")
        tname = typ.decode("latin1", "replace")
        box_end = pos + sz
        if box_end > len(buf):
            raise EOFError(f"Бокс {tname} выходит за буфер: нужно {box_end}")
        if tname == "moov":
            moov_end = box_end
        elif tname == "sidx":
            off = pos + hdr_len
            if off + 12 > box_end:
                raise ValueError("Усеченный заголовок MP4 sidx")
            ver = buf[off]
            off += 8  # version+flags + reference_ID
            ts = struct.unpack(">I", buf[off:off + 4])[0]
            off += 4
            if ts == 0:
                raise ValueError("Нулевой timescale в MP4 sidx")
            need_t = 8 if ver == 0 else 16
            if off + need_t + 4 > box_end:
                raise ValueError("Усеченные поля времени MP4 sidx")
            if ver == 0:
                earl, foff = struct.unpack(">II", buf[off:off + 8])
                off += 8
            else:
                earl, foff = struct.unpack(">QQ", buf[off:off + 16])
                off += 16
            _, cnt = struct.unpack(">HH", buf[off:off + 4])
            off += 4
            if off + cnt * 12 > box_end:
                raise ValueError("Список ссылок MP4 sidx выходит за пределы бокса")
            cur_t = earl / ts
            cur_b = box_end + foff
            for _ in range(cnt):
                w0, dur, _ = struct.unpack(">III", buf[off:off + 12])
                off += 12
                rsz = w0 & 0x7FFFFFFF
                refs.append((cur_t, dur / ts, cur_b, cur_b + rsz - 1))
                cur_t += dur / ts
                cur_b += rsz
            if moov_end > 0:
                break
        elif tname == "moof":
            break
        pos = box_end
    if not moov_end or not refs:
        raise ValueError("MP4 sidx не найден в начале файла")
    return moov_end, refs


def _pick_compact_vod_formats(meta: Dict[str, Any], max_height: int) -> Optional[Tuple[Dict[str, Any], Dict[str, Any]]]:
    formats = meta.get("formats", [])
    v_cands = [
        f for f in formats
        if f.get("protocol") == "https"
        and f.get("ext") == "webm"
        and str(f.get("vcodec") or "").startswith(("vp9", "vp09"))
        and f.get("acodec") in (None, "none")
        and f.get("height")
        and int(f["height"]) <= max_height
        and f.get("url")
    ]
    a_cands = [
        f for f in formats
        if f.get("protocol") == "https"
        and (f.get("ext") == "m4a" or "mp4a" in str(f.get("acodec") or ""))
        and f.get("vcodec") in (None, "none")
        and f.get("url")
    ]
    if not v_cands or not a_cands:
        return None
    v_cands.sort(
        key=lambda f: (
            int(f.get("height") or 0),
            int(round(float(f.get("fps") or 0))),
            str(f.get("vcodec") or "") == "vp9",
            float(f.get("tbr") or 0),
        ),
        reverse=True,
    )
    a_cands.sort(
        key=lambda f: (str(f.get("format_id")) == "140", float(f.get("abr") or f.get("tbr") or 0)),
        reverse=True,
    )
    return v_cands[0], a_cands[0]


def _pick_hls_vod_formats(meta: Dict[str, Any], max_height: int) -> Optional[Tuple[Dict[str, Any], Dict[str, Any]]]:
    formats = meta.get("formats", [])
    v_cands = [
        f for f in formats
        if "m3u8" in str(f.get("protocol") or "")
        and f.get("vcodec") not in (None, "none")
        and f.get("height")
        and int(f["height"]) <= max_height
        and f.get("url")
    ]
    a_cands = [
        f for f in formats
        if "m3u8" in str(f.get("protocol") or "")
        and f.get("vcodec") in (None, "none")
        and f.get("url")
    ]
    if not v_cands or not a_cands:
        return None
    v_cands.sort(
        key=lambda f: (
            int(f.get("height") or 0),
            int(round(float(f.get("fps") or 0))),
            str(f.get("vcodec") or "").startswith(("vp9", "vp09")),
            float(f.get("tbr") or 0),
        ),
        reverse=True,
    )
    a_cands.sort(
        key=lambda f: (str(f.get("format_id")) == "234", float(f.get("abr") or f.get("tbr") or 0)),
        reverse=True,
    )
    return v_cands[0], a_cands[0]


class TailPreloadHandle:
    """Shared synchronization handle coordinating O3 Tail Audio Overlap into the next part."""

    def __init__(self, work_dir: Path) -> None:
        self.work_dir = work_dir
        self.audio_dl_done = threading.Event()
        self.predub_mgr: Optional["_AudioPreDubManager"] = None
        self.future: Optional[concurrent.futures.Future] = None
        self.preload_ok = False
        self.sig: Optional[Dict[str, Any]] = None


def _compute_vod_dash_slice_plan(
    vf: Dict[str, Any],
    af: Dict[str, Any],
    v_total: int,
    first_cluster: int,
    v_cues: List[Tuple[float, int]],
    a_refs: List[Tuple[float, float, int, int]],
    start_sec: float,
    end_sec: Optional[float],
    cache_dir: Path,
    force: bool = False,
) -> Optional[Dict[str, Any]]:
    """Compute aligned WebM/M4A byte boundaries, chunk_sz and cache signature shared by downloader and tail preload."""
    if start_sec <= 0.5:
        v_start_t = 0.0
        v_byte0 = first_cluster
    else:
        le_v = [i for i, (t, _) in enumerate(v_cues) if t <= start_sec]
        v_idx = le_v[-1] if le_v else 0
        v_start_t, v_byte0 = v_cues[v_idx]
    if end_sec is not None:
        ge_v = [i for i, (t, _) in enumerate(v_cues) if t >= end_sec + 1.0]
        v_byte1 = (v_cues[ge_v[0]][1] - 1) if ge_v else (v_total - 1)
    else:
        v_byte1 = v_total - 1

    if start_sec <= 0.5:
        a_sel = [r for r in a_refs if end_sec is None or r[0] < end_sec + 2.0]
    else:
        a_sel = [
            r for r in a_refs
            if r[0] + r[1] > max(0.0, v_start_t - 1.5)
            and (end_sec is None or r[0] < end_sec + 2.0)
        ]
    if not a_sel or v_byte1 <= v_byte0:
        return None
    a_start_t = a_sel[0][0]
    a_byte0 = a_sel[0][2]
    a_byte1 = a_sel[-1][3]

    total_range_bytes = (v_byte1 - v_byte0 + 1) + (a_byte1 - a_byte0 + 1)
    chunk_sz = (4 * 1024 * 1024) if total_range_bytes >= (32 * 1024 * 1024) else (1 * 1024 * 1024)
    meta_marker = cache_dir / "range_meta.json"
    if (not force) and meta_marker.exists():
        try:
            old_sig_peek = json.loads(meta_marker.read_text(encoding="utf-8"))
            old_csz = int(old_sig_peek.get("chunk_sz") or 0)
            if (
                old_sig_peek.get("vf") == vf["format_id"]
                and old_sig_peek.get("af") == af["format_id"]
                and old_sig_peek.get("vb") == [v_byte0, v_byte1]
                and old_sig_peek.get("ab") == [a_byte0, a_byte1]
                and 1048576 <= old_csz <= 8388608
            ):
                chunk_sz = old_csz
        except Exception:
            pass

    sig = {
        "vf": vf["format_id"],
        "af": af["format_id"],
        "vb": [v_byte0, v_byte1],
        "ab": [a_byte0, a_byte1],
        "chunk_sz": chunk_sz,
    }
    return {
        "v_start_t": v_start_t,
        "v_byte0": v_byte0,
        "v_byte1": v_byte1,
        "a_sel": a_sel,
        "a_start_t": a_start_t,
        "a_byte0": a_byte0,
        "a_byte1": a_byte1,
        "chunk_sz": chunk_sz,
        "sig": sig,
    }


def _try_download_vod_dash_range(
    cfg: Dict[str, Any],
    url: str,
    max_height: int,
    start_sec: float,
    end_sec: Optional[float],
    orig_mkv: Path,
    force: bool = False,
    progress_cb: Optional[Callable[[float, str], None]] = None,
    on_audio_ready: Optional[Callable[..., None]] = None,
    workers: Optional[int] = None,
    allow_ramp_up: bool = True,
    route_mode: str = "auto",
    direct_raw_mode: bool = False,
    nvme_heavy_lock: Optional[threading.Lock] = None,
    abort_coord: Optional[_AbortCoordinator] = None,
    adopted_predub_mgr: Optional["_AudioPreDubManager"] = None,
    preloaded_sig: Optional[Dict[str, Any]] = None,
    on_preload_mismatch_factory: Optional[Callable[[], Optional[Callable[..., None]]]] = None,
    on_video_progress_tail: Optional[Callable[[float], None]] = None,
) -> bool:
    """Download requested byte range from compact HTTPS WebM(Cues) + M4A(sidx) in adaptive chunks."""
    if end_sec is not None and end_sec <= start_sec:
        raise ValueError(f"Некорректный диапазон VOD: end ({end_sec:.1f}) <= start ({start_sec:.1f})")
    tls = threading.local()
    probe_sessions: List[Any] = []
    probe_sess_lock = threading.Lock()
    user_workers = max(1, int(workers if workers is not None else cfg.get("workers", 12)))
    pool_max, init_target, _ = _resolve_workers_plan(user_workers, allow_ramp_up=allow_ramp_up)
    eff_route = _normalize_route_mode(route_mode if route_mode is not None else cfg.get("route_mode", "auto"))
    trust_env = (eff_route != "direct")

    def _get_sess(cur_gen: int = 0):
        s = getattr(tls, "sess", None)
        if s is not None and getattr(tls, "gen", -1) != cur_gen:
            try:
                s.close()
            except Exception:
                pass
            s = None
        if s is None:
            s = _make_http_session(max(8, pool_max + 4), trust_env=trust_env)
            tls.sess = s
            tls.gen = cur_gen
            with probe_sess_lock:
                probe_sessions.append(s)
        return s

    def _reset_sess() -> None:
        s = getattr(tls, "sess", None)
        if s is not None:
            try:
                s.close()
            except Exception:
                pass
            tls.sess = None

    def _close_probe_sessions() -> None:
        tls.sess = None
        tls.gen = -1
        with probe_sess_lock:
            for s in probe_sessions:
                try:
                    s.close()
                except Exception:
                    pass
            probe_sessions.clear()

    def _range_with_retry(u: str, hdrs: Dict[str, str], b0: int, b1: int) -> Tuple[bytes, Optional[int]]:
        last_e: Optional[Exception] = None
        for att in range(5):
            try:
                return _http_range_get(
                    u,
                    hdrs,
                    b0,
                    b1,
                    timeout=15,
                    session=_get_sess() if att == 0 else None,
                    fresh_conn=(att > 0),
                    trust_env=trust_env,
                )
            except Exception as exc:
                last_e = exc
                _reset_sess()
                if att < 4:
                    time.sleep(min(4.0, 0.8 * (1.5 ** att)) * random.uniform(0.85, 1.15))
        assert last_e is not None
        raise last_e

    def fetch_head_with_index(fmt: Dict[str, Any], parser_fn: Callable[[bytes], Any], max_cap: int = 8 * 1024 * 1024):
        hdrs = fmt.get("http_headers", {})
        buf, total_sz = _range_with_retry(fmt["url"], hdrs, 0, 524287)
        while True:
            try:
                parsed = parser_fn(buf)
                return buf, total_sz or int(fmt.get("filesize") or 0), parsed
            except EOFError:
                cur_len = len(buf)
                if cur_len >= max_cap:
                    raise
                step = min(1024 * 1024, max_cap - cur_len)
                nxt_end = cur_len + step - 1
                if total_sz:
                    nxt_end = min(total_sz - 1, nxt_end)
                if nxt_end < cur_len:
                    raise
                more, _ = _range_with_retry(fmt["url"], hdrs, cur_len, nxt_end)
                buf += more

    vf: Optional[Dict[str, Any]] = None
    af: Optional[Dict[str, Any]] = None
    v_head = b""
    a_head = b""
    v_total = 0
    a_total = 0
    first_cluster = 0
    moov_end = 0
    v_cues: List[Tuple[float, int]] = []
    a_refs: List[Tuple[float, float, int, int]] = []
    active_client_idx = 0
    vr_fallback = None
    has_js = bool(cfg.get("_js_runtime"))
    vod_clients = _vod_clients(cfg)

    try:
        for c_idx, client_arg in enumerate(vod_clients):
            for cache_attempt in range(2):
                was_cached = _meta_cache_has(cfg, url, client_arg, False, route_mode=eff_route)
                try:
                    meta = get_ytdlp_metadata(cfg, url, client_arg, live_from_start=False, route_mode=eff_route)
                    picked = _pick_compact_vod_formats(meta, max_height)
                    if not picked:
                        break
                    cand_vf, cand_af = picked
                    vh, vt, (fc, vc) = fetch_head_with_index(cand_vf, _parse_webm_cues)
                    ah, at, (me, ar) = fetch_head_with_index(cand_af, _parse_mp4_sidx)
                    if not vt or not at:
                        break
                    is_vr_url = "c=ANDROID_VR" in cand_vf.get("url", "")
                    if has_js and is_vr_url and client_arg != "youtube:player_client=android_vr":
                        if vr_fallback is None:
                            vr_fallback = (cand_vf, cand_af, vh, vt, fc, vc, ah, at, me, ar, c_idx)
                        print(
                            f"[Warn] Клиент '{client_arg or 'default'}' вернул ANDROID_VR (лимит ~43 МБ), ищу не-VR клиент...",
                            flush=True,
                        )
                        break
                    vf, af = cand_vf, cand_af
                    v_head, v_total, first_cluster, v_cues = vh, vt, fc, vc
                    a_head, a_total, moov_end, a_refs = ah, at, me, ar
                    active_client_idx = c_idx
                    break
                except YtDlpAuthError:
                    raise
                except Exception as exc:
                    _reset_sess()
                    err_s = str(exc)
                    if was_cached and cache_attempt == 0 and ("403" in err_s or "410" in err_s):
                        _invalidate_meta_cache(url, client_arg, route_mode=eff_route)
                        continue
                    print(
                        f"[Warn] DASH индекс через клиент '{client_arg or 'default'}' не ответил ({_trim_err(exc)}), пробую другой узел/клиент...",
                        flush=True,
                    )
                    break
            if vf is not None and af is not None:
                break
    finally:
        _close_probe_sessions()

    if (vf is None or af is None) and vr_fallback is not None:
        vf, af, v_head, v_total, first_cluster, v_cues, a_head, a_total, moov_end, a_refs, active_client_idx = vr_fallback

    if vf is None or af is None:
        print("[Warn] Индексы WebM/MP4 для компактного DASH недоступны, пробую HLS...", flush=True)
        return False

    cache_dir = orig_mkv.parent / "_vod_cache"
    v_dir = cache_dir / f"v_{vf['format_id']}"
    a_dir = cache_dir / f"a_{af['format_id']}"
    if force:
        shutil.rmtree(v_dir, ignore_errors=True)
        shutil.rmtree(a_dir, ignore_errors=True)
        (cache_dir / "_ledger.jsonl").unlink(missing_ok=True)
    v_dir.mkdir(parents=True, exist_ok=True)
    a_dir.mkdir(parents=True, exist_ok=True)

    plan = _compute_vod_dash_slice_plan(
        vf, af, v_total, first_cluster, v_cues, a_refs, start_sec, end_sec, cache_dir, force=force,
    )
    if plan is None:
        return False
    v_start_t = plan["v_start_t"]
    v_byte0 = plan["v_byte0"]
    v_byte1 = plan["v_byte1"]
    a_sel = plan["a_sel"]
    a_start_t = plan["a_start_t"]
    a_byte0 = plan["a_byte0"]
    a_byte1 = plan["a_byte1"]
    chunk_sz = plan["chunk_sz"]
    sig = plan["sig"]

    total_dl_mb = ((v_byte1 - v_byte0 + 1) + (a_byte1 - a_byte0 + 1)) / (1024 * 1024)
    print(
        f"[VOD DASH] Выбран компактный {vf['format_id']}+{af['format_id']} ({vf.get('width')}x{vf.get('height')}@{vf.get('fps')} {vf.get('vcodec')}) | "
        f"диапазон {total_dl_mb:.1f} МБ ({total_dl_mb/1024:.2f} ГБ)",
        flush=True,
    )

    jobs: List[Tuple[str, int, int, int, Path]] = []
    for kind, b0, b1, target_dir in [("a", a_byte0, a_byte1, a_dir), ("v", v_byte0, v_byte1, v_dir)]:
        idx = 0
        cur = b0
        while cur <= b1:
            nxt = min(b1, cur + chunk_sz - 1)
            jobs.append((kind, idx, cur, nxt, target_dir / f"{idx:06d}.seg"))
            cur = nxt + 1
            idx += 1

    meta_marker = cache_dir / "range_meta.json"
    if meta_marker.exists():
        try:
            old_sig = json.loads(meta_marker.read_text(encoding="utf-8"))
            if old_sig != sig:
                shutil.rmtree(v_dir, ignore_errors=True)
                shutil.rmtree(a_dir, ignore_errors=True)
                (cache_dir / "_ledger.jsonl").unlink(missing_ok=True)
                v_dir.mkdir(parents=True, exist_ok=True)
                a_dir.mkdir(parents=True, exist_ok=True)
        except Exception:
            pass
    meta_marker.write_text(json.dumps(sig), encoding="utf-8")

    eff_on_audio_ready = on_audio_ready
    preload_sig_matched = False
    if adopted_predub_mgr is not None:
        if preloaded_sig == sig:
            preload_sig_matched = True
        else:
            print("[Preload][Warn] Параметры формата/диапазона изменились - перезапускаю предперевод на актуальном аудио.", flush=True)
            adopted_predub_mgr.cancel()
            adopted_predub_mgr.wait_complete()
            shutil.rmtree(a_dir, ignore_errors=True)
            a_dir.mkdir(parents=True, exist_ok=True)
            (orig_mkv.parent / "upload_to_cloud" / "_predub_meta.json").unlink(missing_ok=True)
            for stale_stub in (orig_mkv.parent / "upload_to_cloud").glob("dub_src_*.mp4"):
                stale_stub.unlink(missing_ok=True)
            if on_preload_mismatch_factory is not None:
                eff_on_audio_ready = on_preload_mismatch_factory()

    lock = threading.Lock()
    refresh_exec_lock = threading.Lock()
    err_lock = threading.Lock()
    log_lock = threading.Lock()
    throttle_lock = threading.Lock()
    throttle_threads: List[threading.Thread] = []
    stop_event = threading.Event()
    bad_hosts: Dict[str, float] = {}
    recent_errs: deque[float] = deque()
    recent_403: deque[float] = deque()

    def _log_line(msg: str) -> None:
        with log_lock:
            print(msg, flush=True)

    tracker = _RollingSpeedTracker()
    ledger = _ChunkLedger(cache_dir)
    gate = _AdaptiveConcurrencyGate(pool_max, stop_event, log_fn=_log_line, init_target=init_target)

    def _on_global_abort() -> None:
        stop_event.set()
        gate.notify_abort()

    if abort_coord is not None:
        abort_coord.register(_on_global_abort)
    rate_guard = _RefreshRateGuard()
    state: Dict[str, Any] = {
        "v_url": vf["url"],
        "a_url": af["url"],
        "exit_ip": _url_ip(vf["url"]),
        "v_hdrs": vf.get("http_headers", {}),
        "a_hdrs": af.get("http_headers", {}),
        "client_idx": active_client_idx,
        "last_refresh": 0.0,
        "gen": 0,
        "refreshing": False,
        "prev_good": None,
    }

    def _apply_cand(
        nvf: Dict[str, Any],
        naf: Dict[str, Any],
        c_idx: int,
        client_arg: str,
        reason: str,
        suffix: str = "",
        save_prev: bool = True,
    ) -> None:
        new_host = _url_host(nvf["url"])
        _update_prev_good(
            state,
            {
                "v_url": state["v_url"],
                "a_url": state["a_url"],
                "v_hdrs": state["v_hdrs"],
                "a_hdrs": state["a_hdrs"],
                "client_idx": state["client_idx"],
            },
            _url_host(state["v_url"]),
            new_host,
            state["v_url"] != nvf["url"],
            tracker.last_speed,
            reason,
            save_prev,
        )
        state["v_url"] = nvf["url"]
        state["a_url"] = naf["url"]
        state["exit_ip"] = _url_ip(nvf["url"]) or state["exit_ip"]
        state["v_hdrs"] = nvf.get("http_headers", {})
        state["a_hdrs"] = naf.get("http_headers", {})
        state["client_idx"] = c_idx
        state["gen"] += 1
        state["last_refresh"] = time.time()
        with err_lock:
            recent_errs.clear()
            recent_403.clear()
        _log_line(f"[Refresh OK] Узел {new_host or 'unknown'} через клиент '{client_arg or 'default'}' ({reason}){suffix}")

    def refresh_urls(reason: str = "error", bad_host: str = "", force: bool = False) -> None:
        if stop_event.is_set():
            with throttle_lock:
                state["refreshing"] = False
            return
        with refresh_exec_lock:
            try:
                with lock:
                    if rate_guard.antibot_tripped:
                        if force:
                            stop_event.set()
                        return
                    now_ts = time.time()
                    cooldown = rate_guard.cooldown_for(force)
                    if stop_event.is_set() or (now_ts - state["last_refresh"] < cooldown):
                        return
                    can_ref, log_lim = rate_guard.can_start_refresh(now_ts)
                    if not can_ref:
                        if log_lim:
                            _log_line(
                                f"[AntiBan] Лимит обновлений yt-dlp ({rate_guard.max_calls}/10мин) достигнут - "
                                "пауза, работаем на текущих ссылках"
                            )
                        state["last_refresh"] = now_ts
                        return
                    with throttle_lock:
                        state["refreshing"] = True
                    for h_k in [h for h, exp in bad_hosts.items() if exp <= now_ts]:
                        bad_hosts.pop(h_k, None)
                    if bad_host:
                        bad_hosts[bad_host] = now_ts + 180.0
                    local_bad_hosts = set(bad_hosts.keys())
                    cur_cidx = state["client_idx"]
                    cur_exit_ip = state["exit_ip"]
                _log_line(f"[Refresh] Обновление временных HTTPS-ссылок VOD ({reason})...")
                n_clients = len(vod_clients)
                max_steps = rate_guard.max_clients_this_refresh(force, n_clients)
                offline_streak = 0
                ip_switched = False
                new_exit_ip = cur_exit_ip
                local_bad_host = bad_host
                vr_cand = None
                same_host_cand = None
                for step in range(1, max_steps + 1):
                    if stop_event.is_set():
                        return
                    if not rate_guard.allow_ytdlp_call():
                        if rate_guard.claim_limit_log():
                            _log_line(
                                f"[AntiBan] Лимит обновлений yt-dlp ({rate_guard.max_calls}/10мин) достигнут - "
                                "пауза, работаем на текущих ссылках"
                            )
                        break
                    c_idx = (cur_cidx + step) % n_clients
                    client_arg = vod_clients[c_idx]
                    try:
                        _invalidate_meta_cache(url, client_arg, route_mode=eff_route)
                        nm = get_ytdlp_metadata(cfg, url, client_arg, live_from_start=False, route_mode=eff_route)
                        offline_streak = 0
                        by_id = {str(f.get("format_id")): f for f in nm.get("formats", [])}
                        nvf, naf = by_id.get(str(vf["format_id"])), by_id.get(str(af["format_id"]))
                        if nvf and naf:
                            is_vr = "c=ANDROID_VR" in nvf.get("url", "")
                            if has_js and is_vr and client_arg != "youtube:player_client=android_vr":
                                if vr_cand is None:
                                    vr_cand = (nvf, naf, c_idx, client_arg)
                                continue
                            cand_host = _url_host(nvf["url"])
                            cand_ip = _url_ip(nvf["url"])
                            if cand_ip and new_exit_ip and cand_ip != new_exit_ip:
                                _log_line(
                                    f"[Net] Смена выходного IP прокси: {new_exit_ip} -> {cand_ip} "
                                    "(сброс черного списка узлов)"
                                )
                                new_exit_ip = cand_ip
                                local_bad_hosts.clear()
                                local_bad_host = ""
                                ip_switched = True
                                same_host_cand = None
                                with lock:
                                    bad_hosts.clear()
                                    state["exit_ip"] = cand_ip
                                    state["prev_good"] = None
                                tracker.reset_for_network_change()
                                gate.on_network_switch()
                            if cand_host not in local_bad_hosts and (not local_bad_host or cand_host != local_bad_host):
                                with lock:
                                    _apply_cand(nvf, naf, c_idx, client_arg, reason, save_prev=(not ip_switched))
                                rate_guard.note_success_new_node()
                                return
                            if same_host_cand is None:
                                same_host_cand = (nvf, naf, c_idx, client_arg)
                    except YtDlpAuthError as auth_exc:
                        rate_guard.trip_antibot(str(auth_exc))
                        if force:
                            stop_event.set()
                            _log_line(f"[AntiBan] {auth_exc}")
                        else:
                            _log_line(
                                "[AntiBan] yt-dlp получил ограничение (Sign in / 429) при фоновом обновлении - "
                                "запросы yt-dlp отключены, докачиваем на текущих рабочих ссылках."
                            )
                        with lock:
                            state["last_refresh"] = time.time()
                        return
                    except Exception as exc:
                        cat, _ = _classify_ytdlp_error(exc)
                        _log_line(f"[Warn] Ошибка обновления URL ({client_arg or 'default'}): {_trim_err(exc)}")
                        if cat == "offline":
                            offline_streak += 1
                            if offline_streak >= 2:
                                _log_line("[Net] Сеть недоступна - останавливаю перебор клиентов (антибан-защита)")
                                break
                        else:
                            offline_streak = 0
                if same_host_cand is not None:
                    nvf, naf, c_idx, client_arg = same_host_cand
                    with lock:
                        _apply_cand(nvf, naf, c_idx, client_arg, reason, suffix=" [тот же узел]", save_prev=(not ip_switched))
                    rate_guard.note_empty_or_failed()
                    return
                if vr_cand is not None:
                    nvf, naf, c_idx, client_arg = vr_cand
                    with lock:
                        _apply_cand(nvf, naf, c_idx, client_arg, reason, suffix=" (VR fallback)", save_prev=(not ip_switched))
                    rate_guard.note_empty_or_failed()
                    return
                rate_guard.note_empty_or_failed()
                with lock:
                    state["last_refresh"] = time.time()
            finally:
                with throttle_lock:
                    state["refreshing"] = False

    def fetch_chunk(kind: str, idx: int, b0: int, b1: int, out_p: Path) -> int:
        if stop_event.is_set():
            return 0
        expected_len = b1 - b0 + 1
        fmt_id = str(vf["format_id"] if kind == "v" else af["format_id"])
        chunk_key = f"{kind}_{fmt_id}_{idx:06d}"
        legacy_key = f"{kind}_{idx:06d}"
        if out_p.exists() and out_p.stat().st_size == expected_len:
            existing_bytes = out_p.read_bytes()
            if len(existing_bytes) == expected_len and not _looks_like_html(existing_bytes):
                rec = ledger.get(chunk_key) or ledger.get(legacy_key)
                actual_sha = hashlib.sha256(existing_bytes).hexdigest()
                if rec is None:
                    ledger.record_precomputed(chunk_key, expected_len, actual_sha)
                    return expected_len
                if rec[0] == expected_len and rec[1] == actual_sha:
                    return expected_len
        tmp_p = out_p.with_suffix(".tmp")
        last_err: Optional[Exception] = None
        att = 0
        max_attempts = 24
        stale_retries = 0
        max_stale_retries = 12
        while att < max_attempts:
            if stop_event.is_set():
                return 0
            with lock:
                my_gen = state["gen"]
                u = state["v_url"] if kind == "v" else state["a_url"]
                hdrs = state["v_hdrs"] if kind == "v" else state["a_hdrs"]
            cur_host = _url_host(u)
            try:
                sess = _get_sess(my_gen)
                with gate.slot():
                    if stop_event.is_set():
                        return 0
                    data, _ = _http_range_get(
                        u, hdrs, b0, b1,
                        timeout=(10, 20), session=sess, fresh_conn=False, trust_env=trust_env,
                    )
                if stop_event.is_set():
                    return 0
                try:
                    tmp_p.write_bytes(data)
                    os.replace(tmp_p, out_p)
                    ledger.record(chunk_key, data)
                except OSError as disk_exc:
                    if _is_fatal_disk_oserror(disk_exc):
                        stop_event.set()
                        raise
                    raise
                tracker.record_bytes(len(data))
                gate.on_success()
                rate_guard.note_chunk_ok()
                return len(data)
            except Exception as exc:
                _reset_sess()
                if _is_fatal_disk_oserror(exc):
                    raise
                last_err = exc
                is_503 = _is_http_503(exc)
                gate.on_error(severe=(not is_503), cur_speed=tracker.last_speed, is_503=is_503)
                if stop_event.is_set():
                    return 0
                if state["gen"] != my_gen and stale_retries < max_stale_retries:
                    stale_retries += 1
                    if stop_event.wait(0.15):
                        return 0
                    continue
                is_403 = _is_http_403(exc)
                err_now = time.time()
                with err_lock:
                    if not (is_503 and att < 4):
                        recent_errs.append(err_now)
                        while recent_errs and (err_now - recent_errs[0]) > 15.0:
                            recent_errs.popleft()
                    burst_cnt = len(recent_errs)
                    if is_403:
                        recent_403.append(err_now)
                        while recent_403 and (err_now - recent_403[0]) > 5.0:
                            recent_403.popleft()
                        burst_403 = len(recent_403)
                    else:
                        burst_403 = 0
                if att in (3, 8, 15, 21):
                    _log_line(f"[Warn] Повтор DASH {kind} {out_p.name}: {_trim_err(exc)}")
                with lock:
                    active_host = _url_host(state["v_url"] if kind == "v" else state["a_url"])
                bad_h = cur_host if (cur_host and cur_host == active_host) else ""
                if is_403 and (att >= 1 or burst_403 >= 2):
                    refresh_urls(reason="смена IP / HTTP 403", bad_host=bad_h, force=True)
                elif (not is_503 and burst_cnt >= 4) or (is_503 and att >= 4 and burst_cnt >= 4):
                    refresh_urls(reason=f"серия ошибок ({burst_cnt}/15с)", bad_host=bad_h, force=False)
                elif (is_503 and att >= 4) or ((not is_503) and _is_refreshable_http_err(exc) and att >= 2) or (att in (5, 11, 17)):
                    refresh_urls(reason=f"повтор #{att}", bad_host=bad_h, force=False)
                base_delay = 0.7 if is_503 else 0.4
                max_delay = 6.0 if is_503 else 5.0
                delay = min(max_delay, base_delay * (1.45 ** min(att, 8))) * random.uniform(0.8, 1.25)
                if stop_event.wait(delay):
                    return 0
                att += 1
        err_note = _trim_err(last_err) if last_err else "unknown"
        raise RuntimeError(f"Сбой DASH-чанка {kind} {b0}-{b1}: {err_note}")

    total_jobs = len(jobs)

    def _vod_job_key(j: Tuple[str, int, int, int, Path]) -> str:
        fid = str(vf["format_id"] if j[0] == "v" else af["format_id"])
        nk = f"{j[0]}_{fid}_{j[1]:06d}"
        if ledger.get(nk) is not None:
            return nk
        lk = f"{j[0]}_{j[1]:06d}"
        return lk if ledger.get(lk) is not None else nk

    missing_jobs, verified_cnt, verified_bytes, corrupted_cnt = ledger.verify_and_partition(
        jobs,
        key_fn=_vod_job_key,
        path_fn=lambda j: j[4],
        validator_fn=lambda d: not _looks_like_html(d),
        expected_size_fn=lambda j: j[3] - j[2] + 1,
        cleanup_dirs=[v_dir, a_dir],
        log_fn=_log_line,
    )
    if verified_cnt > 0 or corrupted_cnt > 0:
        _log_line(
            f"[Resume] Кэш проверен (SHA-256): {verified_cnt}/{total_jobs} блоков OK "
            f"({verified_bytes / (1024 * 1024):.1f} МБ), повреждено {corrupted_cnt}, к докачке {len(missing_jobs)}"
        )

    last_emit = 0.0
    last_log_t = 0.0
    phase_done_base = 0
    phase_bytes_base = 0
    tail_preload_fired = False
    _log_line(
        f"[VOD DASH] Загрузка {total_jobs} чанков по {chunk_sz // (1024 * 1024)} МБ "
        f"(Keep-Alive, потоков={init_target}/{pool_max}, маршрут={eff_route}, узел={_url_host(state['v_url']) or 'unknown'})..."
    )

    def _on_vod_chunk(done: int, n_missing: int, total_b: int, t0: float) -> None:
        nonlocal last_emit, last_log_t, tail_preload_fired
        now = time.time()
        done_total = verified_cnt + phase_done_base + done
        bytes_total = verified_bytes + phase_bytes_base + total_b
        need_log = ((phase_done_base + done) == 1) or (done_total % 25 == 0) or ((now - last_log_t) >= 10.0) or (done_total == total_jobs)
        pct_now = 100.0 * done_total / total_jobs
        if (
            on_video_progress_tail is not None
            and (not tail_preload_fired)
            and pct_now >= 90.0
            and done_total < total_jobs
        ):
            tail_preload_fired = True
            try:
                on_video_progress_tail(pct_now)
            except Exception:
                pass
        if (now - last_emit >= 0.8) or need_log:
            last_emit = now
            spd, _, _, cur_net_t0 = tracker.sample(now)
            gate.evaluate_speed(spd, now)
            if done_total < total_jobs:
                _maybe_rollback_speed(state, lock, gate, now, spd, _log_line)
            mb = bytes_total / (1024 * 1024)
            if tracker.check_throttle(now, done_total, total_jobs, pool_max, state["gen"], state["last_refresh"], state["refreshing"], spd, cur_net_t0):
                should_spawn = False
                with throttle_lock:
                    if not state["refreshing"] and (not rate_guard.antibot_tripped) and (now - max(tracker.start_t, state["last_refresh"])) >= 60.0:
                        state["refreshing"] = True
                        should_spawn = True
                if should_spawn:
                    cur_v_host = _url_host(state["v_url"])
                    reason = f"низкая скорость {spd:.2f} МБ/с"
                    try:
                        th = threading.Thread(
                            target=refresh_urls,
                            kwargs={"reason": reason, "bad_host": cur_v_host, "force": False},
                            daemon=True,
                        )
                        throttle_threads.append(th)
                        th.start()
                    except Exception:
                        with throttle_lock:
                            state["refreshing"] = False
            pct = pct_now
            rem_mb = max(0.0, total_dl_mb - mb)
            eta = int(rem_mb / spd) if spd > 0.05 else 0
            detail = f"{done_total}/{total_jobs} чанк. | {mb:.1f} МБ | {spd:.2f} МБ/с | ETA ~{eta}с"
            if progress_cb:
                progress_cb(pct, detail)
            if need_log:
                last_log_t = now
                _log_line(f"  [Progress] {pct:.1f}% | {detail}")

    v_seg_paths = [j[4] for j in jobs if j[0] == "v"]
    a_seg_paths = [j[4] for j in jobs if j[0] == "a"]

    try:
        if not missing_jobs:
            detail_done = f"{total_jobs}/{total_jobs} чанк. | {verified_bytes / (1024 * 1024):.1f} МБ | 0.00 МБ/с | ETA ~0с"
            if progress_cb:
                progress_cb(100.0, detail_done)
            _log_line(f"  [Progress] 100.0% | {detail_done}")
        else:
            v_missing = [j for j in missing_jobs if j[0] == "v"]
            a_missing = [j for j in missing_jobs if j[0] == "a"]
            if preload_sig_matched and a_missing and adopted_predub_mgr is not None:
                adopted_predub_mgr.cancel()
                adopted_predub_mgr.wait_complete()
                if on_preload_mismatch_factory is not None:
                    eff_on_audio_ready = on_preload_mismatch_factory()
                preload_sig_matched = False
            if (eff_on_audio_ready is not None or preload_sig_matched) and v_missing:
                if a_missing:
                    _run_pool_with_progress(pool_max, a_missing, lambda j: fetch_chunk(j[0], j[1], j[2], j[3], j[4]), _on_vod_chunk, stop_event=stop_event)
                    if stop_event.is_set() and rate_guard.antibot_tripped:
                        raise YtDlpAuthError(rate_guard.antibot_reason)
                if (not stop_event.is_set()) and (not preload_sig_matched) and eff_on_audio_ready is not None:
                    phase_done_base = len(a_missing)
                    phase_bytes_base = sum(j[3] - j[2] + 1 for j in a_missing)
                    try:
                        predub_dir = orig_mkv.parent / "upload_to_cloud"
                        predub_dir.mkdir(parents=True, exist_ok=True)
                        predub_a = predub_dir / "_predub_audio.m4a"
                        _join_segment_files(a_seg_paths, predub_a, prefix_bytes=a_head[:moov_end], unlink_each=False)
                        delta_sync = v_start_t - a_start_t
                        a_seek = max(0.0, delta_sync) if delta_sync >= -0.05 else 0.0
                        a_delay = abs(delta_sync) if delta_sync < -0.05 else 0.0
                        max_d = max(1.0, end_sec - v_start_t) if end_sec is not None else None
                        sidx_eff_dur = _compute_sidx_effective_duration(a_sel, a_seek, a_delay, end_sec, v_start_t)
                        try:
                            eff_on_audio_ready(predub_a, a_seek, a_delay, max_d, known_dur=sidx_eff_dur)
                        except TypeError:
                            eff_on_audio_ready(predub_a, a_seek, a_delay, max_d)
                    except Exception as pd_exc:
                        _log_line(f"[PreDub][Warn] Не удалось запустить предперевод аудио ({pd_exc})")
                _run_pool_with_progress(pool_max, v_missing, lambda j: fetch_chunk(j[0], j[1], j[2], j[3], j[4]), _on_vod_chunk, stop_event=stop_event)
                if stop_event.is_set() and rate_guard.antibot_tripped:
                    raise YtDlpAuthError(rate_guard.antibot_reason)
            else:
                _run_pool_with_progress(pool_max, missing_jobs, lambda j: fetch_chunk(j[0], j[1], j[2], j[3], j[4]), _on_vod_chunk, stop_event=stop_event)
                if stop_event.is_set() and rate_guard.antibot_tripped:
                    raise YtDlpAuthError(rate_guard.antibot_reason)
    except Exception:
        stop_event.set()
        raise
    finally:
        if abort_coord is not None:
            abort_coord.unregister(_on_global_abort)
        stop_event.set()
        gate.notify_abort()
        for th in throttle_threads:
            if th.is_alive():
                th.join(timeout=2.0)
        _close_probe_sessions()

    delta_sync = v_start_t - a_start_t
    a_seek = max(0.0, delta_sync) if delta_sync >= -0.05 else 0.0
    a_delay = abs(delta_sync) if delta_sync < -0.05 else 0.0
    sidx_eff_dur = _compute_sidx_effective_duration(a_sel, a_seek, a_delay, end_sec, v_start_t)

    if direct_raw_mode:
        print("[Join O2] Потоковая склейка raw_video.webm + raw_audio.m4a (без сборки orig.mkv)...", flush=True)
        raw_v = orig_mkv.parent / "raw_video.webm"
        raw_a = orig_mkv.parent / "raw_audio.m4a"
        tmp_raw_v = _temp_output_path(raw_v)
        tmp_raw_a = _temp_output_path(raw_a)
        meta_p = orig_mkv.parent / "_raw_meta.json"
        tmp_meta = _temp_output_path(meta_p)
        lock_ctx = nvme_heavy_lock if nvme_heavy_lock is not None else contextlib.nullcontext()
        try:
            with lock_ctx:
                _join_segment_files(v_seg_paths, tmp_raw_v, prefix_bytes=_patch_webm_segment_unknown(v_head[:first_cluster]), unlink_each=True)
                os.replace(tmp_raw_v, raw_v)
                shutil.rmtree(v_dir, ignore_errors=True)
                _join_segment_files(a_seg_paths, tmp_raw_a, prefix_bytes=a_head[:moov_end], unlink_each=True)
                os.replace(tmp_raw_a, raw_a)
                shutil.rmtree(a_dir, ignore_errors=True)
                st_v = raw_v.stat()
                st_a = raw_a.stat()
                raw_meta = {
                    "manifest_version": 2,
                    "raw_mode": True,
                    "max_height": int(max_height),
                    "raw_video_file": raw_v.name,
                    "raw_audio_file": raw_a.name,
                    "v_start_t": round(float(v_start_t), 6),
                    "a_start_t": round(float(a_start_t), 6),
                    "trim_start_sec": round(float(start_sec), 3),
                    "trim_end_sec": round(float(end_sec), 3) if end_sec is not None else None,
                    "sidx_duration_sec": round(float(sidx_eff_dur), 3),
                    "raw_video_size": int(st_v.st_size),
                    "raw_audio_size": int(st_a.st_size),
                    "raw_mtime": round(max(float(st_v.st_mtime), float(st_a.st_mtime)), 3),
                }
                tmp_meta.write_text(json.dumps(raw_meta, ensure_ascii=False, indent=2), encoding="utf-8")
                os.replace(tmp_meta, meta_p)
        finally:
            for tp_left in (tmp_raw_v, tmp_raw_a, tmp_meta):
                if tp_left.exists():
                    tp_left.unlink(missing_ok=True)
        print(f"[Raw O2] Готовы прямые потоки без orig.mkv ({sidx_eff_dur:.2f}s / {sidx_eff_dur / 3600:.2f}ч)", flush=True)
        shutil.rmtree(cache_dir, ignore_errors=True)
        return True

    print("[Join] Потоковая склейка DASH-чанков с освобождением места...", flush=True)
    v_raw = cache_dir / "v_joined.webm"
    a_raw = cache_dir / "a_joined.m4a"
    lock_ctx = nvme_heavy_lock if nvme_heavy_lock is not None else contextlib.nullcontext()
    with lock_ctx:
        _join_segment_files(v_seg_paths, v_raw, prefix_bytes=_patch_webm_segment_unknown(v_head[:first_cluster]), unlink_each=True)
        shutil.rmtree(v_dir, ignore_errors=True)
        _join_segment_files(a_seg_paths, a_raw, prefix_bytes=a_head[:moov_end], unlink_each=True)
        shutil.rmtree(a_dir, ignore_errors=True)

        print(f"[Mux] Сборка исходного {orig_mkv.name}...", flush=True)
        dur = _mux_synced_av_to_orig(cfg, v_raw, a_raw, orig_mkv, v_start_t, a_start_t, start_sec, end_sec)
        print(f"[Mux] Проверен {orig_mkv.name}: {dur:.2f}s ({dur / 3600:.2f}ч)", flush=True)
        shutil.rmtree(cache_dir, ignore_errors=True)
    return True


def _preload_vod_dash_audio(
    cfg: Dict[str, Any],
    url: str,
    max_height: int,
    start_sec: float,
    end_sec: Optional[float],
    work_dir: Path,
    handle: TailPreloadHandle,
    chunk_sec: int,
    token: str,
    src_lang: str,
    dst_lang: str,
    auto_upload: bool,
    force_redub: bool = False,
    workers: Optional[int] = None,
    route_mode: str = "auto",
    vot_semaphore: Optional[threading.Semaphore] = None,
    abort_coord: Optional[_AbortCoordinator] = None,
) -> None:
    """Download Part k+1 audio segments into _vod_cache/a_* and launch background VOT pre-translation during Part k video >=90%."""
    tls = threading.local()
    probe_sessions: List[Any] = []
    probe_sess_lock = threading.Lock()
    eff_route = _normalize_route_mode(route_mode if route_mode is not None else cfg.get("route_mode", "auto"))
    trust_env = (eff_route != "direct")
    pl_workers = min(8, max(2, int(workers if workers is not None else cfg.get("workers", 8))))
    stop_event = threading.Event()

    def _on_abort() -> None:
        stop_event.set()

    if abort_coord is not None:
        abort_coord.register(_on_abort)

    def _get_sess(cur_gen: int = 0):
        s = getattr(tls, "sess", None)
        if s is not None and getattr(tls, "gen", -1) != cur_gen:
            try:
                s.close()
            except Exception:
                pass
            s = None
        if s is None:
            s = _make_http_session(max(4, pl_workers + 2), trust_env=trust_env)
            tls.sess = s
            tls.gen = cur_gen
            with probe_sess_lock:
                probe_sessions.append(s)
        return s

    def _close_sessions() -> None:
        tls.sess = None
        with probe_sess_lock:
            for s in probe_sessions:
                try:
                    s.close()
                except Exception:
                    pass
            probe_sessions.clear()

    def _range_retry(u: str, hdrs: Dict[str, str], b0: int, b1: int) -> Tuple[bytes, Optional[int]]:
        last_e: Optional[Exception] = None
        for att in range(4):
            if stop_event.is_set():
                raise RuntimeError("Предзагрузка аудио отменена")
            try:
                return _http_range_get(
                    u, hdrs, b0, b1,
                    timeout=15,
                    session=_get_sess() if att == 0 else None,
                    fresh_conn=(att > 0),
                    trust_env=trust_env,
                )
            except Exception as exc:
                last_e = exc
                if att < 3:
                    time.sleep(0.5 * (att + 1))
        assert last_e is not None
        raise last_e

    def _fetch_head(fmt: Dict[str, Any], parser_fn: Callable[[bytes], Any], max_cap: int = 8 * 1024 * 1024):
        hdrs = fmt.get("http_headers", {})
        buf, total_sz = _range_retry(fmt["url"], hdrs, 0, 524287)
        while True:
            try:
                return buf, total_sz or int(fmt.get("filesize") or 0), parser_fn(buf)
            except EOFError:
                cur_len = len(buf)
                if cur_len >= max_cap:
                    raise
                step = min(1024 * 1024, max_cap - cur_len)
                nxt_end = min(total_sz - 1, cur_len + step - 1) if total_sz else (cur_len + step - 1)
                if nxt_end < cur_len:
                    raise
                more, _ = _range_retry(fmt["url"], hdrs, cur_len, nxt_end)
                buf += more

    try:
        if stop_event.is_set():
            return
        work_dir.mkdir(parents=True, exist_ok=True)
        vf = af = None
        v_total = first_cluster = moov_end = 0
        v_cues: List[Tuple[float, int]] = []
        a_refs: List[Tuple[float, float, int, int]] = []
        a_head = b""
        has_js = bool(cfg.get("_js_runtime"))
        for c_arg in _vod_clients(cfg):
            if stop_event.is_set():
                return
            try:
                meta = get_ytdlp_metadata(cfg, url, c_arg, live_from_start=False, route_mode=eff_route)
                picked = _pick_compact_vod_formats(meta, max_height)
                if not picked:
                    continue
                cand_vf, cand_af = picked
                is_vr = "c=ANDROID_VR" in cand_vf.get("url", "")
                if has_js and is_vr and c_arg != "youtube:player_client=android_vr":
                    continue
                _, vt, (fc, vc) = _fetch_head(cand_vf, _parse_webm_cues)
                ah, at, (me, ar) = _fetch_head(cand_af, _parse_mp4_sidx)
                if not vt or not at:
                    continue
                vf, af = cand_vf, cand_af
                v_total, first_cluster, v_cues = vt, fc, vc
                a_head, moov_end, a_refs = ah, me, ar
                break
            except Exception:
                continue
        if vf is None or af is None or stop_event.is_set():
            return

        cache_dir = work_dir / "_vod_cache"
        v_dir = cache_dir / f"v_{vf['format_id']}"
        a_dir = cache_dir / f"a_{af['format_id']}"
        v_dir.mkdir(parents=True, exist_ok=True)
        a_dir.mkdir(parents=True, exist_ok=True)

        plan = _compute_vod_dash_slice_plan(
            vf, af, v_total, first_cluster, v_cues, a_refs, start_sec, end_sec, cache_dir, force=False,
        )
        if plan is None:
            return
        sig = plan["sig"]
        meta_marker = cache_dir / "range_meta.json"
        if meta_marker.exists():
            try:
                if json.loads(meta_marker.read_text(encoding="utf-8")) != sig:
                    shutil.rmtree(v_dir, ignore_errors=True)
                    shutil.rmtree(a_dir, ignore_errors=True)
                    (cache_dir / "_ledger.jsonl").unlink(missing_ok=True)
                    v_dir.mkdir(parents=True, exist_ok=True)
                    a_dir.mkdir(parents=True, exist_ok=True)
            except Exception:
                pass
        meta_marker.write_text(json.dumps(sig), encoding="utf-8")

        a_byte0, a_byte1, chunk_sz = plan["a_byte0"], plan["a_byte1"], plan["chunk_sz"]
        a_jobs: List[Tuple[str, int, int, int, Path]] = []
        idx = 0
        cur = a_byte0
        while cur <= a_byte1:
            nxt = min(a_byte1, cur + chunk_sz - 1)
            a_jobs.append(("a", idx, cur, nxt, a_dir / f"{idx:06d}.seg"))
            cur = nxt + 1
            idx += 1

        ledger = _ChunkLedger(cache_dir)
        a_fmt_id = str(af["format_id"])
        missing_a, _, _, _ = ledger.verify_and_partition(
            a_jobs,
            key_fn=lambda j: f"a_{a_fmt_id}_{j[1]:06d}",
            path_fn=lambda j: j[4],
            validator_fn=lambda d: not _looks_like_html(d),
            expected_size_fn=lambda j: j[3] - j[2] + 1,
            cleanup_dirs=[a_dir],
        )

        a_url = str(af["url"])
        a_hdrs = af.get("http_headers", {})
        if missing_a and not stop_event.is_set():
            print(f"[TailPreload] Предзагрузка {len(missing_a)} аудио-чанков следующей части...", flush=True)

            def _dl_a(j: Tuple[str, int, int, int, Path]) -> int:
                if stop_event.is_set():
                    return 0
                _, j_idx, b0, b1, out_p = j
                data, _ = _range_retry(a_url, a_hdrs, b0, b1)
                if _looks_like_html(data) or len(data) != (b1 - b0 + 1):
                    raise IOError(f"Поврежден preload аудио-чанк {j_idx}")
                tmp_p = out_p.with_suffix(".tmp")
                tmp_p.write_bytes(data)
                os.replace(tmp_p, out_p)
                ledger.record(f"a_{a_fmt_id}_{j_idx:06d}", data)
                return len(data)

            _run_pool_with_progress(
                pl_workers, missing_a, _dl_a, lambda *_args: None, stop_event=stop_event,
            )

        if stop_event.is_set():
            return

        predub_dir = work_dir / "upload_to_cloud"
        predub_dir.mkdir(parents=True, exist_ok=True)
        predub_a = predub_dir / "_predub_audio.m4a"
        _join_segment_files([j[4] for j in a_jobs], predub_a, prefix_bytes=a_head[:moov_end], unlink_each=False)

        v_start_t = plan["v_start_t"]
        a_start_t = plan["a_start_t"]
        delta_sync = v_start_t - a_start_t
        a_seek = max(0.0, delta_sync) if delta_sync >= -0.05 else 0.0
        a_delay = abs(delta_sync) if delta_sync < -0.05 else 0.0
        max_d = max(1.0, end_sec - v_start_t) if end_sec is not None else None
        sidx_eff_dur = _compute_sidx_effective_duration(plan["a_sel"], a_seek, a_delay, end_sec, v_start_t)

        mgr = _AudioPreDubManager(
            cfg,
            work_dir,
            chunk_sec,
            token=token,
            src_lang=src_lang,
            dst_lang=dst_lang,
            auto_upload=auto_upload,
            force_redub=force_redub,
            vot_semaphore=vot_semaphore,
        )
        handle.predub_mgr = mgr
        handle.sig = sig
        mgr.start_from_audio(predub_a, a_seek, a_delay, max_d, known_dur=sidx_eff_dur)
        handle.preload_ok = True
        print(f"[TailPreload] Аудио следующей части готово ({sidx_eff_dur:.1f}s) и запущено в фоне.", flush=True)
    except Exception as exc:
        if not stop_event.is_set():
            print(f"[TailPreload][Warn] Предзагрузка следующей части не удалась ({_trim_err(exc)})", flush=True)
    finally:
        if abort_coord is not None:
            abort_coord.unregister(_on_abort)
        stop_event.set()
        _close_sessions()
        handle.audio_dl_done.set()


def _try_download_vod_hls_range(
    cfg: Dict[str, Any],
    url: str,
    max_height: int,
    start_sec: float,
    end_sec: Optional[float],
    orig_mkv: Path,
    force: bool = False,
    progress_cb: Optional[Callable[[float, str], None]] = None,
    on_audio_ready: Optional[Callable[[Path, float, float, Optional[float]], None]] = None,
    workers: Optional[int] = None,
    route_mode: str = "auto",
    abort_coord: Optional[_AbortCoordinator] = None,
) -> bool:
    if end_sec is not None and end_sec <= start_sec:
        raise ValueError(f"Некорректный диапазон HLS: end ({end_sec:.1f}) <= start ({start_sec:.1f})")

    eff_route = _normalize_route_mode(route_mode if route_mode is not None else cfg.get("route_mode", "auto"))
    trust_env = (eff_route != "direct")
    urllib_opener = _make_urllib_opener(trust_env)

    cache_dir = orig_mkv.parent / "_hls_cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    lock = threading.Lock()
    refresh_exec_lock = threading.Lock()
    err_lock = threading.Lock()
    log_lock = threading.Lock()
    throttle_lock = threading.Lock()
    sess_lock = threading.Lock()
    tls = threading.local()
    all_sessions: List[Any] = []
    throttle_threads: List[threading.Thread] = []
    stop_event = threading.Event()
    bad_hosts: Dict[str, float] = {}
    recent_errs: deque[float] = deque()
    recent_403: deque[float] = deque()

    def _log_line(msg: str) -> None:
        with log_lock:
            print(msg, flush=True)

    workers = min(10, max(1, int(workers if workers is not None else cfg.get("workers", 8))))
    vod_clients = _vod_clients(cfg)
    tracker = _RollingSpeedTracker()
    ledger = _ChunkLedger(cache_dir)
    gate = _AdaptiveConcurrencyGate(workers, stop_event, log_fn=_log_line)

    def _on_global_abort() -> None:
        stop_event.set()
        gate.notify_abort()

    if abort_coord is not None:
        abort_coord.register(_on_global_abort)

    rate_guard = _RefreshRateGuard()

    def _get_sess(cur_gen: int):
        if requests is None:
            return None
        s = getattr(tls, "sess", None)
        if s is not None and getattr(tls, "gen", -1) != cur_gen:
            try:
                s.close()
            except Exception:
                pass
            s = None
        if s is None:
            s = _make_http_session(4, trust_env=trust_env)
            tls.sess = s
            tls.gen = cur_gen
            with sess_lock:
                all_sessions.append(s)
        return s

    def _reset_sess() -> None:
        s = getattr(tls, "sess", None)
        if s is not None:
            try:
                s.close()
            except Exception:
                pass
            tls.sess = None

    def dl_bytes(u: str, hdrs: Dict[str, str], out_p: Path, cur_gen: int = 0, fresh_conn: bool = False) -> bytes:
        tmp = out_p.with_suffix(".tmp")
        req_hdrs = dict(hdrs)
        if fresh_conn:
            req_hdrs["Connection"] = "close"
        if requests is not None:
            sess = _get_sess(cur_gen)
            with _closing_http(sess.get(u, headers=req_hdrs, timeout=(10, 20))) as resp:
                if resp.status_code not in (200, 206):
                    resp.raise_for_status()
                    raise IOError(f"HTTP {resp.status_code}")
                resp_hdrs = getattr(resp, "headers", None)
                ct = resp_hdrs.get("Content-Type", "") if resp_hdrs else ""
                data = resp.content
        else:
            req_hdrs["Connection"] = "close"
            with urllib_opener.open(urllib.request.Request(u, headers=req_hdrs), timeout=20) as resp:
                resp_hdrs = getattr(resp, "headers", None)
                ct = resp_hdrs.get("Content-Type", "") if resp_hdrs else ""
                data = resp.read()
        if len(data) < 200 or _looks_like_html(data, ct):
            raise IOError(f"Поврежден HLS-сегмент ({len(data)}B)")
        if not _content_length_valid(resp_hdrs, data):
            cl_v = resp_hdrs.get("Content-Length") if resp_hdrs else "?"
            raise IOError(f"Неполное чтение HLS-сегмента {len(data)} != {cl_v}")
        try:
            tmp.write_bytes(data)
            os.replace(tmp, out_p)
        except OSError as disk_exc:
            if _is_fatal_disk_oserror(disk_exc):
                stop_event.set()
            raise
        return data

    def _dl_map_with_retry(u: str, hdrs: Dict[str, str], out_p: Path) -> None:
        last_e: Optional[Exception] = None
        for att in range(5):
            try:
                dl_bytes(u, hdrs, out_p, fresh_conn=(att > 0))
                return
            except Exception as exc:
                if _is_fatal_disk_oserror(exc):
                    raise
                last_e = exc
                _reset_sess()
                if att < 4:
                    time.sleep(min(4.0, 0.8 * (1.5 ** att)) * random.uniform(0.85, 1.15))
        assert last_e is not None
        raise last_e

    def _close_all_hls_sessions() -> None:
        with sess_lock:
            for s in all_sessions:
                try:
                    s.close()
                except Exception:
                    pass
            all_sessions.clear()

    vf: Optional[Dict[str, Any]] = None
    af: Optional[Dict[str, Any]] = None
    v_map: Optional[str] = None
    a_map: Optional[str] = None
    v_all: List[Tuple[int, float, float, str]] = []
    a_all: List[Tuple[int, float, float, str]] = []
    v_slice: List[Tuple[int, float, float, str]] = []
    a_slice: List[Tuple[int, float, float, str]] = []
    v_start = 0.0
    a_start = 0.0
    v_fmt_id = ""
    a_fmt_id = ""
    init_hls_host = ""
    v_dir = cache_dir
    a_dir = cache_dir
    active_client_idx = 0
    last_hls_err: Optional[Exception] = None

    try:
        for c_idx, client_arg in enumerate(vod_clients):
            for cache_attempt in range(2):
                was_cached = _meta_cache_has(cfg, url, client_arg, False, route_mode=eff_route)
                try:
                    meta = get_ytdlp_metadata(cfg, url, client_arg, live_from_start=False, route_mode=eff_route)
                    picked = _pick_hls_vod_formats(meta, max_height)
                    if not picked:
                        break
                    cand_vf, cand_af = picked
                    cand_v_map, cand_v_all = _parse_hls_playlist(cand_vf["url"], cand_vf.get("http_headers", {}), trust_env=trust_env)
                    cand_a_map, cand_a_all = _parse_hls_playlist(cand_af["url"], cand_af.get("http_headers", {}), trust_env=trust_env)
                    if not cand_v_all or not cand_a_all:
                        break
                    cand_v_slice = [s for s in cand_v_all if s[1] + s[2] > start_sec and (end_sec is None or s[1] < end_sec + 1.0)]
                    if not cand_v_slice:
                        break
                    cand_v_start = cand_v_slice[0][1]
                    cand_a_slice = [
                        s for s in cand_a_all
                        if s[1] + s[2] > max(0.0, cand_v_start - 1.5) and (end_sec is None or s[1] < end_sec + 2.0)
                    ]
                    if not cand_a_slice:
                        break
                    cand_a_start = cand_a_slice[0][1]
                    cand_v_fmt = str(cand_vf["format_id"])
                    cand_a_fmt = str(cand_af["format_id"])
                    cand_v_dir = cache_dir / f"v_{cand_v_fmt}"
                    cand_a_dir = cache_dir / f"a_{cand_a_fmt}"
                    if force:
                        shutil.rmtree(cand_v_dir, ignore_errors=True)
                        shutil.rmtree(cand_a_dir, ignore_errors=True)
                        (cache_dir / "_ledger.jsonl").unlink(missing_ok=True)
                    cand_v_dir.mkdir(parents=True, exist_ok=True)
                    cand_a_dir.mkdir(parents=True, exist_ok=True)

                    meta_marker = cache_dir / "range_meta.json"
                    sig = {
                        "vf": cand_v_fmt,
                        "af": cand_a_fmt,
                        "vs": [cand_v_slice[0][0], cand_v_slice[-1][0]],
                        "as": [cand_a_slice[0][0], cand_a_slice[-1][0]],
                    }
                    if meta_marker.exists():
                        try:
                            if json.loads(meta_marker.read_text(encoding="utf-8")) != sig:
                                shutil.rmtree(cand_v_dir, ignore_errors=True)
                                shutil.rmtree(cand_a_dir, ignore_errors=True)
                                (cache_dir / "_ledger.jsonl").unlink(missing_ok=True)
                                cand_v_dir.mkdir(parents=True, exist_ok=True)
                                cand_a_dir.mkdir(parents=True, exist_ok=True)
                        except Exception:
                            pass
                    meta_marker.write_text(json.dumps(sig), encoding="utf-8")

                    if cand_v_map and not (cand_v_dir / "map.mp4").exists():
                        _dl_map_with_retry(cand_v_map, cand_vf.get("http_headers", {}), cand_v_dir / "map.mp4")
                    if cand_a_map and not (cand_a_dir / "map.mp4").exists():
                        _dl_map_with_retry(cand_a_map, cand_af.get("http_headers", {}), cand_a_dir / "map.mp4")

                    vf, af = cand_vf, cand_af
                    v_map, v_all = cand_v_map, cand_v_all
                    a_map, a_all = cand_a_map, cand_a_all
                    v_slice, a_slice = cand_v_slice, cand_a_slice
                    v_start, a_start = cand_v_start, cand_a_start
                    v_fmt_id, a_fmt_id = cand_v_fmt, cand_a_fmt
                    v_dir, a_dir = cand_v_dir, cand_a_dir
                    init_hls_host = _url_host(cand_v_slice[0][3]) or _url_host(cand_vf["url"])
                    active_client_idx = c_idx
                    break
                except YtDlpAuthError:
                    raise
                except Exception as exc:
                    _reset_sess()
                    err_s = str(exc)
                    if was_cached and cache_attempt == 0 and ("403" in err_s or "410" in err_s):
                        _invalidate_meta_cache(url, client_arg, route_mode=eff_route)
                        continue
                    last_hls_err = exc
                    _log_line(
                        f"[Warn] HLS через клиент '{client_arg or 'default'}' не ответил ({_trim_err(exc)}), "
                        "пробую другой узел/клиент..."
                    )
                    break
            if vf is not None and af is not None:
                break
    except Exception:
        _close_all_hls_sessions()
        raise

    if vf is None or af is None:
        _close_all_hls_sessions()
        if last_hls_err is not None:
            raise last_hls_err
        return False

    state: Dict[str, Any] = {
        "v_segs": {s[0]: s[3] for s in v_all},
        "a_segs": {s[0]: s[3] for s in a_all},
        "v_hdrs": vf.get("http_headers", {}),
        "a_hdrs": af.get("http_headers", {}),
        "v_url": vf["url"],
        "v_map": v_map or "",
        "a_map": a_map or "",
        "exit_ip": _url_ip(v_slice[0][3] or vf["url"]),
        "client_idx": active_client_idx,
        "last_refresh": 0.0,
        "gen": 0,
        "refreshing": False,
        "prev_good": None,
    }

    def _apply_hls(
        nva,
        naa,
        nvf,
        naf,
        c_idx: int,
        client_arg: str,
        reason: str,
        suffix: str = "",
        save_prev: bool = True,
        nv_map_u: Optional[str] = None,
        na_map_u: Optional[str] = None,
    ) -> None:
        nv_map = {s[0]: s[3] for s in nva}
        na_map = {s[0]: s[3] for s in naa}
        probe_u = nv_map.get(v_slice[0][0]) or (nva[0][3] if nva else nvf["url"])
        new_host = _url_host(probe_u)
        old_probe_u = state["v_segs"].get(v_slice[0][0]) or state["v_url"]
        _update_prev_good(
            state,
            {
                "v_segs": state["v_segs"],
                "a_segs": state["a_segs"],
                "v_hdrs": state["v_hdrs"],
                "a_hdrs": state["a_hdrs"],
                "v_url": state["v_url"],
                "v_map": state["v_map"],
                "a_map": state["a_map"],
                "client_idx": state["client_idx"],
            },
            _url_host(old_probe_u),
            new_host,
            (state["v_url"] != nvf["url"]) or (old_probe_u != probe_u),
            tracker.last_speed,
            reason,
            save_prev,
        )
        state["v_segs"] = nv_map
        state["a_segs"] = na_map
        state["v_hdrs"] = nvf.get("http_headers", {})
        state["a_hdrs"] = naf.get("http_headers", {})
        state["v_url"] = nvf["url"]
        if nv_map_u:
            state["v_map"] = nv_map_u
        if na_map_u:
            state["a_map"] = na_map_u
        state["exit_ip"] = _url_ip(probe_u) or _url_ip(nvf["url"]) or state["exit_ip"]
        state["client_idx"] = c_idx
        state["gen"] += 1
        state["last_refresh"] = time.time()
        with err_lock:
            recent_errs.clear()
            recent_403.clear()
        _log_line(f"[Refresh OK] HLS узел {new_host or 'unknown'} через клиент '{client_arg or 'default'}' ({reason}){suffix}")

    def refresh_hls(reason: str = "error", bad_host: str = "", force: bool = False) -> None:
        if stop_event.is_set():
            with throttle_lock:
                state["refreshing"] = False
            return
        with refresh_exec_lock:
            try:
                with lock:
                    if rate_guard.antibot_tripped:
                        if force:
                            stop_event.set()
                        return
                    now_ts = time.time()
                    cooldown = rate_guard.cooldown_for(force)
                    if stop_event.is_set() or (now_ts - state["last_refresh"] < cooldown):
                        return
                    can_ref, log_lim = rate_guard.can_start_refresh(now_ts)
                    if not can_ref:
                        if log_lim:
                            _log_line(
                                f"[AntiBan] Лимит обновлений yt-dlp ({rate_guard.max_calls}/10мин) достигнут - "
                                "пауза, работаем на текущих ссылках"
                            )
                        state["last_refresh"] = now_ts
                        return
                    with throttle_lock:
                        state["refreshing"] = True
                    for h_k in [h for h, exp in bad_hosts.items() if exp <= now_ts]:
                        bad_hosts.pop(h_k, None)
                    if bad_host:
                        bad_hosts[bad_host] = now_ts + 180.0
                    local_bad_hosts = set(bad_hosts.keys())
                    cur_cidx = state["client_idx"]
                    cur_exit_ip = state["exit_ip"]
                _log_line(f"[Refresh] Обновление HLS-плейлистов ({reason})...")
                n_clients = len(vod_clients)
                max_steps = rate_guard.max_clients_this_refresh(force, n_clients)
                offline_streak = 0
                ip_switched = False
                new_exit_ip = cur_exit_ip
                local_bad_host = bad_host
                same_host_cand = None
                for step in range(1, max_steps + 1):
                    if stop_event.is_set():
                        return
                    if not rate_guard.allow_ytdlp_call():
                        if rate_guard.claim_limit_log():
                            _log_line(
                                f"[AntiBan] Лимит обновлений yt-dlp ({rate_guard.max_calls}/10мин) достигнут - "
                                "пауза, работаем на текущих ссылках"
                            )
                        break
                    c_idx = (cur_cidx + step) % n_clients
                    client_arg = vod_clients[c_idx]
                    try:
                        _invalidate_meta_cache(url, client_arg, route_mode=eff_route)
                        nm = get_ytdlp_metadata(cfg, url, client_arg, live_from_start=False, route_mode=eff_route)
                        offline_streak = 0
                        by_id = {str(f.get("format_id")): f for f in nm.get("formats", [])}
                        nvf, naf = by_id.get(str(vf["format_id"])), by_id.get(str(af["format_id"]))
                        if nvf and naf:
                            nv_map_u, nva = _parse_hls_playlist(nvf["url"], nvf.get("http_headers", {}), trust_env=trust_env)
                            na_map_u, naa = _parse_hls_playlist(naf["url"], naf.get("http_headers", {}), trust_env=trust_env)
                            if (not nva) or (not naa):
                                continue
                            nv_probe = nva[0][3]
                            for s in nva:
                                if s[0] == v_slice[0][0]:
                                    nv_probe = s[3]
                                    break
                            cand_host = _url_host(nv_probe)
                            cand_ip = _url_ip(nv_probe) or _url_ip(nvf["url"])
                            if cand_ip and new_exit_ip and cand_ip != new_exit_ip:
                                _log_line(
                                    f"[Net] Смена выходного IP прокси: {new_exit_ip} -> {cand_ip} "
                                    "(сброс черного списка узлов)"
                                )
                                new_exit_ip = cand_ip
                                local_bad_hosts.clear()
                                local_bad_host = ""
                                ip_switched = True
                                same_host_cand = None
                                with lock:
                                    bad_hosts.clear()
                                    state["exit_ip"] = cand_ip
                                    state["prev_good"] = None
                                tracker.reset_for_network_change()
                                gate.on_network_switch()
                            if cand_host not in local_bad_hosts and (not local_bad_host or cand_host != local_bad_host):
                                with lock:
                                    _apply_hls(nva, naa, nvf, naf, c_idx, client_arg, reason, save_prev=(not ip_switched), nv_map_u=nv_map_u, na_map_u=na_map_u)
                                rate_guard.note_success_new_node()
                                return
                            if same_host_cand is None:
                                same_host_cand = (nva, naa, nvf, naf, c_idx, client_arg, nv_map_u, na_map_u)
                    except YtDlpAuthError as auth_exc:
                        rate_guard.trip_antibot(str(auth_exc))
                        if force:
                            stop_event.set()
                            _log_line(f"[AntiBan] {auth_exc}")
                        else:
                            _log_line(
                                "[AntiBan] yt-dlp получил ограничение (Sign in / 429) при фоновом обновлении - "
                                "запросы yt-dlp отключены, докачиваем на текущих рабочих ссылках."
                            )
                        with lock:
                            state["last_refresh"] = time.time()
                        return
                    except Exception as exc:
                        cat, _ = _classify_ytdlp_error(exc)
                        _log_line(f"[Warn] Ошибка обновления HLS URL ({client_arg or 'default'}): {_trim_err(exc)}")
                        if cat == "offline":
                            offline_streak += 1
                            if offline_streak >= 2:
                                _log_line("[Net] Сеть недоступна - останавливаю перебор клиентов (антибан-защита)")
                                break
                        else:
                            offline_streak = 0
                if same_host_cand is not None:
                    nva_s, naa_s, nvf_s, naf_s, c_idx_s, c_arg_s, nvm_s, nam_s = same_host_cand
                    with lock:
                        _apply_hls(nva_s, naa_s, nvf_s, naf_s, c_idx_s, c_arg_s, reason, suffix=" [тот же узел]", save_prev=(not ip_switched), nv_map_u=nvm_s, na_map_u=nam_s)
                    rate_guard.note_empty_or_failed()
                    return
                rate_guard.note_empty_or_failed()
                with lock:
                    state["last_refresh"] = time.time()
            finally:
                with throttle_lock:
                    state["refreshing"] = False

    def fetch_seg(kind: str, seg_idx: int, out_p: Path) -> int:
        if stop_event.is_set():
            return 0
        fmt_id = v_fmt_id if kind == "v" else a_fmt_id
        seg_key = f"{kind}_{fmt_id}_{seg_idx:06d}"
        legacy_key = f"{kind}_{seg_idx:06d}"
        if out_p.exists() and out_p.stat().st_size >= 200:
            existing_bytes = out_p.read_bytes()
            if len(existing_bytes) >= 200 and not _looks_like_html(existing_bytes):
                rec = ledger.get(seg_key) or ledger.get(legacy_key)
                actual_sha = hashlib.sha256(existing_bytes).hexdigest()
                if rec is None:
                    ledger.record_precomputed(seg_key, len(existing_bytes), actual_sha)
                    return len(existing_bytes)
                if rec[0] == len(existing_bytes) and rec[1] == actual_sha:
                    return len(existing_bytes)
        last_err: Optional[Exception] = None
        att = 0
        max_attempts = 24
        stale_retries = 0
        max_stale_retries = 12
        while att < max_attempts:
            if stop_event.is_set():
                return 0
            cur_host = ""
            try:
                with lock:
                    my_gen = state["gen"]
                    seg_map = state["v_segs"] if kind == "v" else state["a_segs"]
                    u = seg_map.get(seg_idx)
                    hdrs = state["v_hdrs"] if kind == "v" else state["a_hdrs"]
                if not u:
                    raise KeyError(f"HLS сегмент {kind} seg={seg_idx} отсутствует в обновленном плейлисте")
                cur_host = _url_host(u)
                with gate.slot():
                    if stop_event.is_set():
                        return 0
                    data = dl_bytes(u, hdrs, out_p, cur_gen=my_gen)
                if stop_event.is_set():
                    return 0
                ledger.record(seg_key, data)
                tracker.record_bytes(len(data))
                gate.on_success()
                rate_guard.note_chunk_ok()
                return len(data)
            except Exception as exc:
                if _is_fatal_disk_oserror(exc):
                    raise
                last_err = exc
                is_503 = _is_http_503(exc)
                gate.on_error(severe=(not is_503), cur_speed=tracker.last_speed, is_503=is_503)
                _reset_sess()
                if stop_event.is_set():
                    return 0
                if state["gen"] != my_gen and stale_retries < max_stale_retries:
                    stale_retries += 1
                    if stop_event.wait(0.15):
                        return 0
                    continue
                is_403 = _is_http_403(exc)
                err_now = time.time()
                with err_lock:
                    if not (is_503 and att < 4):
                        recent_errs.append(err_now)
                        while recent_errs and (err_now - recent_errs[0]) > 15.0:
                            recent_errs.popleft()
                    burst_cnt = len(recent_errs)
                    if is_403:
                        recent_403.append(err_now)
                        while recent_403 and (err_now - recent_403[0]) > 5.0:
                            recent_403.popleft()
                        burst_403 = len(recent_403)
                    else:
                        burst_403 = 0
                if att in (3, 8, 15, 21):
                    _log_line(f"[Warn] Повтор HLS {kind} seg={seg_idx}: {_trim_err(exc)}")
                with lock:
                    active_u = (state["v_segs"] if kind == "v" else state["a_segs"]).get(seg_idx, "")
                active_host = _url_host(active_u)
                bad_h = cur_host if (cur_host and cur_host == active_host) else ""
                is_timeout = isinstance(exc, TimeoutError) or ("timed out" in str(exc).lower())
                if is_403 and (att >= 1 or burst_403 >= 2):
                    refresh_hls(reason="смена IP / HTTP 403", bad_host=bad_h, force=True)
                elif (not is_503 and burst_cnt >= 4) or (is_503 and att >= 4 and burst_cnt >= 4):
                    refresh_hls(reason=f"серия ошибок ({burst_cnt}/15с)", bad_host=bad_h, force=False)
                elif (is_503 and att >= 4) or ((not is_503) and (_is_refreshable_http_err(exc) or is_timeout) and att >= 2) or (att in (5, 11, 17)):
                    refresh_hls(reason=f"повтор #{att}", bad_host=bad_h, force=False)
                base_delay = 0.7 if is_503 else 0.4
                max_delay = 6.0 if is_503 else 5.0
                delay = min(max_delay, base_delay * (1.45 ** min(att, 8))) * random.uniform(0.8, 1.25)
                if stop_event.wait(delay):
                    return 0
                att += 1
        err_note = _trim_err(last_err) if last_err else "unknown"
        raise RuntimeError(f"Сбой HLS {kind} seg={seg_idx}: {err_note}")

    jobs = [("a", s[0], a_dir / f"{s[0]:06d}.seg") for s in a_slice] + [("v", s[0], v_dir / f"{s[0]:06d}.seg") for s in v_slice]
    total_jobs = len(jobs)

    def _hls_job_key(j: Tuple[str, int, Path]) -> str:
        fid = v_fmt_id if j[0] == "v" else a_fmt_id
        nk = f"{j[0]}_{fid}_{j[1]:06d}"
        if ledger.get(nk) is not None:
            return nk
        lk = f"{j[0]}_{j[1]:06d}"
        return lk if ledger.get(lk) is not None else nk

    missing_jobs, verified_cnt, verified_bytes, corrupted_cnt = ledger.verify_and_partition(
        jobs,
        key_fn=_hls_job_key,
        path_fn=lambda j: j[2],
        validator_fn=lambda d: len(d) >= 200 and not _looks_like_html(d),
        cleanup_dirs=[v_dir, a_dir],
        log_fn=_log_line,
    )
    if verified_cnt > 0 or corrupted_cnt > 0:
        _log_line(
            f"[Resume] Кэш проверен (SHA-256): {verified_cnt}/{total_jobs} блоков OK "
            f"({verified_bytes / (1024 * 1024):.1f} МБ), повреждено {corrupted_cnt}, к докачке {len(missing_jobs)}"
        )

    last_emit = 0.0
    last_log_t = 0.0
    phase_done_base = 0
    phase_bytes_base = 0
    _log_line(f"[VOD HLS] Старт загрузки {total_jobs} сегм. (Keep-Alive, потоков={workers}, узел={init_hls_host or 'unknown'})...")

    def _on_hls_seg(done: int, n_missing: int, total_b: int, t0: float) -> None:
        nonlocal last_emit, last_log_t
        now = time.time()
        done_total = verified_cnt + phase_done_base + done
        bytes_total = verified_bytes + phase_bytes_base + total_b
        need_log = ((phase_done_base + done) == 1) or (done_total % 25 == 0) or ((now - last_log_t) >= 10.0) or (done_total == total_jobs)
        if (now - last_emit >= 0.8) or need_log:
            last_emit = now
            spd, _, _, cur_t0 = tracker.sample(now)
            gate.evaluate_speed(spd, now)
            if done_total < total_jobs:
                _maybe_rollback_speed(state, lock, gate, now, spd, _log_line)
            mb = bytes_total / (1024 * 1024)
            avg_seg_b = max(1.0, bytes_total / max(1, done_total))
            rem_mb = ((total_jobs - done_total) * avg_seg_b) / (1024 * 1024)
            eta = int(rem_mb / spd) if spd > 0.05 else 0
            if tracker.check_throttle(now, done_total, total_jobs, workers, state["gen"], state["last_refresh"], state["refreshing"], spd, cur_t0):
                should_spawn = False
                with throttle_lock:
                    if not state["refreshing"] and (not rate_guard.antibot_tripped) and (now - max(tracker.start_t, state["last_refresh"])) >= 60.0:
                        state["refreshing"] = True
                        should_spawn = True
                if should_spawn:
                    cur_v_host = _url_host(state["v_segs"].get(v_slice[0][0]) or state.get("v_url", ""))
                    reason = f"низкая скорость {spd:.2f} МБ/с"
                    try:
                        th = threading.Thread(
                            target=refresh_hls,
                            kwargs={"reason": reason, "bad_host": cur_v_host, "force": False},
                            daemon=True,
                        )
                        throttle_threads.append(th)
                        th.start()
                    except Exception:
                        with throttle_lock:
                            state["refreshing"] = False
            pct = 100.0 * done_total / total_jobs
            detail = f"{done_total}/{total_jobs} HLS-сегм. | {mb:.1f} МБ | {spd:.2f} МБ/с | ETA ~{eta}с"
            if progress_cb:
                progress_cb(pct, detail)
            if need_log:
                last_log_t = now
                _log_line(f"  [Progress] {pct:.1f}% | {detail}")

    try:
        if not missing_jobs:
            detail_done = f"{total_jobs}/{total_jobs} HLS-сегм. | {verified_bytes / (1024 * 1024):.1f} МБ | 0.00 МБ/с | ETA ~0с"
            if progress_cb:
                progress_cb(100.0, detail_done)
            _log_line(f"  [Progress] 100.0% | {detail_done}")
        else:
            v_missing = [j for j in missing_jobs if j[0] == "v"]
            a_missing = [j for j in missing_jobs if j[0] == "a"]
            if on_audio_ready is not None and v_missing:
                if a_missing:
                    _run_pool_with_progress(workers, a_missing, lambda j: fetch_seg(j[0], j[1], j[2]), _on_hls_seg, stop_event=stop_event)
                    if stop_event.is_set() and rate_guard.antibot_tripped:
                        raise YtDlpAuthError(rate_guard.antibot_reason)
                if not stop_event.is_set():
                    phase_done_base = len(a_missing)
                    phase_bytes_base = sum(j[2].stat().st_size for j in a_missing if j[2].exists())
                    try:
                        predub_dir = orig_mkv.parent / "upload_to_cloud"
                        predub_dir.mkdir(parents=True, exist_ok=True)
                        predub_a = predub_dir / "_predub_audio.mp4"
                        a_mp = a_dir / "map.mp4"
                        a_prefix = a_mp.read_bytes() if a_mp.exists() else b""
                        a_seg_all = [a_dir / f"{s[0]:06d}.seg" for s in a_slice]
                        _join_segment_files(a_seg_all, predub_a, prefix_bytes=a_prefix, unlink_each=False)
                        delta_sync = v_start - a_start
                        a_seek = max(0.0, delta_sync) if delta_sync >= -0.05 else 0.0
                        a_delay = abs(delta_sync) if delta_sync < -0.05 else 0.0
                        max_d = max(1.0, end_sec - v_start) if end_sec is not None else None
                        on_audio_ready(predub_a, a_seek, a_delay, max_d)
                    except Exception as pd_exc:
                        _log_line(f"[PreDub][Warn] Не удалось запустить предперевод HLS аудио ({pd_exc})")
                _run_pool_with_progress(workers, v_missing, lambda j: fetch_seg(j[0], j[1], j[2]), _on_hls_seg, stop_event=stop_event)
                if stop_event.is_set() and rate_guard.antibot_tripped:
                    raise YtDlpAuthError(rate_guard.antibot_reason)
            else:
                _run_pool_with_progress(workers, missing_jobs, lambda j: fetch_seg(j[0], j[1], j[2]), _on_hls_seg, stop_event=stop_event)
                if stop_event.is_set() and rate_guard.antibot_tripped:
                    raise YtDlpAuthError(rate_guard.antibot_reason)
    except Exception:
        stop_event.set()
        raise
    finally:
        if abort_coord is not None:
            abort_coord.unregister(_on_global_abort)
        stop_event.set()
        gate.notify_abort()
        for th in throttle_threads:
            if th.is_alive():
                th.join(timeout=2.0)
        with sess_lock:
            for s in all_sessions:
                try:
                    s.close()
                except Exception:
                    pass
            all_sessions.clear()

    v_raw = cache_dir / "v_joined.mp4"
    a_raw = cache_dir / "a_joined.mp4"
    for src_dir, seg_list, raw_out in [(v_dir, v_slice, v_raw), (a_dir, a_slice, a_raw)]:
        mp = src_dir / "map.mp4"
        prefix = mp.read_bytes() if mp.exists() else b""
        seg_paths = [src_dir / f"{s[0]:06d}.seg" for s in seg_list]
        _join_segment_files(seg_paths, raw_out, prefix_bytes=prefix, unlink_each=True)
        shutil.rmtree(src_dir, ignore_errors=True)

    dur = _mux_synced_av_to_orig(cfg, v_raw, a_raw, orig_mkv, v_start, a_start, start_sec, end_sec)
    print(f"[Mux] Проверен {orig_mkv.name}: {dur:.2f}s ({dur / 3600:.2f}ч)", flush=True)
    shutil.rmtree(cache_dir, ignore_errors=True)
    return True


def download_vod_to_orig(
    cfg: Dict[str, Any],
    url: str,
    max_height: int,
    start_sec: float,
    end_sec: Optional[float],
    orig_mkv: Path,
    force: bool = False,
    progress_cb: Optional[Callable[[float, str], None]] = None,
    on_audio_ready: Optional[Callable[..., None]] = None,
    workers: Optional[int] = None,
    allow_ramp_up: bool = True,
    route_mode: str = "auto",
    direct_raw_mode: bool = False,
    nvme_heavy_lock: Optional[threading.Lock] = None,
    abort_coord: Optional[_AbortCoordinator] = None,
    adopted_predub_mgr: Optional["_AudioPreDubManager"] = None,
    preloaded_sig: Optional[Dict[str, Any]] = None,
    on_preload_mismatch_factory: Optional[Callable[[], Optional[Callable[..., None]]]] = None,
    on_video_progress_tail: Optional[Callable[[float], None]] = None,
) -> None:
    if end_sec is not None and end_sec <= start_sec:
        raise ValueError(f"Некорректный диапазон VOD: end ({end_sec:.1f}) <= start ({start_sec:.1f})")
    need_trim = (start_sec > 0.5) or (end_sec is not None)
    eff_route = _normalize_route_mode(route_mode if route_mode is not None else cfg.get("route_mode", "auto"))
    try:
        if _try_download_vod_dash_range(
            cfg, url, max_height, start_sec, end_sec, orig_mkv,
            force=force, progress_cb=progress_cb, on_audio_ready=on_audio_ready,
            workers=workers, allow_ramp_up=allow_ramp_up, route_mode=eff_route,
            direct_raw_mode=direct_raw_mode, nvme_heavy_lock=nvme_heavy_lock,
            abort_coord=abort_coord, adopted_predub_mgr=adopted_predub_mgr,
            preloaded_sig=preloaded_sig,
            on_preload_mismatch_factory=on_preload_mismatch_factory,
            on_video_progress_tail=on_video_progress_tail,
        ):
            return
    except YtDlpAuthError:
        raise
    except Exception as exc:
        print(f"[Warn] Компактный DASH VOD не удался ({_trim_err(exc)}), пробую HLS...", flush=True)

    hls_on_audio_ready = on_audio_ready
    if adopted_predub_mgr is not None:
        adopted_predub_mgr.cancel()
        adopted_predub_mgr.wait_complete()
        if on_preload_mismatch_factory is not None:
            hls_on_audio_ready = on_preload_mismatch_factory()

    try:
        if _try_download_vod_hls_range(
            cfg, url, max_height, start_sec, end_sec, orig_mkv,
            force=force, progress_cb=progress_cb, on_audio_ready=hls_on_audio_ready,
            workers=workers, route_mode=eff_route, abort_coord=abort_coord,
        ):
            return
    except YtDlpAuthError:
        raise
    except Exception as exc:
        print(f"[Warn] Частичный HLS VOD не удался ({_trim_err(exc)}), переключаюсь на yt-dlp...", flush=True)

    # Prefer VP9/H264 over AV1 for faster local decode/seeking, fallback cleanly
    fmt_sel = (
        f"bv*[height<={max_height}][vcodec^=vp9]+ba/"
        f"bv*[height<={max_height}][vcodec^=avc]+ba/"
        f"bv*[height<={max_height}]+ba/b[height<={max_height}]/bv*+ba/b"
    )
    temp_full = orig_mkv.parent / "_temp_full.mkv"
    out_target = temp_full if need_trim else orig_mkv

    global _PREFER_TV_PLAYER_JS
    require_tools(cfg, ["yt_dlp", "ffmpeg"])
    yt_cmd = list(cfg.get("_yt_dlp_cmd") or ([cfg["yt_dlp"]] if cfg.get("yt_dlp") else []))
    cookie_args = _yt_cookies_args(cfg)
    fb_client = "youtube:player_client=tv_samsung" if cookie_args else "youtube:player_client=web_embedded"
    with _META_CACHE_LOCK:
        prefer_tv = _PREFER_TV_PLAYER_JS
    ytdlp_clients = ["", fb_client]
    if prefer_tv:
        ytdlp_clients = [_with_player_js_variant(c, "tv") for c in ytdlp_clients]
    dl_re = re.compile(r"\[download\]\s+(\d+(?:\.\d+)?)%\s+of\s+([^\s]+)(?:\s+at\s+([^\s]+))?(?:\s+ETA\s+([^\s]+))?")

    tv_fallback_added = False
    att_idx = 0
    while att_idx < len(ytdlp_clients):
        yt_client = ytdlp_clients[att_idx]
        cmd = [
            *yt_cmd,
            "--newline",
            "--no-warnings",
            "-c",
            "--http-chunk-size",
            "256K",
            "--retries",
            "25",
            "--fragment-retries",
            "25",
            "--retry-sleep",
            "http:exp=1:10",
            "--retry-sleep",
            "fragment:exp=1:10",
            "--socket-timeout",
            "15",
        ]
        if eff_route == "direct":
            cmd.extend(["--proxy", ""])
        if yt_client:
            cmd.extend(["--extractor-args", yt_client])
        if cfg.get("_js_runtime"):
            cmd.extend(["--js-runtimes", cfg["_js_runtime"], "--remote-components", "ejs:github"])
        if cfg.get("ffmpeg"):
            cmd.extend(["--ffmpeg-location", str(Path(cfg["ffmpeg"]).parent)])
        if cookie_args:
            cmd.extend(cookie_args)
        cmd.extend([
            "-f",
            fmt_sel,
            "--merge-output-format",
            "mkv",
            "-o",
            str(out_target),
            "--",
            url,
        ])
        if att_idx == 0:
            print(f"[VOD] Загрузка <= {max_height}p через yt-dlp...", flush=True)
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            creationflags=no_window_flags(),
        )
        assert proc.stdout is not None
        last_emit = 0.0
        err_lines: deque[str] = deque(maxlen=12)
        try:
            for raw in proc.stdout:
                line = raw.rstrip("\r\n")
                m = dl_re.search(line)
                if m:
                    pct = float(m.group(1))
                    total_s = m.group(2)
                    spd = m.group(3) or "?"
                    eta = m.group(4) or "?"
                    now = time.time()
                    if now - last_emit >= 0.8 or pct >= 99.9:
                        last_emit = now
                        if progress_cb:
                            progress_cb(pct, f"{pct:.1f}% из {total_s} | {spd} | ETA {eta}")
                    continue
                if line.strip():
                    err_lines.append(line.strip())
                    print(line, flush=True)
            rc = proc.wait()
        finally:
            try:
                proc.stdout.close()
            except Exception:
                pass
            if proc.poll() is None:
                proc.kill()
                proc.wait()
        if rc == 0:
            break
        err_text = "\n".join(err_lines)
        cat, msg = _classify_ytdlp_error(RuntimeError(err_text), has_cookies=bool(_yt_cookies_args(cfg)))
        if cat in ("antibot", "cookie_err"):
            raise YtDlpAuthError(msg)
        if cat == "format_err" and (not tv_fallback_added) and ("player_js_variant=" not in yt_client):
            tv_client = _with_player_js_variant(yt_client, "tv")
            if tv_client != yt_client:
                with _META_CACHE_LOCK:
                    _PREFER_TV_PLAYER_JS = True
                tv_fallback_added = True
                ytdlp_clients.insert(att_idx + 1, tv_client)
        if att_idx + 1 < len(ytdlp_clients):
            print(
                f"[Warn] yt-dlp на клиенте '{yt_client or 'default'}' завершился с кодом {rc}, "
                f"пробую резервный клиент '{ytdlp_clients[att_idx + 1]}'...",
                flush=True,
            )
            att_idx += 1
            continue
        raise RuntimeError(f"yt-dlp завершился с кодом {rc}: {msg}")

    if need_trim:
        print(f"[Trim] Вырезка отрезка {fmt_hms(start_sec, ':')} - {fmt_hms(end_sec, ':') if end_sec else 'конец'} без перекодирования...", flush=True)
        tmp_orig = _temp_output_path(orig_mkv)
        try:
            ff_cmd = [cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "warning"]
            if start_sec > 0.5:
                ff_cmd.extend(["-ss", f"{start_sec:.3f}"])
            ff_cmd.extend(["-i", str(temp_full)])
            if end_sec is not None:
                dur_cut = max(1.0, end_sec - start_sec)
                ff_cmd.extend(["-t", f"{dur_cut:.3f}"])
            ff_cmd.extend(["-c", "copy", "-avoid_negative_ts", "make_zero", str(tmp_orig)])
            run_cmd(ff_cmd, timeout=7200.0)
            dur = _probe_media_valid(cfg, tmp_orig, min_streams=2)
            if dur <= 1.0:
                raise RuntimeError(f"Некорректная длительность вырезанного {orig_mkv.name}: {dur}")
            os.replace(tmp_orig, orig_mkv)
            temp_full.unlink(missing_ok=True)
        finally:
            if tmp_orig.exists():
                tmp_orig.unlink(missing_ok=True)
    else:
        if _probe_media_valid(cfg, orig_mkv, min_streams=2) <= 1.0:
            raise RuntimeError(f"Загруженный файл {orig_mkv.name} поврежден или не содержит аудио/видео")


class _AudioPreDubManager:
    """Slice, upload, and pre-translate audio in parallel while the main video stream downloads."""

    def __init__(
        self,
        cfg: Dict[str, Any],
        work_dir: Path,
        chunk_sec: int,
        token: str,
        src_lang: str,
        dst_lang: str,
        auto_upload: bool,
        force_redub: bool = False,
        log_fn: Optional[Callable[[str], None]] = None,
        vot_semaphore: Optional[threading.Semaphore] = None,
    ) -> None:
        self.cfg = cfg
        self.work_dir = work_dir
        self.chunk_sec = int(chunk_sec)
        self.token = token
        self.src_lang = src_lang
        self.dst_lang = dst_lang
        self.auto_upload = bool(auto_upload)
        self.force_redub = bool(force_redub)
        self._log_fn = log_fn
        self._vot_semaphore = vot_semaphore
        self._cancel = threading.Event()
        self._stubs_ready = threading.Event()
        self._done = threading.Event()
        self._lock = threading.Lock()
        self._active_proc: Optional[subprocess.Popen] = None
        self._thread: Optional[threading.Thread] = None
        self.started = False
        self.error: Optional[str] = None
        self.predub_dur: float = 0.0

    def _log(self, msg: str) -> None:
        if self._log_fn:
            self._log_fn(msg)
        else:
            print(msg, flush=True)

    def start_from_audio(
        self,
        audio_path: Path,
        a_seek: float = 0.0,
        a_delay: float = 0.0,
        max_dur: Optional[float] = None,
        known_dur: Optional[float] = None,
    ) -> None:
        with self._lock:
            if self.started or self._cancel.is_set():
                return
            self.started = True
        eff_known = float(known_dur) if (known_dur is not None and math.isfinite(float(known_dur)) and float(known_dur) > 1.0) else None
        self._thread = threading.Thread(
            target=self._worker,
            args=(audio_path, float(a_seek), float(a_delay), max_dur, eff_known),
            daemon=True,
        )
        self._thread.start()

    def _run_cancellable_ffmpeg(self, cmd: List[str], timeout_sec: float = 1800.0) -> None:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            creationflags=no_window_flags(),
        )
        with self._lock:
            self._active_proc = proc
        lines: deque[str] = deque(maxlen=30)

        def _drain() -> None:
            if proc.stdout is None:
                return
            for ln in proc.stdout:
                lines.append(ln.rstrip("\r\n"))

        dr = threading.Thread(target=_drain, daemon=True)
        dr.start()
        t0 = time.time()
        try:
            while proc.poll() is None:
                if self._cancel.is_set():
                    proc.kill()
                    proc.wait(timeout=5)
                    raise RuntimeError("Фоновая нарезка отменена")
                if (time.time() - t0) > timeout_sec:
                    proc.kill()
                    proc.wait(timeout=5)
                    raise RuntimeError("Таймаут фоновой нарезки аудио")
                time.sleep(0.2)
            rc = proc.wait()
            dr.join(timeout=2.0)
            if rc != 0:
                tail = " | ".join(lines)[-400:]
                raise RuntimeError(f"ffmpeg predub rc={rc}: {tail}")
        finally:
            with self._lock:
                if self._active_proc is proc:
                    self._active_proc = None
            if proc.poll() is None:
                try:
                    proc.kill()
                    proc.wait(timeout=5)
                except Exception:
                    pass
            dr.join(timeout=1.0)
            if proc.stdout is not None:
                try:
                    proc.stdout.close()
                except Exception:
                    pass

    def _worker(
        self,
        audio_path: Path,
        a_seek: float,
        a_delay: float,
        max_dur: Optional[float],
        known_dur: Optional[float] = None,
    ) -> None:
        try:
            if self._cancel.is_set() or (not audio_path.exists()):
                return
            if known_dur is not None and math.isfinite(known_dur) and known_dur > 1.0:
                eff_dur = float(known_dur)
            else:
                raw_dur = get_duration(self.cfg, audio_path)
                eff_dur = max(0.0, raw_dur - max(0.0, a_seek)) + max(0.0, a_delay)
                if max_dur is not None and max_dur > 0:
                    eff_dur = min(eff_dur, float(max_dur))
            if eff_dur <= 1.0:
                self._log("[PreDub][Warn] Аудио слишком короткое для фонового предперевода")
                return
            self.predub_dur = eff_dur

            cloud_dir = self.work_dir / "upload_to_cloud"
            cloud_dir.mkdir(parents=True, exist_ok=True)
            dub_parts_dir = self.work_dir / "dub_parts"
            dub_parts_dir.mkdir(parents=True, exist_ok=True)
            meta_p = cloud_dir / "_predub_meta.json"
            expected_spans = _compute_chunk_spans(eff_dur, self.chunk_sec)

            chunks: List[Dict[str, Any]] = []
            reused = False
            if meta_p.exists():
                try:
                    old_m = json.loads(meta_p.read_text(encoding="utf-8"))
                    old_ch = old_m.get("chunks", [])
                    if (
                        old_ch
                        and int(old_m.get("chunk_sec", 0)) == self.chunk_sec
                        and abs(float(old_m.get("duration_sec", 0.0)) - eff_dur) < 5.0
                        and _chunks_match_spans(self.work_dir, old_ch, expected_spans)
                    ):
                        chunks = list(old_ch)
                        reused = True
                        self._log(f"[PreDub] Найдены готовые аудио-заглушки ({len(chunks)} шт.)")
                except Exception:
                    chunks = []

            if not reused:
                for stale_stub in cloud_dir.glob("dub_src_*.mp4"):
                    stale_stub.unlink(missing_ok=True)
                self._log(
                    f"[PreDub] Аудио готово ({eff_dur:.1f}s, {len(expected_spans)} кусок/ов) - в фоне готовлю заглушку и перевод, "
                    "пока качается видео..."
                )
                for sp in expected_spans:
                    if self._cancel.is_set():
                        return
                    i_idx = int(sp["index"])
                    start_s = float(sp["start_sec"])
                    stub_dur = float(sp["stub_duration_sec"])
                    align_dur = float(sp["duration_sec"])
                    stub_name = f"dub_src_{i_idx:02d}.mp4"
                    stub_path = cloud_dir / stub_name
                    tmp_stub = _temp_output_path(stub_path)
                    try:
                        cmd = _build_stub_slice_cmd(self.cfg, audio_path, start_s, stub_dur, a_seek, a_delay, tmp_stub)
                        self._run_cancellable_ffmpeg(cmd)
                        os.replace(tmp_stub, stub_path)
                    finally:
                        if tmp_stub.exists():
                            tmp_stub.unlink(missing_ok=True)
                    chunks.append({
                        "index": i_idx,
                        "stub_file": str(Path("upload_to_cloud") / stub_name),
                        "start_sec": round(start_s, 3),
                        "stub_duration_sec": round(stub_dur, 3),
                        "duration_sec": round(align_dur, 3),
                    })
                meta_obj = {
                    "chunk_sec": self.chunk_sec,
                    "duration_sec": round(eff_dur, 3),
                    "chunks": chunks,
                }
                tmp_pm = meta_p.with_suffix(".tmp")
                tmp_pm.write_text(json.dumps(meta_obj, ensure_ascii=False, indent=2), encoding="utf-8")
                os.replace(tmp_pm, meta_p)

            self._stubs_ready.set()
            audio_path.unlink(missing_ok=True)

            if self.auto_upload and not self._cancel.is_set():
                for ch in chunks:
                    if self._cancel.is_set():
                        return
                    stem = f"dub_part_{ch['index']:02d}"
                    cached_mp3 = dub_parts_dir / f"{stem}.mp3"
                    if _validate_mp3_file(self.cfg, cached_mp3) and not self.force_redub:
                        self._log(f"[PreDub] Найден готовый перевод {cached_mp3.name}")
                        continue
                    stub = _resolve_safe_child(self.work_dir, ch.get("stub_file"), f"dub_src_{ch['index']:02d}.mp4")
                    u = upload_stub_auto(stub, cached_url=ch.get("uploaded_url", ""))
                    ch["uploaded_url"] = u
                    try:
                        meta_obj = {
                            "chunk_sec": self.chunk_sec,
                            "duration_sec": round(eff_dur, 3),
                            "chunks": chunks,
                        }
                        tmp_pm = meta_p.with_suffix(".tmp")
                        tmp_pm.write_text(json.dumps(meta_obj, ensure_ascii=False, indent=2), encoding="utf-8")
                        os.replace(tmp_pm, meta_p)
                    except Exception:
                        pass
                    if self._cancel.is_set():
                        return
                    require_tools(self.cfg, ["vot_cli"])
                    run_vot_download(
                        self.cfg,
                        u,
                        dub_parts_dir,
                        stem,
                        self.token,
                        self.src_lang,
                        self.dst_lang,
                        cancel_event=self._cancel,
                        vot_semaphore=self._vot_semaphore,
                    )
                    self._log(f"[PreDub] Фоновый перевод {stem}.mp3 готов (параллельно с загрузкой видео)!")
        except Exception as exc:
            if not self._cancel.is_set():
                self.error = str(exc)
                self._log(f"[PreDub][Warn] Фоновый предперевод не завершился ({exc}) - продолжу обычным путем после видео")
        finally:
            audio_path.unlink(missing_ok=True)
            self._stubs_ready.set()
            self._done.set()

    def wait_for_stubs(self, timeout: Optional[float] = None) -> None:
        if self.started:
            self._stubs_ready.wait(timeout=timeout)

    def wait_complete(self, timeout: Optional[float] = None) -> None:
        if self.started:
            self._done.wait(timeout=timeout)
            if self._thread is not None and self._thread.is_alive():
                self._thread.join(timeout=2.0 if timeout is None else min(2.0, timeout))

    def cancel(self) -> None:
        self._cancel.set()
        with self._lock:
            proc = self._active_proc
        if proc is not None and proc.poll() is None:
            try:
                proc.kill()
            except Exception:
                pass
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=3.0)


def create_cloud_stubs_and_manifest(
    cfg: Dict[str, Any],
    work_dir: Path,
    orig_media: Path,
    video_url: str,
    video_id: str,
    title: str,
    range_label: str,
    chunk_sec: int,
    progress_cb: Optional[Callable[[float, str], None]] = None,
    stream_date: str = "",
    range_start_sec: float = 0.0,
    range_end_sec: Optional[float] = None,
    is_full: bool = False,
    max_height: Optional[int] = None,
    predub_mgr: Optional[_AudioPreDubManager] = None,
    raw_audio_info: Optional[Dict[str, Any]] = None,
) -> Path:
    is_raw_mode = isinstance(raw_audio_info, dict) and (raw_audio_info.get("raw_mode") is True)
    if is_raw_mode:
        assert raw_audio_info is not None
        total_dur = float(raw_audio_info.get("sidx_duration_sec") or raw_audio_info.get("orig_duration_sec") or 0.0)
        if (not math.isfinite(total_dur)) or total_dur <= 1.0:
            raise RuntimeError(f"Некорректная sidx длительность в raw_mode: {total_dur}")
        raw_v_path = _resolve_safe_child(work_dir, raw_audio_info.get("raw_video_file"), "raw_video.webm")
        raw_a_path = _resolve_safe_child(work_dir, raw_audio_info.get("raw_audio_file"), "raw_audio.m4a")
        st_rv = raw_v_path.stat()
        st_ra = raw_a_path.stat()
        raw_v_size = int(raw_audio_info.get("raw_video_size") or st_rv.st_size)
        raw_a_size = int(raw_audio_info.get("raw_audio_size") or st_ra.st_size)
        raw_mtime = round(float(raw_audio_info.get("raw_mtime") or max(st_rv.st_mtime, st_ra.st_mtime)), 3)
        slice_input_audio = raw_a_path
        delta_sync = float(raw_audio_info.get("v_start_t") or 0.0) - float(raw_audio_info.get("a_start_t") or 0.0)
        slice_a_seek = max(0.0, delta_sync) if delta_sync >= -0.05 else 0.0
        slice_a_delay = abs(delta_sync) if delta_sync < -0.05 else 0.0
        eff_max_height = int(max_height or raw_audio_info.get("max_height") or 0) or None
    else:
        total_dur = get_duration(cfg, orig_media)
        st_orig = orig_media.stat()
        orig_size = int(st_orig.st_size)
        orig_mtime = round(float(st_orig.st_mtime), 3)
        slice_input_audio = orig_media
        slice_a_seek = 0.0
        slice_a_delay = 0.0
        eff_max_height = int(max_height) if max_height else None

    expected_spans = _compute_chunk_spans(total_dur, chunk_sec)
    if not expected_spans:
        raise RuntimeError(f"Нулевая длительность медиа для нарезки заглушек ({total_dur:.2f}s)")

    def _build_manifest_payload(chunks_list: List[Dict[str, Any]]) -> Dict[str, Any]:
        mf: Dict[str, Any] = {
            "manifest_version": 2 if is_raw_mode else 1,
            "video_url": video_url,
            "video_id": video_id,
            "title": title,
            "stream_date": stream_date,
            "range_label": range_label,
            "range_start_sec": round(float(range_start_sec), 3),
            "range_end_sec": round(float(range_end_sec), 3) if range_end_sec is not None else None,
            "is_full": bool(is_full),
            "max_height": eff_max_height,
            "chunk_sec": chunk_sec,
            "orig_duration_sec": round(total_dur, 3),
            "chunks": chunks_list,
        }
        if is_raw_mode:
            assert raw_audio_info is not None
            mf.update({
                "raw_mode": True,
                "raw_video_file": str(raw_audio_info.get("raw_video_file") or "raw_video.webm"),
                "raw_audio_file": str(raw_audio_info.get("raw_audio_file") or "raw_audio.m4a"),
                "v_start_t": round(float(raw_audio_info.get("v_start_t") or 0.0), 6),
                "a_start_t": round(float(raw_audio_info.get("a_start_t") or 0.0), 6),
                "trim_start_sec": round(float(raw_audio_info.get("trim_start_sec") if raw_audio_info.get("trim_start_sec") is not None else range_start_sec), 3),
                "trim_end_sec": raw_audio_info.get("trim_end_sec"),
                "sidx_duration_sec": round(total_dur, 3),
                "raw_video_size": raw_v_size,
                "raw_audio_size": raw_a_size,
                "raw_mtime": raw_mtime,
                "orig_file": str(raw_audio_info.get("raw_video_file") or "raw_video.webm"),
                "orig_size": raw_v_size + raw_a_size,
                "orig_mtime": raw_mtime,
            })
        else:
            mf.update({
                "raw_mode": False,
                "orig_file": orig_media.name,
                "orig_size": orig_size,
                "orig_mtime": orig_mtime,
            })
        return mf

    cloud_dir = work_dir / "upload_to_cloud"
    cloud_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = work_dir / "manifest.json"

    # Branch 1: Reuse existing valid stubs & manifest when source matches strictly
    if manifest_path.exists():
        try:
            old_m = json.loads(manifest_path.read_text(encoding="utf-8"))
            old_chunks = old_m.get("chunks", [])
            if is_raw_mode:
                source_ok = (
                    old_m.get("raw_mode") is True
                    and int(old_m.get("raw_video_size") or 0) == raw_v_size
                    and int(old_m.get("raw_audio_size") or 0) == raw_a_size
                    and (eff_max_height is None or old_m.get("max_height") == eff_max_height)
                )
            else:
                size_ok = (old_m.get("orig_size") is None) or (int(old_m["orig_size"]) == orig_size)
                mtime_ok = (old_m.get("orig_mtime") is None) or (abs(float(old_m["orig_mtime"]) - orig_mtime) <= 1.0)
                source_ok = (old_m.get("raw_mode") is not True) and size_ok and mtime_ok
            if (
                old_chunks
                and source_ok
                and int(old_m.get("chunk_sec", 0)) == chunk_sec
                and abs(float(old_m.get("orig_duration_sec", 0)) - total_dur) < 5.0
                and _chunks_match_spans(work_dir, old_chunks, expected_spans)
            ):
                print(f"[Reuse] Найдены готовые облачные фрагменты ({len(old_chunks)} шт.) в {cloud_dir.name}", flush=True)
                if progress_cb:
                    progress_cb(100.0, f"Повторно использованы {len(old_chunks)} готовых заглушек")
                return manifest_path
        except Exception:
            pass

    if predub_mgr is not None and predub_mgr.started:
        predub_mgr.wait_for_stubs()

    # Branch 2: Reuse _predub_meta.json when span count/offsets/VOT cap match expected_spans
    predub_meta_p = cloud_dir / "_predub_meta.json"
    if predub_meta_p.exists():
        pm_reused = False
        try:
            pm = json.loads(predub_meta_p.read_text(encoding="utf-8"))
            pm_chunks = pm.get("chunks", [])
            if (
                pm_chunks
                and int(pm.get("chunk_sec", 0)) == chunk_sec
                and abs(float(pm.get("duration_sec", 0.0)) - total_dur) < 5.0
                and _chunks_match_spans(work_dir, pm_chunks, expected_spans)
            ):
                synced_chunks: List[Dict[str, Any]] = []
                for ch, sp in zip(pm_chunks, expected_spans):
                    c_copy = dict(ch)
                    c_copy["index"] = int(sp["index"])
                    c_copy["start_sec"] = round(float(sp["start_sec"]), 3)
                    c_copy["stub_duration_sec"] = round(float(sp["stub_duration_sec"]), 3)
                    c_copy["duration_sec"] = round(float(sp["duration_sec"]), 3)
                    synced_chunks.append(c_copy)
                manifest = _build_manifest_payload(synced_chunks)
                tmp_m = manifest_path.with_suffix(".tmp")
                tmp_m.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
                os.replace(tmp_m, manifest_path)
                print(
                    f"[PreDub] Переиспользованы готовые аудио-заглушки ({len(synced_chunks)} шт.) "
                    "без повторного кодирования.",
                    flush=True,
                )
                if progress_cb:
                    progress_cb(100.0, f"Готово заглушек: {len(synced_chunks)}")
                pm_reused = True
                return manifest_path
        except Exception:
            pm_reused = False
        if not pm_reused:
            if predub_mgr is not None:
                predub_mgr.cancel()
            predub_meta_p.unlink(missing_ok=True)
            dub_parts_dir = work_dir / "dub_parts"
            if dub_parts_dir.exists():
                for stale_mp3 in dub_parts_dir.glob("dub_part_*.mp3"):
                    stale_mp3.unlink(missing_ok=True)
            print("[PreDub][Warn] Параметры аудио не совпали с исходником - перенарезаю заглушки заново.", flush=True)

    for stale_stub in cloud_dir.glob("dub_src_*.mp4"):
        stale_stub.unlink(missing_ok=True)

    num_chunks = len(expected_spans)
    chunks: List[Dict[str, Any]] = []

    print(f"[Slice] Нарезка отрезками до {min(MAX_VOT_CHUNK_SEC, float(chunk_sec))/3600:.2g} ч ({num_chunks} фрагмент(ов), 44.1кГц stereo 96k)...", flush=True)
    for i, sp in enumerate(expected_spans):
        idx_num = int(sp["index"])
        start_s = float(sp["start_sec"])
        stub_dur = float(sp["stub_duration_sec"])
        align_dur = float(sp["duration_sec"])
        stub_name = f"dub_src_{idx_num:02d}.mp4"
        stub_path = cloud_dir / stub_name
        tmp_stub = _temp_output_path(stub_path)
        if progress_cb:
            progress_cb(100.0 * i / num_chunks, f"Кодирование заглушки {i + 1}/{num_chunks}...")
        try:
            slice_cmd = _build_stub_slice_cmd(cfg, slice_input_audio, start_s, stub_dur, slice_a_seek, slice_a_delay, tmp_stub)
            run_cmd(slice_cmd, timeout=1800.0)
            os.replace(tmp_stub, stub_path)
        finally:
            if tmp_stub.exists():
                tmp_stub.unlink(missing_ok=True)
        size_mb = stub_path.stat().st_size / (1024 * 1024)
        print(f"  -> {stub_name}: {stub_dur:.1f}s (выравн. {align_dur:.1f}s, {size_mb:.1f} МБ)", flush=True)
        chunks.append({
            "index": idx_num,
            "stub_file": str(Path("upload_to_cloud") / stub_name),
            "start_sec": round(start_s, 3),
            "stub_duration_sec": round(stub_dur, 3),
            "duration_sec": round(align_dur, 3),
        })

    if progress_cb:
        progress_cb(100.0, f"Готово заглушек: {len(chunks)}")

    manifest = _build_manifest_payload(chunks)
    tmp_m = manifest_path.with_suffix(".tmp")
    tmp_m.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_m, manifest_path)
    return manifest_path


def _stream_multipart_upload(
    host: str,
    path: str,
    fields: Dict[str, str],
    file_field: str,
    file_path: Path,
    progress_cb: Optional[Callable[[float, str], None]] = None,
) -> Tuple[int, str]:
    boundary = f"----StreamDubBoundary{uuid.uuid4().hex}"
    parts_pre: List[bytes] = []
    for k, v in fields.items():
        parts_pre.append(
            (f"--{boundary}\r\nContent-Disposition: form-data; name=\"{k}\"\r\n\r\n{v}\r\n").encode("utf-8")
        )
    parts_pre.append(
        (
            f"--{boundary}\r\n"
            f"Content-Disposition: form-data; name=\"{file_field}\"; filename=\"{file_path.name}\"\r\n"
            f"Content-Type: video/mp4\r\n\r\n"
        ).encode("utf-8")
    )
    pre_bytes = b"".join(parts_pre)
    post_bytes = f"\r\n--{boundary}--\r\n".encode("utf-8")
    file_size = file_path.stat().st_size
    total_len = len(pre_bytes) + file_size + len(post_bytes)

    ctx = ssl.create_default_context()
    conn = http.client.HTTPSConnection(host, 443, timeout=90, context=ctx)
    try:
        conn.putrequest("POST", path)
        conn.putheader("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)")
        conn.putheader("Content-Type", f"multipart/form-data; boundary={boundary}")
        conn.putheader("Content-Length", str(total_len))
        conn.putheader("Connection", "close")
        conn.endheaders()

        conn.send(pre_bytes)
        sent = 0
        t0 = time.time()
        last_emit = 0.0
        chunk_buf = 262144
        with file_path.open("rb") as f:
            while True:
                buf = f.read(chunk_buf)
                if not buf:
                    break
                conn.send(buf)
                sent += len(buf)
                now = time.time()
                if (now - last_emit >= 0.6) or sent == file_size:
                    last_emit = now
                    el = max(0.1, now - t0)
                    kb_s = (sent / 1024.0) / el
                    pct = 100.0 * sent / max(1, file_size)
                    rem_mb = max(0.0, (file_size - sent) / (1024 * 1024))
                    eta_s = int((file_size - sent) / max(1.0, sent / el))
                    if progress_cb:
                        progress_cb(
                            pct,
                            f"{sent/(1024*1024):.1f}/{file_size/(1024*1024):.1f} МБ | {kb_s:.0f} КБ/с | ETA ~{eta_s}с (ост. {rem_mb:.1f} МБ)",
                        )
        conn.send(post_bytes)
        resp = conn.getresponse()
        body = resp.read().decode("utf-8", errors="replace")
        return resp.status, body
    finally:
        conn.close()


def verify_direct_mp4_url(url: str) -> bool:
    cur_url = url.strip()
    ctx = ssl.create_default_context()
    for _redir in range(4):
        parsed = urllib.parse.urlparse(cur_url)
        scheme = parsed.scheme.lower()
        if scheme not in ("http", "https") or not parsed.hostname:
            return False
        host = parsed.hostname
        port = parsed.port or (443 if scheme == "https" else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"
        redirect_to = ""
        for method in ("HEAD", "GET"):
            conn = None
            try:
                if scheme == "https":
                    conn = http.client.HTTPSConnection(host, port, timeout=15, context=ctx)
                else:
                    conn = http.client.HTTPConnection(host, port, timeout=15)
                hdrs = {"User-Agent": "Mozilla/5.0"}
                if method == "GET":
                    hdrs["Range"] = "bytes=0-15"
                conn.request(method, path, headers=hdrs)
                resp = conn.getresponse()
                _ = resp.read(64)
                if resp.status in (301, 302, 303, 307, 308):
                    loc = resp.getheader("Location") or ""
                    if loc:
                        redirect_to = urllib.parse.urljoin(cur_url, loc)
                        break
                ct = (resp.getheader("Content-Type") or "").lower()
                if resp.status in (200, 206) and "text/html" not in ct:
                    return True
            except Exception:
                pass
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
        if redirect_to:
            cur_url = redirect_to
            continue
        break
    return False


def upload_stub_auto(
    file_path: Path,
    cached_url: str = "",
    progress_cb: Optional[Callable[[float, str], None]] = None,
) -> str:
    if cached_url and verify_direct_mp4_url(cached_url):
        print(f"[Cache] Уже загружен в облако: {cached_url}", flush=True)
        if progress_cb:
            progress_cb(100.0, "Файл уже в облаке (кэш)")
        return cached_url

    hosts = [
        ("pomf2.lain.la", "/upload.php", {}, "files[]"),
        ("litterbox.catbox.moe", "/resources/internals/api.php", {"reqtype": "fileupload", "time": "12h"}, "fileToUpload"),
    ]
    last_err = "unknown"
    for host, path, fields, ffield in hosts:
        for attempt in range(2):
            try:
                print(f"[Upload] Выгрузка {file_path.name} ({file_path.stat().st_size/(1024*1024):.1f} МБ) на {host}...", flush=True)
                status, body = _stream_multipart_upload(host, path, fields, ffield, file_path, progress_cb=progress_cb)
                if status != 200:
                    raise RuntimeError(f"HTTP {status}: {body[:200]}")
                url = ""
                if host == "pomf2.lain.la":
                    j = json.loads(body)
                    if j.get("success") and j.get("files"):
                        cand = str(j["files"][0].get("url") or "").strip()
                        if cand.lower().startswith(("https://", "http://")):
                            url = cand
                else:
                    cand = body.strip()
                    if cand.lower().startswith(("https://", "http://")):
                        url = cand
                if not url or not verify_direct_mp4_url(url):
                    raise RuntimeError(f"Некорректный ответ {host}: {body[:200]}")
                print(f"[Upload OK] {url}", flush=True)
                return url
            except Exception as exc:
                last_err = f"{host}: {exc}"
                print(f"[Warn] Попытка загрузки {attempt + 1} на {host} не удалась: {exc}", flush=True)
                time.sleep(2)
    raise RuntimeError(f"Не удалось загрузить {file_path.name} в облако: {last_err}")


def _wait_with_cancel(delay_sec: float, cancel_event: Optional[threading.Event]) -> bool:
    """Sleep up to delay_sec returning True if interrupted by cancel_event."""
    if cancel_event is not None:
        return cancel_event.wait(delay_sec)
    time.sleep(delay_sec)
    return False


def run_vot_download(
    cfg: Dict[str, Any],
    cloud_url: str,
    out_dir: Path,
    out_stem: str,
    token: str,
    src_lang: str,
    dst_lang: str,
    progress_cb: Optional[Callable[[float, str], None]] = None,
    cancel_event: Optional[threading.Event] = None,
    vot_semaphore: Optional[threading.Semaphore] = None,
) -> Path:
    sem_ctx = vot_semaphore if vot_semaphore is not None else contextlib.nullcontext()
    backoff_delays = (15.0, 30.0, 60.0)
    with sem_ctx:
        for attempt in range(len(backoff_delays) + 1):
            try:
                return _run_vot_download_once(
                    cfg, cloud_url, out_dir, out_stem, token, src_lang, dst_lang,
                    progress_cb=progress_cb, cancel_event=cancel_event,
                )
            except Exception as exc:
                msg_low = str(exc).lower()
                is_429 = ("429" in msg_low) or ("too many requests" in msg_low) or ("rate limit" in msg_low)
                if is_429 and attempt < len(backoff_delays):
                    d = backoff_delays[attempt]
                    print(f"[VOT][429] Лимит запросов Яндекс VOT - пауза {int(d)}с перед повтором...", flush=True)
                    if _wait_with_cancel(d, cancel_event):
                        raise RuntimeError("Перевод отменен") from exc
                    continue
                raise


def _run_vot_download_once(
    cfg: Dict[str, Any],
    cloud_url: str,
    out_dir: Path,
    out_stem: str,
    token: str,
    src_lang: str,
    dst_lang: str,
    progress_cb: Optional[Callable[[float, str], None]] = None,
    cancel_event: Optional[threading.Event] = None,
) -> Path:
    if cancel_event is not None and cancel_event.is_set():
        raise RuntimeError("Перевод отменен")
    out_path = out_dir / f"{out_stem}.mp3"
    if out_path.exists():
        out_path.unlink()

    clean_tok = token.strip()
    cmd = [
        cfg["vot_cli"],
        "--json",
        "--no-title",
        f"--lang={src_lang}",
        f"--reslang={dst_lang}",
        f"--outdir={out_dir}",
        f"--outfile={out_stem}",
    ]
    if clean_tok:
        cmd.extend(["--lively-voice", f"--api-token={clean_tok}"])
    cmd.extend(["--", cloud_url.strip()])

    print(f"[VOT] Запрос перевода Яндекса: {cloud_url} (живые голоса={'да' if clean_tok else 'нет'})", flush=True)
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        creationflags=no_window_flags(),
    )
    t0 = time.time()
    max_wait = 1800  # up to 30m for long chunks
    assert proc.stdout is not None
    lines: List[str] = []

    def reader() -> None:
        assert proc.stdout is not None
        for ln in proc.stdout:
            lines.append(ln)

    rt = threading.Thread(target=reader, daemon=True)
    rt.start()
    try:
        while proc.poll() is None:
            if cancel_event is not None and cancel_event.is_set():
                proc.kill()
                try:
                    proc.wait(timeout=5)
                except Exception:
                    pass
                raise RuntimeError("Перевод отменен")
            el = int(time.time() - t0)
            if el > max_wait:
                proc.kill()
                try:
                    proc.wait(timeout=5)
                except Exception:
                    pass
                raise RuntimeError("Таймаут ожидания перевода от Яндекса (30 мин)")
            if progress_cb:
                progress_cb(-1.0, f"Яндекс переводит и озвучивает... (прошло {el}с)")
            if cancel_event is not None:
                if cancel_event.wait(1.0):
                    continue
            else:
                time.sleep(1.0)
        rc = proc.wait()
    finally:
        if proc.poll() is None:
            try:
                proc.kill()
                proc.wait(timeout=5)
            except Exception:
                pass
        rt.join(timeout=2)
        try:
            proc.stdout.close()
        except Exception:
            pass

    raw_out = "".join(lines).strip()
    if clean_tok:
        raw_out = raw_out.replace(clean_tok, "[REDACTED]")
    if rc != 0 or not _validate_mp3_file(cfg, out_path):
        out_path.unlink(missing_ok=True)
        err_msg = raw_out[-600:] if raw_out else f"exit code {rc}"
        try:
            for ln in reversed(lines):
                if ln.strip().startswith("{"):
                    j = json.loads(ln)
                    res0 = (j.get("results") or [{}])[0]
                    if res0.get("error"):
                        err_msg = str(res0["error"])
                    break
        except Exception:
            pass
        if clean_tok:
            err_msg = err_msg.replace(clean_tok, "[REDACTED]")
        raise RuntimeError(f"Ошибка Yandex VOT: {err_msg}")

    if progress_cb:
        progress_cb(100.0, f"Перевод получен ({out_path.stat().st_size/(1024*1024):.1f} МБ)")
    return out_path


_ISO_LANG_MAP: Dict[str, str] = {
    "en": "eng", "ru": "rus", "ja": "jpn", "zh": "zho", "ko": "kor",
    "de": "deu", "fr": "fra", "es": "spa", "it": "ita", "pt": "por",
    "uk": "ukr", "kk": "kaz", "ar": "ara", "tr": "tur", "pl": "pol",
}


def _iso639_2(code: str, default: str = "und") -> str:
    c = (code or "").strip().lower()
    if len(c) == 3 and c.isalpha():
        return c
    return _ISO_LANG_MAP.get(c, default)


def _local_workdir_for(cfg: Dict[str, Any], src_p: Path) -> Path:
    """Resolve conflict-free local_* workdir while reusing folder matching source_abs_path or orig_abs_path."""
    dl_dir = Path(cfg["downloads_dir"])
    stem = sanitize_filename(src_p.stem, 50)
    src_norm = os.path.normcase(str(src_p.resolve()))
    legacy = dl_dir / f"local_{stem}"
    if legacy.exists() and (legacy / "manifest.json").exists():
        try:
            m = json.loads((legacy / "manifest.json").read_text(encoding="utf-8"))
            cand = m.get("source_abs_path") or m.get("orig_abs_path")
            if cand and os.path.normcase(str(Path(str(cand)).resolve())) == src_norm:
                return legacy
        except Exception:
            pass
        h8 = hashlib.sha1(src_norm.encode("utf-8", "replace")).hexdigest()[:8]
        return dl_dir / f"local_{stem}_{h8}"
    h8 = hashlib.sha1(src_norm.encode("utf-8", "replace")).hexdigest()[:8]
    return legacy if not legacy.exists() else (dl_dir / f"local_{stem}_{h8}")


def dub_workdir(
    cfg: Dict[str, Any],
    work_dir: Path,
    urls: Optional[List[str]] = None,
    local_mp3s: Optional[List[Path]] = None,
    token: str = "",
    src_lang: str = "en",
    dst_lang: str = "ru",
    no_lively: bool = False,
    retranslate: bool = False,
    delete_orig: bool = False,
    auto_upload: bool = False,
    stage_base_pct: float = 0.0,
    stage_span_pct: float = 100.0,
    overall_label: str = "",
    predub_mgr: Optional[_AudioPreDubManager] = None,
    nvme_heavy_lock: Optional[threading.Lock] = None,
    vot_semaphore: Optional[threading.Semaphore] = None,
    cancel_event: Optional[threading.Event] = None,
) -> Path:
    require_tools(cfg, ["ffmpeg", "ffprobe"])
    _bound_dub_sink = getattr(_PROGRESS_SINK_TLS, "sink", None)
    manifest_path = work_dir / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"manifest.json не найден в {work_dir}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    media_info = _resolve_workdir_media(work_dir, manifest)
    is_raw_mode = bool(media_info["raw_mode"])
    video_media: Path = media_info["video_path"]
    bg_audio_media: Path = media_info["audio_path"]
    media_delta = float(media_info["delta"])
    raw_max_dur = media_info["max_dur"]

    if predub_mgr is not None and predub_mgr.started and (not local_mp3s):
        if not predub_mgr._done.is_set():
            print("[PreDub] Ожидаю завершение фонового перевода Яндекса...", flush=True)
            emit_progress("translate", -1.0, "Ожидание фонового перевода Яндекса...", stage_base_pct + stage_span_pct * 0.50, f"{overall_label}Перевод Яндекса (фон)")
        predub_mgr.wait_complete()

    predub_meta_p = work_dir / "upload_to_cloud" / "_predub_meta.json"
    if predub_meta_p.exists():
        try:
            pm = json.loads(predub_meta_p.read_text(encoding="utf-8"))
            pm_by_idx = {int(c["index"]): str(c.get("uploaded_url") or "") for c in pm.get("chunks", []) if isinstance(c, dict) and "index" in c}
            changed_m = False
            for ch in manifest.get("chunks", []):
                u_pm = pm_by_idx.get(int(ch.get("index", 0)), "")
                if u_pm and not ch.get("uploaded_url"):
                    ch["uploaded_url"] = u_pm
                    changed_m = True
            if changed_m:
                tmp_m = manifest_path.with_suffix(".tmp")
                tmp_m.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
                os.replace(tmp_m, manifest_path)
        except Exception:
            pass
        predub_meta_p.unlink(missing_ok=True)

    chunks = manifest["chunks"]
    dub_parts_dir = work_dir / "dub_parts"
    dub_parts_dir.mkdir(parents=True, exist_ok=True)
    effective_token = "" if no_lively else token.strip()

    part_mp3s: List[Path] = []
    if local_mp3s:
        if len(local_mp3s) != len(chunks):
            raise RuntimeError(f"Ожидалось {len(chunks)} mp3, получено {len(local_mp3s)}")
        part_mp3s = [p.resolve() for p in local_mp3s]
    else:
        total_chunks = len(chunks)
        resolved_urls: List[str] = list(urls or [])
        if auto_upload:
            resolved_urls = []
            for idx, ch in enumerate(chunks):
                if cancel_event is not None and cancel_event.is_set():
                    raise RuntimeError("Озвучка отменена")
                stem = f"dub_part_{ch['index']:02d}"
                cached_mp3 = dub_parts_dir / f"{stem}.mp3"
                if _validate_mp3_file(cfg, cached_mp3) and not retranslate:
                    resolved_urls.append(ch.get("uploaded_url", "cached"))
                    continue
                stub = _resolve_safe_child(work_dir, ch.get("stub_file"), f"dub_src_{idx + 1:02d}.mp4")

                def up_cb(pct: float, detail: str, ci=idx) -> None:
                    frac = (ci + max(0.0, pct) / 100.0) / max(1, total_chunks)
                    ov = stage_base_pct + stage_span_pct * 0.30 * frac
                    emit_progress("upload", pct, f"Кусок {ci+1}/{total_chunks}: {detail}", ov, f"{overall_label}Выгрузка в облако {ci+1}/{total_chunks}", sink=_bound_dub_sink)

                u = upload_stub_auto(stub, cached_url=ch.get("uploaded_url", ""), progress_cb=up_cb)
                ch["uploaded_url"] = u
                tmp_m = manifest_path.with_suffix(".tmp")
                tmp_m.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
                os.replace(tmp_m, manifest_path)
                resolved_urls.append(u)

        if len(resolved_urls) != len(chunks):
            raise RuntimeError(f"Ожидалось {len(chunks)} ссылок, получено {len(resolved_urls)}")

        for idx, (ch, u) in enumerate(zip(chunks, resolved_urls)):
            if cancel_event is not None and cancel_event.is_set():
                raise RuntimeError("Озвучка отменена")
            stem = f"dub_part_{ch['index']:02d}"
            cached = dub_parts_dir / f"{stem}.mp3"
            if _validate_mp3_file(cfg, cached) and not retranslate:
                print(f"[Skip] Найден готовый перевод {cached.name}", flush=True)
                part_mp3s.append(cached)
            else:
                def vot_cb(pct: float, detail: str, ci=idx) -> None:
                    ov = stage_base_pct + stage_span_pct * (0.30 + 0.40 * ((ci + 0.5) / max(1, total_chunks)))
                    emit_progress("translate", pct, f"Кусок {ci+1}/{total_chunks}: {detail}", ov, f"{overall_label}Перевод Яндекса {ci+1}/{total_chunks}", sink=_bound_dub_sink)

                require_tools(cfg, ["vot_cli"])
                mp3 = run_vot_download(
                    cfg, u, dub_parts_dir, stem, effective_token, src_lang, dst_lang,
                    progress_cb=vot_cb, cancel_event=cancel_event, vot_semaphore=vot_semaphore,
                )
                part_mp3s.append(mp3)

    mixed_m4a = work_dir / "dub_adaptive.m4a"
    total_orig_dur = float(manifest.get("orig_duration_sec") or manifest.get("sidx_duration_sec") or 0.0)
    if total_orig_dur <= 1.0 and (not is_raw_mode):
        total_orig_dur = get_duration(cfg, video_media)
    reuse_mixed = False
    if mixed_m4a.exists() and (not retranslate):
        try:
            mix_mt = mixed_m4a.stat().st_mtime
            src_mt = _orig_sources_mtime(work_dir, manifest)
            inputs_mt = max([src_mt] + [p.stat().st_mtime for p in part_mp3s])
            if mix_mt >= inputs_mt - 1.0:
                mix_dur = _probe_media_valid(cfg, mixed_m4a, min_streams=1)
                if mix_dur >= max(1.0, total_orig_dur * 0.90):
                    print(f"[Reuse] Найдена готовая сведенная дорожка {mixed_m4a.name} ({mix_dur:.1f}s)", flush=True)
                    reuse_mixed = True
        except Exception:
            reuse_mixed = False

    heavy_lock_ctx = nvme_heavy_lock if nvme_heavy_lock is not None else contextlib.nullcontext()
    if not reuse_mixed:
        tmp_mixed = _temp_output_path(mixed_m4a)
        with heavy_lock_ctx:
            if len(chunks) == 1:
                dur_exact = float(chunks[0]["duration_sec"])
                print("[Mix] Однопроходное сведение без временного WAV (голос 100% / фон 30% -> 100%)...", flush=True)
                base_single = (
                    f"[0:a:0]aresample=44100:async=1:first_pts=0,aformat=channel_layouts=stereo,asplit=2[bg_a][bg_b];"
                    f"[bg_a]volume=0.30[bg_floor];"
                    f"[bg_b]volume=0.70[bg_top];"
                    f"[1:a:0]aresample=44100:async=1:first_pts=0,aformat=channel_layouts=stereo,apad=whole_dur={dur_exact:.3f},atrim=0:{dur_exact:.3f},asplit=2[vo_sc][vo_mix];"
                    f"[bg_top][vo_sc]sidechaincompress=threshold=0.012:ratio=20:attack=30:release=320:knee=2.5:level_sc=8[bg_top_d];"
                    f"[bg_floor][bg_top_d]amix=inputs=2:duration=first:normalize=0[bg_final];"
                    f"[bg_final][vo_mix]amix=inputs=2:duration=first:normalize=0,"
                    f"alimiter=limit=0.95:attack=5:release=50:level=disabled[out]"
                )
                bg_inputs, single_filter = _build_mix_bg_input_and_filter(bg_audio_media, is_raw_mode, media_delta, base_single)
                mix_cmd = [
                    cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "warning",
                    "-progress", "pipe:1", "-nostats",
                    *bg_inputs,
                    "-i", str(part_mp3s[0]),
                    "-filter_complex", single_filter,
                    "-map", "[out]", "-vn", "-c:a", "aac", "-b:a", "192k", "-movflags", "+faststart",
                ]
                if is_raw_mode and raw_max_dur is not None:
                    mix_cmd.extend(["-t", f"{float(raw_max_dur):.3f}"])
                mix_cmd.append(str(tmp_mixed))
            else:
                aligned_wavs: List[Path] = []
                for idx, (ch, mp3) in enumerate(zip(chunks, part_mp3s)):
                    if cancel_event is not None and cancel_event.is_set():
                        raise RuntimeError("Озвучка отменена")
                    wav_path = dub_parts_dir / f"aligned_{ch['index']:02d}.wav"
                    tmp_wav = _temp_output_path(wav_path)
                    dur_exact = float(ch["duration_sec"])
                    print(f"[Align] Выравнивание {mp3.name} ровно к {dur_exact:.3f}s...", flush=True)
                    emit_progress(
                        "mix",
                        100.0 * idx / max(1, len(chunks)),
                        f"Синхронизация {mp3.name} ({dur_exact:.0f}с)...",
                        stage_base_pct + stage_span_pct * 0.72,
                        f"{overall_label}Синхронизация озвучки",
                    )
                    try:
                        run_cmd([
                            cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "error",
                            "-i", str(mp3),
                            "-af", f"aresample=44100:async=1:first_pts=0,aformat=sample_fmts=s16:channel_layouts=stereo,apad=whole_dur={dur_exact:.3f},atrim=0:{dur_exact:.3f}",
                            "-rf64", "auto",
                            str(tmp_wav),
                        ], timeout=1800.0)
                        os.replace(tmp_wav, wav_path)
                    finally:
                        if tmp_wav.exists():
                            tmp_wav.unlink(missing_ok=True)
                    aligned_wavs.append(wav_path)

                full_vo_wav = dub_parts_dir / "full_vo.wav"
                tmp_full_vo = _temp_output_path(full_vo_wav)
                try:
                    concat_txt = dub_parts_dir / "concat_wavs.txt"
                    with concat_txt.open("w", encoding="utf-8") as f:
                        for w in aligned_wavs:
                            safe_w = str(w).replace("'", "'\\''")
                            f.write(f"file '{safe_w}'\n")
                    run_cmd([
                        cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "error",
                        "-f", "concat", "-safe", "0", "-i", str(concat_txt), "-c", "copy", "-rf64", "auto", str(tmp_full_vo),
                    ], timeout=1800.0)
                    os.replace(tmp_full_vo, full_vo_wav)
                finally:
                    if tmp_full_vo.exists():
                        tmp_full_vo.unlink(missing_ok=True)

                print("[Mix] Сведение адаптивной дорожки (голос 100% / фон 30% -> 100%)...", flush=True)
                bg_inputs, multi_filter = _build_mix_bg_input_and_filter(bg_audio_media, is_raw_mode, media_delta, ADAPTIVE_DUCKING_FILTER)
                mix_cmd = [
                    cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "warning",
                    "-progress", "pipe:1", "-nostats",
                    *bg_inputs,
                    "-i", str(full_vo_wav),
                    "-filter_complex", multi_filter,
                    "-map", "[out]", "-vn", "-c:a", "aac", "-b:a", "192k", "-movflags", "+faststart",
                ]
                if is_raw_mode and raw_max_dur is not None:
                    mix_cmd.extend(["-t", f"{float(raw_max_dur):.3f}"])
                mix_cmd.append(str(tmp_mixed))

            mix_flags = no_window_flags() | getattr(subprocess, "BELOW_NORMAL_PRIORITY_CLASS", 0)
            mix_proc = subprocess.Popen(
                mix_cmd,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace",
                creationflags=mix_flags,
            )
            assert mix_proc.stdout is not None
            assert mix_proc.stderr is not None
            mix_err_tail: deque[str] = deque(maxlen=60)

            def _drain_mix_stderr() -> None:
                assert mix_proc.stderr is not None
                for eln in mix_proc.stderr:
                    mix_err_tail.append(eln)

            err_thr = threading.Thread(target=_drain_mix_stderr, daemon=True)
            err_thr.start()
            last_emit = 0.0
            try:
                for ln in mix_proc.stdout:
                    if cancel_event is not None and cancel_event.is_set():
                        mix_proc.kill()
                        raise RuntimeError("Микширование отменено")
                    if ln.startswith("out_time_us="):
                        try:
                            us = int(ln.split("=", 1)[1].strip())
                            pct = min(100.0, max(0.0, (us / 1e6) / max(1.0, total_orig_dur) * 100.0))
                            now = time.time()
                            if now - last_emit >= 0.7:
                                last_emit = now
                                emit_progress(
                                    "mix", pct, f"Микширование дакинга 30%/100%: {pct:.1f}%",
                                    stage_base_pct + stage_span_pct * (0.75 + 0.18 * pct / 100.0),
                                    f"{overall_label}Сведение звука {pct:.0f}%",
                                )
                        except Exception:
                            pass
                rc_mix = mix_proc.wait()
                err_thr.join(timeout=3.0)
                if rc_mix != 0:
                    err_mix = "".join(mix_err_tail)
                    raise RuntimeError(f"Ошибка ffmpeg mix (code {rc_mix}): {err_mix[-500:]}")
                os.replace(tmp_mixed, mixed_m4a)
            finally:
                if mix_proc.poll() is None:
                    try:
                        mix_proc.kill()
                        mix_proc.wait(timeout=5)
                    except Exception:
                        pass
                err_thr.join(timeout=2.0)
                for pipe in (mix_proc.stdout, mix_proc.stderr):
                    try:
                        pipe.close()
                    except Exception:
                        pass
                if tmp_mixed.exists():
                    tmp_mixed.unlink(missing_ok=True)

    date_pfx = format_date_prefix(str(manifest.get("stream_date") or ""))
    safe_title = sanitize_filename(manifest.get("title", "video"), 70)
    safe_vid = sanitize_filename(str(manifest.get("video_id") or "video"), 64)
    rlabel_raw = str(manifest.get("range_label") or "")
    rlabel = sanitize_filename(rlabel_raw, 40) if rlabel_raw else ""
    is_full = bool(manifest.get("is_full")) or rlabel_raw in ("", "full", "00-00-00_end", "local")
    final_name = (
        f"{date_pfx}{safe_title} [{safe_vid}]_RU.mkv"
        if is_full
        else f"{date_pfx}{safe_title} [{safe_vid}]_{rlabel}_RU.mkv"
    )
    final_mkv = _resolve_safe_child(work_dir, final_name, f"{safe_vid}_RU.mkv")
    tmp_final = _temp_output_path(final_mkv)
    dst_iso = _iso639_2(dst_lang, "rus")
    src_iso = _iso639_2(src_lang, "und")

    print(f"[Final Mux] Сборка MKV без перекодирования видео: {final_mkv}", flush=True)
    emit_progress("mux", 90.0, f"Упаковка {final_mkv.name}...", stage_base_pct + stage_span_pct * 0.95, f"{overall_label}Финальная сборка MKV")
    try:
        with heavy_lock_ctx:
            if is_raw_mode:
                mux_cmd = [
                    cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "warning",
                    "-ss", "0.000", "-i", str(video_media),
                    "-i", str(mixed_m4a),
                ]
                if media_delta >= -0.05:
                    mux_cmd.extend(["-ss", f"{max(0.0, media_delta):.3f}", "-i", str(bg_audio_media)])
                else:
                    mux_cmd.extend(["-itsoffset", f"{abs(media_delta):.3f}", "-ss", "0.000", "-i", str(bg_audio_media)])
                if raw_max_dur is not None:
                    mux_cmd.extend(["-t", f"{float(raw_max_dur):.3f}"])
                mux_cmd.extend([
                    "-map", "0:v:0", "-map", "1:a:0", "-map", "2:a:0",
                    "-c:v", "copy", "-c:a:0", "copy", "-c:a:1", "copy",
                    "-avoid_negative_ts", "make_zero", "-shortest",
                    "-disposition:a:0", "default", "-disposition:a:1", "0",
                    "-metadata:s:a:0", f"language={dst_iso}", "-metadata:s:a:0", "title=RU Dub (Adaptive 30/100)",
                    "-metadata:s:a:1", f"language={src_iso}", "-metadata:s:a:1", "title=Original 100%",
                    str(tmp_final),
                ])
            else:
                mux_cmd = [
                    cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "warning",
                    "-i", str(video_media), "-i", str(mixed_m4a),
                    "-map", "0:v:0", "-map", "1:a:0", "-map", "0:a:0",
                    "-c:v", "copy", "-c:a:0", "copy", "-c:a:1", "copy",
                    "-disposition:a:0", "default", "-disposition:a:1", "0",
                    "-metadata:s:a:0", f"language={dst_iso}", "-metadata:s:a:0", "title=RU Dub (Adaptive 30/100)",
                    "-metadata:s:a:1", f"language={src_iso}", "-metadata:s:a:1", "title=Original 100%",
                    str(tmp_final),
                ]
            run_cmd(mux_cmd, timeout=7200.0)
            info = ffprobe_info(cfg, tmp_final)
            streams = info.get("streams", [])
            dur = float((info.get("format") or {}).get("duration") or 0.0)
            if dur <= 1.0 or len(streams) < 3 or (total_orig_dur > 5.0 and dur < total_orig_dur * 0.85):
                raise RuntimeError(f"Поврежден итоговый MKV {final_mkv.name}: dur={dur:.2f}s (ожидалось ~{total_orig_dur:.2f}s), streams={len(streams)}")
            os.replace(tmp_final, final_mkv)
    finally:
        if tmp_final.exists():
            tmp_final.unlink(missing_ok=True)

    for tmp_w in dub_parts_dir.glob("*.wav"):
        tmp_w.unlink(missing_ok=True)
    (dub_parts_dir / "concat_wavs.txt").unlink(missing_ok=True)
    mixed_m4a.unlink(missing_ok=True)
    if delete_orig:
        if is_raw_mode:
            _cleanup_raw_av_files(work_dir)
            print("[Cleanup] Удалены временные raw_video.webm / raw_audio.m4a / _raw_meta.json после проверки _RU.mkv", flush=True)
        elif video_media.name == "orig.mkv" and video_media.parent.resolve() == work_dir.resolve():
            video_media.unlink(missing_ok=True)
            print(f"[Cleanup] Удален временный {video_media.name} после проверки _RU.mkv", flush=True)
    print("\n[DONE - Final MKV Ready]", flush=True)
    print(f"File: {final_mkv}", flush=True)
    print(f"Duration: {dur:.2f}s | Streams: {len(streams)}", flush=True)
    return final_mkv


def _resolve_part_workdir(
    cfg: Dict[str, Any],
    base_meta: Dict[str, Any],
    start_sec: float,
    end_sec: Optional[float],
    max_height: int,
    explicit_workdir: Optional[Path] = None,
    force: bool = False,
    part_num: Optional[int] = None,
) -> Tuple[Path, Path, float, bool, Optional[float], str, float]:
    """Resolve canonical part workdir consistently for both main download and O3 Tail Audio Overlap."""
    vid = base_meta["id"]
    title = base_meta.get("title") or vid
    is_live = bool(base_meta.get("is_live"))
    stream_date = extract_stream_date(base_meta)
    vod_dur = float(base_meta.get("duration") or 0.0)
    is_full_video = (not is_live) and (start_sec <= 0.5) and (end_sec is None or (vod_dur > 0 and end_sec >= vod_dur))
    eff_end = None if is_full_video else end_sec
    range_label = format_part_label(
        start_sec, eff_end, block_sec=14400, is_full=is_full_video,
        part_num=part_num, total_dur=vod_dur,
    )
    exp_dur = vod_dur if is_full_video else (max(0.0, eff_end - start_sec) if eff_end is not None else max(0.0, vod_dur - start_sec))

    use_explicit = False
    if explicit_workdir and explicit_workdir.exists():
        if _workdir_matches_video(cfg, explicit_workdir, vid, allow_external_empty=True):
            use_explicit = True
            ex_mp = explicit_workdir / "manifest.json"
            if ex_mp.exists():
                try:
                    ex_m = json.loads(ex_mp.read_text(encoding="utf-8"))
                    if isinstance(ex_m, dict) and ex_m.get("max_height") is not None and int(ex_m["max_height"]) != int(max_height):
                        print(f"[Warn] Игнорирую explicit_workdir '{explicit_workdir.name}': качество {ex_m['max_height']}p != {max_height}p.", flush=True)
                        use_explicit = False
                except Exception:
                    pass
        else:
            print(f"[Warn] Игнорирую explicit_workdir '{explicit_workdir.name}': не совпадает с video_id={vid}.", flush=True)

    if use_explicit and explicit_workdir is not None:
        work_dir = explicit_workdir
    else:
        existing = find_existing_for_id(cfg, vid)

        def _matches_completed(e: Dict[str, Any]) -> bool:
            if not (e.get("has_orig") or e.get("ru_mkv")):
                return False
            if exp_dur > 0:
                return existing_covers_block(e, start_sec, exp_dur, max_height=max_height)
            return (
                e.get("range_start_sec") is not None
                and abs(float(e["range_start_sec"]) - start_sec) <= 60.0
                and (e.get("is_full") or e.get("range_end_sec") is None)
                and (e.get("max_height") in (None, max_height))
            )

        def _matches_partial_cache(e: Dict[str, Any]) -> bool:
            if not e.get("has_cache"):
                return False
            if e.get("max_height") not in (None, max_height):
                return False
            if is_full_video and e.get("is_full"):
                return True
            if e.get("range_label") == range_label:
                return True
            e_rs = e.get("range_start_sec")
            if e_rs is None or abs(float(e_rs) - start_sec) > 5.0:
                return False
            e_re = e.get("range_end_sec")
            if eff_end is None:
                if e_re is None:
                    return True
                if is_live and abs(float(e_re) - (start_sec + 14400.0)) <= 120.0:
                    return True
                return False
            if e_re is not None and abs(float(e_re) - eff_end) <= 5.0:
                return True
            if is_live and e_re is None and abs(float(eff_end) - (start_sec + 14400.0)) <= 120.0:
                return True
            return False

        cands = [e for e in existing if _matches_completed(e) or _matches_partial_cache(e)]
        cands.sort(
            key=lambda e: (
                bool(e.get("ru_mkv")),
                bool(e.get("has_orig")),
                bool(e.get("has_cache")),
                float(e.get("orig_dur_sec") or 0.0),
            ),
            reverse=True,
        )
        date_pfx = format_date_prefix(stream_date)
        default_dir = (
            Path(cfg["downloads_dir"]) / f"{date_pfx}{sanitize_filename(title, 50)}_{vid}"
            if is_full_video
            else Path(cfg["downloads_dir"]) / f"{date_pfx}{sanitize_filename(title, 50)}_{vid}_{range_label}"
        )
        work_dir = Path(cands[0]["workdir"]) if (cands and not force) else default_dir
    return work_dir, work_dir / "orig.mkv", vod_dur, is_full_video, eff_end, range_label, exp_dur


def download_range_workdir(
    cfg: Dict[str, Any],
    url: str,
    max_height: int,
    start_sec: float,
    end_sec: Optional[float],
    chunk_sec: int,
    workers: int,
    explicit_workdir: Optional[Path] = None,
    keep_cache: bool = False,
    force: bool = False,
    stage_base_pct: float = 0.0,
    stage_span_pct: float = 100.0,
    overall_label: str = "",
    part_num: Optional[int] = None,
    predub_opts: Optional[Dict[str, Any]] = None,
    route_mode: str = "auto",
    direct_raw_mode: bool = False,
    nvme_heavy_lock: Optional[threading.Lock] = None,
    vot_semaphore: Optional[threading.Semaphore] = None,
    abort_coord: Optional[_AbortCoordinator] = None,
    tail_preload_handle: Optional[TailPreloadHandle] = None,
    on_video_progress_tail: Optional[Callable[[float], None]] = None,
) -> Path:
    if end_sec is not None and end_sec <= start_sec:
        raise ValueError(f"Некорректный диапазон: end ({end_sec:.1f}) <= start ({start_sec:.1f})")
    eff_route = _normalize_route_mode(route_mode if route_mode is not None else cfg.get("route_mode", "auto"))
    trust_env = (eff_route != "direct")
    print(f"[Probe] Проверка метаданных: {url}", flush=True)
    if _yt_cookies_args(cfg):
        print(f"[Auth] YouTube cookies: {cfg.get('_yt_cookies_label') or 'активны'}", flush=True)
    probe_client = "" if _yt_cookies_args(cfg) else "youtube:player_client=ios,web_safari,android_vr;formats=missing_pot"
    base_meta = get_ytdlp_metadata(
        cfg,
        url,
        probe_client,
        live_from_start=False,
        route_mode=eff_route,
    )
    vid = base_meta["id"]
    title = base_meta.get("title") or vid
    is_live = bool(base_meta.get("is_live"))
    stream_date = extract_stream_date(base_meta)

    work_dir, orig_mkv, _, is_full_video, end_sec, range_label, exp_dur = _resolve_part_workdir(
        cfg, base_meta, start_sec, end_sec, max_height,
        explicit_workdir=explicit_workdir, force=force, part_num=part_num,
    )
    work_dir.mkdir(parents=True, exist_ok=True)
    _bound_dl_sink = getattr(_PROGRESS_SINK_TLS, "sink", None)

    def dl_cb(pct: float, detail: str) -> None:
        ov = stage_base_pct + stage_span_pct * 0.85 * (max(0.0, pct) / 100.0)
        emit_progress("download", pct, detail, ov, f"{overall_label}Скачивание {pct:.0f}%", sink=_bound_dl_sink)

    orig_valid_dur = _probe_media_valid(cfg, orig_mkv, min_streams=2) if (not force) else 0.0
    raw_audio_info: Optional[Dict[str, Any]] = None
    if (not force) and orig_valid_dur <= 1.0:
        raw_audio_info = _validate_raw_av_workdir(cfg, work_dir, expected_max_height=max_height)

    wd_mf_path = work_dir / "manifest.json"
    if (not force) and wd_mf_path.exists():
        try:
            wd_mf = json.loads(wd_mf_path.read_text(encoding="utf-8"))
            if isinstance(wd_mf, dict) and wd_mf.get("max_height") is not None and int(wd_mf["max_height"]) != int(max_height):
                print(f"[Warn] Качество в папке ({wd_mf['max_height']}p) не совпадает с {max_height}p - скачиваю заново.", flush=True)
                orig_valid_dur = 0.0
                raw_audio_info = None
                _cleanup_raw_av_files(work_dir)
                for c_sub in ("_cache", "_vod_cache", "_hls_cache"):
                    shutil.rmtree(work_dir / c_sub, ignore_errors=True)
                for old_ru in work_dir.glob("*_RU.mkv"):
                    if old_ru.is_file() and (not old_ru.name.endswith("_FULL_RU.mkv")):
                        old_ru.unlink(missing_ok=True)
        except Exception:
            pass
    if orig_valid_dur > 1.0 and exp_dur > 60.0 and orig_valid_dur < exp_dur * 0.85:
        print(f"[Warn] Готовый {orig_mkv.name} короче ожидаемого ({orig_valid_dur:.1f}с < {exp_dur:.1f}с) - скачиваю заново.", flush=True)
        orig_valid_dur = 0.0
        for old_ru in work_dir.glob("*_RU.mkv"):
            if old_ru.is_file() and (not old_ru.name.endswith("_FULL_RU.mkv")):
                old_ru.unlink(missing_ok=True)
    if raw_audio_info is not None and exp_dur > 60.0 and float(raw_audio_info.get("sidx_duration_sec") or 0.0) < exp_dur * 0.85:
        print(
            f"[Warn] Готовые raw-потоки короче ожидаемого ({float(raw_audio_info.get('sidx_duration_sec') or 0.0):.1f}с < {exp_dur:.1f}с) - скачиваю заново.",
            flush=True,
        )
        raw_audio_info = None
        _cleanup_raw_av_files(work_dir)
        for old_ru in work_dir.glob("*_RU.mkv"):
            if old_ru.is_file() and (not old_ru.name.endswith("_FULL_RU.mkv")):
                old_ru.unlink(missing_ok=True)
    if force:
        _cleanup_raw_av_files(work_dir)
        for old_ru in work_dir.glob("*_RU.mkv"):
            if old_ru.is_file() and (not old_ru.name.endswith("_FULL_RU.mkv")):
                old_ru.unlink(missing_ok=True)

    predub_mgr: Optional[_AudioPreDubManager] = None

    def _cancel_tail_handle() -> None:
        if tail_preload_handle is not None and tail_preload_handle.predub_mgr is not None:
            try:
                tail_preload_handle.predub_mgr.cancel()
                tail_preload_handle.predub_mgr.wait_complete()
            except Exception:
                pass

    def _make_predub_mgr() -> Optional[_AudioPreDubManager]:
        nonlocal predub_mgr
        if predub_opts is None:
            return None
        mgr = _AudioPreDubManager(
            cfg,
            work_dir,
            chunk_sec,
            token=str(predub_opts.get("token") or ""),
            src_lang=str(predub_opts.get("src_lang") or "en"),
            dst_lang=str(predub_opts.get("dst_lang") or "ru"),
            auto_upload=bool(predub_opts.get("auto_upload", False)),
            force_redub=bool(predub_opts.get("force_redub", False)),
            vot_semaphore=vot_semaphore,
        )
        predub_mgr = mgr
        predub_opts["_active_mgr"] = mgr
        return mgr

    def _on_preload_mismatch_factory() -> Optional[Callable[..., None]]:
        fresh = _make_predub_mgr()
        return fresh.start_from_audio if fresh is not None else None

    adopted_mgr: Optional[_AudioPreDubManager] = None
    preloaded_sig: Optional[Dict[str, Any]] = None
    has_reusable_source = (not force) and (orig_valid_dur > 1.0 or raw_audio_info is not None)
    if has_reusable_source or force:
        _cancel_tail_handle()
    elif predub_opts is not None:
        if (
            tail_preload_handle is not None
            and tail_preload_handle.preload_ok
            and tail_preload_handle.predub_mgr is not None
            and tail_preload_handle.predub_mgr.started
            and (not is_live)
        ):
            predub_mgr = tail_preload_handle.predub_mgr
            predub_opts["_active_mgr"] = predub_mgr
            adopted_mgr = predub_mgr
            preloaded_sig = tail_preload_handle.sig
        else:
            _cancel_tail_handle()
            predub_mgr = _make_predub_mgr()

    on_audio_cb = predub_mgr.start_from_audio if predub_mgr is not None else None

    try:
        if orig_valid_dur > 1.0 and not force:
            raw_audio_info = None
            print(f"[Reuse] Найден готовый {orig_mkv} ({orig_mkv.stat().st_size/(1024**3):.2f} ГБ, {orig_valid_dur:.1f}с), пропускаю скачивание.", flush=True)
            dl_cb(100.0, "Используется уже скачанный orig.mkv")
        elif raw_audio_info is not None and not force:
            raw_gb = (int(raw_audio_info.get("raw_video_size") or 0) + int(raw_audio_info.get("raw_audio_size") or 0)) / (1024 ** 3)
            print(
                f"[Reuse O2] Найдены готовые прямые потоки raw_video+raw_audio ({raw_gb:.2f} ГБ, {float(raw_audio_info.get('sidx_duration_sec') or 0.0):.1f}с), пропускаю скачивание.",
                flush=True,
            )
            dl_cb(100.0, "Используются готовые raw потоки")
        elif is_live:
            print(f"[Live] Стрим в эфире. Поиск DASH-потоков <= {max_height}p...", flush=True)
            _, video_fmt, audio_fmt = pick_live_dash_formats(cfg, url, max_height, route_mode=eff_route)
            print(
                f"[Formats] Видео: itag={video_fmt['format_id']} ({video_fmt.get('width')}x{video_fmt.get('height')}@{video_fmt.get('fps')} {video_fmt.get('vcodec')})"
                f" | Аудио: itag={audio_fmt['format_id']} ({audio_fmt.get('acodec')})",
                flush=True,
            )
            head_sq = probe_head_seq(video_fmt["url"], int(start_sec // 5), trust_env=trust_env)
            if head_sq < 0:
                head_sq = probe_head_seq(audio_fmt["url"], int(start_sec // 5), trust_env=trust_env)
            live_c = _live_clients(cfg)
            if head_sq < 0 and len(live_c) > 1:
                try:
                    _, alt_v, alt_a = pick_live_dash_formats(
                        cfg,
                        url,
                        max_height,
                        client_args=live_c[1],
                        prefer_v_id=str(video_fmt.get("format_id") or ""),
                        prefer_a_id=str(audio_fmt.get("format_id") or ""),
                        route_mode=eff_route,
                    )
                    alt_head = probe_head_seq(alt_v["url"], int(start_sec // 5), trust_env=trust_env)
                    if alt_head < 0:
                        alt_head = probe_head_seq(alt_a["url"], int(start_sec // 5), trust_env=trust_env)
                    if alt_head >= 0:
                        video_fmt, audio_fmt = alt_v, alt_a
                        head_sq = alt_head
                        print(
                            f"[Live] Переключение стартового узла на {_url_host(video_fmt['url']) or 'unknown'}",
                            flush=True,
                        )
                except YtDlpAuthError:
                    raise
                except Exception:
                    pass
            sq_start = max(0, int(start_sec // 5))
            if end_sec is None:
                if head_sq < 0:
                    raise RuntimeError("Не удалось определить текущий край LIVE-стрима (сервер не вернул X-Head-Seqnum). Повторите попытку или задайте конечное время.")
                sq_end = head_sq
            else:
                sq_end = int(math.ceil(end_sec / 5.0)) - 1
                if head_sq < 0:
                    print(f"[Warn] Не удалось определить край стрима (X-Head-Seqnum); качаем запрошенный интервал sq={sq_start}..{sq_end}.", flush=True)
                elif sq_end > head_sq:
                    print(f"[Warn] Запрошенный конец sq={sq_end} больше края стрима sq={head_sq}; ограничиваем sq={head_sq}.", flush=True)
                    sq_end = head_sq
            if sq_end < sq_start:
                raise RuntimeError(f"Пустой диапазон сегментов sq={sq_start}..{sq_end}")

            cache_dir = work_dir / "_cache"
            v_raw, a_raw = download_dash_range(
                cfg, url, max_height, video_fmt, audio_fmt, sq_start, sq_end, cache_dir, workers,
                keep_cache=keep_cache, force=force, progress_cb=dl_cb, on_audio_ready=on_audio_cb,
                route_mode=eff_route, abort_coord=abort_coord,
            )
            print(f"[Mux] Сборка исходного {orig_mkv.name}...", flush=True)
            emit_progress("mux", 90.0, "Сборка orig.mkv...", stage_base_pct + stage_span_pct * 0.88, f"{overall_label}Сборка orig.mkv")
            tmp_orig = _temp_output_path(orig_mkv)
            lock_ctx = nvme_heavy_lock if nvme_heavy_lock is not None else contextlib.nullcontext()
            try:
                with lock_ctx:
                    run_cmd([
                        cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "warning",
                        "-i", str(v_raw), "-i", str(a_raw), "-c", "copy", "-avoid_negative_ts", "make_zero", str(tmp_orig),
                    ], timeout=7200.0)
                    dur = _probe_media_valid(cfg, tmp_orig, min_streams=2)
                    if dur <= 1.0:
                        raise RuntimeError(f"Некорректный собранный {orig_mkv.name}: dur={dur}")
                    os.replace(tmp_orig, orig_mkv)
            finally:
                if tmp_orig.exists():
                    tmp_orig.unlink(missing_ok=True)
            print(f"[Mux] Проверен {orig_mkv.name}: {dur:.2f}s ({dur / 3600:.2f}ч)", flush=True)
            if not keep_cache and cache_dir.exists():
                shutil.rmtree(cache_dir, ignore_errors=True)
        else:
            download_vod_to_orig(
                cfg, url, max_height, start_sec, end_sec, orig_mkv,
                force=force, progress_cb=dl_cb, on_audio_ready=on_audio_cb,
                workers=workers, route_mode=eff_route, direct_raw_mode=direct_raw_mode,
                nvme_heavy_lock=nvme_heavy_lock, abort_coord=abort_coord,
                adopted_predub_mgr=adopted_mgr, preloaded_sig=preloaded_sig,
                on_preload_mismatch_factory=_on_preload_mismatch_factory,
                on_video_progress_tail=on_video_progress_tail,
            )
            if not orig_mkv.exists():
                raw_audio_info = _load_raw_meta(work_dir)
    except Exception:
        active_cur = (predub_opts or {}).get("_active_mgr") or predub_mgr
        if active_cur is not None:
            active_cur.cancel()
            active_cur.wait_complete()
        raise

    def sl_cb(pct: float, detail: str) -> None:
        ov = stage_base_pct + stage_span_pct * (0.90 + 0.10 * pct / 100.0)
        emit_progress("slice", pct, detail, ov, f"{overall_label}Подготовка аудио-кусков", sink=_bound_dl_sink)

    active_cur = (predub_opts or {}).get("_active_mgr") or predub_mgr
    manifest_path = create_cloud_stubs_and_manifest(
        cfg, work_dir, orig_mkv, url, vid, title, range_label, chunk_sec, progress_cb=sl_cb,
        stream_date=stream_date, range_start_sec=start_sec, range_end_sec=end_sec, is_full=is_full_video,
        max_height=max_height, predub_mgr=active_cur, raw_audio_info=raw_audio_info,
    )
    print(f"Manifest: {manifest_path}", flush=True)
    return work_dir


def cmd_download(cfg: Dict[str, Any], args: argparse.Namespace) -> None:
    require_tools(cfg, ["yt_dlp", "ffmpeg", "ffprobe"])
    dl_override = getattr(args, "downloads_dir", None)
    if dl_override is not None:
        dl_dir = _apply_downloads_dir_override(cfg, dl_override)
        assert dl_dir is not None
        dl_dir.mkdir(parents=True, exist_ok=True)
        print(f"[OutDir] Папка сохранения: {cfg['downloads_dir']}", flush=True)
    url = args.url.strip()
    max_height = int(re.sub(r"\D+", "", str(args.quality)) or cfg.get("default_quality", 1440))
    start_sec = parse_time_sec(args.start) or 0.0
    end_sec = parse_time_sec(args.end)
    chunk_sec = int(args.chunk_sec or cfg.get("cloud_chunk_sec", 14400))
    workers = int(args.workers or cfg.get("workers", 12))
    route_mode = _normalize_route_mode(getattr(args, "route_mode", None) or cfg.get("route_mode", "auto"))
    wd = Path(args.workdir) if args.workdir else None
    work_dir = download_range_workdir(
        cfg, url, max_height, start_sec, end_sec, chunk_sec, workers,
        explicit_workdir=wd, keep_cache=args.keep_cache, force=args.force,
        route_mode=route_mode,
    )
    emit_progress("done", 100.0, "Шаг скачивания завершен", 100.0, "Готово")
    print(f"Work folder: {work_dir}", flush=True)


def cmd_prep_local(cfg: Dict[str, Any], args: argparse.Namespace) -> None:
    require_tools(cfg, ["ffmpeg", "ffprobe"])
    dl_override = getattr(args, "downloads_dir", None)
    if dl_override is not None:
        dl_dir = _apply_downloads_dir_override(cfg, dl_override)
        assert dl_dir is not None
        dl_dir.mkdir(parents=True, exist_ok=True)
        print(f"[OutDir] Папка сохранения: {cfg['downloads_dir']}", flush=True)
    src = Path(args.file).resolve()
    if not src.exists():
        raise FileNotFoundError(f"Файл не найден: {src}")
    chunk_sec = int(args.chunk_sec or cfg.get("cloud_chunk_sec", 14400))
    work_dir = Path(args.workdir) if args.workdir else _local_workdir_for(cfg, src)
    work_dir.mkdir(parents=True, exist_ok=True)
    dest_orig = work_dir / src.name
    if not dest_orig.exists():
        try:
            os.link(src, dest_orig)
        except OSError:
            dest_orig = src

    manifest_path = create_cloud_stubs_and_manifest(
        cfg, work_dir, dest_orig, "local", src.stem, src.stem, "local", chunk_sec, is_full=True
    )
    m = json.loads(manifest_path.read_text(encoding="utf-8"))
    m["orig_abs_path"] = str(src)
    tmp_m = manifest_path.with_suffix(".tmp")
    tmp_m.write_text(json.dumps(m, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_m, manifest_path)
    emit_progress("done", 100.0, "Нарезка завершена", 100.0, "Готово")
    print(f"[DONE] Папка: {work_dir}", flush=True)


def cmd_dub(cfg: Dict[str, Any], args: argparse.Namespace) -> None:
    work_dir = Path(args.workdir).resolve()
    urls: Optional[List[str]] = list(args.urls) if args.urls else None
    local_mp3s = [Path(p) for p in args.local_mp3] if args.local_mp3 else None
    require_tools(cfg, ["ffmpeg", "ffprobe"] if local_mp3s else ["ffmpeg", "ffprobe", "vot_cli"])
    env_tok = os.environ.get("STREAMDUB_YANDEX_TOKEN")
    if args.token is not None:
        token = args.token
        if args.token.strip():
            cfg["yandex_oauth_token"] = args.token.strip()
            update_raw_config({"yandex_oauth_token": cfg["yandex_oauth_token"]})
    elif env_tok is not None:
        token = env_tok
    else:
        token = str(cfg.get("yandex_oauth_token", ""))
    dub_workdir(
        cfg,
        work_dir,
        urls=urls,
        local_mp3s=local_mp3s,
        token=token,
        src_lang=args.lang or cfg.get("source_lang", "en"),
        dst_lang=args.reslang or cfg.get("target_lang", "ru"),
        no_lively=args.no_lively,
        retranslate=args.retranslate,
        delete_orig=args.delete_orig,
        auto_upload=args.auto_upload,
    )
    emit_progress("done", 100.0, "Готово", 100.0, "Готово")


def merge_mkvs(
    cfg: Dict[str, Any],
    inputs: List[Path],
    out_path: Path,
    src_lang: str = "en",
    dst_lang: str = "ru",
) -> Path:
    if len(inputs) < 2:
        raise RuntimeError("Для склейки нужно минимум 2 MKV-файла.")
    for p in inputs:
        if not p.exists():
            raise FileNotFoundError(f"Файл не найден: {p}")

    out_path = out_path.resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    need_reencode, all_v, all_a, sum_in_durs = _probe_merge_signatures(cfg, inputs)
    dst_iso = _iso639_2(dst_lang, "rus")
    src_iso = _iso639_2(src_lang, "und")
    tmp_out = _temp_output_path(out_path)
    try:
        if not need_reencode:
            list_file = out_path.with_suffix(".concat.txt")
            with list_file.open("w", encoding="utf-8") as f:
                for p in inputs:
                    safe_p = str(p).replace("'", "'\\''")
                    f.write(f"file '{safe_p}'\n")
            try:
                emit_progress("merge", 50.0, f"Склейка {len(inputs)} файлов в {out_path.name}...")
                copy_cmd = [
                    cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "warning",
                    "-f", "concat", "-safe", "0", "-i", str(list_file),
                    "-map", "0:v", "-map", "0:a", "-c", "copy",
                ]
                n_a_copy = min(len(aus) for aus in all_a) if all_a else 0
                if n_a_copy >= 2:
                    copy_cmd.extend([
                        "-disposition:a:0", "default", "-disposition:a:1", "0",
                        "-metadata:s:a:0", f"language={dst_iso}", "-metadata:s:a:0", "title=RU Dub (Adaptive 30/100)",
                        "-metadata:s:a:1", f"language={src_iso}", "-metadata:s:a:1", "title=Original 100%",
                    ])
                copy_cmd.append(str(tmp_out))
                run_cmd(copy_cmd, timeout=7200.0)
            finally:
                if list_file.exists():
                    list_file.unlink()
        else:
            print("[Merge] Обнаружены разные кодеки/параметры частей, выполняю совместимую склейку с нормализацией...", flush=True)
            emit_progress("merge", 30.0, f"Нормализация и склейка {len(inputs)} частей в {out_path.name}...")
            first_v = next((vs[0] for vs in all_v if vs), {})
            w = max(2, (int(first_v.get("width") or 1920) // 2) * 2)
            h = max(2, (int(first_v.get("height") or 1080) // 2) * 2)
            n_a = max(1, min(len(aus) for aus in all_a if aus) if any(all_a) else 1)
            if any(len(aus) < n_a for aus in all_a):
                raise RuntimeError("Не у всех частей присутствует аудиодорожка для склейки.")

            cmd: List[str] = [cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "warning"]
            for p in inputs:
                cmd.extend(["-i", str(p)])

            f_parts: List[str] = []
            concat_in: List[str] = []
            for i in range(len(inputs)):
                f_parts.append(
                    f"[{i}:v:0]scale={w}:{h}:force_original_aspect_ratio=decrease,"
                    f"pad={w}:{h}:(ow-iw)/2:(oh-ih)/2,setsar=1,format=yuv420p[v{i}]"
                )
                concat_in.append(f"[v{i}]")
                for ai in range(n_a):
                    f_parts.append(f"[{i}:a:{ai}]aresample=44100:async=1:first_pts=0,aformat=channel_layouts=stereo[a{i}_{ai}]")
                    concat_in.append(f"[a{i}_{ai}]")

            out_a_labels = "".join(f"[outa{ai}]" for ai in range(n_a))
            f_parts.append(f"{''.join(concat_in)}concat=n={len(inputs)}:v=1:a={n_a}[outv]{out_a_labels}")
            cmd.extend(["-filter_complex", ";".join(f_parts), "-map", "[outv]"])
            for ai in range(n_a):
                cmd.extend(["-map", f"[outa{ai}]"])
            cmd.extend(["-c:v", "libx264", "-preset", "veryfast", "-crf", "18", "-c:a", "aac", "-b:a", "192k"])
            if n_a >= 2:
                cmd.extend([
                    "-disposition:a:0", "default", "-disposition:a:1", "0",
                    "-metadata:s:a:0", f"language={dst_iso}", "-metadata:s:a:0", "title=RU Dub (Adaptive 30/100)",
                    "-metadata:s:a:1", f"language={src_iso}", "-metadata:s:a:1", "title=Original 100%",
                ])
            cmd.append(str(tmp_out))
            run_cmd(cmd, timeout=7200.0)

        out_info = ffprobe_info(cfg, tmp_out)
        out_streams = out_info.get("streams", [])
        dur = float((out_info.get("format") or {}).get("duration") or 0.0)
        if dur <= 1.0 or len(out_streams) < 2 or (sum_in_durs > 0 and dur < sum_in_durs * 0.85):
            raise RuntimeError(f"Ошибка проверки склеенного MKV {out_path.name}: dur={dur:.2f}s (ожидалось ~{sum_in_durs:.2f}s), streams={len(out_streams)}")
        os.replace(tmp_out, out_path)
    finally:
        if tmp_out.exists():
            tmp_out.unlink(missing_ok=True)
    print(f"File: {out_path}", flush=True)
    print(f"[DONE] Склеено {len(inputs)} частей -> {out_path} ({dur:.2f}s)", flush=True)
    return out_path


def cmd_merge(cfg: Dict[str, Any], args: argparse.Namespace) -> None:
    inputs = [Path(p).resolve() for p in args.inputs]
    if getattr(args, "playlist_only", False):
        if len(inputs) < 2:
            raise RuntimeError("Для создания XSPF-плейлиста нужно минимум 2 MKV-файла.")
        for p in inputs:
            if not p.exists():
                raise FileNotFoundError(f"Файл не найден: {p}")
        out_p = Path(args.output)
        if out_p.suffix.lower() != ".xspf":
            out_p = out_p.with_suffix(".xspf")
        write_xspf_playlist(inputs, out_p, title=out_p.stem)
        emit_progress("done", 100.0, "VLC-плейлист (.xspf) создан", 100.0, "Готово")
        return
    require_tools(cfg, ["ffmpeg", "ffprobe"])
    merge_mkvs(
        cfg,
        inputs,
        Path(args.output),
        src_lang=str(cfg.get("source_lang", "en")),
        dst_lang=str(cfg.get("target_lang", "ru")),
    )
    emit_progress("done", 100.0, "Склейка завершена", 100.0, "Готово")


def _resolve_pipeline_route_mode(
    cfg: Dict[str, Any],
    url: str,
    max_height: int,
    requested_route: str = "auto",
) -> str:
    """Resolve auto route_mode via one bounded 4 MB A/B probe keeping proxy and direct URLs separated."""
    req = _normalize_route_mode(requested_route)
    if req in ("proxy", "direct"):
        return req
    try:
        proxies = urllib.request.getproxies()
    except Exception:
        proxies = {}
    if not proxies:
        return "direct"
    try:
        probe_client = "" if _yt_cookies_args(cfg) else "youtube:player_client=ios,web_safari,android_vr;formats=missing_pot"
        base_meta = get_ytdlp_metadata(cfg, url, probe_client, live_from_start=False, route_mode="proxy")
        if bool(base_meta.get("is_live")):
            return "proxy"
    except YtDlpAuthError:
        raise
    except Exception:
        return "proxy"

    def _probe_speed_mb_s(mode: str) -> float:
        trust = (mode != "direct")
        sess = _make_http_session(2, trust_env=trust)
        try:
            for c_arg in _vod_clients(cfg)[:2]:
                try:
                    m = get_ytdlp_metadata(cfg, url, c_arg, live_from_start=False, route_mode=mode)
                    picked = _pick_compact_vod_formats(m, max_height)
                    if not picked:
                        continue
                    vf, _ = picked
                    v_url = str(vf.get("url") or "")
                    if not v_url or "c=ANDROID_VR" in v_url:
                        continue
                    hdrs = vf.get("http_headers", {})
                    v_sz = int(vf.get("filesize") or 0)
                    b0 = min(1024 * 1024, max(0, v_sz - 1)) if v_sz > 2 * 1024 * 1024 else 0
                    b1 = b0 + (4 * 1024 * 1024) - 1
                    if v_sz > 0:
                        b1 = min(v_sz - 1, b1)
                    if b1 <= b0:
                        continue
                    t0 = time.monotonic()
                    data, _ = _http_range_get(
                        v_url, hdrs, b0, b1,
                        timeout=(6.0, 12.0), session=sess, fresh_conn=False, trust_env=trust,
                    )
                    dt = max(0.05, time.monotonic() - t0)
                    return (len(data) / (1024 * 1024)) / dt
                except YtDlpAuthError:
                    raise
                except Exception:
                    continue
            return 0.0
        finally:
            if sess is not None:
                try:
                    sess.close()
                except Exception:
                    pass

    proxy_spd = _probe_speed_mb_s("proxy")
    direct_spd = _probe_speed_mb_s("direct")
    print(f"[Route A/B] proxy={proxy_spd:.2f} МБ/с | direct={direct_spd:.2f} МБ/с", flush=True)
    if direct_spd >= max(2.0, proxy_spd * 1.20):
        print("[Route] Выбран прямой маршрут (direct, --proxy \"\")", flush=True)
        return "direct"
    print("[Route] Выбран прокси-маршрут (proxy)", flush=True)
    return "proxy"


def cmd_pipeline(cfg: Dict[str, Any], args: argparse.Namespace) -> None:
    spec = json.loads(Path(args.spec_json).read_text(encoding="utf-8"))
    source = spec["source"].strip()
    is_local = Path(source).exists() and Path(source).is_file()
    max_height = int(spec.get("quality", cfg.get("default_quality", 1440)))
    chunk_sec = int(spec.get("chunk_sec", cfg.get("cloud_chunk_sec", 14400)))
    workers = int(spec.get("workers", cfg.get("workers", 12)))
    ranges: List[Dict[str, Any]] = spec.get("ranges") or [{"start": "00:00:00", "end": "end"}]
    cloud_mode = spec.get("cloud_mode", "auto")
    lively = bool(spec.get("lively", True))
    token = str(spec.get("token", cfg.get("yandex_oauth_token", ""))).strip()
    if token and token != cfg.get("yandex_oauth_token", ""):
        cfg["yandex_oauth_token"] = token
        update_raw_config({"yandex_oauth_token": token})
    src_lang = str(spec.get("lang", cfg.get("source_lang", "en")))
    dst_lang = str(spec.get("reslang", cfg.get("target_lang", "ru")))
    do_dub = bool(spec.get("do_dub", True))
    do_merge = bool(spec.get("merge", True)) and len(ranges) > 1 and do_dub
    delete_orig = bool(spec.get("delete_orig", False))
    force_dl = bool(spec.get("force_redownload", False))
    req_route = _normalize_route_mode(spec.get("route_mode", cfg.get("route_mode", "auto")))

    needed_tools = ["ffmpeg", "ffprobe"]
    if not is_local:
        needed_tools.append("yt_dlp")
    if do_dub:
        needed_tools.append("vot_cli")
    require_tools(cfg, needed_tools)

    eff_route = req_route if is_local else _resolve_pipeline_route_mode(cfg, source, max_height, req_route)
    direct_raw_mode = (not is_local) and do_dub and delete_orig

    raw_dl_override = spec.get("downloads_dir")
    if raw_dl_override is not None:
        dl_dir = _apply_downloads_dir_override(cfg, str(raw_dl_override))
        assert dl_dir is not None
        print(f"[OutDir] Папка сохранения: {cfg['downloads_dir']}", flush=True)
    else:
        dl_dir = Path(cfg.get("downloads_dir", BASE_DIR / "downloads"))
    dl_dir.mkdir(parents=True, exist_ok=True)
    free_gb = _get_free_gb(dl_dir)
    base_meta: Optional[Dict[str, Any]] = None
    disk_plan: Dict[str, Any] = {
        "allow_start": True,
        "allow_tail_audio": False,
        "allow_o3_overlap": False,
        "predicted_merge_ok": True,
        "fallback_playlist": False,
        "req_start_gb": 0.0,
        "free_gb": free_gb,
    }
    if not is_local:
        probe_client = "" if _yt_cookies_args(cfg) else "youtube:player_client=ios,web_safari,android_vr;formats=missing_pot"
        base_meta = get_ytdlp_metadata(cfg, source, probe_client, live_from_start=False, route_mode=eff_route)
        vid_pf = base_meta["id"]
        vod_dur_pf = float(base_meta.get("duration") or 0.0)
        ex_pf = find_existing_for_id(cfg, vid_pf)
        part_sizes_gb: List[float] = []
        done_mask: List[bool] = []
        for r in ranges:
            rs_pf = parse_time_sec(r.get("start", "00:00:00")) or 0.0
            re_pf = parse_time_sec(r.get("end", "end"))
            dur_pf = max(60.0, (re_pf - rs_pf) if re_pf is not None else max(300.0, vod_dur_pf - rs_pf))
            est_b = _estimate_range_bytes(base_meta, max_height, dur_pf, vod_dur_pf)
            part_sizes_gb.append(max(0.1, est_b / (1024 ** 3)))
            has_ru = False
            if (not spec.get("force_redub")) and (not force_dl):
                for ex_item in ex_pf:
                    if ex_item.get("ru_mkv") and existing_covers_block(ex_item, rs_pf, dur_pf, max_height=max_height):
                        if _probe_media_valid(cfg, Path(ex_item["ru_mkv"]), min_streams=3) > 1.0:
                            has_ru = True
                            break
            done_mask.append(has_ru)
        disk_plan = _compute_disk_plan(
            free_gb, part_sizes_gb, done_mask,
            delete_orig=delete_orig, want_merge=do_merge, want_o3_overlap=True,
        )
        print(
            f"[Disk O6] Свободно {disk_plan['free_gb']:.1f} ГБ | нужно для старта {disk_plan['req_start_gb']:.1f} ГБ | "
            f"TailAudio={'ON' if disk_plan['allow_tail_audio'] else 'OFF'} | "
            f"O3Overlap={'ON' if disk_plan['allow_o3_overlap'] else 'OFF'} | "
            f"прогноз merge={'OK' if disk_plan['predicted_merge_ok'] else 'XSPF'}",
            flush=True,
        )
        if not disk_plan["allow_start"]:
            hint = " Включите 'Удалять orig.mkv после сборки _RU.mkv' для экономии места." if not delete_orig else ""
            raise RuntimeError(
                f"Недостаточно свободного места на диске для старта: свободно {disk_plan['free_gb']:.1f} ГБ, "
                f"требуется минимум {disk_plan['req_start_gb']:.1f} ГБ.{hint}"
            )

    n_parts = len(ranges)
    ready_mkvs: List[Optional[Path]] = [None] * n_parts
    ready_lock = threading.Lock()
    abort_coord = _AbortCoordinator()
    vot_semaphore = threading.Semaphore(1)
    nvme_heavy_lock = threading.Lock()
    muxer = _ProgressMuxer()
    tail_preloads: Dict[int, TailPreloadHandle] = {}
    preload_pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    use_o3_overlap = bool(disk_plan.get("allow_o3_overlap") and do_dub and n_parts >= 2)
    post_pool: Optional[concurrent.futures.ThreadPoolExecutor] = (
        concurrent.futures.ThreadPoolExecutor(max_workers=1) if use_o3_overlap else None
    )
    post_fut: Optional[concurrent.futures.Future] = None

    def _has_cached_part(idx_k: int) -> bool:
        if is_local or base_meta is None or force_dl:
            return False
        rk = ranges[idx_k]
        sk = parse_time_sec(rk.get("start", "00:00:00")) or 0.0
        ek = parse_time_sec(rk.get("end", "end"))
        pk = int(rk["part_num"]) if rk.get("part_num") is not None else None
        exk = Path(rk["existing_workdir"]) if rk.get("existing_workdir") else None
        wdk, orig_k, _, _, _, _, _ = _resolve_part_workdir(
            cfg, base_meta, sk, ek, max_height, explicit_workdir=exk, force=False, part_num=pk,
        )
        if (wdk / "upload_to_cloud" / "_predub_meta.json").is_file():
            return True
        if orig_k.is_file() and _probe_media_valid(cfg, orig_k, min_streams=2) > 1.0:
            return True
        if _load_raw_meta(wdk) is not None and (wdk / "raw_video.webm").is_file() and (wdk / "raw_audio.m4a").is_file():
            return True
        for rp in wdk.glob("*_RU.mkv"):
            if rp.is_file() and (not rp.name.endswith("_FULL_RU.mkv")) and rp.stat().st_size > 1024 * 1024:
                return True
        return False

    try:
        for i, r in enumerate(ranges):
            if abort_coord.is_set():
                raise RuntimeError("Выполнение конвейера прервано")
            part_label = f"Часть {i + 1}/{n_parts}: " if n_parts > 1 else ""
            base_pct = (100.0 * i) / (n_parts + (0.2 if do_merge else 0.0))
            span_pct = 100.0 / (n_parts + (0.2 if do_merge else 0.0))

            tl_handle = tail_preloads.pop(i, None)
            if tl_handle is not None:
                while not tl_handle.audio_dl_done.wait(timeout=0.5):
                    if abort_coord.is_set():
                        raise RuntimeError("Ожидание предзагрузки прервано")
                if tl_handle.future is not None:
                    try:
                        tl_handle.future.result()
                    except Exception as pl_exc:
                        tl_handle.preload_ok = False
                        print(f"[TailPreload][Warn] Ошибка фоновой предзагрузки Части {i + 1}: {pl_exc}", flush=True)

            # Check if an already complete valid _RU.mkv exists before re-downloading
            ex_wd = Path(r["existing_workdir"]) if r.get("existing_workdir") else None
            if ex_wd:
                if not is_local:
                    vid_chk = extract_video_id(source)
                    if vid_chk and not _workdir_matches_video(cfg, ex_wd, vid_chk, allow_external_empty=False):
                        print(f"[Warn] Игнорирую existing_workdir '{ex_wd.name}': папка не относится к видео {vid_chk}.", flush=True)
                        ex_wd = None
                    elif (ex_wd / "manifest.json").exists():
                        try:
                            ex_m = json.loads((ex_wd / "manifest.json").read_text(encoding="utf-8"))
                            if isinstance(ex_m, dict) and ex_m.get("max_height") is not None and int(ex_m["max_height"]) != max_height:
                                print(f"[Warn] Игнорирую existing_workdir '{ex_wd.name}': качество {ex_m['max_height']}p != {max_height}p.", flush=True)
                                ex_wd = None
                        except Exception:
                            pass
                else:
                    if not _workdir_matches_local(ex_wd, Path(source).resolve()):
                        print(f"[Warn] Игнорирую existing_workdir '{ex_wd.name}': папка не относится к файлу {Path(source).name}.", flush=True)
                        ex_wd = None
                    elif (ex_wd / "manifest.json").exists():
                        try:
                            ex_m = json.loads((ex_wd / "manifest.json").read_text(encoding="utf-8"))
                            s_req = parse_time_sec(r.get("start", "00:00:00")) or 0.0
                            e_req = parse_time_sec(r.get("end", "end"))
                            req_slice = (s_req > 0.5) or (e_req is not None)
                            if isinstance(ex_m, dict):
                                ex_full = bool(ex_m.get("is_full"))
                                if req_slice and ex_full:
                                    ex_wd = None
                                elif (not req_slice) and (not ex_full):
                                    ex_wd = None
                                elif req_slice:
                                    ex_rs = float(ex_m.get("range_start_sec") or 0.0)
                                    ex_re = ex_m.get("range_end_sec")
                                    if abs(ex_rs - s_req) > 2.0 or ((e_req is None) != (ex_re is None)) or (e_req is not None and ex_re is not None and abs(float(ex_re) - e_req) > 2.0):
                                        ex_wd = None
                        except Exception:
                            pass
            if do_dub and not spec.get("force_redub") and not force_dl:
                cand_ru: Optional[Path] = None
                if ex_wd and ex_wd.exists():
                    ru_list = sorted(
                        p for p in ex_wd.glob("*_RU.mkv")
                        if p.is_file() and (not p.name.endswith("_FULL_RU.mkv"))
                    )
                    ex_mt = _orig_sources_mtime(ex_wd)
                    for rp in ru_list:
                        if ex_mt > 0 and rp.stat().st_mtime < ex_mt - 2.0:
                            continue
                        if _probe_media_valid(cfg, rp, min_streams=3) > 1.0:
                            cand_ru = rp
                            break
                elif not is_local:
                    vid_chk = extract_video_id(source)
                    s_chk = parse_time_sec(r.get("start", "00:00:00")) or 0.0
                    e_chk = parse_time_sec(r.get("end", "end"))
                    exp_chk = max(0.0, e_chk - s_chk) if e_chk is not None else 0.0
                    if vid_chk and exp_chk > 0:
                        for ex_item in find_existing_for_id(cfg, vid_chk):
                            if not ex_item.get("ru_mkv"):
                                continue
                            if existing_covers_block(ex_item, s_chk, exp_chk, max_height=max_height):
                                p_ru = Path(ex_item["ru_mkv"])
                                if _probe_media_valid(cfg, p_ru, min_streams=3) > 1.0:
                                    cand_ru = p_ru
                                    break
                if cand_ru:
                    if tl_handle is not None and tl_handle.predub_mgr is not None:
                        tl_handle.predub_mgr.cancel()
                        tl_handle.predub_mgr.wait_complete()
                    print(f"[Reuse] Найден готовый {cand_ru.name}, пропускаю скачивание и озвучку.", flush=True)
                    print(f"File: {cand_ru}", flush=True)
                    with ready_lock:
                        ready_mkvs[i] = cand_ru
                    with muxer.bind(f"reuse_{i}"):
                        emit_progress("done", 100.0, f"Переиспользован {cand_ru.name}", base_pct + span_pct, f"{part_label}Готовый MKV")
                    continue

            if is_local:
                src_p = Path(source).resolve()
                s_sec = parse_time_sec(r.get("start", "00:00:00")) or 0.0
                e_sec = parse_time_sec(r.get("end", "end"))
                if e_sec is not None and e_sec <= s_sec:
                    raise ValueError(f"Некорректный диапазон для локального файла: end ({e_sec:.1f}) <= start ({s_sec:.1f})")
                base_wd = _local_workdir_for(cfg, src_p)
                has_custom_slice = (s_sec > 0.5) or (e_sec is not None)
                if has_custom_slice:
                    rl = f"{fmt_hms(s_sec)}_{fmt_hms(e_sec) if e_sec is not None else 'end'}"
                    wd = base_wd.with_name(f"{base_wd.name}_{rl}")
                    wd.mkdir(parents=True, exist_ok=True)
                    dest_orig = wd / "orig.mkv"
                    if _probe_media_valid(cfg, dest_orig, min_streams=2) <= 1.0 or force_dl:
                        tmp_slice = _temp_output_path(dest_orig)
                        try:
                            trim_cmd = [cfg["ffmpeg"], "-y", "-hide_banner", "-loglevel", "warning"]
                            if s_sec > 0.5:
                                trim_cmd.extend(["-ss", f"{s_sec:.3f}"])
                            trim_cmd.extend(["-i", str(src_p)])
                            if e_sec is not None:
                                trim_cmd.extend(["-t", f"{max(1.0, e_sec - s_sec):.3f}"])
                            trim_cmd.extend(["-c", "copy", "-avoid_negative_ts", "make_zero", str(tmp_slice)])
                            run_cmd(trim_cmd, timeout=7200.0)
                            if _probe_media_valid(cfg, tmp_slice, min_streams=2) <= 1.0:
                                raise RuntimeError(f"Ошибка вырезки локального отрезка {dest_orig.name}")
                            os.replace(tmp_slice, dest_orig)
                        finally:
                            if tmp_slice.exists():
                                tmp_slice.unlink(missing_ok=True)
                    mp = create_cloud_stubs_and_manifest(
                        cfg, wd, dest_orig, "local", src_p.stem, src_p.stem, rl, chunk_sec,
                        range_start_sec=s_sec, range_end_sec=e_sec, is_full=False,
                    )
                else:
                    wd = base_wd
                    wd.mkdir(parents=True, exist_ok=True)
                    dest_orig = wd / src_p.name
                    if dest_orig.exists():
                        try:
                            if not os.path.samefile(src_p, dest_orig):
                                dest_orig.unlink(missing_ok=True)
                        except OSError:
                            dest_orig.unlink(missing_ok=True)
                    if not dest_orig.exists():
                        try:
                            os.link(src_p, dest_orig)
                        except OSError:
                            dest_orig = src_p
                    mp = create_cloud_stubs_and_manifest(cfg, wd, dest_orig, "local", src_p.stem, src_p.stem, "local", chunk_sec, is_full=True)
                m = json.loads(mp.read_text(encoding="utf-8"))
                if not has_custom_slice:
                    m["orig_abs_path"] = str(dest_orig.resolve())
                m["source_abs_path"] = str(src_p)
                tmp_m = mp.with_suffix(".tmp")
                tmp_m.write_text(json.dumps(m, ensure_ascii=False, indent=2), encoding="utf-8")
                os.replace(tmp_m, mp)

            predub_opts: Optional[Dict[str, Any]] = None
            if not is_local:
                s_sec = parse_time_sec(r.get("start", "00:00:00")) or 0.0
                e_sec = parse_time_sec(r.get("end", "end"))
                p_num = int(r["part_num"]) if r.get("part_num") is not None else None
                dl_span = span_pct * (0.45 if do_dub else 1.0)
                if do_dub:
                    predub_opts = {
                        "token": "" if ((not lively) or (not token)) else token,
                        "src_lang": src_lang,
                        "dst_lang": dst_lang,
                        "auto_upload": (cloud_mode == "auto"),
                        "force_redub": bool(spec.get("force_redub")),
                    }

                tail_cb: Optional[Callable[[float], None]] = None
                if (
                    do_dub
                    and disk_plan.get("allow_tail_audio")
                    and (not force_dl)
                    and (i + 1 < n_parts)
                    and base_meta is not None
                    and (not bool(base_meta.get("is_live")))
                    and (not _has_cached_part(i + 1))
                ):
                    def _trigger_next_tail(_pct: float, next_idx: int = i + 1) -> None:
                        if next_idx in tail_preloads or abort_coord.is_set() or base_meta is None:
                            return
                        rn = ranges[next_idx]
                        ns = parse_time_sec(rn.get("start", "00:00:00")) or 0.0
                        ne = parse_time_sec(rn.get("end", "end"))
                        npn = int(rn["part_num"]) if rn.get("part_num") is not None else None
                        nex = Path(rn["existing_workdir"]) if rn.get("existing_workdir") else None
                        nwd, _, _, _, ne_eff, _, _ = _resolve_part_workdir(
                            cfg, base_meta, ns, ne, max_height, explicit_workdir=nex, force=False, part_num=npn,
                        )
                        h_next = TailPreloadHandle(nwd)
                        tail_preloads[next_idx] = h_next
                        assert predub_opts is not None
                        h_next.future = preload_pool.submit(
                            _preload_vod_dash_audio,
                            cfg, source, max_height, ns, ne_eff, nwd, h_next, chunk_sec,
                            str(predub_opts["token"]), str(predub_opts["src_lang"]), str(predub_opts["dst_lang"]),
                            bool(predub_opts["auto_upload"]), bool(predub_opts["force_redub"]),
                            workers, eff_route, vot_semaphore, abort_coord,
                        )

                    tail_cb = _trigger_next_tail

                with muxer.bind(f"dl_{i}"):
                    wd = download_range_workdir(
                        cfg, source, max_height, s_sec, e_sec, chunk_sec, workers,
                        explicit_workdir=ex_wd, force=force_dl,
                        stage_base_pct=base_pct, stage_span_pct=dl_span, overall_label=part_label,
                        part_num=p_num, predub_opts=predub_opts,
                        route_mode=eff_route, direct_raw_mode=direct_raw_mode,
                        nvme_heavy_lock=nvme_heavy_lock, vot_semaphore=vot_semaphore,
                        abort_coord=abort_coord, tail_preload_handle=tl_handle,
                        on_video_progress_tail=tail_cb,
                    )

            active_predub = predub_opts.get("_active_mgr") if predub_opts else None
            if not do_dub:
                if active_predub is not None:
                    active_predub.cancel()
                    active_predub.wait_complete()
                continue

            # Reuse already assembled valid _RU.mkv only if fresh relative to orig.mkv / raw_av and matching expected duration/height
            existing_ru = sorted(
                p for p in wd.glob("*_RU.mkv")
                if p.is_file() and (not p.name.endswith("_FULL_RU.mkv"))
            )
            valid_ex_ru: Optional[Path] = None
            if not spec.get("force_redub") and not force_dl:
                orig_mt = _orig_sources_mtime(wd)
                wd_exp_dur = 0.0
                if (wd / "manifest.json").exists():
                    try:
                        _wm = json.loads((wd / "manifest.json").read_text(encoding="utf-8"))
                        wd_exp_dur = float(_wm.get("orig_duration_sec") or 0.0)
                    except Exception:
                        pass
                for rp in existing_ru:
                    if orig_mt > 0 and rp.stat().st_mtime < orig_mt - 2.0:
                        continue
                    ru_dur = _probe_media_valid(cfg, rp, min_streams=3)
                    if ru_dur <= 1.0:
                        continue
                    if wd_exp_dur > 5.0 and ru_dur < wd_exp_dur * 0.85:
                        continue
                    valid_ex_ru = rp
                    break
            if valid_ex_ru:
                if active_predub is not None:
                    active_predub.cancel()
                    active_predub.wait_complete()
                print(f"[Reuse] Найден готовый {valid_ex_ru.name}", flush=True)
                print(f"File: {valid_ex_ru}", flush=True)
                with ready_lock:
                    ready_mkvs[i] = valid_ex_ru
                continue

            dub_base = base_pct + span_pct * 0.45
            dub_span = span_pct * 0.55

            def _run_part_dub(
                part_i: int = i,
                part_wd: Path = wd,
                db: float = dub_base,
                ds: float = dub_span,
                pl: str = part_label,
                pmgr: Optional[_AudioPreDubManager] = active_predub,
            ) -> None:
                try:
                    with muxer.bind(f"dub_{part_i}"):
                        mkv = dub_workdir(
                            cfg, part_wd,
                            token=token,
                            src_lang=src_lang,
                            dst_lang=dst_lang,
                            no_lively=(not lively) or (not token),
                            delete_orig=delete_orig,
                            auto_upload=(cloud_mode == "auto"),
                            stage_base_pct=db,
                            stage_span_pct=ds,
                            overall_label=pl,
                            predub_mgr=pmgr,
                            nvme_heavy_lock=nvme_heavy_lock,
                            vot_semaphore=vot_semaphore,
                            cancel_event=abort_coord.event,
                        )
                    with ready_lock:
                        ready_mkvs[part_i] = mkv
                except Exception:
                    if pmgr is not None:
                        pmgr.cancel()
                        pmgr.wait_complete()
                    raise

            if post_pool is not None:
                if post_fut is not None:
                    post_fut.result()
                post_fut = post_pool.submit(_run_part_dub)
            else:
                _run_part_dub()

        if post_fut is not None:
            post_fut.result()
            post_fut = None
    except Exception:
        abort_coord.trigger()
        raise
    finally:
        for h_rem in list(tail_preloads.values()):
            if h_rem.predub_mgr is not None:
                try:
                    h_rem.predub_mgr.cancel()
                    h_rem.predub_mgr.wait_complete()
                except Exception:
                    pass
            h_rem.audio_dl_done.wait(timeout=3.0)
        tail_preloads.clear()
        if post_fut is not None:
            try:
                post_fut.result()
            except Exception:
                pass
        preload_pool.shutdown(wait=True, cancel_futures=True)
        if post_pool is not None:
            post_pool.shutdown(wait=True, cancel_futures=True)

    ordered_ready_mkvs = [p for p in ready_mkvs if p is not None]
    if do_merge and len(ordered_ready_mkvs) >= 2:
        manifest0 = json.loads((ordered_ready_mkvs[0].parent / "manifest.json").read_text(encoding="utf-8"))
        vid = sanitize_filename(str(manifest0.get("video_id") or "video"), 64)
        date_pfx = format_date_prefix(str(manifest0.get("stream_date") or ""))
        safe_title = sanitize_filename(manifest0.get("title", "video"), 65)
        is_complete_merge = False
        total_blocks_m = len(ordered_ready_mkvs)
        if not is_local:
            try:
                probe_client = "" if _yt_cookies_args(cfg) else "youtube:player_client=ios,web_safari,android_vr;formats=missing_pot"
                m_meta = get_ytdlp_metadata(cfg, source, probe_client, live_from_start=False, route_mode=eff_route)
                is_live_m = bool(m_meta.get("is_live"))
                dur_m = float(m_meta.get("duration") or 0.0)
                vid_m = str(m_meta.get("id") or manifest0.get("video_id") or vid)
                ex_m = find_existing_for_id(cfg, vid_m)
                blocks_m = build_suggested_ranges(dur_m, ex_m, is_live=is_live_m)
                total_blocks_m = max(len(blocks_m), len(ordered_ready_mkvs))
                is_complete_merge = (
                    (not is_live_m)
                    and len(blocks_m) >= 2
                    and all(bool((b.get("existing") or {}).get("ru_mkv")) and Path(b["existing"]["ru_mkv"]).exists() for b in blocks_m)
                )
            except Exception:
                is_complete_merge = False
        out_sfx = "_FULL_RU.mkv" if is_complete_merge else f"_PARTIAL_{len(ordered_ready_mkvs)}of{total_blocks_m}_RU.mkv"
        merged_out = Path(cfg["downloads_dir"]) / f"{date_pfx}{safe_title} [{vid}]{out_sfx}"
        total_parts_bytes = sum(p.stat().st_size for p in ordered_ready_mkvs if p.exists())
        need_reencode_m = _parts_need_reencode(cfg, ordered_ready_mkvs)
        req_merge_gb = _merge_required_gb(total_parts_bytes, need_reencode_m)
        free_merge_gb = _get_free_gb(merged_out.parent)
        if free_merge_gb < req_merge_gb:
            pl_path = merged_out.with_suffix(".xspf")
            write_xspf_playlist(ordered_ready_mkvs, pl_path, title=f"{date_pfx}{safe_title} [{vid}]")
            print(
                f"[Merge Skip] Недостаточно места для merge_mkvs ({free_merge_gb:.1f} ГБ < {req_merge_gb:.1f} ГБ) - "
                f"создан VLC-плейлист {pl_path.name} без объединения.",
                flush=True,
            )
            merged_info = {
                "complete": is_complete_merge,
                "skipped_merge_low_disk": True,
                "output_path": str(pl_path),
                "playlist_path": str(pl_path),
                "free_gb": free_merge_gb,
                "required_gb": req_merge_gb,
                "parts": [str(p) for p in ordered_ready_mkvs],
                "part_workdirs": [str(p.parent) for p in ordered_ready_mkvs],
            }
            print("@@MERGED_INFO " + json.dumps(merged_info, ensure_ascii=False), flush=True)
        else:
            emit_progress("merge", 20.0, f"Склейка {len(ordered_ready_mkvs)} частей...", 92.0, "Финальная склейка частей MKV")
            merge_mkvs(cfg, ordered_ready_mkvs, merged_out, src_lang=src_lang, dst_lang=dst_lang)
            merged_info = {
                "complete": is_complete_merge,
                "skipped_merge_low_disk": False,
                "output_path": str(merged_out),
                "parts": [str(p) for p in ordered_ready_mkvs],
                "part_workdirs": [str(p.parent) for p in ordered_ready_mkvs],
            }
            print("@@MERGED_INFO " + json.dumps(merged_info, ensure_ascii=False), flush=True)
    elif do_dub and not is_local and ordered_ready_mkvs:
        try:
            mp0 = ordered_ready_mkvs[0].parent / "manifest.json"
            manifest0 = json.loads(mp0.read_text(encoding="utf-8")) if mp0.exists() else {}
            vid = str(manifest0.get("video_id") or extract_video_id(source) or "")
            if vid:
                probe_client = "" if _yt_cookies_args(cfg) else "youtube:player_client=ios,web_safari,android_vr;formats=missing_pot"
                base_meta = get_ytdlp_metadata(
                    cfg,
                    source,
                    probe_client,
                    live_from_start=False,
                    route_mode=eff_route,
                )
                title_now = str(base_meta.get("title") or manifest0.get("title") or vid)
                is_live_now = bool(base_meta.get("is_live"))
                dur_now = float(base_meta.get("duration") or 0.0)
                date_now = extract_stream_date(base_meta) or str(manifest0.get("stream_date") or "")
                ex_now = find_existing_for_id(cfg, vid)
                blocks_now = build_suggested_ranges(dur_now, ex_now, is_live=is_live_now)
                ms = evaluate_merge_readiness(cfg, vid, title_now, date_now, dur_now, is_live_now, blocks_now, ex_now)
                if ms.get("can_prompt_merge"):
                    print("@@MERGE_READY " + json.dumps(ms, ensure_ascii=False), flush=True)
        except Exception as exc:
            print(f"[Warn] Проверка готовности автосклейки не удалась: {exc}", flush=True)

    emit_progress("done", 100.0, "Все выбранные задачи выполнены!", 100.0, "Готово!")


def cmd_check_env(args: argparse.Namespace) -> None:
    diag = collect_diagnostics(load_raw_config())
    if args.json:
        print(json.dumps(diag, ensure_ascii=False, indent=2), flush=True)
    else:
        print(format_diagnostics_text(diag), flush=True)
    if not diag.get("ready"):
        raise SystemExit(1)


def main() -> None:
    for stream in (sys.stdout, sys.stderr):
        try:
            if hasattr(stream, "reconfigure"):
                stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    cfg = load_config()
    parser = argparse.ArgumentParser(description="YouTube Stream/VOD Downloader & Adaptive Dubber for VLC")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_chk = sub.add_parser("check-env", help="Check Python packages and external CLI tools")
    p_chk.add_argument("--json", action="store_true")

    p_pr = sub.add_parser("probe", help="Inspect YouTube URL or local file and existing parts")
    p_pr.add_argument("--url", required=True)
    p_pr.add_argument("--route-mode", choices=["auto", "proxy", "direct"], default=None)
    p_pr.add_argument("--downloads-dir", default=None)

    p_dl = sub.add_parser("download", help="Download YouTube live range or VOD and slice audio stubs")
    p_dl.add_argument("--url", required=True)
    p_dl.add_argument("--start", default="00:00:00")
    p_dl.add_argument("--end", default="end")
    p_dl.add_argument("--quality", default=str(cfg.get("default_quality", 1440)))
    p_dl.add_argument("--chunk-sec", type=int, default=None)
    p_dl.add_argument("--workers", type=int, default=None)
    p_dl.add_argument("--route-mode", choices=["auto", "proxy", "direct"], default=None)
    p_dl.add_argument("--downloads-dir", default=None)
    p_dl.add_argument("--workdir", default=None)
    p_dl.add_argument("--keep-cache", action="store_true")
    p_dl.add_argument("--force", action="store_true")

    p_prep = sub.add_parser("prep-local", help="Slice cloud audio stubs from an existing local video file")
    p_prep.add_argument("--file", required=True)
    p_prep.add_argument("--chunk-sec", type=int, default=None)
    p_prep.add_argument("--downloads-dir", default=None)
    p_prep.add_argument("--workdir", default=None)

    p_dub = sub.add_parser("dub", help="Translate cloud stubs with vot-cli and mux dual-track MKV")
    p_dub.add_argument("--workdir", required=True)
    p_dub.add_argument("--urls", nargs="*", default=None)
    p_dub.add_argument("--local-mp3", nargs="*", default=None)
    p_dub.add_argument("--token", default=None)
    p_dub.add_argument("--lang", default=None)
    p_dub.add_argument("--reslang", default=None)
    p_dub.add_argument("--no-lively", action="store_true")
    p_dub.add_argument("--retranslate", action="store_true")
    p_dub.add_argument("--delete-orig", action="store_true")
    p_dub.add_argument("--auto-upload", action="store_true")

    p_mrg = sub.add_parser("merge", help="Concatenate multiple dual-track MKV parts without re-encoding")
    p_mrg.add_argument("--output", required=True)
    p_mrg.add_argument("--playlist-only", action="store_true")
    p_mrg.add_argument("inputs", nargs="+")

    p_pip = sub.add_parser("pipeline", help="Run full automated multi-part pipeline from JSON spec")
    p_pip.add_argument("--spec-json", required=True)

    args = parser.parse_args()
    if args.cmd == "check-env":
        cmd_check_env(args)
    elif args.cmd == "probe":
        cmd_probe(cfg, args)
    elif args.cmd == "download":
        cmd_download(cfg, args)
    elif args.cmd == "prep-local":
        cmd_prep_local(cfg, args)
    elif args.cmd == "dub":
        cmd_dub(cfg, args)
    elif args.cmd == "merge":
        cmd_merge(cfg, args)
    elif args.cmd == "pipeline":
        cmd_pipeline(cfg, args)


if __name__ == "__main__":
    main()
