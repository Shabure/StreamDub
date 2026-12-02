from __future__ import annotations

import argparse
import importlib.util
import json
import os
import platform
import shutil
import stat
import subprocess
import sys
import tarfile
import urllib.request
import zipfile
from pathlib import Path

from portable_env import (
    BASE_DIR,
    REQUIREMENTS_PATH,
    check_python_requirements,
    collect_diagnostics,
    format_diagnostics_text,
    resolve_python_console,
    resolve_pythonw,
)


def _configure_stdio() -> None:
    for stream in (sys.stdout, sys.stderr):
        try:
            if hasattr(stream, "reconfigure"):
                stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass


def _venv_python_path(venv_dir: Path | None = None) -> Path:
    root = BASE_DIR / ".venv" if venv_dir is None else venv_dir
    if os.name == "nt":
        return root / "Scripts" / "python.exe"
    return root / "bin" / "python"


def _is_in_local_venv(python_exe: Path) -> bool:
    venv_dir = (BASE_DIR / ".venv").resolve()
    try:
        python_exe.resolve().relative_to(venv_dir)
        return True
    except ValueError:
        return False


def _verify_imports_in_python(python_exe: Path) -> bool:
    code = (
        "import portable_env; "
        "reqs = portable_env.check_python_requirements(); "
        "bad = [r['spec'] for r in reqs if not r.get('ok', r['installed'])]; "
        "print(', '.join(bad)); "
        "raise SystemExit(1 if bad else 0)"
    )
    res = subprocess.run(
        [str(python_exe), "-c", code],
        cwd=str(BASE_DIR),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=30,
    )
    if res.returncode != 0:
        detail = (res.stdout or res.stderr or "").strip()
        if detail:
            print(f"[ERROR] Не удалось подтвердить зависимости после установки: {detail}", flush=True)
        return False
    return True


def _install_requirements(target_py: Path) -> Path:
    venv_dir = BASE_DIR / ".venv"
    venv_py = _venv_python_path(venv_dir)

    if _is_in_local_venv(target_py):
        print("[Bootstrap] Устанавливаю недостающие зависимости в локальном окружении .venv...", flush=True)
        subprocess.run(
            [str(target_py), "-m", "pip", "install", "-r", str(REQUIREMENTS_PATH)],
            check=True,
            timeout=300,
        )
        return target_py

    try:
        if not venv_py.is_file():
            print(f"[Bootstrap] Создаю изолированное окружение {venv_dir}...", flush=True)
            subprocess.run(
                [str(target_py), "-m", "venv", str(venv_dir)],
                check=True,
                timeout=120,
            )
        if venv_py.is_file():
            if _verify_imports_in_python(venv_py):
                print("[Bootstrap] Локальное окружение .venv уже содержит все нужные модули.", flush=True)
                return venv_py
            print("[Bootstrap] Устанавливаю Python-модули из requirements.txt в .venv...", flush=True)
            subprocess.run(
                [str(venv_py), "-m", "pip", "install", "-r", str(REQUIREMENTS_PATH)],
                check=True,
                timeout=300,
            )
            return venv_py
    except Exception as exc:
        print(f"[Warn] Не удалось подготовить .venv ({exc}), пробую pip install --user...", flush=True)

    subprocess.run(
        [str(target_py), "-m", "pip", "install", "--user", "-r", str(REQUIREMENTS_PATH)],
        check=True,
        timeout=300,
    )
    return target_py


def _collect_diagnostics_for_python(target_py: Path) -> dict:
    cur_py = Path(resolve_python_console()).resolve()
    if target_py.resolve() == cur_py:
        return collect_diagnostics()

    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"
    res = subprocess.run(
        [
            str(target_py),
            "-c",
            "import json, portable_env; print(json.dumps(portable_env.collect_diagnostics(), ensure_ascii=False))",
        ],
        cwd=str(BASE_DIR),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=30,
    )
    if res.returncode == 0 and res.stdout.strip():
        try:
            return json.loads(res.stdout.strip().splitlines()[-1])
        except Exception:
            pass
    return collect_diagnostics()


def _target_vot_asset() -> tuple[str, str]:
    """Return (release_asset_filename, extracted_binary_name) for current OS and architecture."""
    if os.name == "nt":
        return ("vot-windows-x64.exe.zip", "vot-windows-x64.exe")
    arch = platform.machine().lower()
    is_arm = arch in ("arm64", "aarch64")
    if sys.platform == "darwin":
        if is_arm:
            return ("vot-darwin-arm64.tar.gz", "vot-darwin-arm64")
        return ("vot-darwin-x64.tar.gz", "vot-darwin-x64")
    if sys.platform.startswith("linux"):
        if is_arm:
            return ("vot-linux-arm64.tar.gz", "vot-linux-arm64")
        return ("vot-linux-x64.tar.gz", "vot-linux-x64")
    raise RuntimeError(f"Автоустановка vot-cli не поддерживается для ОС {sys.platform} ({platform.machine()})")


def _open_url_with_fallback(req: urllib.request.Request, timeout: float = 20.0):
    """Open URL with default system settings, falling back to direct connection on proxy errors."""
    try:
        return urllib.request.urlopen(req, timeout=timeout)
    except OSError as exc:
        if getattr(exc, "code", None) == 404:
            raise
        direct_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        return direct_opener.open(req, timeout=timeout)


def _is_safe_member_name(name: str) -> bool:
    norm = name.replace("\\", "/")
    if not norm or norm.startswith("/") or norm.endswith("/"):
        return False
    parts = [p for p in norm.split("/") if p]
    if any(p in ("..", ".") for p in parts):
        return False
    if len(parts[0]) >= 2 and parts[0][1] == ":":
        return False
    return True


def _extract_vot_binary(archive_path: Path, expected_name: str, dest_dir: Path) -> Path:
    """Safely extract only the expected vot-cli executable from .zip or .tar.gz into dest_dir."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    final_path = dest_dir / expected_name
    tmp_path = dest_dir / f".{expected_name}.tmp.{os.getpid()}"
    lower_name = archive_path.name.lower()

    try:
        extracted = False
        if lower_name.endswith(".zip"):
            with zipfile.ZipFile(archive_path, "r") as zf:
                for info in zf.infolist():
                    if info.is_dir() or not _is_safe_member_name(info.filename):
                        continue
                    base = Path(info.filename.replace("\\", "/")).name
                    if base.endswith(".map"):
                        continue
                    if base == expected_name:
                        with zf.open(info, "r") as src, tmp_path.open("wb") as dst:
                            shutil.copyfileobj(src, dst, length=65536)
                        extracted = True
                        break
        elif lower_name.endswith(".tar.gz") or lower_name.endswith(".tgz"):
            with tarfile.open(archive_path, "r:gz") as tf:
                for member in tf.getmembers():
                    if not member.isfile() or not _is_safe_member_name(member.name):
                        continue
                    base = Path(member.name.replace("\\", "/")).name
                    if base.endswith(".map"):
                        continue
                    if base == expected_name:
                        src = tf.extractfile(member)
                        if src is None:
                            continue
                        with src, tmp_path.open("wb") as dst:
                            shutil.copyfileobj(src, dst, length=65536)
                        extracted = True
                        break
        else:
            raise RuntimeError(f"Неизвестный формат архива vot-cli: {archive_path.name}")

        if not extracted or not tmp_path.is_file() or tmp_path.stat().st_size == 0:
            raise RuntimeError(f"В архиве {archive_path.name} не найден исполняемый файл {expected_name}")

        os.replace(tmp_path, final_path)
        if os.name != "nt":
            cur_mode = final_path.stat().st_mode
            os.chmod(final_path, cur_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH | 0o755)
        return final_path
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def install_vot_cli(dest_dir: Path = BASE_DIR / "bin", force: bool = False) -> Path:
    """Download and install the latest OS-matching FOSWLY/vot-cli release binary into dest_dir."""
    asset_name, bin_name = _target_vot_asset()
    dest_dir.mkdir(parents=True, exist_ok=True)
    target_path = dest_dir / bin_name
    if target_path.is_file() and not force:
        print(f"[OK] vot-cli уже установлен: {target_path}", flush=True)
        return target_path

    api_url = "https://api.github.com/repos/FOSWLY/vot-cli/releases/latest"
    req = urllib.request.Request(
        api_url,
        headers={
            "Accept": "application/vnd.github+json",
            "User-Agent": "StreamDub-Bootstrap",
        },
    )
    print(f"[Bootstrap] Получаю информацию о последнем релизе vot-cli ({asset_name})...", flush=True)
    with _open_url_with_fallback(req, timeout=20.0) as resp:
        release = json.loads(resp.read().decode("utf-8"))

    assets = release.get("assets") or []
    asset_url = ""
    for item in assets:
        if str(item.get("name") or "") == asset_name:
            asset_url = str(item.get("browser_download_url") or "")
            break
    if not asset_url:
        raise RuntimeError(f"Ассет {asset_name} не найден в релизе {release.get('tag_name', '?')}")

    tmp_archive = dest_dir / f".tmp_{os.getpid()}_{asset_name}"
    dl_req = urllib.request.Request(asset_url, headers={"User-Agent": "StreamDub-Bootstrap"})
    try:
        tag = release.get("tag_name") or "latest"
        print(f"[Bootstrap] Скачиваю vot-cli {tag}: {asset_name}...", flush=True)
        with _open_url_with_fallback(dl_req, timeout=120.0) as resp, tmp_archive.open("wb") as out:
            shutil.copyfileobj(resp, out, length=65536)
        installed = _extract_vot_binary(tmp_archive, bin_name, dest_dir)
        print(f"[OK] Установлен vot-cli: {installed}", flush=True)
        return installed
    finally:
        if tmp_archive.exists():
            try:
                tmp_archive.unlink()
            except OSError:
                pass


def cmd_install_vot(force: bool = False) -> int:
    try:
        install_vot_cli(BASE_DIR / "bin", force=force)
        return 0
    except Exception as exc:
        print(f"[ERROR] Не удалось установить vot-cli: {exc}", flush=True)
        return 1


def _write_launcher_file(launcher_path: str | None, target_py: Path) -> None:
    if not launcher_path:
        return
    pyw = resolve_pythonw(target_py)
    p = Path(launcher_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(str(pyw), encoding="utf-8")


def cmd_ensure(write_launcher: str | None) -> int:
    if sys.version_info < (3, 9):
        print(
            f"[ERROR] Требуется Python 3.9 или новее, обнаружен {sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}.",
            flush=True,
        )
        return 1

    if importlib.util.find_spec("tkinter") is None:
        print(
            "[ERROR] В текущем Python отсутствует модуль tkinter, необходимый для графического интерфейса.",
            flush=True,
        )
        return 1

    target_py = Path(resolve_python_console())
    venv_py = _venv_python_path()
    if (not _is_in_local_venv(target_py)) and venv_py.is_file() and _verify_imports_in_python(venv_py):
        target_py = venv_py
        missing = []
    else:
        reqs = check_python_requirements(REQUIREMENTS_PATH)
        missing = [r for r in reqs if not r.get("ok", r["installed"])]

    if missing:
        missing_str = ", ".join(
            f"{r['spec']} (сейчас {r['version']})" if r["installed"] and r.get("version") else r["spec"]
            for r in missing
        )
        print(f"[Bootstrap] Требуется установка/обновление Python-модулей: {missing_str}", flush=True)
        try:
            target_py = _install_requirements(target_py)
        except Exception as exc:
            print(f"[ERROR] Ошибка установки зависимостей из requirements.txt: {exc}", flush=True)
            return 1

        if not _verify_imports_in_python(target_py):
            print("[ERROR] После установки часть зависимостей по-прежнему недоступна.", flush=True)
            return 1

    diag = _collect_diagnostics_for_python(target_py)
    if not diag.get("python_ok") or not diag.get("tkinter_ok") or diag.get("missing_packages"):
        print(format_diagnostics_text(diag), flush=True)
        return 1

    _write_launcher_file(write_launcher, target_py)

    if diag.get("missing_required"):
        print("[WARN] Обнаружены не все обязательные внешние программы:", flush=True)
        print(format_diagnostics_text(diag), flush=True)
        if "vot_cli" in (diag.get("missing_required") or []):
            print("[Hint] Для автоустановки vot-cli выполните: python bootstrap.py --install-vot", flush=True)
        return 2

    print("[OK] Окружение и зависимости StreamDub готовы к запуску.", flush=True)
    return 0


def cmd_check() -> int:
    diag = collect_diagnostics()
    print(format_diagnostics_text(diag), flush=True)
    if diag.get("missing_required") or diag.get("missing_packages"):
        return 1
    return 0


def main() -> int:
    _configure_stdio()
    parser = argparse.ArgumentParser(description="StreamDub portable environment bootstrap and diagnostics")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--ensure", action="store_true", help="Ensure Python deps and write launcher path")
    group.add_argument("--check", action="store_true", help="Print full environment diagnostics")
    group.add_argument("--install-vot", action="store_true", help="Download OS-specific vot-cli binary into bin/")
    parser.add_argument("--write-launcher", default=None, help="Path to write resolved pythonw/python path")
    parser.add_argument("--force", action="store_true", help="Re-download vot-cli even if already installed")

    args = parser.parse_args()
    if args.check:
        return cmd_check()
    if args.install_vot:
        return cmd_install_vot(force=args.force)
    return cmd_ensure(args.write_launcher)


if __name__ == "__main__":
    raise SystemExit(main())
