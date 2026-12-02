# Папка для локальных бинарников StreamDub

Эта папка хранит внешние утилиты локально (в `.gitignore` исключены все файлы здесь, кроме этого `README.md`), чтобы не загружать тяжелые исполняемые файлы в Git.

Автоматическая установка `vot-cli` под текущую ОС и архитектуру (Windows x64, Linux x64/arm64, macOS x64/arm64):

```bash
python bootstrap.py --install-vot
```

На Linux / macOS:

```bash
python3 bootstrap.py --install-vot
```

В эту же папку при желании можно положить локальные `ffmpeg`, `ffprobe`, `yt-dlp` или `node` (`ffmpeg.exe`, `ffprobe.exe`, `yt-dlp.exe`, `node.exe` на Windows) - `portable_env.py` найдет их автоматически раньше системного `PATH`.
