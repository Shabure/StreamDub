# StreamDub v2.0

Fast, portable **Rust GUI and CLI** for downloading long **YouTube streams and VODs** (10h+ recordings), **auto-dubbing / translating** them into Russian via **Yandex Voice-Over (VOT / `vot-cli`)** with **adaptive audio ducking (30% / 100%)**, and muxing **dual-track MKV** files with zero video re-encoding. Includes **auto-chunking into 4-hour segments** (14,400 s API limit) and a **headless NDJSON CLI bridge for AI agents** ([AGENTS.md](AGENTS.md)).

[Описание на русском](#описание-на-русском)

## Key Features

- **Pure Rust, single binary**: native GPU UI (`eframe`/`egui`) and fast async CLI (`tokio`) compiled into one `streamdub.exe` with no Python runtime required.
- **YouTube stream & VOD dubbing via Yandex VOT**: downloads long live/VOD streams using `yt-dlp` and generates Russian voice-over audio via `vot-cli` (with optional Yandex OAuth token for live voices).
- **Automatic 4-hour chunking**: splits long videos to match Yandex Translate API's 14,400 s limit, absorbs short tails (up to 5 s), and merges finished parts back into a single MKV (or outputs a VLC `.xspf` playlist if disk space is low).
- **Adaptive audio ducking (30% / 100%) & dual-track MKV**:
  - Track 1 (default): `RU Dub (Adaptive 30/100)` - dubbed voice at 100%, original audio smoothly ducked to 30% during speech and restored to 100% during pauses.
  - Track 2: `Original 100%` - untouched original audio track.
  - Video stream is copied directly with no re-encoding.
- **1-click dependency setup**: `streamdub setup` (or GUI button) fetches `vot-cli`, `yt-dlp`, and `ffmpeg`/`ffprobe` into local `bin/`.
- **AI-agent ready (headless CLI)**: every command supports `--json` (NDJSON event stream) and is documented in [AGENTS.md](AGENTS.md).
- **Privacy by default**: `config.json`, `cookies.txt`, `downloads/`, `bin/`, and logs are gitignored; tokens are automatically redacted (`[REDACTED]`) in logs and error output.

## Quick Start

### 1. Build from Source

Requires Rust (edition 2021). On Windows, use `x86_64-pc-windows-msvc` or `x86_64-pc-windows-gnu` (with MinGW/w64devkit `as.exe`). The compiled `streamdub.exe` runs standalone without Python or build tools:

```bash
git clone https://github.com/Shabure/StreamDub.git
cd StreamDub
cargo build --release
```

### 2. Install Tools & Run

```bash
streamdub setup
streamdub check-env
streamdub auto --url "https://www.youtube.com/watch?v=VIDEO_ID" --quality 1440 --json
```

Double-click `streamdub.exe` (no arguments) to launch the desktop GUI.

---

## Описание на русском

Портативное приложение на чистом Rust (единый бинарник без Python-рантайма) для скачивания длинных YouTube VOD и LIVE-записей (включая 10+ часовые стримы), автоматического перевода и озвучки (дубляжа) на русский язык через Яндекс (`vot-cli`) с адаптивным приглушением оригинала (30% / 100%) и сборки двухдорожечного MKV без перекодирования видео.

### Возможности

- **Чистый Rust**: нативный GPU-интерфейс (`eframe`/`egui`) и быстрый асинхронный CLI (`tokio`) в одном файле `streamdub.exe`.
- **Установка утилит в 1 клик**: команда `streamdub setup` (или кнопка в GUI) сама скачивает `vot-cli`, `yt-dlp` и `ffmpeg`/`ffprobe` в локальную папку `bin/`, не засоряя Git бинарниками.
- **Умное дробление по 4 часа**: автоматически учитывает ограничение API Яндекс Перевода (14400 с), поглощает короткий хвост до 5 с и склеивает готовые части в единый MKV (либо создает `.xspf` плейлист при нехватке места).
- **Двухдорожечный MKV без перекодирования видео**:
  - Дорожка 1 (по умолчанию): `RU Dub (Adaptive 30/100)` - голос 100%, фон приглушается до 30% во время речи и плавно возвращается к 100%.
  - Дорожка 2: `Original 100%` - оригинальный звук без изменений.
- **Мост для AI-агентов**: все команды поддерживают `--json` (NDJSON-поток событий) и описаны в [AGENTS.md](AGENTS.md). Никаких лишних MCP-серверов не требуется.
- **Приватность**: `config.json`, `cookies.txt`, `downloads/`, `bin/` и логи исключены через `.gitignore`, а токены автоматически маскируются (`[REDACTED]`) в логах и сообщениях об ошибках.

### Быстрый старт

#### 1. Сборка из исходников

Требуется Rust (edition 2021). На Windows для сборки из исходников нужен тулчейн `x86_64-pc-windows-msvc` (Visual Studio Build Tools) либо `x86_64-pc-windows-gnu` с MinGW/w64devkit (`as.exe` для `raw-dylib` библиотек импорта). Сам скомпилированный бинарник `streamdub.exe` работает автономно без Python, компилятора и дополнительных рантаймов:

```bash
git clone https://github.com/Shabure/StreamDub.git
cd StreamDub
cargo build --release
```

Готовый файл появится по пути `target/release/streamdub.exe` (на Linux/macOS: `target/release/streamdub`). Скопируйте его в корень папки `StreamDub`.

#### 2. Установка внешних утилит

```bash
streamdub setup
```

Проверка готовности окружения:

```bash
streamdub check-env
```

#### 3. Запуск GUI

Запустите `streamdub.exe` двойным кликом (без аргументов). Доступны две вкладки:

- **1. Мастер (Авто)** - вставка ссылки YouTube или выбор файла, разбор на 4-часовые части, выбор качества/папки сохранения/языка/маршрута сети, живые голоса Яндекса, запуск и отмена с живым прогрессом.
- **2. Ручной режим, склейка и утилиты** - нарезка локального видео (`prep-local`), доозвучка рабочей папки (`dub` с автовыгрузкой, ручными URL или локальными MP3), склейка MKV или генерация `.xspf`, установка/обновление утилит в 1 клик.

### Использование CLI

Полный автоматический цикл по ссылке:

```bash
streamdub auto --url "https://www.youtube.com/watch?v=VIDEO_ID" --quality 1440 --json
```

Проверка ссылки и доступных диапазонов:

```bash
streamdub probe --url "https://www.youtube.com/watch?v=VIDEO_ID" --json
```

Нарезка локального файла под озвучку:

```bash
streamdub prep-local --file "./video.mkv"
```

Сборка готовой рабочей папки с локальными MP3:

```bash
streamdub dub --workdir "./downloads/local_video" --local-mp3 "./part1.mp3"
```

Склейка нескольких частей MKV (или создание VLC-плейлиста):

```bash
streamdub merge --output "./downloads/full_RU.mkv" "./part1_RU.mkv" "./part2_RU.mkv"
streamdub merge --playlist-only --output "./downloads/full_RU.xspf" "./part1_RU.mkv" "./part2_RU.mkv"
```

### Конфигурация и безопасность

- Шаблон настроек: `config.example.json`. Рабочий файл `config.json` создается локально и игнорируется Git.
- Для YouTube с авторизацией положите файл `cookies.txt` рядом с бинарником (никогда не коммитьте его!).
- Токен Яндекс Перевода для живых голосов можно передавать через переменную окружения `STREAMDUB_YANDEX_TOKEN` или сохранять в локальном `config.json`.

## Лицензия

MIT
