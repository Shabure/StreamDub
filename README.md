# StreamDub

Портативный кроссплатформенный инструмент (Windows, Linux, macOS) для быстрой загрузки VOD и LIVE-записей YouTube в 2K/4K, автоматического перевода и озвучки на русский язык через Яндекс (`vot-cli`) с приглушением оригинала (30% / 100%) и сборки MKV без перекодирования видео.

## Возможности

- Работа через графический интерфейс (`app_gui.py`) и CLI (`stream_dub.py`).
- Поддержка Windows, Linux и macOS: автопоиск `ffmpeg`, `ffprobe`, `yt-dlp`, `vot-cli`, `node`/`deno`/`bun` и `vlc`.
- Быстрое скачивание длинных 10+ часовых стримов, параллельная нарезка и предозвучка чанков, переключение маршрута сети (`auto` / `proxy` / `direct`).
- Настраиваемая папка сохранения (по умолчанию `downloads` рядом со скриптами, либо любой другой локальный или внешний диск).
- Сборка готовых частей `_RU.mkv` в общий MKV или XSPF-плейлист при нехватке места на диске.

## Требования

- Python 3.9 или новее с поддержкой `tkinter`.
- `ffmpeg` и `ffprobe` в системном `PATH` или в папке `bin/`.
- `vot-cli` (`python bootstrap.py --install-vot` скачает официальный бинарник под вашу ОС в `bin/`).
- Python-зависимости из `requirements.txt` (`requests`, `yt-dlp[default]`) ставятся автоматически в `.venv` при первом запуске лаунчера.
- Опционально: `Node.js` (или `deno`/`bun`) для YouTube JS-рантайма и `VLC` для кнопки быстрого открытия результата.

## Быстрый старт

### 1. Клонирование и установка `vot-cli`

```bash
git clone git@github.com:Shabure/StreamDub.git
cd StreamDub
python bootstrap.py --install-vot
```

На Linux / macOS используйте `python3`:

```bash
python3 bootstrap.py --install-vot
```

### 2. Запуск GUI

- **Windows**: запустите двойным кликом `StreamDub.bat` (или `python app_gui.py`).
- **Linux**: выполните `chmod +x StreamDub.sh && ./StreamDub.sh`.
- **macOS**: выполните `chmod +x StreamDub.sh StreamDub.command` и запустите двойным кликом `StreamDub.command` в Finder или `./StreamDub.sh` из терминала.

Для проверки окружения без запуска окна:

```bash
python bootstrap.py --check
```

## Папка сохранения и конфигурация

- По умолчанию рабочие файлы и готовые видео сохраняются в `downloads/` рядом с программой (`"downloads_dir": "downloads"` в `config.json`).
- В GUI (первая вкладка, поле "Папка сохранения:") можно выбрать или ввести любую другую папку/диск, увидеть актуальный остаток места и сбросить путь кнопкой "По умолчанию".
- Файл `config.json` создается локально из настроек по умолчанию (`config.example.json` служит шаблоном) и **не отслеживается в Git**.
- Если в системе уже есть личный `config.json` и `cookies.txt`, держите их только локально и не добавляйте в коммиты (`cookies.txt` содержит вашу сессию YouTube, а `config.json` может содержать `yandex_oauth_token`).

## Примеры CLI (`stream_dub.py`)

Проверка метаданных и уже скачанных частей:

```bash
python stream_dub.py probe --url "https://www.youtube.com/watch?v=VIDEO_ID" --downloads-dir "S:/Streams"
```

Загрузка диапазона в заданную папку:

```bash
python stream_dub.py download --url "https://www.youtube.com/watch?v=VIDEO_ID" --start 00:00:00 --end 02:00:00 --quality 1440 --downloads-dir "S:/Streams"
```

Подготовка локального видеофайла к озвучке:

```bash
python stream_dub.py prep-local --file "/path/to/video.mkv" --downloads-dir "/path/to/output"
```

## Работа с Git и откат версий

Проверка статуса и истории:

```bash
git status
git log --oneline --decorate -n 10
```

Обновление локальной копии на новом ПК:

```bash
git pull origin main
```

Откат к стабильному тегу или коммиту:

```bash
git checkout v1.0.0
# либо сброс ветки main на нужный тег (осторожно с локальными правками)
git reset --hard v1.0.0
```
