# Папка локальных бинарников StreamDub

Эта папка хранит внешние обновляемые утилиты локально (в `.gitignore` исключены все файлы здесь, кроме этого `README.md`), чтобы не коммитить тяжелые исполняемые файлы в Git.

Автоматическая установка под текущую ОС и архитектуру выполняется одной командой (или кнопкой в GUI):

```bash
streamdub setup
```

Выборочная установка:

```bash
streamdub setup --only vot
streamdub setup --only ytdlp
streamdub setup --only ffmpeg
```

При желании сюда можно вручную положить `ffmpeg`, `ffprobe`, `yt-dlp`, `vot-cli` или `node` (`*.exe` на Windows) - `streamdub` найдет их в `bin/` раньше системного `PATH`.
