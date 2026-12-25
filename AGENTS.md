# StreamDub AI Agent Playbook

StreamDub provides a direct `--json` CLI designed for AI agents without running an MCP server.

## 1. Check Environment and Install Tools

Run once before processing a stream:

```bash
streamdub check-env --json
```

If `ready` is `false`, install missing external tools (`vot-cli`, `yt-dlp`, `ffmpeg`/`ffprobe`) into `bin/`:

```bash
streamdub setup --json
```

Re-run `streamdub check-env --json` and confirm `"ready": true`.

## 2. Run Full Pipeline Automatically

Given a YouTube URL (VOD or LIVE) or local video path:

```bash
streamdub auto --url "<URL_OR_PATH>" --quality 1440 --json
```

Optional flags:
- `--start 00:00:00 --end 04:00:00` to process a specific time range.
- `--lang en --reslang ru` to set source/target languages.
- `--delete-orig` to remove temporary `orig.mkv` after verifying `_RU.mkv`.
- `--no-merge` to keep individual 4-hour part files separate.
- `--downloads-dir "<DIR>"` to save outputs into a custom directory.
- `--route-mode auto|proxy|direct` to control proxy routing.

Pass Yandex OAuth token via environment variable `STREAMDUB_YANDEX_TOKEN` (do NOT echo or commit tokens).

## 3. Probe Only (Inspect Before Downloading)

```bash
streamdub probe --url "<URL_OR_PATH>" --json
```

## 4. Manual Step-by-Step Commands

- Download range & slice 4-hour stubs:
  `streamdub download --url "<URL>" --start 00:00:00 --end 04:00:00 --quality 1440 --json`
- Slice stubs from a local video file:
  `streamdub prep-local --file "<VIDEO_PATH>" --json`
- Dub an existing workdir (auto-upload stubs or use `--local-mp3`):
  `streamdub dub --workdir "<WORKDIR>" --auto-upload --json`
- Merge multiple `_RU.mkv` parts (or emit VLC `.xspf` playlist):
  `streamdub merge --output "<OUT.mkv>" "<PART1.mkv>" "<PART2.mkv>" --json`
  `streamdub merge --playlist-only --output "<OUT.xspf>" "<PART1.mkv>" "<PART2.mkv>" --json`

## 5. NDJSON Output Contract

With `--json`, stdout emits one JSON object per line:
- `{"event":"log","level":"INFO|WARN","message":"..."}`
- `{"event":"progress","stage":"setup|download|slice|upload|translate|mix|mux|merge|done","pct":0..100,"detail":"...","overall_pct":...}`
- `{"event":"probe","data":{...}}`
- `{"event":"done","data":{"message":"...","parts":[...],"final_output":"...","playlist_output":"..."}}`
- `{"event":"error","message":"..."}`

## 6. Privacy Rules

- Never read, log, or commit `config.json`, `cookies.txt`, or tokens.
- Keep all downloaded media inside `downloads/` (gitignored).
