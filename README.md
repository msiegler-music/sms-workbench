# SMS Workbench

A zero-dependency, local-first Python + SQLite3 + FTS5 workbench for archiving, slimming, and browsing multi-gigabyte `SMS Backup & Restore` XML exports.

## Components

- **`ingest.py`** — Fault-tolerant `xml.sax` streaming parser that ingests `SMS Backup & Restore` XML exports into `messages.db` (SQLite3 + FTS5), deduplicates messages, backfills missing `media` paths on re-ingest, shards attachments into `media/<2-hex>/<sha1>.<ext>`, and resolves `@rcs.google.com` group participants into `thread_meta`.
- **`server.py`** — Local `ThreadingHTTPServer` web workbench (`http://127.0.0.1:8765`) featuring:
  - Windowed pagination (`▲ Load older` / `▼ Load newer`), date-jump, and per-thread media gallery
  - Full-text search (`FTS5`) with in-thread match stepping and jump-to-context
  - Thread list with message/attachment counts, byte sizes, date ranges, and server-side sorting
  - **Stats & Herd Analysis** tab (distribution by year/quarter/month, image vs. video breakdown, top attachments)
  - **Diet Strategy** tab (interactive tradeoff sliders, herd-analysis delta, live before/after image resample previews, and `diet.py` command generator)
- **`diet.py`** — Streaming XML filter with progress/ETA indicator to slim exports by message date, attachment date, max attachment/video size, and image resampling (`Pillow` or macOS `sips`).

## Quick Start

```bash
# 1. Ingest an XML export into the current directory (creates messages.db + media/)
python3 ingest.py sms-export.xml

# 2. Start the local workbench UI
python3 server.py -d .

# 3. (Optional) Slim a large XML export before archiving
python3 diet.py --max-media-mb 5 --img-max-px 1600 --img-quality 80 input.xml output.xml
```

Run any script with `--help` (or no arguments) for full CLI options.
