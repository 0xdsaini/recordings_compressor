# Recordings Compressor

Single-entry desktop server: compress videos with your PC’s CPU, control everything from a **Textual** terminal UI, upload from any browser on your LAN.

## Requirements

- Python 3.11+
- `ffmpeg` and `ffprobe` on `PATH`

## Install

```bash
cd recordings_compressor
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Run (only entry point)

```bash
python -m compressor
```

- **Browser:** `http://<your-ip>:8080` (shown in the TUI)
- **`q`:** quit — kills ffmpeg, deletes all job folders, keeps `data/config.toml`
- **`Q`:** nuclear — jobs + global logs wiped; config and code kept
- **`s`:** settings (pause uploads, etc.)
- **`c`:** run retention cleanup now

Data lives in `./data/` (config, jobs, logs).

## Defaults

- Port **8080**, bind `0.0.0.0`
- Max file **25 GB**, min **35 GB** free disk for new uploads
- Jobs deleted after **7 days**; global logs after **90 days**
- H.265 ultrafast CRF 22, **audio copy only**, up to **3** identical attempts