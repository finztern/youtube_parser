# youtube_parser (Exorde)

Standalone YouTube comment collector. Config: `config.yaml` + `.env` (see `.env.example`).

Run: `cp .env.example .env && docker compose up -d --build`
Probe (TZ p.0): `docker compose run --rm -e PROXY=pool youtube-parser python3 tools/yt_time_probe.py` -> `docs/yt_time_probe_report.md`
Tests: `pip install pytest && pytest -q`
Hot reload: edit `config.yaml` on the host (saved in place) - `target_rate`, `buffer_size`, batch/url-check/hot params apply within ~2 s; workers, vpn, seed need a restart.
Dashboard: `http://<host>:8090` (live charts, `/api` JSON; `DASH_PORT=0` turns it off, no auth)
VPN: subscription (vless+hysteria2) in `VPN_SOURCES_EXTRA` (.env only); sing-box serves a SOCKS port per node, polls rotate round-robin, url-check goes via the 2 fastest nodes.
Search discovery: queries per language in `queries.yaml`; optional `youtube.search_interval` (s, 0 = off), `search_en_share`, `search_pages`, `search_params`. Probe: `docker compose run --rm -e PROXY=pool youtube-parser python3 tools/yt_search_probe.py`.
Field mask is on by default (`youtube.field_mask: false` turns it off). Probe: `docker compose run --rm -e PROXY=pool youtube-parser python3 tools/yt_mask_probe.py` (traffic stats count compressed wire bytes).
