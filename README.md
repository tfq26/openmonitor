# OpenMonitor

Minimal, zero-dependency (~20 MB RAM) OpenRouter spend tracker, trend visualizer, and remote agent kill-switch.

- **Hero Ticker:** Animated Geist `NumberTicker` across Today / Week / Month / Account Credits (`Unlimited` aware).
- **Trends:** 5-minute intraday hourly sampler + 7D/30D SVG `Line`, `Bar`, and `Pie` charts.
- **Model Worth:** Expandable model breakdown sorted by a cost-efficiency + cache-hit Worth score, with rank movement.
- **Remote Control:** `Auto` / `Codex Only` / `Paused` mode toggles with top-center promise toasts and live job `Stop` hooks.

## Setup
1. Put `OPENROUTER_API_KEY=...` and `OPENROUTER_MGMT_KEY=...` in `~/.config/ahamkara-spend.env` (`chmod 600`).
2. Run `python3 openmonitor.py` (binds to your Tailscale IP on `:9099`).
