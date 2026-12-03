# Global Travel Planner & 3D Rail GIS Explorer

A dual-mode interactive global mapping platform combining an **AI Travel Planner (F1)** with a **Global 3D Rail & Live Air/Sea/Train Radar Explorer (F2)**.

[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/michaelxpm/Global_Travel_Planner)

## Features

- **Mode 1 (`planner.html`) — AI Travel Planner:**
  - Multi-day itinerary builder with rail/flight/drive/metro distance, transit time & cost estimates.
  - **AI Travel Studio** powered by Gemini Flash / DeepSeek:
    - **AI Chatbox:** Plan multi-day routes, optimize stop order, or add spots directly onto the map.
    - **Interest Discovery + 3-Tier Filter:** Explore destinations by vibe tags + free-text niche interest lens, tiered across `Must-See`, `Popular`, and `Hidden Gems`.
    - **Paste-to-Map Importer:** Paste Xiaohongshu / Reddit / YouTube notes to extract & geocode places directly onto the map.
  - Optional lazy-loaded real rail overlays (China HSR, Europe HSR, US Amtrak, Middle East, Singapore, California).
- **Mode 2 (`global_rail_3d.html`) — Global 3D Rail & Live Radar Explorer:**
  - Exact global rail & metro geometry, 3D buildings, terrain, and historical Esri Wayback imagery.
  - Live aircraft radar (`adsb.lol` + OpenSky), live global AIS ship radar (AISStream + Nordic Digitraffic REST + snapshot cache), and Amtrak GPS / European departures.

## Quick Local Start

```bash
pip install -r requirements.txt
```

Create `.env` in this folder (never commit `.env`):

```env
GEMINI_API_KEY=your_gemini_key
DEEPSEEK_API_KEY=your_deepseek_key
AISSTREAM_API_KEY=your_aisstream_key
LLM_PROVIDER=gemini
PORT=8000
```

Run the server and open `http://localhost:8000/`:

```bash
python server.py
```

## Cloud Deployment

- **Full App (Frontend + AI Studio + Live Radar — Recommended, Free):**
  Click the **Deploy to Render** button above (uses [`render.yaml`](render.yaml)), connect your GitHub repository, and add your secret environment variables (`GEMINI_API_KEY`, `AISSTREAM_API_KEY`, optionally `DEEPSEEK_API_KEY`).
- **Static Map Only (GitHub Pages):**
  Enable GitHub Pages on `main` / `/ (root)` in repository Settings. Note that static hosting serves the map and manual planner UI (`index.html`, `planner.html`, `global_rail_3d.html`) without the Python `/api/ai/*` or `/api/ships` backend.
