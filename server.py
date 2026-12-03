import asyncio
import hashlib
import json
import math
import os
import re
import socket
import ssl
import time
import urllib.parse
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import uvicorn
import websockets
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

BASE_DIR = Path(__file__).resolve().parent

def load_dotenv():
    env_path = BASE_DIR / ".env"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))

load_dotenv()

AIS_API_KEY = os.environ.get("AISSTREAM_API_KEY", "").strip()
PORT = int(os.environ.get("PORT", "8000"))
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
DEEPSEEK_API_KEY = os.environ.get("DEEPSEEK_API_KEY", "").strip()
LLM_PROVIDER = os.environ.get("LLM_PROVIDER", "gemini").strip().lower() or "gemini"
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-3.5-flash-lite").strip() or "gemini-3.5-flash-lite"
DEEPSEEK_MODEL = os.environ.get("DEEPSEEK_MODEL", "deepseek-chat").strip() or "deepseek-chat"

AI_CACHE_DIR = BASE_DIR / "ai_cache"
DISCOVER_CACHE_PATH = AI_CACHE_DIR / "discover_cache.json"
LENS_CACHE_PATH = AI_CACHE_DIR / "lens_cache.json"
GEOCODE_CACHE_PATH = AI_CACHE_DIR / "geocode_cache.json"

def ship_type_label(code):
    if not isinstance(code, int):
        return ""
    if 70 <= code <= 79: return "Cargo Ship / 货轮"
    if 80 <= code <= 89: return "Tanker / 油轮"
    if 60 <= code <= 69: return "Passenger / 客轮/邮轮"
    if 40 <= code <= 49: return "High-Speed Craft / 高速船"
    if code in (31, 32, 52): return "Tug / 拖轮"
    if code == 30: return "Fishing / 渔船"
    if code in (36, 37): return "Yacht / 游艇"
    if code == 50: return "Pilot Vessel / 引航船"
    return f"Type {code}"

SHIPS: dict[str, dict] = {}
SHIP_STATIC: dict[str, dict] = {}
SNAPSHOT_PATH = BASE_DIR / "ships_snapshot.json"
SNAPSHOT_MAX_AGE = 7200
SNAPSHOT_SAVE_INTERVAL = 25.0
AIS_STATUS = {
    "connected": False,
    "reconnecting": False,
    "reconnect_attempts": 0,
    "last_msg": 0.0,
    "total_msgs": 0,
    "error": "",
}
ACTIVE_BBOXES: list[list[list[float]]] = [
    [[0.8, 102.8], [2.0, 105.0]],       # Singapore & Malacca Strait
    [[23.8, 50.8], [26.6, 56.8]],       # Dubai, Abu Dhabi, Doha & Strait of Hormuz
    [[49.5, -2.5], [52.5, 5.2]],        # English Channel & North Sea
    [[32.4, -123.0], [38.3, -117.0]],   # California Coast
    [[21.8, 113.0], [31.8, 122.8]],     # Pearl River Delta, HK & Shanghai
    [[30.5, 126.0], [36.5, 141.0]],     # Japan & Korea Strait
    [[29.5, 10.0], [42.0, 35.5]],       # Mediterranean & Suez
    [[24.5, -82.0], [41.5, -69.5]],     # US East Coast (NY-Florida)
]
DYNAMIC_BBOX: list[list[float]] | None = None
LAST_RESUB_TS = 0.0
MIN_RESUB_INTERVAL = 25.0
RESUBSCRIBE_EVENT = asyncio.Event()
CACHE: dict[str, tuple[float, object]] = {}

def _bbox_covered(s: float, w: float, n: float, e: float) -> bool:
    boxes = list(ACTIVE_BBOXES)
    if DYNAMIC_BBOX:
        boxes.append(DYNAMIC_BBOX)
    for (bs, bw), (bn, be) in boxes:
        if bs <= s and bw <= w and bn >= n and be >= e:
            return True
    return False

def load_ship_snapshot():
    if not SNAPSHOT_PATH.exists():
        return
    try:
        data = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
        static = data.get("static") or {}
        if isinstance(static, dict):
            for k, v in static.items():
                if isinstance(v, dict):
                    SHIP_STATIC[str(k)] = v
        ships = data.get("ships") or {}
        now = time.time()
        if isinstance(ships, dict):
            for k, v in ships.items():
                if isinstance(v, dict) and isinstance(v.get("ts"), (int, float)) and (now - v["ts"]) < SNAPSHOT_MAX_AGE:
                    mmsi = str(k)
                    rec = dict(v)
                    if mmsi in SHIP_STATIC:
                        rec.update(SHIP_STATIC[mmsi])
                    SHIPS[mmsi] = rec
    except Exception:
        pass

def save_ship_snapshot():
    tmp_path = BASE_DIR / "ships_snapshot.json.tmp"
    try:
        payload = {
            "saved_at": time.time(),
            "ships": dict(SHIPS),
            "static": dict(SHIP_STATIC),
        }
        tmp_path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp_path, SNAPSHOT_PATH)
    except Exception:
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except Exception:
            pass

def cache_get(key: str, ttl: float):
    item = CACHE.get(key)
    if item and (time.time() - item[0]) < ttl:
        return item[1]
    return None

def cache_set(key: str, val: object):
    CACHE[key] = (time.time(), val)

async def fetch_digitraffic_ships() -> list[dict]:
    cached = cache_get("digitraffic_ais", 30.0)
    if cached is not None:
        return cached
    out: list[dict] = []
    try:
        frm = int((time.time() - 900) * 1000)
        r = await http_client.get(f"https://meri.digitraffic.fi/api/ais/v1/locations?from={frm}", timeout=6.0)
        if r.status_code == 200:
            data = r.json()
            now = time.time()
            for f in (data.get("features") or []):
                coords = (f.get("geometry") or {}).get("coordinates") or []
                if len(coords) < 2:
                    continue
                props = f.get("properties") or {}
                mmsi = str(f.get("mmsi") or props.get("mmsi") or "")
                if not mmsi:
                    continue
                lon, lat = float(coords[0]), float(coords[1])
                if abs(lat) > 90 or abs(lon) > 180 or (lat == 0 and lon == 0):
                    continue
                sog = props.get("sog")
                hdg = props.get("heading")
                cog = props.get("cog")
                heading = hdg if (isinstance(hdg, (int, float)) and 0 <= hdg <= 360) else (cog if isinstance(cog, (int, float)) else 0)
                ts_ext = props.get("timestampExternal")
                ts = (float(ts_ext) / 1000.0) if isinstance(ts_ext, (int, float)) and ts_ext > 1e11 else now
                rec = {
                    "mmsi": mmsi,
                    "name": f"Vessel {mmsi}",
                    "lat": round(lat, 5),
                    "lon": round(lon, 5),
                    "sog": round(float(sog), 1) if isinstance(sog, (int, float)) else 0.0,
                    "hdg": round(float(heading), 1),
                    "ts": ts,
                    "source": "Digitraffic REST",
                }
                if mmsi in SHIP_STATIC:
                    rec.update(SHIP_STATIC[mmsi])
                out.append(rec)
    except Exception:
        return []
    cache_set("digitraffic_ais", out)
    return out

async def ais_worker():
    global LAST_RESUB_TS
    if not AIS_API_KEY:
        AIS_STATUS["error"] = "Missing AISSTREAM_API_KEY in .env"
        return
    ssl_ctx = ssl._create_unverified_context()
    backoff = 2.0
    last_snap_save = time.time()
    dirty_msgs = 0

    def maybe_save_snapshot(now: float, force: bool = False):
        nonlocal last_snap_save, dirty_msgs
        if dirty_msgs <= 0:
            return
        if force or (dirty_msgs >= 30 and (now - last_snap_save) >= 5.0) or ((now - last_snap_save) >= SNAPSHOT_SAVE_INTERVAL):
            save_ship_snapshot()
            last_snap_save = now
            dirty_msgs = 0

    while True:
        try:
            async with websockets.connect(
                "wss://stream.aisstream.io/v0/stream",
                ssl=ssl_ctx,
                open_timeout=10,
                family=socket.AF_INET,
                ping_interval=20,
                ping_timeout=15,
                close_timeout=5,
            ) as ws:
                AIS_STATUS["connected"] = True
                AIS_STATUS["reconnecting"] = False
                AIS_STATUS["error"] = ""
                AIS_STATUS["reconnect_attempts"] = 0

                async def send_sub():
                    global LAST_RESUB_TS
                    boxes = list(ACTIVE_BBOXES)
                    if DYNAMIC_BBOX:
                        boxes.append(DYNAMIC_BBOX)
                    sub = {
                        "APIKey": AIS_API_KEY,
                        "BoundingBoxes": boxes,
                        "FilterMessageTypes": ["PositionReport", "StandardClassBPositionReport", "ShipStaticData"],
                    }
                    await ws.send(json.dumps(sub))
                    LAST_RESUB_TS = time.time()

                await send_sub()
                RESUBSCRIBE_EVENT.clear()

                while True:
                    if RESUBSCRIBE_EVENT.is_set() and (time.time() - LAST_RESUB_TS) >= MIN_RESUB_INTERVAL:
                        RESUBSCRIBE_EVENT.clear()
                        await send_sub()
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                    except asyncio.TimeoutError:
                        now = time.time()
                        stale = [k for k, v in SHIPS.items() if now - v["ts"] > SNAPSHOT_MAX_AGE]
                        for k in stale:
                            SHIPS.pop(k, None)
                        maybe_save_snapshot(now)
                        continue

                    msg = json.loads(raw)
                    if isinstance(msg, dict) and msg.get("error"):
                        AIS_STATUS["error"] = str(msg["error"])[:120]
                        continue

                    meta = msg.get("MetaData") or {}
                    mtype = msg.get("MessageType", "")
                    body = (msg.get("Message") or {}).get(mtype) or {}
                    mmsi = str(meta.get("MMSI") or body.get("UserID") or "")
                    if not mmsi:
                        continue

                    backoff = 2.0
                    now = time.time()

                    if mtype == "ShipStaticData":
                        dim = body.get("Dimension") or {}
                        length = (dim.get("A") or 0) + (dim.get("B") or 0)
                        width = (dim.get("C") or 0) + (dim.get("D") or 0)
                        eta_obj = body.get("Eta") or {}
                        eta_str = f"{eta_obj.get('Month',0):02d}-{eta_obj.get('Day',0):02d} {eta_obj.get('Hour',0):02d}:{eta_obj.get('Minute',0):02d}" if eta_obj.get("Month") else ""
                        st = {
                            "dest": (body.get("Destination") or "").strip(),
                            "stype": ship_type_label(body.get("Type")),
                            "imo": body.get("ImoNumber") or "",
                            "callsign": (body.get("CallSign") or "").strip(),
                            "dim": f"{length}m × {width}m" if length and width else "",
                            "eta": eta_str,
                        }
                        SHIP_STATIC[mmsi] = st
                        if mmsi in SHIPS:
                            SHIPS[mmsi].update(st)
                        dirty_msgs += 1
                        maybe_save_snapshot(now)
                        continue

                    lat = meta.get("latitude") if meta.get("latitude") is not None else body.get("Latitude")
                    lon = meta.get("longitude") if meta.get("longitude") is not None else body.get("Longitude")
                    if lat is None or lon is None or abs(lat) > 90 or abs(lon) > 180 or (lat == 0 and lon == 0):
                        continue

                    name = (meta.get("ShipName") or "").strip() or f"Vessel {mmsi}"
                    sog = body.get("Sog")
                    cog = body.get("Cog")
                    hdg = body.get("TrueHeading")
                    heading = hdg if (isinstance(hdg, (int, float)) and 0 <= hdg <= 360) else (cog if isinstance(cog, (int, float)) else 0)
                    rec = {
                        "mmsi": mmsi,
                        "name": name,
                        "lat": round(float(lat), 5),
                        "lon": round(float(lon), 5),
                        "sog": round(float(sog), 1) if isinstance(sog, (int, float)) else 0.0,
                        "hdg": round(float(heading), 1),
                        "ts": now,
                        "source": "AISStream",
                    }
                    if mmsi in SHIP_STATIC:
                        rec.update(SHIP_STATIC[mmsi])
                    SHIPS[mmsi] = rec
                    AIS_STATUS["last_msg"] = now
                    AIS_STATUS["total_msgs"] += 1
                    dirty_msgs += 1
                    if len(SHIPS) > 8000:
                        oldest = sorted(SHIPS.items(), key=lambda kv: kv[1]["ts"])[:1000]
                        for k, _ in oldest:
                            SHIPS.pop(k, None)
                    maybe_save_snapshot(now)
        except asyncio.CancelledError:
            save_ship_snapshot()
            raise
        except Exception as e:
            AIS_STATUS["connected"] = False
            AIS_STATUS["reconnecting"] = True
            AIS_STATUS["reconnect_attempts"] += 1
            AIS_STATUS["error"] = str(e)[:120]
            maybe_save_snapshot(time.time(), force=True)
            await asyncio.sleep(backoff)
            backoff = min(15.0, round(backoff * 1.8, 1))

@asynccontextmanager
async def lifespan(app: FastAPI):
    load_ship_snapshot()
    task = asyncio.create_task(ais_worker())
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        save_ship_snapshot()
        await http_client.aclose()
        await ai_http_client.aclose()

app = FastAPI(title="Global Rail & Live Radar 3D GIS", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
http_client = httpx.AsyncClient(verify=False, timeout=15.0, headers={"User-Agent": "GlobalRail3D/2.1"})
ai_http_client = httpx.AsyncClient(verify=False, timeout=45.0, headers={"User-Agent": "GlobalTravelPlanner/1.0 (https://github.com/michaelxpm/Global_Travel_Planner) httpx/0.27"})

@app.get("/api/health")
async def health():
    return {
        "ok": True,
        "ais_connected": AIS_STATUS["connected"],
        "ais_reconnecting": AIS_STATUS["reconnecting"],
        "ais_reconnect_attempts": AIS_STATUS["reconnect_attempts"],
        "ais_ships_cached": len(SHIPS),
        "ais_static_cached": len(SHIP_STATIC),
        "ais_total_msgs": AIS_STATUS["total_msgs"],
        "ais_error": AIS_STATUS["error"],
        "ais_snapshot_exists": SNAPSHOT_PATH.exists(),
    }

@app.get("/api/ships")
async def get_ships(bbox: str = Query(...)):
    global DYNAMIC_BBOX
    try:
        s, w, n, e = [float(x) for x in bbox.split(",")]
    except Exception:
        return JSONResponse({"error": "Invalid bbox"}, status_code=400)

    now = time.time()
    if not _bbox_covered(s, w, n, e) and (now - LAST_RESUB_TS) >= MIN_RESUB_INTERVAL:
        new_box = [
            [max(-85.0, math.floor((s - 2.0) * 2) / 2), max(-180.0, math.floor((w - 2.0) * 2) / 2)],
            [min(85.0, math.ceil((n + 2.0) * 2) / 2), min(180.0, math.ceil((e + 2.0) * 2) / 2)],
        ]
        if DYNAMIC_BBOX != new_box:
            DYNAMIC_BBOX = new_box
            RESUBSCRIBE_EVENT.set()

    in_box = [v for v in SHIPS.values() if s <= v["lat"] <= n and w <= v["lon"] <= e]
    fresh_in_box = [v for v in in_box if (now - v["ts"]) < 900]
    if AIS_STATUS["connected"] and AIS_STATUS["last_msg"] > 0 and fresh_in_box:
        chosen = fresh_in_box
    else:
        chosen = [v for v in in_box if (now - v["ts"]) < SNAPSHOT_MAX_AGE]

    out = [{**v, "age_sec": max(0, int(now - v["ts"]))} for v in chosen]
    rest_used = False
    if (n >= 53.5 and s <= 71.0 and e >= 5.0 and w <= 32.0) and (not AIS_STATUS["connected"] or len(out) < 10):
        seen_mmsi = {v["mmsi"] for v in out}
        rest_ships = await fetch_digitraffic_ships()
        added = 0
        for v in rest_ships:
            if s <= v["lat"] <= n and w <= v["lon"] <= e and v["mmsi"] not in seen_mmsi:
                item = {**v, "age_sec": max(0, int(now - v["ts"]))}
                if v["mmsi"] in SHIP_STATIC:
                    item.update(SHIP_STATIC[v["mmsi"]])
                out.append(item)
                seen_mmsi.add(v["mmsi"])
                added += 1
        if added > 0:
            rest_used = True

    return {
        "count": len(out),
        "connected": AIS_STATUS["connected"],
        "reconnecting": AIS_STATUS["reconnecting"],
        "total_cached": len(SHIPS),
        "error": AIS_STATUS["error"],
        "rest_supplement": rest_used,
        "ships": out[:800],
    }

@app.get("/api/flights")
async def get_flights(lat: float, lon: float, dist: int = 120):
    dist = max(20, min(250, dist))
    key = f"fl:{round(lat,1)}:{round(lon,1)}:{dist}"
    cached = cache_get(key, 6.0)
    if cached is not None:
        return cached
    planes_by_hex = {}
    try:
        r = await http_client.get(f"https://api.adsb.lol/v2/lat/{lat:.3f}/lon/{lon:.3f}/dist/{dist}")
        if r.status_code == 200:
            for ac in r.json().get("ac", []):
                la, lo = ac.get("lat"), ac.get("lon")
                if la is None or lo is None:
                    continue
                hx = (ac.get("hex") or "").lower()
                alt = ac.get("alt_baro")
                planes_by_hex[hx] = {
                    "hex": hx,
                    "callsign": (ac.get("flight") or ac.get("r") or hx or "Aircraft").strip(),
                    "type": ac.get("t") or "",
                    "desc": ac.get("desc") or "",
                    "reg": ac.get("r") or "",
                    "lat": round(float(la), 5),
                    "lon": round(float(lo), 5),
                    "alt": alt if isinstance(alt, (int, float)) else 0,
                    "gs": round(float(ac.get("gs") or 0), 1),
                    "hdg": round(float(ac.get("track") or 0), 1),
                    "vr": ac.get("baro_rate") or 0,
                    "sq": ac.get("squawk") or "",
                }
    except Exception:
        pass

    # Supplement with OpenSky Network if adsb.lol coverage is sparse in this region
    if len(planes_by_hex) < 12:
        try:
            ddeg = min(4.0, dist / 60.0)
            r2 = await http_client.get(
                f"https://opensky-network.org/api/states/all?lamin={lat-ddeg:.2f}&lomin={lon-ddeg:.2f}&lamax={lat+ddeg:.2f}&lomax={lon+ddeg:.2f}",
                timeout=8.0,
            )
            if r2.status_code == 200:
                for st in (r2.json().get("states") or []):
                    hx, cs, _, _, _, lo, la, alt_m, _, vel_ms, hdg = st[0], st[1], st[2], st[3], st[4], st[5], st[6], st[7], st[8], st[9], st[10]
                    if la is None or lo is None or not hx:
                        continue
                    hx = hx.lower()
                    if hx not in planes_by_hex:
                        planes_by_hex[hx] = {
                            "hex": hx,
                            "callsign": (cs or hx).strip(),
                            "type": "", "desc": "", "reg": "",
                            "lat": round(float(la), 5),
                            "lon": round(float(lo), 5),
                            "alt": int((alt_m or 0) * 3.28084),
                            "gs": round((vel_ms or 0) * 1.94384, 1),
                            "hdg": round(float(hdg or 0), 1),
                            "vr": 0, "sq": "",
                        }
        except Exception:
            pass

    planes = list(planes_by_hex.values())[:600]
    res = {"count": len(planes), "source": "adsb.lol + OpenSky", "planes": planes}
    cache_set(key, res)
    return res

@app.get("/api/flight_detail")
async def get_flight_detail(callsign: str = "", hex_code: str = Query("", alias="hex")):
    key = f"fdet:{callsign}:{hex_code}"
    cached = cache_get(key, 600.0)
    if cached is not None:
        return cached
    out = {"route": "", "airline": "", "model": "", "reg": ""}
    if callsign:
        try:
            r = await http_client.get(f"https://hexdb.io/api/v1/route/iata/{urllib.parse.quote(callsign.strip())}", timeout=6.0)
            if r.status_code == 200:
                d = r.json()
                out["route"] = d.get("route") or ""
        except Exception:
            pass
    if hex_code:
        try:
            r = await http_client.get(f"https://hexdb.io/api/v1/aircraft/{urllib.parse.quote(hex_code.strip())}", timeout=6.0)
            if r.status_code == 200:
                d = r.json()
                out["airline"] = d.get("RegisteredOwners") or ""
                out["model"] = f"{d.get('Manufacturer','')} {d.get('Type','')}".strip()
                out["reg"] = d.get("Registration") or ""
        except Exception:
            pass
    cache_set(key, out)
    return out

@app.get("/api/trains")
async def get_trains():
    cached = cache_get("amtrak_trains", 15.0)
    if cached is not None:
        return cached
    try:
        r = await http_client.get("https://api-v3.amtraker.com/v3/trains")
        r.raise_for_status()
        raw = r.json()
        trains = []
        for num, arr in raw.items():
            if not isinstance(arr, list):
                continue
            for tr in arr:
                la, lo = tr.get("lat"), tr.get("lon")
                if la is None or lo is None:
                    continue
                trains.append({
                    "num": str(tr.get("trainNum") or num),
                    "name": tr.get("routeName") or f"Amtrak #{num}",
                    "lat": round(float(la), 5),
                    "lon": round(float(lo), 5),
                    "vel": round(float(tr.get("velocity") or 0), 1),
                    "hdg": tr.get("heading") or "",
                    "orig": tr.get("origName") or tr.get("origCode") or "",
                    "dest": tr.get("destName") or tr.get("destCode") or "",
                    "status": tr.get("trainTimely") or tr.get("statusMsg") or "Active",
                })
        res = {"count": len(trains), "source": "Amtraker v3", "trains": trains}
        cache_set("amtrak_trains", res)
        return res
    except Exception as e:
        return {"count": 0, "error": str(e)[:120], "trains": []}

EU_STATION_ALIASES = {
    "berlin": "Berlin Hbf (tief)",
    "berlin hbf": "Berlin Hbf (tief)",
    "zurich": "Zürich HB",
    "zuerich": "Zürich HB",
    "geneva": "Genève",
    "basel": "Basel SBB",
    "milan": "Milano Centrale",
    "milano": "Milano Centrale",
    "rome": "Roma Termini",
    "paris": "Paris Gare de Lyon",
    "munich": "München Hbf",
    "frankfurt": "Frankfurt(Main)Hbf",
    "vienna": "Wien Hbf",
    "wien": "Wien Hbf",
    "amsterdam": "Amsterdam Centraal",
    "london": "London St Pancras International",
}

@app.get("/api/departures")
async def get_departures(q: str = Query(..., min_length=2)):
    norm = EU_STATION_ALIASES.get(q.strip().lower(), q.strip())
    key = f"dep:{norm.lower()}"
    cached = cache_get(key, 60.0)
    if cached is not None:
        return cached
    try:
        r = await http_client.get(f"https://transport.opendata.ch/v1/stationboard?station={urllib.parse.quote(norm)}&limit=12")
        r.raise_for_status()
        d = r.json()
        st_name = (d.get("station") or {}).get("name") or norm
        deps = []
        for item in (d.get("stationboard") or []):
            stop = item.get("stop") or {}
            dep_str = (stop.get("departure") or "")[11:16]
            delay = stop.get("delay") or 0
            cat = item.get("category") or ""
            num = item.get("number") or ""
            deps.append({
                "line": f"{cat} {num}".strip(),
                "dir": item.get("to") or "",
                "time": dep_str,
                "delay": int(delay) if isinstance(delay, (int, float)) else 0,
                "platform": stop.get("platform") or "-",
            })
        res = {"station": st_name, "source": "Swiss SBB / OpenData Europe", "departures": deps}
        cache_set(key, res)
        return res
    except Exception as e:
        return {"station": norm, "error": str(e)[:100], "departures": []}

@app.get("/api/wayback")
async def get_wayback():
    cached = cache_get("wayback_years", 3600.0)
    if cached is not None:
        return cached
    try:
        r = await http_client.get("https://s3-us-west-2.amazonaws.com/config.maptiles.arcgis.com/waybackconfig.json")
        r.raise_for_status()
        cfg = r.json()
        by_year = {}
        for _, info in cfg.items():
            title = info.get("itemTitle", "")
            if "(Wayback " in title:
                dt = title.split("(Wayback ")[1].rstrip(")")
                yr = dt[:4]
                url = info.get("itemURL", "").replace("{level}", "{z}").replace("{row}", "{y}").replace("{col}", "{x}")
                if yr not in by_year or dt > by_year[yr]["date"]:
                    by_year[yr] = {"year": yr, "date": dt, "url": url}
        releases = [by_year[y] for y in sorted(by_year.keys())]
        res = {"releases": releases}
        cache_set("wayback_years", res)
        return res
    except Exception as e:
        return {"releases": [], "error": str(e)[:100]}

# ==========================================
# AI TRAVEL PLANNER STUDIO (GEMINI / DEEPSEEK)
# ==========================================

def _load_json_dict(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}

def _save_json_dict(path: Path, data: dict):
    try:
        AI_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp, path)
    except Exception:
        pass

DISCOVER_CACHE: dict = _load_json_dict(DISCOVER_CACHE_PATH)
LENS_CACHE: dict = _load_json_dict(LENS_CACHE_PATH)
GEOCODE_CACHE: dict = _load_json_dict(GEOCODE_CACHE_PATH)

def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return r * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))

def _valid_coord(lat, lon) -> bool:
    if not isinstance(lat, (int, float)) or not isinstance(lon, (int, float)):
        return False
    if math.isnan(lat) or math.isnan(lon):
        return False
    if abs(lat) > 90 or abs(lon) > 180:
        return False
    if abs(lat) < 0.01 and abs(lon) < 0.01:
        return False
    return True

class LLMError(Exception):
    def __init__(self, message: str, status_code: int = 500):
        super().__init__(message)
        self.message = message
        self.status_code = status_code

def _resolve_provider(req_provider: str | None) -> str:
    p = (req_provider or LLM_PROVIDER or "gemini").strip().lower()
    if p == "deepseek" and DEEPSEEK_API_KEY:
        return "deepseek"
    if p == "gemini" and GEMINI_API_KEY:
        return "gemini"
    if GEMINI_API_KEY:
        return "gemini"
    if DEEPSEEK_API_KEY:
        return "deepseek"
    raise LLMError("No AI API key configured in .env (GEMINI_API_KEY or DEEPSEEK_API_KEY).", 503)

async def call_llm(messages: list[dict], provider: str | None = None, max_tokens: int = 3072, temperature: float = 0.4) -> tuple[str, str, str]:
    used_provider = _resolve_provider(provider)
    if used_provider == "gemini":
        url = "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions"
        api_key = GEMINI_API_KEY
        models = [GEMINI_MODEL]
        if "gemini-3.1-flash-lite" not in models:
            models.append("gemini-3.1-flash-lite")
    else:
        url = "https://api.deepseek.com/chat/completions"
        api_key = DEEPSEEK_API_KEY
        models = [DEEPSEEK_MODEL]

    last_err = LLMError("LLM request failed", 502)
    for idx, model_name in enumerate(models):
        try:
            r = await ai_http_client.post(
                url,
                headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                json={
                    "model": model_name,
                    "messages": messages,
                    "max_tokens": max_tokens,
                    "temperature": temperature,
                },
            )
            if r.status_code == 200:
                data = r.json()
                choices = data.get("choices") or []
                content = ((choices[0].get("message") or {}).get("content") or "") if choices else ""
                if isinstance(content, list):
                    content = "".join(part.get("text", "") for part in content if isinstance(part, dict))
                return str(content).strip(), used_provider, model_name

            err_msg = f"{used_provider} HTTP {r.status_code}"
            try:
                ej = r.json()
                if isinstance(ej, list) and ej:
                    ej = ej[0]
                if isinstance(ej, dict):
                    err_msg = (ej.get("error") or {}).get("message") or err_msg
            except Exception:
                err_msg = r.text[:220] or err_msg

            if r.status_code == 402:
                raise LLMError(
                    f"DeepSeek API balance insufficient (HTTP 402). Please top up DeepSeek or switch to Gemini.",
                    402,
                )
            last_err = LLMError(str(err_msg)[:240], r.status_code)
            if r.status_code in (429, 503) and idx + 1 < len(models):
                continue
            raise last_err
        except LLMError:
            raise
        except Exception as e:
            last_err = LLMError(f"{used_provider} connection error: {str(e)[:160]}", 502)
            if idx + 1 < len(models):
                continue
            raise last_err
    raise last_err

def parse_llm_json(text: str) -> dict | None:
    if not text:
        return None
    cleaned = re.sub(r"<think>.*?</think>", "", text, flags=re.S).strip()
    cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", cleaned, flags=re.I).strip()
    try:
        obj = json.loads(cleaned)
        if isinstance(obj, dict):
            return obj
    except Exception:
        pass
    s_idx = cleaned.find("{")
    e_idx = cleaned.rfind("}")
    if s_idx != -1 and e_idx > s_idx:
        try:
            obj = json.loads(cleaned[s_idx:e_idx + 1])
            if isinstance(obj, dict):
                return obj
        except Exception:
            pass
    return None

async def geocode_place(
    name: str,
    city_hint: str = "",
    fallback_lat=None,
    fallback_lon=None,
) -> tuple[float | None, float | None, bool]:
    """Returns (lat, lon, cache_updated)."""
    clean_name = re.sub(r"\s*\([^)]*\)", "", str(name or "")).strip() or str(name or "").strip()
    if not clean_name:
        if _valid_coord(fallback_lat, fallback_lon):
            return round(float(fallback_lat), 5), round(float(fallback_lon), 5), False
        return None, None, False

    query = f"{clean_name}, {city_hint}".strip(", ") if city_hint and city_hint.lower() not in clean_name.lower() else clean_name
    ck = query.lower()
    plat, plon = None, None
    cache_updated = False

    cached = GEOCODE_CACHE.get(ck)
    if isinstance(cached, dict) and _valid_coord(cached.get("lat"), cached.get("lon")):
        plat, plon = float(cached["lat"]), float(cached["lon"])
    else:
        try:
            r = await ai_http_client.get(
                f"https://photon.komoot.io/api/?q={urllib.parse.quote(query)}&limit=3",
                timeout=7.0,
            )
            if r.status_code == 200:
                feats = (r.json() or {}).get("features") or []
                for f in feats:
                    coords = (f.get("geometry") or {}).get("coordinates") or []
                    if len(coords) >= 2 and _valid_coord(coords[1], coords[0]):
                        plat, plon = float(coords[1]), float(coords[0])
                        GEOCODE_CACHE[ck] = {"lat": round(plat, 5), "lon": round(plon, 5)}
                        cache_updated = True
                        break
        except Exception:
            pass

    has_fb = _valid_coord(fallback_lat, fallback_lon)
    if plat is not None and plon is not None:
        if has_fb and _haversine_km(plat, plon, float(fallback_lat), float(fallback_lon)) > 200.0:
            return round(float(fallback_lat), 5), round(float(fallback_lon), 5), cache_updated
        return round(plat, 5), round(plon, 5), cache_updated

    if has_fb:
        return round(float(fallback_lat), 5), round(float(fallback_lon), 5), cache_updated
    return None, None, cache_updated

async def geocode_places_batch(items: list[dict], city_hint: str = "") -> list[dict]:
    sem = asyncio.Semaphore(5)
    any_cache_dirty = False

    async def worker(item: dict) -> dict | None:
        nonlocal any_cache_dirty
        async with sem:
            name = str(item.get("name") or item.get("local_name") or "").strip()
            item_city = str(item.get("city") or city_hint or "").strip()
            lat, lon, dirty = await geocode_place(
                name,
                city_hint=item_city,
                fallback_lat=item.get("lat"),
                fallback_lon=item.get("lon"),
            )
            if dirty:
                any_cache_dirty = True
            if lat is None or lon is None:
                return None
            out = dict(item)
            out["lat"] = lat
            out["lon"] = lon
            return out

    results = await asyncio.gather(*(worker(dict(it)) for it in items if isinstance(it, dict)))
    if any_cache_dirty:
        _save_json_dict(GEOCODE_CACHE_PATH, GEOCODE_CACHE)
    return [r for r in results if r is not None]

class AiChatRequest(BaseModel):
    message: str
    history: list[dict] = []
    trip: dict = {}
    active_day_idx: int = 0
    lang: str = "zh"
    provider: str | None = None

class AiExtractRequest(BaseModel):
    text: str
    city_hint: str = ""
    lang: str = "zh"
    provider: str | None = None

class AiDiscoverRequest(BaseModel):
    destination: str
    vibes: list[str] = []
    niche_prompt: str = ""
    lang: str = "zh"
    provider: str | None = None
    force_refresh: bool = False

class AiLensRequest(BaseModel):
    destination: str
    lens_query: str
    existing_names: list[str] = []
    lang: str = "zh"
    provider: str | None = None
    force_refresh: bool = False

async def fetch_wikivoyage_context(destination: str, lang: str = "zh") -> str:
    """Fetch a concise community travel guide excerpt from Wikivoyage for grounding."""
    dest = (destination or "").strip()
    if not dest:
        return ""
    ck = f"wv:{lang}:{dest.lower()}"
    cached = cache_get(ck, 3600.0)
    if cached is not None:
        return str(cached)

    hosts = ["zh.wikivoyage.org", "en.wikivoyage.org"] if (lang == "zh" and any(ord(c) > 127 for c in dest)) else ["en.wikivoyage.org"]
    for host in hosts:
        try:
            sr = await ai_http_client.get(
                f"https://{host}/w/api.php",
                params={"action": "query", "list": "search", "srsearch": dest, "srlimit": 1, "format": "json"},
                timeout=5.0,
            )
            if sr.status_code != 200:
                continue
            hits = ((sr.json() or {}).get("query") or {}).get("search") or []
            if not hits:
                continue
            title = hits[0].get("title")
            if not title:
                continue
            ex = await ai_http_client.get(
                f"https://{host}/w/api.php",
                params={"action": "query", "titles": title, "prop": "extracts", "explaintext": 1, "exchars": 1800, "format": "json"},
                timeout=5.0,
            )
            if ex.status_code != 200:
                continue
            pages = ((ex.json() or {}).get("query") or {}).get("pages") or {}
            for page in pages.values():
                txt = re.sub(r"\s+", " ", (page.get("extract") or "")).strip()
                if len(txt) >= 80:
                    excerpt = txt[:1600]
                    cache_set(ck, excerpt)
                    return excerpt
        except Exception:
            continue
    cache_set(ck, "")
    return ""

async def _geocode_and_dedupe_places(raw_places: list, city_hint: str, limit: int = 24) -> list[dict]:
    items = []
    for p in raw_places[:limit]:
        if isinstance(p, dict):
            it = dict(p)
            it["_display_name"] = str(p.get("name") or "").strip()
            if p.get("local_name"):
                it["name"] = str(p["local_name"]).strip()
            items.append(it)

    geocoded = await geocode_places_batch(items, city_hint=city_hint)
    cleaned: list[dict] = []
    seen: set[str] = set()
    for p in geocoded:
        disp = p.pop("_display_name", "") or p.get("name") or ""
        p["name"] = disp
        k = re.sub(r"[\W_]+", "", disp.lower())
        if not k or k in seen:
            continue
        seen.add(k)
        cleaned.append(p)
    return cleaned

@app.get("/api/ai/status")
async def ai_status():
    return {
        "ok": True,
        "configured": bool(GEMINI_API_KEY or DEEPSEEK_API_KEY),
        "default_provider": LLM_PROVIDER,
        "providers": {
            "gemini": {"configured": bool(GEMINI_API_KEY), "model": GEMINI_MODEL},
            "deepseek": {"configured": bool(DEEPSEEK_API_KEY), "model": DEEPSEEK_MODEL},
        },
    }

@app.post("/api/ai/chat")
async def ai_chat(req: AiChatRequest):
    msg_text = (req.message or "").strip()
    if not msg_text:
        return JSONResponse({"ok": False, "error": "Empty message"}, status_code=400)

    days = (req.trip or {}).get("days") or []
    trip_lines = [
        f"Title: {(req.trip or {}).get('title', 'My Trip')} | Currency: {(req.trip or {}).get('currency', 'USD')} | Active Day Index: {req.active_day_idx}"
    ]
    count_stops = 0
    for idx, d in enumerate(days[:8]):
        stops = d.get("stops") or []
        parts = []
        for s in stops[:8]:
            count_stops += 1
            parts.append(f"{s.get('name')} ({s.get('category', 'sight')})")
            if count_stops >= 30:
                break
        trip_lines.append(f"Day {idx + 1} [{d.get('title', f'Day {idx+1}')}]: " + (" -> ".join(parts) if parts else "(empty)"))
    trip_summary = "\n".join(trip_lines)

    lang_instr = "Respond in concise Simplified Chinese." if req.lang == "zh" else "Respond in concise English."
    sys_prompt = f"""You are the Agentic AI Travel Planner embedded in an interactive Global Rail & Travel 3D Map web app.
{lang_instr}

Current user itinerary:
{trip_summary}

You MUST output ONLY valid JSON (no markdown wrapping) with this schema:
{{
  "reply": "Friendly, helpful answer or travel advice referencing real places.",
  "action": null OR one of:
    1) {{ "type": "add_stops", "label": "Short button label", "day_index": 0, "stops": [ {{ "name": "Real Place Name, City", "category": "sight|station|hotel|airport|food", "modeFromPrev": "hsr|flight|drive|metro", "cost": 0, "note": "Short tip", "lat": 0.0, "lon": 0.0 }} ] }}
    2) {{ "type": "replace_trip", "label": "Short button label", "trip_title": "Trip Title", "currency": "USD|CNY|AED|EUR|SGD", "days": [ {{ "title": "Day 1 · City", "stops": [ {{ "name": "Real Place Name", "category": "sight|station|hotel|airport|food", "modeFromPrev": "hsr|flight|drive|metro", "cost": 0, "note": "Short tip", "lat": 0.0, "lon": 0.0 }} ] }} ] }}
    3) {{ "type": "optimize_day", "label": "Short button label", "day_index": 0, "stops": [ ...reordered/improved stops for that day with lat/lon... ] }}
    4) {{ "type": "fly_to", "label": "Short button label", "center": [lon, lat], "zoom": 12 }}
}}

Rules:
- Only populate "action" when the user asks to plan, build, add, modify, optimize, or focus the map/trip. For pure Q&A, set "action": null.
- Always provide realistic WGS84 numeric coordinates ("lat", "lon") for every stop AND check that "center" is [longitude, latitude].
- Keep stop names recognizable by OpenStreetMap/Photon (include city when helpful)."""

    messages = [{"role": "system", "content": sys_prompt}]
    for h in (req.history or [])[-8:]:
        role = h.get("role")
        content = str(h.get("content") or "").strip()
        if role in ("user", "assistant") and content:
            messages.append({"role": role, "content": content[:2000]})
    messages.append({"role": "user", "content": msg_text})

    try:
        raw, used_p, used_m = await call_llm(messages, provider=req.provider, max_tokens=3072, temperature=0.4)
    except LLMError as e:
        return JSONResponse({"ok": False, "error": e.message}, status_code=e.status_code)

    parsed = parse_llm_json(raw)
    if not parsed:
        return {"ok": True, "reply": raw, "action": None, "provider": used_p, "model": used_m}

    reply = str(parsed.get("reply") or raw).strip()
    action = parsed.get("action")
    if isinstance(action, dict):
        atype = action.get("type")
        if atype in ("add_stops", "optimize_day") and isinstance(action.get("stops"), list):
            action["stops"] = await geocode_places_batch(action["stops"])
        elif atype == "replace_trip" and isinstance(action.get("days"), list):
            flat_refs = []
            for d_i, d in enumerate(action["days"]):
                for s_i, s in enumerate(d.get("stops") or []):
                    if isinstance(s, dict):
                        sc = dict(s)
                        sc["_d"] = d_i
                        sc["_s"] = s_i
                        flat_refs.append(sc)
            geocoded = await geocode_places_batch(flat_refs)
            by_day: dict[int, list[dict]] = {}
            for item in geocoded:
                di = int(item.pop("_d", 0))
                item.pop("_s", None)
                by_day.setdefault(di, []).append(item)
            new_days = []
            for d_i, d in enumerate(action["days"]):
                stops_clean = by_day.get(d_i, [])
                if stops_clean:
                    new_days.append({"title": d.get("title") or f"Day {d_i + 1}", "stops": stops_clean})
            action["days"] = new_days
    else:
        action = None

    return {"ok": True, "reply": reply, "action": action, "provider": used_p, "model": used_m}

@app.post("/api/ai/extract_places")
async def ai_extract_places(req: AiExtractRequest):
    text = (req.text or "").strip()[:15000]
    if len(text) < 5:
        return JSONResponse({"ok": False, "error": "Please paste some travel notes or post text first."}, status_code=400)

    city_hint = (req.city_hint or "").strip()
    lang_instr = "Write summary & notes in Simplified Chinese." if req.lang == "zh" else "Write summary & notes in English."
    sys_prompt = f"""Extract all concrete travel locations, landmarks, restaurants, stations, hotels, and viewpoints mentioned in the user's pasted social post / travel notes.
{lang_instr}
Return ONLY valid JSON:
{{
  "city_detected": "Primary city or region name",
  "summary": "1-sentence summary of the extracted route/notes",
  "places": [
    {{
      "name": "Specific searchable place name",
      "city": "City name",
      "category": "sight|station|hotel|airport|food",
      "day_hint": 1,
      "tier": 1,
      "note": "Why it was recommended in the text (max 15 words)",
      "lat": 0.0,
      "lon": 0.0
    }}
  ]
}}
Rules:
- tier: 1 = core highlight emphasized strongly, 2 = solid stop, 3 = optional/casual mention.
- Deduplicate repeated mentions of the same place.
- Include realistic WGS84 "lat" and "lon" estimates alongside searchable names (skip city name placeholders without a specific venue)."""

    user_msg = f"City hint: {city_hint or 'Auto-detect'}\n\nPasted notes:\n{text}"
    try:
        raw, used_p, used_m = await call_llm(
            [{"role": "system", "content": sys_prompt}, {"role": "user", "content": user_msg}],
            provider=req.provider,
            max_tokens=3072,
            temperature=0.2,
        )
    except LLMError as e:
        return JSONResponse({"ok": False, "error": e.message}, status_code=e.status_code)

    parsed = parse_llm_json(raw)
    if not parsed or not isinstance(parsed.get("places"), list):
        return JSONResponse({"ok": False, "error": "Could not parse structured places from AI response."}, status_code=502)

    detected_city = str(parsed.get("city_detected") or city_hint).strip()
    geocoded = await geocode_places_batch(parsed["places"][:35], city_hint=detected_city)

    # Deduplicate nearby identical places
    deduped: list[dict] = []
    seen_names: set[str] = set()
    for p in geocoded:
        key_n = re.sub(r"[\W_]+", "", str(p.get("name") or "").lower())
        if not key_n or key_n in seen_names:
            continue
        seen_names.add(key_n)
        p["tier"] = int(p.get("tier") or 2) if str(p.get("tier")).isdigit() else 2
        p["tier"] = max(1, min(3, p["tier"]))
        p["day_hint"] = int(p.get("day_hint") or 1) if str(p.get("day_hint")).isdigit() else 1
        deduped.append(p)

    return {
        "ok": True,
        "city_detected": detected_city,
        "summary": str(parsed.get("summary") or "").strip(),
        "places": deduped,
        "provider": used_p,
        "model": used_m,
    }

@app.post("/api/ai/discover")
async def ai_discover(req: AiDiscoverRequest):
    dest = (req.destination or "").strip()
    if len(dest) < 2:
        return JSONResponse({"ok": False, "error": "Please enter a destination city or region."}, status_code=400)

    vibes = sorted({str(v).strip().lower() for v in (req.vibes or []) if str(v).strip()})
    niche = (req.niche_prompt or "").strip()
    lang = (req.lang or "zh").strip().lower()
    raw_key = json.dumps({"d": dest.lower(), "v": vibes, "n": niche.lower(), "l": lang}, sort_keys=True)
    cache_key = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()[:24]

    if not req.force_refresh and cache_key in DISCOVER_CACHE:
        cached = dict(DISCOVER_CACHE[cache_key])
        cached["cached"] = True
        return cached

    lang_instr = "Write names (e.g. 中文名 (English/Local Name)), tags, and 'why' descriptions in Simplified Chinese." if lang == "zh" else "Write names, tags, and 'why' descriptions in English."
    vibe_text = ", ".join(vibes) if vibes else "balanced city highlights & local culture"
    niche_text = niche if niche else "none specified"

    sys_prompt = f"""You are a deeply knowledgeable local travel curator. Recommend real, physically existing places to visit in/around "{dest}" tailored to the traveler's vibes AND free-text niche lens.
{lang_instr}

Output ONLY valid JSON:
{{
  "destination": "{dest}",
  "center": [longitude, latitude],
  "places": [
    {{
      "name": "Place Name",
      "local_name": "English or OSM searchable name",
      "tier": 1,
      "category": "sight|station|hotel|airport|food",
      "tags": ["Tag1", "Tag2"],
      "why": "1 concise sentence explaining why this fits the user's interest",
      "est_cost": 0,
      "lat": 0.0,
      "lon": 0.0
    }}
  ]
}}

STRICT TIER QUOTAS (aim for 18 to 21 distinct real places total):
- tier: 1 (~6 places): Absolute Must-See iconic landmarks everyone talks about + flagship icons matching the user's vibes.
- tier: 2 (~6-7 places): Popular well-loved spots, scenic transit rides, classic neighborhoods, top museums/markets.
- tier: 3 (~6-8 places): Hidden gems & Deep Niche Spots specifically curated for Vibes=[{vibe_text}] and Niche Lens="{niche_text}" (e.g., iconic bridges, historic rail hubs, plane-spotting decks, double-decker scenic bus routes, quiet local tea/coffee alleys, industrial heritage, sunset viewpoints — only if real and relevant!).
- Provide accurate WGS84 "lat" and "lon" and searchable "local_name" for every place."""

    wv_ctx = await fetch_wikivoyage_context(dest, lang)
    wv_block = f"\n\nWikivoyage community guide excerpt (use for real place grounding):\n{wv_ctx}" if wv_ctx else ""
    user_msg = f"Destination: {dest}\nSelected vibes: {vibe_text}\nNiche interest lens: {niche_text}{wv_block}\nGenerate the 3-tier curated place list."
    try:
        raw, used_p, used_m = await call_llm(
            [{"role": "system", "content": sys_prompt}, {"role": "user", "content": user_msg}],
            provider=req.provider,
            max_tokens=3072,
            temperature=0.45,
        )
    except LLMError as e:
        return JSONResponse({"ok": False, "error": e.message}, status_code=e.status_code)

    parsed = parse_llm_json(raw)
    if not parsed or not isinstance(parsed.get("places"), list):
        return JSONResponse({"ok": False, "error": "Could not parse AI discovery response."}, status_code=502)

    cleaned_places = await _geocode_and_dedupe_places(parsed["places"], dest, limit=24)
    for p in cleaned_places:
        tier = p.get("tier")
        p["tier"] = max(1, min(3, int(tier))) if isinstance(tier, (int, float)) or (isinstance(tier, str) and tier.isdigit()) else 2

    center = parsed.get("center")
    if not (isinstance(center, list) and len(center) == 2 and _valid_coord(center[1], center[0])):
        if cleaned_places:
            avg_lon = sum(x["lon"] for x in cleaned_places) / len(cleaned_places)
            avg_lat = sum(x["lat"] for x in cleaned_places) / len(cleaned_places)
            center = [round(avg_lon, 5), round(avg_lat, 5)]
        else:
            center = None

    sources = (["Wikivoyage"] if wv_ctx else []) + ["Photon/OSM", used_m]
    resp = {
        "ok": True,
        "destination": str(parsed.get("destination") or dest),
        "center": center,
        "places": cleaned_places,
        "sources": sources,
        "cached": False,
        "provider": used_p,
        "model": used_m,
    }
    if cleaned_places:
        DISCOVER_CACHE[cache_key] = resp
        _save_json_dict(DISCOVER_CACHE_PATH, DISCOVER_CACHE)
    return resp

@app.post("/api/ai/lens")
async def ai_lens(req: AiLensRequest):
    dest = (req.destination or "").strip()
    lens = (req.lens_query or "").strip()
    if len(dest) < 2 or len(lens) < 2:
        return JSONResponse({"ok": False, "error": "Please enter both a destination and a specific interest lens."}, status_code=400)

    lang = (req.lang or "zh").strip().lower()
    raw_key = json.dumps({"d": dest.lower(), "q": lens.lower(), "l": lang}, sort_keys=True)
    cache_key = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()[:24]

    if not req.force_refresh and cache_key in LENS_CACHE:
        cached = dict(LENS_CACHE[cache_key])
        cached["cached"] = True
        return cached

    lang_instr = "Write names (e.g. 中文名 (English/Local Name)), tags, why, and tip in Simplified Chinese." if lang == "zh" else "Write names, tags, why, and tip in English."
    skip_note = ""
    if req.existing_names:
        sample_skip = ", ".join(str(x).strip() for x in req.existing_names[:20] if str(x).strip())
        if sample_skip:
            skip_note = f"\nAvoid repeating already-plotted places unless truly essential to this lens: [{sample_skip}]"

    sys_prompt = f"""You are a specialist urban explorer & niche travel curator for "{dest}".
The traveler activated a focused **Interest Lens**: "{lens}".
{lang_instr}

Output ONLY valid JSON:
{{
  "destination": "{dest}",
  "lens_query": "{lens}",
  "places": [
    {{
      "name": "Specific Real Place Name",
      "local_name": "English or OSM searchable name",
      "category": "sight|station|hotel|airport|food",
      "tags": ["Tag1", "Tag2"],
      "why": "1 concise sentence explaining why this specifically matches the lens",
      "tip": "Best time, vantage point, bus/train route #, or local detail",
      "lat": 0.0,
      "lon": 0.0
    }}
  ]
}}

Rules:
- Recommend **8 to 12 distinct, real, physically existing** places in/around "{dest}" strictly matching the Interest Lens "{lens}".
- Do NOT pad with generic top-5 tourist traps unless they uniquely satisfy the niche lens.{skip_note}
- Provide accurate WGS84 "lat" and "lon" and searchable "local_name" for every place."""

    try:
        raw, used_p, used_m = await call_llm(
            [{"role": "system", "content": sys_prompt}, {"role": "user", "content": f"Destination: {dest}\nInterest Lens: {lens}"}],
            provider=req.provider,
            max_tokens=3072,
            temperature=0.45,
        )
    except LLMError as e:
        return JSONResponse({"ok": False, "error": e.message}, status_code=e.status_code)

    parsed = parse_llm_json(raw)
    if not parsed or not isinstance(parsed.get("places"), list):
        return JSONResponse({"ok": False, "error": "Could not parse AI lens response."}, status_code=502)

    cleaned_places = await _geocode_and_dedupe_places(parsed["places"], dest, limit=16)
    resp = {
        "ok": True,
        "destination": str(parsed.get("destination") or dest),
        "lens_query": lens,
        "places": cleaned_places,
        "sources": ["Photon/OSM", used_m],
        "cached": False,
        "provider": used_p,
        "model": used_m,
    }
    if cleaned_places:
        LENS_CACHE[cache_key] = resp
        _save_json_dict(LENS_CACHE_PATH, LENS_CACHE)
    return resp

@app.get("/")
async def index():
    for fname in ("index.html", "global_rail_3d.html", "bay_area_map_pro.html"):
        target = BASE_DIR / fname
        if target.exists():
            return FileResponse(target)
    return JSONResponse({"error": "No entry page found"}, status_code=404)

app.mount("/", StaticFiles(directory=str(BASE_DIR)), name="static")

if __name__ == "__main__":
    HOST = os.environ.get("HOST", "0.0.0.0" if os.environ.get("RENDER") else "127.0.0.1")
    print(f"Global Rail 3D GIS + Live Radar running at http://{HOST}:{PORT}/")
    uvicorn.run(app, host=HOST, port=PORT, log_level="warning")
