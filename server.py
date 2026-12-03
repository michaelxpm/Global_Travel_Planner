import asyncio
import json
import math
import os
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

app = FastAPI(title="Global Rail & Live Radar 3D GIS", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
http_client = httpx.AsyncClient(verify=False, timeout=15.0, headers={"User-Agent": "GlobalRail3D/2.1"})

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

@app.get("/")
async def index():
    for fname in ("index.html", "global_rail_3d.html", "bay_area_map_pro.html"):
        target = BASE_DIR / fname
        if target.exists():
            return FileResponse(target)
    return JSONResponse({"error": "No entry page found"}, status_code=404)

app.mount("/", StaticFiles(directory=str(BASE_DIR)), name="static")

if __name__ == "__main__":
    print(f"Global Rail 3D GIS + Live Radar running at http://localhost:{PORT}/")
    uvicorn.run(app, host="127.0.0.1", port=PORT, log_level="warning")
