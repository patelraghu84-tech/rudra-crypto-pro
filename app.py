import asyncio, gc, gzip, json, os, secrets, subprocess, sys, tempfile, time
from datetime import datetime, timedelta, timezone
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response, StreamingResponse
from pydantic import BaseModel
import httpx
from sahiapi import SahiAPI

IST = timezone(timedelta(hours=5, minutes=30))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SESS_ROOT = os.path.join(tempfile.gettempdir(), "rudra_sessions")
os.makedirs(SESS_ROOT, exist_ok=True)

COCKPIT_SCRIPT = (
    os.path.join(BASE_DIR, "rudra_cockpit_v22.py")
    if os.path.exists(os.path.join(BASE_DIR, "rudra_cockpit_v22.py"))
    else (
        os.path.join(BASE_DIR, "rudra_cockpit_v21.py")
        if os.path.exists(os.path.join(BASE_DIR, "rudra_cockpit_v21.py"))
        else os.path.join(BASE_DIR, "rudra_cockpit_ws.py")
    )
)

DEMO_PORT = 8766
LIVE_PORT_BASE = 8770
MAX_LIVE_USERS = int(os.environ.get("MAX_LIVE_USERS", "4"))
IDLE_TIMEOUT_SEC = int(os.environ.get("IDLE_TIMEOUT_SEC", "3600"))
INVITE_PIN = (os.environ.get("RUDRA_INVITE_PIN") or "").strip()

app = FastAPI(title="Rudra Cockpit Cloud SaaS")

# === GA4 UNIFIED TRACKING + OWNER SELF-IGNORE (?me=1) [v24 SAFE] ===
GA4_ID = "G-4NDQN4H1B1"
_GA4_HEAD_SNIPPET = (
    f"<!-- GA4 Unified (Owner-Ignore) -->\n"
    f"<script>(function(){{"
    f"var p=new URLSearchParams(location.search);"
    f"if(p.get('me')==='1'){{try{{localStorage.setItem('rudra_notrack','1');}}catch(e){{}}alert('Owner Mode ON: Is device ke Nifty + Admin views ab count nahi honge!');}}"
    f"else if(p.get('me')==='0'){{try{{localStorage.removeItem('rudra_notrack');}}catch(e){{}}alert('Owner Mode OFF: Tracking resumed.');}}"
    f"var skip=false;try{{skip=(localStorage.getItem('rudra_notrack')==='1');}}catch(e){{}}"
    f"window['ga-disable-{GA4_ID}']=skip;window.dataLayer=window.dataLayer||[];"
    f"window.gtag=function(){{if(!skip)dataLayer.push(arguments);}};"
    f"if(!skip){{var sc=document.createElement('script');sc.async=true;sc.src='https://www.googletagmanager.com/gtag/js?id={GA4_ID}';document.head.appendChild(sc);gtag('js',new Date());gtag('config','{GA4_ID}');}}"
    f"}})();</script>\n"
)

@app.middleware("http")
async def _rudra_ga4_middleware(request: Request, call_next):
    me_q = (request.query_params.get("me") or "").strip()
    resp = await call_next(request)
    if me_q == "1":
        resp.set_cookie("rudra_ignore", "1", httponly=True, samesite="lax", path="/", max_age=365*86400)
    elif me_q == "0":
        resp.delete_cookie("rudra_ignore", path="/")
    ctype = (resp.headers.get("content-type") or "").lower()
    if request.url.path == "/stream" or request.url.path.startswith("/admin") or "text/html" not in ctype or "event-stream" in ctype:
        return resp
    if request.cookies.get("rudra_ignore") == "1" and me_q not in ("0", "1"):
        return resp
    try:
        if hasattr(resp, "body_iterator"):
            body_chunks = [chunk async for chunk in resp.body_iterator]
            raw = b"".join(body_chunks)
        else:
            raw = getattr(resp, "body", b"") or b""
        if b"</head>" in raw and b"googletagmanager.com/gtag/js" not in raw:
            raw = raw.replace(b"</head>", _GA4_HEAD_SNIPPET.encode("utf-8") + b"</head>", 1)
        out_resp = Response(content=raw, status_code=resp.status_code, media_type="text/html")
        for rk, rv in resp.headers.raw:
            ks = rk.decode("latin-1")
            if ks.lower() not in ("content-length", "content-type"):
                out_resp.headers.append(ks, rv.decode("latin-1"))
        return out_resp
    except Exception:
        return resp

    if request.cookies.get("rudra_ignore") == "1" and me_q not in ("0", "1"):
        return resp
    body_chunks = [chunk async for chunk in resp.body_iterator]
    raw = b"".join(body_chunks)
    if b"</head>" in raw and b"googletagmanager.com/gtag/js" not in raw:
        raw = raw.replace(b"</head>", _GA4_HEAD_SNIPPET.encode("utf-8") + b"</head>", 1)
    out_resp = Response(content=raw, status_code=resp.status_code, media_type=resp.media_type)
    for k, v in resp.headers.multi_items():
        if k.lower() not in ("content-length", "content-type"):
            out_resp.headers.append(k, v)
    return out_resp


demo_worker = {"proc": None, "log_fh": None, "log_path": os.path.join(SESS_ROOT, "demo.log"), "last_seen": 0.0}
live_workers = {}

# === PRIVACY-SAFE DAILY TRAFFIC & DEMO/LIVE COUNTER ===
import hashlib as _hl
ADMIN_KEY = (os.environ.get("RUDRA_ADMIN_KEY") or "rudra2026").strip()
STATS_FILE = os.path.join(SESS_ROOT, "daily_stats.json")
_stats_mem = {}

def _load_stats():
    global _stats_mem
    if _stats_mem:
        return _stats_mem
    if os.path.exists(STATS_FILE):
        try:
            _stats_mem = json.load(open(STATS_FILE, "r", encoding="utf-8"))
        except Exception:
            _stats_mem = {}
    return _stats_mem

def _save_stats(d):
    try:
        tmp = STATS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, separators=(",", ":"))
        os.replace(tmp, STATS_FILE)
    except Exception:
        pass

def _visitor_id(request):
    if request is None:
        return "anon"
    try:
        xff = request.headers.get("x-forwarded-for") or ""
        ip = xff.split(",")[0].strip() if xff else (request.client.host if request.client else "0.0.0.0")
        ua = (request.headers.get("user-agent") or "")[:40]
        return _hl.sha256(f"{ip}|{ua}".encode("utf-8", errors="ignore")).hexdigest()[:8]
    except Exception:
        return "anon"

def _track_event(kind, request=None):
    try:
        if request is not None:
            if request.cookies.get("rudra_ignore") == "1":
                return
            ua_l = (request.headers.get("user-agent") or "").lower().strip()
            if not ua_l:
                return
            if "whatsapp" in ua_l and "mozilla" not in ua_l:
                return
            _BOT_KW = (
                "uptimerobot", "bot", "crawler", "spider", "facebookexternalhit",
                "facebot", "meta-external", "twitterbot", "telegrambot", "discordbot",
                "slackbot", "linkedinbot", "linkpreview", "urlpreview", "embedly",
                "iframely", "skypeuripreview", "headless", "lighthouse", "gtmetrix",
                "pingdom", "statuscake", "curl/", "wget/", "python-urllib",
                "python-requests", "go-http-client", "rudratermuxcheck"
            )
            if any(k in ua_l for k in _BOT_KW):
                return
        now = datetime.now(IST)
        day = now.strftime("%Y-%m-%d")
        vid = _visitor_id(request)
        st = _load_stats()
        rec = st.get(day)
        if not isinstance(rec, dict):
            rec = {"landing": [], "demo": [], "live": [], "rules": [], "hits": {"landing": 0, "demo": 0, "live": 0, "rules": 0}, "recent": []}
            st[day] = rec
            for old_k in sorted(st.keys())[:-14]:
                st.pop(old_k, None)
        rec["hits"][kind] = int(rec["hits"].get(kind, 0)) + 1
        rec.setdefault(kind, [])
        if vid not in rec[kind] and len(rec[kind]) < 5000:
            rec[kind].append(vid)
        rec["recent"].append({"t": now.strftime("%H:%M:%S"), "k": kind.upper(), "u": vid})
        if len(rec["recent"]) > 25:
            rec["recent"] = rec["recent"][-25:]
        _save_stats(st)
    except Exception:
        pass



class LoginReq(BaseModel):
    key_id: str = ""
    api_secret: str = ""
    totp: str = ""
    access_token: str = ""
    invite_pin: str = ""
    broker: str = "sahi"
    app_id: str = ""
    fyers_secret: str = ""
    fyers_auth_code: str = ""


SAHI_LOGIN_CLOUD_PY = """import gc, json, os, sys
from datetime import datetime, timedelta, timezone
import sahiapi
from sahiapi import SahiAPI

IST = timezone(timedelta(hours=5, minutes=30))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_TOK = os.path.join(BASE_DIR, "sahi_token.json")
DEFAULT_MASTER = os.path.join(BASE_DIR, "sahi_master_cache.json")

def _today():
    return datetime.now(IST).strftime("%Y-%m-%d")

def _read_cloud_token():
    tok = (os.environ.get("SAHI_ACCESS_TOKEN") or "").strip()
    if tok:
        return tok
    udir = os.environ.get("RUDRA_USER_DIR")
    if udir:
        utok = os.path.join(udir, "sahi_token.json")
        if os.path.exists(utok):
            try:
                d = json.load(open(utok, "r", encoding="utf-8"))
                t = (d.get("token") or d.get("access_token") or "").strip()
                if t:
                    return t
            except Exception:
                pass
    raise RuntimeError("Sahi access token missing. Open /connect and login again.")

def make_api_from_token(tok_raw):
    tok = str(tok_raw or "").strip()
    if tok.lower().startswith("bearer "):
        tok = tok.split(" ", 1)[1].strip()
    if not tok:
        raise RuntimeError("Empty Sahi access token")
    ctors = []
    if hasattr(SahiAPI, "from_access_token"):
        ctors.append(lambda: SahiAPI.from_access_token(tok))
    ctors.extend([
        lambda: SahiAPI(access_token=tok),
        lambda: SahiAPI(tok),
        lambda: SahiAPI(),
    ])
    for ctor in ctors:
        try:
            api = ctor()
            if hasattr(api, "set_access_token"):
                try:
                    api.set_access_token(tok)
                except Exception:
                    pass
            elif not getattr(api, "access_token", None):
                try:
                    setattr(api, "access_token", tok)
                except Exception:
                    pass
            if hasattr(sahiapi, "set_access_token"):
                try:
                    sahiapi.set_access_token(tok)
                except Exception:
                    pass
            return api
        except TypeError:
            continue
    raise RuntimeError("Could not initialize SahiAPI from token")

def login_and_save():
    tok = _read_cloud_token()
    api = make_api_from_token(tok)
    udir = os.environ.get("RUDRA_USER_DIR")
    if udir:
        try:
            os.makedirs(udir, exist_ok=True)
            with open(os.path.join(udir, "sahi_token.json"), "w", encoding="utf-8") as f:
                json.dump({"date": _today(), "token": tok, "access_token": tok}, f)
        except Exception:
            pass
    return api, tok

def _exp_within_days(exp_s, max_days=45):
    if not exp_s:
        return True
    s = str(exp_s).strip()[:10]
    for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%Y/%m/%d"):
        try:
            dt = datetime.strptime(s, fmt).date()
            today_d = datetime.now(IST).date()
            return -1 <= (dt - today_d).days <= max_days
        except Exception:
            continue
    return True

def _keep_trimmed(x):
    exch = str(x.get("exchange") or "").upper()
    itype = str(x.get("instrument_type") or "").upper()
    sym = str(x.get("symbol") or "").upper()
    und = str(x.get("underlying_symbol") or "").upper()
    seg = str(x.get("segment") or "").upper()
    exp = x.get("expiry_date") or x.get("expiry") or ""

    if "IDX" in itype or "INDEX" in itype or "INDEX" in seg or "VIX" in sym:
        if "OPT" not in itype and "FUT" not in itype:
            return True
    if exch == "NSE" and itype in ("STK", "EQ", "EQUITY"):
        return True
    if "FUT" in itype and (und in ("NIFTY", "BANKNIFTY", "NIFTY 50", "NIFTY BANK") or sym.startswith(("NIFTY", "BANKNIFTY"))):
        return True
    if "OPT" in itype and (und in ("NIFTY", "BANKNIFTY", "SENSEX", "NIFTY 50", "NIFTY BANK") or sym.startswith(("NIFTY", "BANKNIFTY", "SENSEX"))):
        return _exp_within_days(exp, 45)
    return False

def build_master_cache(api, force=False):
    sb = sys.modules.get("sahi_bridge")
    mpath = getattr(sb, "MASTER_CACHE", DEFAULT_MASTER)
    today_s = _today()
    if (not force) and os.path.exists(mpath):
        try:
            d = json.load(open(mpath, "r", encoding="utf-8"))
            if d.get("date") == today_s and len(d.get("rows", [])) > 500:
                return mpath
        except Exception:
            pass
    raw = api.get_instruments()
    insts = raw if isinstance(raw, list) else ((raw or {}).get("data") or (raw or {}).get("instruments") or [])
    rows = []
    for x in insts:
        if not isinstance(x, dict):
            continue
        iid = x.get("id") or x.get("instrument_id")
        if iid is None:
            continue
        if not _keep_trimmed(x):
            continue
        rows.append([
            iid,
            x.get("exchange") or "",
            x.get("instrument_type") or "",
            x.get("symbol") or "",
            x.get("company_name") or "",
            x.get("underlying_symbol") or "",
            x.get("expiry_date") or x.get("expiry") or "",
            x.get("strike_price") if x.get("strike_price") is not None else 0,
            x.get("option_type") or "",
            x.get("lot_size") or 1,
            x.get("segment") or "",
        ])
    if len(rows) < 500 and len(insts) >= 500:
        rows = []
        for x in insts:
            if not isinstance(x, dict):
                continue
            iid = x.get("id") or x.get("instrument_id")
            if iid is None:
                continue
            rows.append([
                iid, x.get("exchange") or "", x.get("instrument_type") or "",
                x.get("symbol") or "", x.get("company_name") or "",
                x.get("underlying_symbol") or "", x.get("expiry_date") or x.get("expiry") or "",
                x.get("strike_price") if x.get("strike_price") is not None else 0,
                x.get("option_type") or "", x.get("lot_size") or 1, x.get("segment") or "",
            ])
    total_raw = len(insts)
    del insts, raw
    gc.collect()
    os.makedirs(os.path.dirname(os.path.abspath(mpath)), exist_ok=True)
    tmp = mpath + f".{os.getpid()}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"date": today_s, "trimmed": True, "rows": rows}, f, separators=(",", ":"))
    os.replace(tmp, mpath)
    print(f"[CLOUD MASTER] Trimmed {total_raw} -> {len(rows)} rows (RAM optimized)", flush=True)
    return mpath
"""


def ensure_cloud_stubs():
    pkg = os.path.join(BASE_DIR, "fyers_apiv3")
    ws = os.path.join(pkg, "FyersWebsocket")
    os.makedirs(ws, exist_ok=True)
    stubs = {
        os.path.join(pkg, "__init__.py"): "from . import fyersModel\n",
        os.path.join(pkg, "fyersModel.py"): (
            "class FyersModel:\n"
            "    def __new__(cls, *a, **kw):\n"
            "        import sahi_bridge\n"
            "        return sahi_bridge.SahiFyersModelShim(*a, **kw)\n"
            "class SessionModel:\n"
            "    def __init__(self, *a, **kw): pass\n"
        ),
        os.path.join(ws, "__init__.py"): "from . import data_ws, order_ws\n",
        os.path.join(ws, "data_ws.py"): (
            "class FyersDataSocket:\n"
            "    def __new__(cls, *a, **kw):\n"
            "        import sahi_bridge\n"
            "        return sahi_bridge.SahiDataSocketShim(*a, **kw)\n"
        ),
        os.path.join(ws, "order_ws.py"): "class FyersOrderSocket:\n    def __init__(self, *a, **kw): pass\n",
    }
    for p, txt in stubs.items():
        with open(p, "w", encoding="utf-8") as f:
            f.write(txt)
    with open(os.path.join(BASE_DIR, "sahi_login.py"), "w", encoding="utf-8") as f:
        f.write(SAHI_LOGIN_CLOUD_PY)
    cfg_path = os.path.join(BASE_DIR, "sahi_config.json")
    if not os.path.exists(cfg_path):
        with open(cfg_path, "w", encoding="utf-8") as f:
            json.dump({"sahi": {"mode": "cloud"}}, f)
    shared_tok = os.path.join(BASE_DIR, "sahi_token.json")
    if os.path.exists(shared_tok):
        try:
            os.remove(shared_tok)
        except Exception:
            pass


def _is_alive(p):
    return p is not None and p.poll() is None


def _stop_proc(p, fh=None):
    if _is_alive(p):
        try:
            p.terminate()
            p.wait(timeout=2.5)
        except Exception:
            try:
                p.kill()
            except Exception:
                pass
    if fh:
        try:
            fh.close()
        except Exception:
            pass


def _read_tail(path, n=25):
    if not path or not os.path.exists(path):
        return ""
    try:
        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            return "".join(f.readlines()[-n:])
    except Exception:
        return ""


def _reap_idle_workers():
    now = time.time()
    dead_sids = []
    for sid, w in list(live_workers.items()):
        if (not _is_alive(w["proc"])) or ((now - w["last_seen"]) > IDLE_TIMEOUT_SEC):
            _stop_proc(w["proc"], w.get("log_fh"))
            dead_sids.append(sid)
    for sid in dead_sids:
        live_workers.pop(sid, None)
    if _is_alive(demo_worker["proc"]) and demo_worker["last_seen"] > 0 and (now - demo_worker["last_seen"]) > (IDLE_TIMEOUT_SEC + 300):
        _stop_proc(demo_worker["proc"], demo_worker.get("log_fh"))
        demo_worker["proc"] = None
        demo_worker["log_fh"] = None


def _start_demo_worker():
    _reap_idle_workers()
    demo_worker["last_seen"] = time.time()
    if _is_alive(demo_worker["proc"]):
        return
    ensure_cloud_stubs()
    _stop_proc(demo_worker["proc"], demo_worker.get("log_fh"))
    udir = os.path.join(SESS_ROOT, "demo_shared")
    os.makedirs(udir, exist_ok=True)
    fh = open(demo_worker["log_path"], "w", encoding="utf-8")
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["MALLOC_ARENA_MAX"] = "2"
    env["PYTHONPATH"] = BASE_DIR + (os.pathsep + env.get("PYTHONPATH", "") if env.get("PYTHONPATH") else "")
    proc = subprocess.Popen(
        [sys.executable, COCKPIT_SCRIPT, "--mock", "--port", str(DEMO_PORT)],
        cwd=udir, env=env, stdout=fh, stderr=subprocess.STDOUT,
    )
    demo_worker["proc"] = proc
    demo_worker["log_fh"] = fh


def _alloc_live_port():
    used = {w["port"] for w in live_workers.values()}
    for offset in range(MAX_LIVE_USERS + 6):
        p = LIVE_PORT_BASE + offset
        if p not in used:
            return p
    return LIVE_PORT_BASE


def _active_live_count():
    _reap_idle_workers()
    return sum(1 for w in live_workers.values() if _is_alive(w["proc"]))


PWA_MANIFEST = {
    "name": "Rudra Cockpit — Nifty Live Desk",
    "short_name": "Rudra Cockpit",
    "start_url": "/",
    "display": "standalone",
    "background_color": "#070b13",
    "theme_color": "#070b13",
    "icons": [
        {"src": "/icon.svg", "sizes": "any", "type": "image/svg+xml", "purpose": "any maskable"}
    ],
}

ICON_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 192 192">
<rect width="192" height="192" rx="40" fill="#070b13"/>
<rect x="12" y="12" width="168" height="168" rx="30" fill="#0f172a" stroke="#38bdf8" stroke-width="5"/>
<path d="M40 128 L76 88 L104 108 L152 54" fill="none" stroke="#22c55e" stroke-width="11" stroke-linecap="round" stroke-linejoin="round"/>
<circle cx="152" cy="54" r="9" fill="#38bdf8"/>
<text x="96" y="160" text-anchor="middle" fill="#e2e8f0" font-family="system-ui,sans-serif" font-weight="900" font-size="28">RUDRA</text>
</svg>"""

SW_JS = """self.addEventListener('install', e => self.skipWaiting());
self.addEventListener('activate', e => e.waitUntil(self.clients.claim()));
self.addEventListener('fetch', e => {});"""

DEMO_RIBBON = '\n<div id="rudraCloudBar" style="position:sticky;top:0;z-index:99999;display:flex;align-items:center;justify-content:space-between;gap:6px;padding:5px 9px;background:linear-gradient(90deg,#0c4a6e,#1e1b4b);border-bottom:1px solid #38bdf8;font-family:system-ui,sans-serif;font-size:10.5px;color:#e0f2fe">\n  <span style="font-weight:800;letter-spacing:.2px;white-space:nowrap">✨ DEMO</span>\n  <span style="display:flex;gap:5px;align-items:center;flex-wrap:wrap;justify-content:flex-end">\n    <button onclick="openDemoTour(true)" style="background:rgba(56,189,248,.22);color:#e0f2fe;border:1px solid #38bdf8;font-weight:800;padding:3px 7px;border-radius:6px;font-size:10.5px;cursor:pointer">🧭 Tour</button>\n    <a href="/rules" target="_blank" style="background:rgba(245,158,11,.18);color:#fde68a;border:1px solid rgba(245,158,11,.5);font-weight:800;text-decoration:none;padding:3px 7px;border-radius:6px;font-size:10.5px">📖 Rules</a>\n    <a href="/connect" style="background:#22c55e;color:#052e16;font-weight:900;text-decoration:none;padding:3px 8px;border-radius:6px;font-size:10.5px">Connect Broker →</a>\n    <a href="/stocks" target="_blank" rel="noopener" style="background:linear-gradient(90deg,#0891b2,#059669);color:#fff;border:1px solid #22d3ee;font-weight:900;text-decoration:none;padding:3px 8px;border-radius:6px;font-size:10.5px;white-space:nowrap">⚡ Stocks ↗</a><script src="/stocks/badge.js" defer></script>\n    <a href="" target="_blank" rel="noopener" style="background:linear-gradient(90deg,#0284c7,#7c3aed);color:#fff;border:1px solid #38bdf8;font-weight:900;text-decoration:none;padding:3px 8px;border-radius:6px;font-size:10.5px;white-space:nowrap">⚡ Crypto Pro ↗</a>\n    <a href="/cloud/home" style="background:rgba(15,23,42,.7);color:#cbd5e1;border:1px solid #475569;font-weight:700;text-decoration:none;padding:3px 6px;border-radius:6px;font-size:10.5px">Home</a>\n  </span>\n</div>\n<div id="rudraTourBg" style="display:none;position:fixed;inset:0;z-index:100000;background:rgba(2,6,23,.82);backdrop-filter:blur(4px);align-items:center;justify-content:center;padding:14px;font-family:system-ui,-apple-system,sans-serif">\n  <div style="width:100%;max-width:440px;max-height:88vh;overflow:auto;background:#0f172a;border:1px solid #38bdf8;border-radius:15px;padding:15px;color:#e2e8f0;box-shadow:0 20px 50px rgba(0,0,0,.65)">\n    <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:8px">\n      <div style="font-weight:900;font-size:14.5px;color:#38bdf8">⚡ 60-Second Demo Guide</div>\n      <div style="display:flex;gap:5px;align-items:center">\n        <button id="rtEn" onclick="setTourLang(\'en\')" style="border:1px solid #38bdf8;background:rgba(56,189,248,.18);color:#38bdf8;border-radius:6px;padding:2px 7px;font-size:10.5px;font-weight:800;cursor:pointer">EN</button>\n        <button id="rtHi" onclick="setTourLang(\'hi\')" style="border:1px solid #334155;background:#020617;color:#94a3b8;border-radius:6px;padding:2px 7px;font-size:10.5px;font-weight:800;cursor:pointer">Hinglish</button>\n        <button onclick="closeDemoTour()" style="border:1px solid #334155;background:#020617;color:#e2e8f0;border-radius:6px;padding:2px 8px;font-size:12px;font-weight:900;cursor:pointer">✕</button>\n      </div>\n    </div>\n    <div class="rt-en" style="font-size:11.5px;color:#94a3b8;margin-bottom:10px;line-height:1.4">Don\'t miss these hidden pro tools inside the Demo (turn phone volume UP for Voice Alerts):</div>\n    <div class="rt-hi" style="display:none;font-size:11.5px;color:#94a3b8;margin-bottom:10px;line-height:1.4">Demo mein yeh pro features zaroor try karein (Voice sunne ke liye phone volume ON rakhein):</div>\n    <div style="display:grid;gap:7px">\n      <div style="background:#020617;border:1px solid #1e293b;border-radius:9px;padding:8px 10px">\n        <div style="font-weight:800;font-size:12px;color:#4ade80;margin-bottom:2px">1. 🗣 Voice Alerts &amp; Trap Simulator (DEMO SIM)</div>\n        <div class="rt-en" style="font-size:11px;color:#cbd5e1;line-height:1.38">Scroll to <b>RUDRA GUARD</b> card → tap <b>OPP CE</b>, <b>OPP PE</b>, <b>BEAR TRAP</b>, or <b>DECAY</b> to hear sweet voice alerts. Tap <b>🎙 V1</b> to switch voices or soft chime.</div>\n        <div class="rt-hi" style="display:none;font-size:11px;color:#cbd5e1;line-height:1.38"><b>RUDRA GUARD</b> card mein <b>OPP CE</b>, <b>OPP PE</b>, <b>BEAR TRAP</b> ya <b>DECAY</b> dabayein — alert + voice turant bajega. <b>🎙 V1</b> se voice badal sakte hain.</div>\n      </div>\n      <div style="background:#020617;border:1px solid #1e293b;border-radius:9px;padding:8px 10px">\n        <div style="font-weight:800;font-size:12px;color:#38bdf8;margin-bottom:2px">2. 🖥 SPLIT Desk &amp; 3C (3-Chart Layout)</div>\n        <div class="rt-en" style="font-size:11px;color:#cbd5e1;line-height:1.38">Tap <b>SPLIT</b> tab (or <b>IN CE / IN PE</b>) for live Spot + Option charts together. Tap <b>3C</b> inside Split for the <b>3-Chart Layout</b>, or drag split handles to resize!</div>\n        <div class="rt-hi" style="display:none;font-size:11px;color:#cbd5e1;line-height:1.38"><b>SPLIT</b> tab (ya <b>IN CE / IN PE</b>) dabane par Spot + Option chart ek saath khulenge. <b>3C</b> dabane par <b>3-Chart Layout</b> khulega aur divider drag karke size badal sakte hain.</div>\n      </div>\n      <div style="background:#020617;border:1px solid #1e293b;border-radius:9px;padding:8px 10px">\n        <div style="font-weight:800;font-size:12px;color:#fbbf24;margin-bottom:2px">3. 🔥 15m OI Writer Unwinding (OI • HEATMAP)</div>\n        <div class="rt-en" style="font-size:11px;color:#cbd5e1;line-height:1.38">Open <b>OI • HEATMAP</b> tab to spot live 15m Call/Put unwinding &amp; key Support/Resistance walls for NIFTY &amp; BankNifty.</div>\n        <div class="rt-hi" style="display:none;font-size:11px;color:#cbd5e1;line-height:1.38"><b>OI • HEATMAP</b> tab mein NIFTY &amp; BankNifty ka live 15-minute OI unwinding aur Call/Put walls dikhte hain.</div>\n      </div>\n      <div style="background:#020617;border:1px solid #1e293b;border-radius:9px;padding:8px 10px">\n        <div style="font-weight:800;font-size:12px;color:#c084fc;margin-bottom:2px">4. 🎯 Paper ARM &gt; HIGH &amp; 2D Zoom Charts</div>\n        <div class="rt-en" style="font-size:11px;color:#cbd5e1;line-height:1.38">Practice breakout entries with <b>ARM &gt; HIGH</b> (auto SL/CTC/Trail in <b>TRADES</b> tab). Drag Price Axis to zoom candles &amp; tap <b>⛶</b> for Full-Screen chart.</div>\n        <div class="rt-hi" style="display:none;font-size:11px;color:#cbd5e1;line-height:1.38"><b>ARM &gt; HIGH</b> se breakout paper trade practice karein (<b>TRADES</b> tab mein journal). Chart par Price Axis drag karke zoom aur <b>⛶</b> se Full-Screen kar sakte hain.</div>\n      </div>\n    </div>\n    <div style="display:flex;gap:7px;margin-top:12px">\n      <button onclick="jumpToGuardDemo()" style="flex:1;padding:10px;border:0;border-radius:9px;background:linear-gradient(90deg,#16a34a,#0ea5e9);color:#fff;font-weight:900;font-size:12.5px;cursor:pointer">🔊 Try Voice &amp; Trap Guard →</button>\n      <a href="/rules" target="_blank" style="padding:10px 12px;border:1px solid rgba(245,158,11,.5);border-radius:9px;background:rgba(245,158,11,.12);color:#fde68a;font-weight:800;font-size:12px;text-decoration:none">📖 Rules</a>\n    </div>\n  </div>\n</div>\n<style>@keyframes rtPulse{0%,100%{box-shadow:0 0 0 0 rgba(56,189,248,.8)}50%{box-shadow:0 0 0 8px rgba(56,189,248,0)}}</style>\n<script>\nfunction setTourLang(l){\n  document.querySelectorAll(\'.rt-en\').forEach(el => el.style.display = (l===\'en\') ? \'\' : \'none\');\n  document.querySelectorAll(\'.rt-hi\').forEach(el => el.style.display = (l===\'hi\') ? \'\' : \'none\');\n  const bE = document.getElementById(\'rtEn\'), bH = document.getElementById(\'rtHi\');\n  if(bE){ bE.style.borderColor = (l===\'en\')?\'#38bdf8\':\'#334155\'; bE.style.color = (l===\'en\')?\'#38bdf8\':\'#94a3b8\'; }\n  if(bH){ bH.style.borderColor = (l===\'hi\')?\'#38bdf8\':\'#334155\'; bH.style.color = (l===\'hi\')?\'#38bdf8\':\'#94a3b8\'; }\n  try{ localStorage.setItem(\'rudra_tour_lang\', l); }catch(e){}\n}\nfunction openDemoTour(force){\n  const bg = document.getElementById(\'rudraTourBg\');\n  if(!bg) return;\n  if(!force){\n    try{ if(localStorage.getItem(\'rudra_demo_tour_v1\') === \'1\') return; }catch(e){}\n  }\n  try{ if(localStorage.getItem(\'rudra_tour_lang\') === \'hi\') setTourLang(\'hi\'); }catch(e){}\n  bg.style.display = \'flex\';\n}\nfunction closeDemoTour(){\n  const bg = document.getElementById(\'rudraTourBg\');\n  if(bg) bg.style.display = \'none\';\n  try{ localStorage.setItem(\'rudra_demo_tour_v1\', \'1\'); }catch(e){}\n}\nfunction jumpToGuardDemo(){\n  closeDemoTour();\n  const c = document.getElementById(\'tgCard\');\n  if(c){\n    c.scrollIntoView({behavior:\'smooth\', block:\'center\'});\n    c.style.animation = \'rtPulse 0.9s ease 3\';\n    setTimeout(() => { c.style.animation = \'\'; }, 2800);\n  }\n}\nwindow.addEventListener(\'load\', () => { setTimeout(() => openDemoTour(false), 900); });\n</script>\n'

LIVE_RIBBON = """
<div id="rudraCloudBar" style="position:sticky;top:0;z-index:99999;display:flex;align-items:center;justify-content:space-between;gap:8px;padding:3px 10px;background:#020617;border-bottom:1px solid #1e293b;font-family:system-ui,sans-serif;font-size:10px;color:#94a3b8">
  <span style="color:#4ade80;font-weight:800">● PRIVATE BYOK LIVE SESSION</span>
  <span style="display:flex;gap:8px;align-items:center">
    <a href="/rules" target="_blank" style="color:#fde68a;text-decoration:none;font-weight:800">📖 Rules</a>
    <a href="/stocks" target="_blank" rel="noopener" style="background:linear-gradient(90deg,#0891b2,#059669);color:#fff;padding:2px 7px;border-radius:5px;text-decoration:none;font-weight:900;white-space:nowrap">⚡ Stocks ↗</a><script src="/stocks/badge.js" defer></script>
    <a href="" target="_blank" rel="noopener" style="background:linear-gradient(90deg,#0284c7,#7c3aed);color:#fff;padding:2px 7px;border-radius:5px;text-decoration:none;font-weight:900">⚡ Crypto Pro ↗</a>
    <a href="/cloud/demo-go?force=1" style="color:#38bdf8;text-decoration:none;font-weight:700">Demo</a>
    <a href="/cloud/logout" style="color:#f87171;text-decoration:none;font-weight:700">Disconnect</a>
  </span>
</div>
"""


def build_landing_html(show_connect=False, note=""):
    pin_html = (
        '<input id="pin" type="password" placeholder="Beta Invite PIN (Required)">'
        if INVITE_PIN else ""
    )
    active_n = _active_live_count()
    slots_left = max(0, MAX_LIVE_USERS - active_n)
    note_html = f'<div class="note">{note}</div>' if note else ""
    open_cls = "show" if show_connect else ""
    return f"""<!doctype html>
<html lang="en"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1">
<meta name="theme-color" content="#070b13">
<link rel="manifest" href="/manifest.json">
<link rel="icon" href="/icon.svg" type="image/svg+xml">
<title>Rudra Cockpit — Nifty Institutional Desk</title>
<style>
  *{{box-sizing:border-box}}
  body{{margin:0;min-height:100vh;background:radial-gradient(circle at top,#0f1f3a 0%,#070b13 58%);color:#e2e8f0;font-family:system-ui,-apple-system,sans-serif;padding:16px}}
  .wrap{{max-width:470px;margin:10px auto 30px}}
  .brand{{display:flex;align-items:center;justify-content:space-between;margin-bottom:12px}}
  .logo{{display:flex;align-items:center;gap:9px;font-weight:900;font-size:17px;letter-spacing:.6px;color:#f8fafc}}
  .dot{{width:10px;height:10px;border-radius:50%;background:#22c55e;box-shadow:0 0 12px #22c55e}}
  .ver{{font-size:10.5px;font-weight:800;color:#38bdf8;background:rgba(56,189,248,.12);border:1px solid rgba(56,189,248,.35);padding:3px 8px;border-radius:999px}}
  .hero{{background:rgba(15,23,42,.88);border:1px solid #1e293b;border-radius:16px;padding:18px;box-shadow:0 16px 40px rgba(0,0,0,.45)}}
  h1{{margin:0 0 8px;font-size:22px;line-height:1.22;color:#ffffff;letter-spacing:-.2px}}
  .grad{{background:linear-gradient(90deg,#38bdf8,#4ade80);-webkit-background-clip:text;-webkit-text-fill-color:transparent}}
  .sub{{color:#94a3b8;font-size:12.5px;line-height:1.45;margin:0 0 14px}}
  .feats{{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-bottom:16px}}
  .ft{{background:#020617;border:1px solid #1e293b;border-radius:10px;padding:9px 10px}}
  .ft b{{display:block;font-size:11.5px;color:#f8fafc;margin-bottom:2px}}
  .ft span{{font-size:10.5px;color:#94a3b8;line-height:1.3;display:block}}
  .btn-demo{{width:100%;padding:14px;border:0;border-radius:11px;background:linear-gradient(90deg,#16a34a,#0ea5e9);color:#fff;font-weight:900;font-size:15px;letter-spacing:.3px;cursor:pointer;box-shadow:0 8px 24px rgba(14,165,233,.32)}}
  .btn-demo:active{{transform:scale(.99)}}
  .btn-sec{{width:100%;margin-top:9px;padding:11px;border:1px solid #334155;border-radius:11px;background:#0b1220;color:#e2e8f0;font-weight:800;font-size:13px;cursor:pointer}}
  .meta-row{{display:flex;justify-content:space-between;align-items:center;margin-top:10px;font-size:10.5px;color:#94a3b8}}
  .note{{background:rgba(245,158,11,.14);border:1px solid rgba(245,158,11,.4);color:#fde68a;border-radius:9px;padding:8px 10px;font-size:11.5px;margin-bottom:12px}}
  .card{{display:none;background:#0f172a;border:1px solid #1e293b;border-radius:14px;padding:16px;margin-top:14px}}
  .card.show{{display:block}}
  h2{{margin:0 0 5px;color:#38bdf8;font-size:15.5px}}
  .mut{{color:#94a3b8;font-size:11.5px;margin-bottom:10px;line-height:1.4}}
  input{{width:100%;padding:10px 11px;margin:4px 0 8px;background:#020617;border:1px solid #334155;color:#fff;border-radius:8px;font-size:13.5px}}
  .btn-go{{width:100%;padding:12px;border:0;border-radius:9px;background:#2563eb;color:#fff;font-weight:800;font-size:14px;cursor:pointer;margin-top:2px}}
  .steps{{background:#020617;border:1px solid #1e293b;border-radius:9px;padding:9px 10px;margin-top:10px;font-size:10.8px;color:#94a3b8;line-height:1.45}}
  .steps b{{color:#e2e8f0}}
  pre{{background:#020617;border:1px solid #1e293b;border-radius:8px;padding:8px;font-size:10px;color:#cbd5e1;white-space:pre-wrap;max-height:190px;overflow:auto;display:none;margin-top:8px}}
  .foot{{text-align:center;font-size:10px;color:#64748b;margin-top:14px;line-height:1.4}}
</style></head><body>
<div class="wrap">
  <div class="brand">
    <div class="logo"><span class="dot"></span>RUDRA COCKPIT</div>
    <span class="ver">v21 • LIVE DESK</span>
  </div>
  {note_html}
  <div class="hero">
    <h1>Catch Clean Nifty Moves. <span class="grad">Skip Every Trap.</span></h1>
    <p class="sub">Real-time NIFTY 50 Breadth, 5-Sector Sync, 15m OI Writer Unwinding, and Dual Opportunity/Trap Voice Guard in one mobile-first terminal.</p>
    <div class="feats">
      <div class="ft"><b>🛡 Trap &amp; Opp Guard</b><span>Catches sector divergence, hollow breadth &amp; theta decay traps.</span></div>
      <div class="ft"><b>📊 15m OI Mentor</b><span>Spots live Call/Put writer unwinding before breakouts run.</span></div>
      <div class="ft"><b>🗣 Sweet Voice Alerts</b><span>Soft chime + crisp English voice so you never miss a setup.</span></div>
      <div class="ft"><b>🎯 Paper ARM Desk</b><span>Practice 1-ITM entries with auto SL, CTC lock &amp; trailing.</span></div>
    </div>
    <button class="btn-demo" id="btnDemo" onclick="launchDemo()">🚀 Try Live Demo (No Login)</button>
    <div style="position:relative;width:100%"><button class="btn-sec" id="btnBrokerDrop" onclick="toggleBrokerMenu()" style="width:100%;font-weight:800;font-size:15.5px;letter-spacing:0.2px;color:#ffffff;background:linear-gradient(135deg,#0c4a6e,#1d4ed8);border:1.5px solid #38bdf8;box-shadow:0 4px 16px rgba(56,189,248,0.32);padding:13px 14px;border-radius:10px;cursor:pointer">🔌 Connect Broker ▾</button><div id="brokerDropMenu" style="display:none;margin-top:6px;background:#0b1220;border:1px solid #334155;border-radius:10px;overflow:hidden;text-align:left"><div onclick="pickBroker('sahi')" style="padding:11px 14px;cursor:pointer;border-bottom:1px solid #1e293b;display:flex;justify-content:space-between;align-items:center"><span><b>Sahi</b> <small style="color:#94a3b8">(Key ID + TOTP / Token)</small></span><span style="color:#22c55e;font-size:11px;font-weight:700">LIVE</span></div><div onclick="pickBroker('fyers')" style="padding:11px 14px;cursor:pointer;border-bottom:1px solid #1e293b;display:flex;justify-content:space-between;align-items:center"><span><b>Fyers v3</b> <small style="color:#94a3b8">(App ID + Access Token)</small></span><span style="color:#22c55e;font-size:11px;font-weight:700">LIVE</span></div><div onclick="pickBroker('upstox')" style="padding:11px 14px;cursor:pointer;border-bottom:1px solid #1e293b;display:flex;justify-content:space-between;align-items:center"><span><b>Upstox v2</b> <small style="color:#94a3b8">(1-Year Analytics Token)</small></span><span style="color:#22c55e;font-size:11px;font-weight:700">LIVE</span></div><div onclick="pickBroker('groww')" style="padding:11px 14px;cursor:pointer;opacity:0.78;display:flex;justify-content:space-between;align-items:center"><span><b>Groww</b> <small style="color:#94a3b8">(Trade API)</small></span><span style="color:#f59e0b;font-size:11px;font-weight:700">COMING SOON</span></div></div></div>
    <a href="/rules" style="display:block;text-align:center;text-decoration:none;width:100%;margin-top:9px;padding:10px;border:1px solid rgba(245,158,11,.45);border-radius:11px;background:rgba(245,158,11,.10);color:#fde68a;font-weight:800;font-size:13px">📖 Manual Trading Playbook &amp; Rules (How to Use)</a>
    <div class="meta-row">
      <span>100% BYOK • Zero Auto-Orders</span>
      <span>Live Beta Slots: <b style="color:#4ade80">{slots_left}/{MAX_LIVE_USERS} free</b></span>
    </div>
    <div id="demoMsg" class="mut" style="margin:8px 0 0;text-align:center;display:none"></div>
  </div>

  <div id="connectCard" class="card {open_cls}">
    <h2>CONNECT YOUR BROKER API (PRIVATE SESSION)</h2>
    <div class="mut">Your API credentials stay in your isolated memory session only — never shared with other traders.</div>
    {pin_html}
    <label style="display:block;font-size:13px;font-weight:800;color:#e2e8f0;margin-bottom:6px;text-align:left;letter-spacing:0.2px">Select Broker</label><select id="brokerSel" onchange="selectBroker(this.value)" style="width:100%;padding:10px;margin-bottom:10px;background:#020617;border:1.5px solid #38bdf8;color:#fff;border-radius:8px;font-size:14.5px;font-weight:800"><option value="sahi">Sahi (Live)</option><option value="fyers">Fyers v3 (Live)</option><option value="upstox">Upstox v2 (Live)</option><option value="groww">Groww (Coming Soon)</option></select><div id="bBoxSahi">
<input id="k" placeholder="Sahi Key ID">
    <input id="s" type="password" placeholder="Sahi API Secret">
    <input id="t" placeholder="6-Digit TOTP">
    <div class="mut" style="text-align:center;margin:3px 0">— OR Direct Daily Access Token —</div>
    <input id="tok" type="password" placeholder="Optional: Sahi Access Token">
</div><div id="bBoxFyers" style="display:none"><input id="fy_app" placeholder="Fyers App ID (e.g. XXXXX-100)"><input id="fy_sec" type="password" placeholder="Fyers Secret Key (for 2-Click Login)"><input id="fy_redir" value="https://trade.fyers.in/api-login/redirect-uri/index.html" placeholder="Redirect URL (same as myapi.fyers.in)"><button type="button" onclick="openFyersLogin()" style="width:100%;padding:9px 10px;margin:2px 0 8px;border:1px solid #38bdf8;border-radius:8px;background:rgba(14,165,233,0.16);color:#7dd3fc;font-weight:800;font-size:13px;cursor:pointer">1. Open FYERS Login &amp; Copy Redirect URL ↗</button><input id="fy_code" placeholder="2. Paste Redirect URL (or auth_code) here"><div class="mut" style="text-align:center;margin:3px 0">— OR Direct Daily Access Token —</div><input id="fy_tok" type="password" placeholder="Optional: Fyers Daily Access Token"><div style="font-size:11px;color:#94a3b8;margin:-2px 0 8px;text-align:left;line-height:1.4"><b>First time?</b> myapi.fyers.in → Create <b>Non-Trading App</b> (no Static IP needed) → Redirect URL: <code style="color:#cbd5e1">https://trade.fyers.in/api-login/redirect-uri/index.html</code></div></div><div id="bBoxUpstox" style="display:none"><input id="upx_tok" type="password" placeholder="Upstox Analytics Token (1-Year Free)"><div style="font-size:11px;color:#94a3b8;margin:-4px 0 8px;text-align:left;line-height:1.4">Tip: <b>account.upstox.com/developer/apps</b> → <b>Analytics</b> tab se free <b>1-Year Analytics Token</b> copy karke paste karein (Daily Access Token bhi chalega).</div></div><div id="bBoxGroww" style="display:none;padding:12px;margin-bottom:10px;border:1px dashed #f59e0b;border-radius:8px;background:rgba(245,158,11,0.08);color:#fcd34d;font-size:13px;text-align:left"><b>Groww Trade API — Coming Soon</b><br><span style="color:#cbd5e1;font-size:12px">Abhi Sahi, Fyers v3, ya Upstox v2 se live Cockpit connect kar sakte hain.</span></div>
    <button class="btn-go" onclick="goLive()">Connect &amp; Launch Live Cockpit</button>
    <div id="msg" class="mut" style="margin-top:9px"></div>
    <pre id="logs"></pre>
    <div class="steps">
      <b>60-Second Setup:</b> 1) Open Sahi Developer Portal → copy Key ID &amp; API Secret. 2) Enter your live 6-digit TOTP above. 3) Tap Connect — warmup takes ~15 sec on first launch.
    </div>
  </div>

  <div class="foot">Market Analytics &amp; Paper Practice Terminal • Educational Tool Only (Not SEBI Investment Advice).</div>
</div>
<script>
let poll = null;
function _brokerLabel(b){{ return b==='fyers'?'Fyers':(b==='upstox'?'Upstox':(b==='groww'?'Groww':'Sahi')); }}
function toggleBrokerMenu(){{ var m=document.getElementById('brokerDropMenu'); if(m) m.style.display=(m.style.display==='block')?'none':'block'; }}
function selectBroker(b){{
  var sel=document.getElementById('brokerSel'); if(sel) sel.value=b;
  ['sahi','fyers','upstox','groww'].forEach(function(x){{ var el=document.getElementById('bBox'+x.charAt(0).toUpperCase()+x.slice(1)); if(el) el.style.display=(x===b)?'block':'none'; }});
  var goBtn=document.querySelector('button.btn-go');
  if(goBtn){{ goBtn.disabled=(b==='groww'); goBtn.style.opacity=(b==='groww')?'0.45':'1'; goBtn.innerText=(b==='groww')?'Groww — Coming Soon':('Connect '+_brokerLabel(b)+' & Launch Live'); }}
}}
function pickBroker(b){{ var m=document.getElementById('brokerDropMenu'); if(m) m.style.display='none'; var c=document.getElementById('connectCard'); if(c && !c.classList.contains('show')) toggleConnect(); selectBroker(b); }}
function openFyersLogin(){{
  var appId = (document.getElementById('fy_app') ? document.getElementById('fy_app').value.trim() : '');
  var redir = (document.getElementById('fy_redir') ? document.getElementById('fy_redir').value.trim() : '') || 'https://trade.fyers.in/api-login/redirect-uri/index.html';
  var m = document.getElementById('msg');
  if(!appId){{
    if(m){{ m.style.color='#ef4444'; m.textContent='Pehle apna Fyers App ID (e.g. XXXXX-100) daalein.'; }}
    return;
  }}
  try{{ localStorage.setItem('rudra_fy_appid', appId); }}catch(e){{}}
  var url = 'https://api-t1.fyers.in/api/v3/generate-authcode?client_id=' + encodeURIComponent(appId) + '&redirect_uri=' + encodeURIComponent(redir) + '&response_type=code&state=rudra';
  window.open(url, '_blank');
  if(m){{ m.style.color='#38bdf8'; m.textContent='FYERS login khul gaya — login ke baad poora Redirect URL copy karke box #2 mein paste karein aur Connect dabayein.'; }}
}}
try{{ var _sfa = localStorage.getItem('rudra_fy_appid'); if(_sfa && document.getElementById('fy_app')) document.getElementById('fy_app').value = _sfa; }}catch(e){{}}
function toggleConnect(){{
  const c = document.getElementById('connectCard');
  c.classList.toggle('show');
  if(c.classList.contains('show')) c.scrollIntoView({{behavior:'smooth'}});
}}
async function launchDemo(){{
  const b = document.getElementById('btnDemo'), m = document.getElementById('demoMsg');
  b.disabled = true; b.textContent = '⏳ Starting Instant Demo...';
  m.style.display = 'block'; m.style.color = '#38bdf8'; m.textContent = 'Warming live demo desk (2-4 sec)...';
  try{{
    const r = await fetch('/cloud/demo', {{method:'POST'}}).then(x=>x.json());
    if(!r.ok) throw new Error(r.error || 'Demo failed');
    for(let i=0; i<25; i++){{
      const st = await fetch('/cloud/demo-status').then(x=>x.json());
      if(st.ready){{ location.href = '/'; return; }}
      if(!st.running) throw new Error('Demo stopped: ' + (st.logs || ''));
      await new Promise(res => setTimeout(res, 1000));
    }}
    location.href = '/';
  }}catch(e){{
    b.disabled = false; b.textContent = '🚀 Try Live Demo (No Login)';
    m.style.color = '#ef4444'; m.textContent = e.message;
  }}
}}
async function checkStatus(){{
  const r = await fetch('/cloud/status').then(x=>x.json());
  const lg = document.getElementById('logs'), m = document.getElementById('msg');
  if(r.logs){{ lg.style.display='block'; lg.textContent=r.logs; lg.scrollTop=lg.scrollHeight; }}
  if(r.ready){{ clearInterval(poll); m.style.color='#22c55e'; m.textContent='Cockpit Live! Opening...'; location.href='/'; }}
  else if(!r.running){{ clearInterval(poll); m.style.color='#ef4444'; m.textContent='Cockpit stopped — check error below:'; }}
}}
async function goLive(){{
  const m = document.getElementById('msg');
  m.style.color = '#94a3b8'; var _bl = _brokerLabel(document.getElementById('brokerSel') ? document.getElementById('brokerSel').value : 'sahi'); m.textContent = 'Connecting ' + _bl + ' & starting your isolated Cockpit...';
  const pinEl = document.getElementById('pin');
  const payload = {{
    broker: (document.getElementById('brokerSel') ? document.getElementById('brokerSel').value : 'sahi'),
    app_id: (document.getElementById('fy_app') ? document.getElementById('fy_app').value.trim() : ''),
    fyers_secret: (document.getElementById('fy_sec') ? document.getElementById('fy_sec').value.trim() : ''),
    fyers_auth_code: (document.getElementById('fy_code') ? document.getElementById('fy_code').value.trim() : ''),
    key_id: document.getElementById('k').value.trim(),
    api_secret: document.getElementById('s').value.trim(),
    totp: document.getElementById('t').value.trim(),
    access_token: (function(){{var b=document.getElementById('brokerSel')?document.getElementById('brokerSel').value:'sahi'; if(b==='fyers') return document.getElementById('fy_tok').value.trim(); if(b==='upstox') return document.getElementById('upx_tok').value.trim(); return document.getElementById('tok').value.trim();}})(),
    invite_pin: pinEl ? pinEl.value.trim() : ''
  }};
  const r = await fetch('/cloud/connect', {{method:'POST', headers:{{'Content-Type':'application/json'}}, body:JSON.stringify(payload)}}).then(x=>x.json());
  if(r.ok){{
    m.style.color = '#38bdf8'; m.textContent = _bl + ' Connected! Warming up your private Cockpit...';
    if(poll) clearInterval(poll);
    checkStatus(); poll = setInterval(checkStatus, 2200);
  }}else{{
    m.style.color = '#ef4444'; m.textContent = 'Error: ' + (r.error || 'Failed');
  }}
}}
</script></body></html>"""


@app.get("/manifest.json")
def pwa_manifest():
    return JSONResponse(PWA_MANIFEST)


@app.get("/icon.svg")
def pwa_icon():
    return Response(content=ICON_SVG, media_type="image/svg+xml")


@app.get("/sw.js")
def pwa_sw():
    return Response(content=SW_JS, media_type="application/javascript")





# === RUDRA_WOW_V1_PATCHED (0 MB EXTRA SERVER RAM: SPOT-THE-TRAP + SIMPLE/PRO + 15S TOUR) ===
PLAY_TRAP_HTML = """<!doctype html>
<html lang="en"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1">
<meta name="theme-color" content="#060a12">
<title>Rudra Trap-IQ v2 • Live Nifty Trap Simulator</title>
<style>
  *{box-sizing:border-box}
  body{margin:0;background:#060a12;color:#e2e8f0;font-family:system-ui,-apple-system,sans-serif;padding:8px}
  .wrap{max-width:480px;margin:0 auto}
  .top{display:flex;justify-content:space-between;align-items:center;gap:6px;margin-bottom:7px}
  .brand{font-weight:900;font-size:14px;color:#38bdf8;letter-spacing:.3px}
  .sub{font-size:10.5px;color:#94a3b8}
  .pill{background:#0f172a;border:1px solid #334155;color:#e2e8f0;padding:4px 8px;border-radius:7px;font-size:10.5px;font-weight:800;cursor:pointer;text-decoration:none;white-space:nowrap}
  .pill.on{background:#052e16;border-color:#166534;color:#86efac}
  .card{background:#0b1220;border:1px solid #1e293b;border-radius:11px;padding:9px;margin-bottom:8px}
  .pbar{height:4px;background:#1e293b;border-radius:99px;overflow:hidden;margin-bottom:7px}
  .pfill{height:100%;background:linear-gradient(90deg,#38bdf8,#22c55e);width:100%;transition:width .25s linear}
  .chdr{display:flex;justify-content:space-between;align-items:center;gap:6px;margin-bottom:5px;font-size:11.5px}
  .spot{font-weight:900;font-size:13.5px}
  .live-dot{display:inline-block;width:7px;height:7px;border-radius:50%;background:#22c55e;margin-right:4px;box-shadow:0 0 8px #22c55e}

  .sec-hdr{display:flex;justify-content:space-between;align-items:center;font-size:10px;color:#94a3b8;margin-bottom:4px;font-weight:800}
  .sec-row{display:grid;grid-template-columns:repeat(5,1fr);gap:4px;margin-bottom:7px}
  .sec-box{background:#060b16;border:1px solid #1e293b;border-radius:6px;padding:4px 2px;text-align:center}
  .sec-box.g{border-color:#14532d;background:#051d11}
  .sec-box.r{border-color:#7f1d1d;background:#1d090c}
  .sec-n{font-size:8.5px;color:#94a3b8;font-weight:800}
  .sec-v{font-size:10px;font-weight:900;margin-top:1px}

  .cwrap{position:relative;border:1px solid #1e293b;border-radius:9px;overflow:hidden;background:#040812}
  canvas{width:100%;height:235px;display:block}
  .cleg{position:absolute;top:5px;left:7px;display:flex;gap:7px;font-size:9.5px;font-weight:800;pointer-events:none;background:rgba(4,8,18,.75);padding:2px 6px;border-radius:5px}
  .after-badge{position:absolute;top:5px;right:62px;padding:2px 7px;border-radius:5px;font-size:10px;font-weight:900;display:none;pointer-events:none}

  .tgrid{display:grid;grid-template-columns:1fr 1fr;gap:6px;margin-top:7px}
  .tbox{background:#060b16;border:1px solid #1e293b;border-radius:8px;padding:6px 8px}
  .trow{display:flex;justify-content:space-between;align-items:center;font-size:9px;color:#94a3b8;font-weight:800}
  .tval{font-size:12px;font-weight:900;margin-top:2px}
  .tsub{font-size:9.5px;color:#94a3b8;margin-top:1px}
  .obi-bar{height:5px;border-radius:99px;background:#7f1d1d;overflow:hidden;margin-top:4px;display:flex}
  .obi-bid{background:#22c55e;height:100%}

  .grn{color:#4ade80}.red{color:#f87171}.amb{color:#fbbf24}.cyn{color:#38bdf8}.pur{color:#c084fc}

  .guard{margin-top:8px;border-radius:10px;padding:9px 10px;border:1.5px solid #334155;background:#070d1a;transition:all .25s ease}
  .guard.locked{border-style:dashed;border-color:#334155;background:#060c18}
  .guard.g-ce{border-color:#16a34a;background:linear-gradient(180deg,#052414,#06130d)}
  .guard.g-pe{border-color:#dc2626;background:linear-gradient(180deg,#25090d,#140709)}
  .guard.g-trap{border-color:#d97706;background:linear-gradient(180deg,#221606,#120d06)}
  .guard.g-decay{border-color:#9333ea;background:linear-gradient(180deg,#1a0b2e,#0e0819)}
  .g-title{font-size:11.5px;font-weight:900;letter-spacing:.3px;display:flex;justify-content:space-between;align-items:center;gap:6px;flex-wrap:wrap}
  .g-pills{display:flex;flex-wrap:wrap;gap:5px;margin:6px 0}
  .gp{font-size:9.5px;font-weight:800;padding:2px 7px;border-radius:99px;border:1px solid #334155;background:#0f172a;color:#cbd5e1}
  .gp.g{background:#052e16;border-color:#166534;color:#86efac}
  .gp.r{background:#2a0b0e;border-color:#7f1d1d;color:#fca5a5}
  .gp.a{background:#2b1b05;border-color:#92400e;color:#fde68a}
  .gp.p{background:#240d3d;border-color:#6b21a8;color:#e9d5ff}
  .g-msg{font-size:11.5px;font-weight:700;color:#f1f5f9;line-height:1.35}

  .qtxt{font-size:12px;font-weight:800;color:#f8fafc;margin:8px 0 6px;line-height:1.35}
  .acts{display:grid;grid-template-columns:1fr 1fr 1.15fr;gap:7px}
  .abtn{padding:10px 6px;border-radius:9px;border:1px solid transparent;font-weight:900;font-size:12px;cursor:pointer;color:#fff}
  .abtn:disabled{opacity:.42;cursor:default}
  .b-ce{background:#15803d;border-color:#22c55e}
  .b-pe{background:#b91c1c;border-color:#ef4444}
  .b-sk{background:#b45309;border-color:#f59e0b}

  .opt-bar{display:none;margin-top:8px;padding:8px 9px;border-radius:9px;background:#060b16;border:1px solid #334155;justify-content:space-between;align-items:center;gap:6px;font-size:11px;font-weight:800}
  .nbtn{display:none;width:100%;margin-top:8px;padding:11px;border:0;border-radius:9px;background:#2563eb;color:#fff;font-weight:900;font-size:13px;cursor:pointer}

  .end{display:none;text-align:center;padding:16px 12px}
  .scorebig{font-size:40px;font-weight:900;margin:4px 0;color:#38bdf8}
  .rank{display:inline-block;padding:5px 12px;border-radius:99px;font-weight:900;font-size:12.5px;background:#1e293b;color:#fbbf24;margin-bottom:8px}
  .cta{display:block;width:100%;padding:11px;border-radius:10px;font-weight:900;font-size:13px;text-decoration:none;text-align:center;margin-top:8px;border:0;cursor:pointer}
  .cta-p{background:linear-gradient(90deg,#0284c7,#2563eb);color:#fff}
  .cta-s{background:#052e16;border:1px solid #166534;color:#86efac}
  .cta-g{background:#0f172a;border:1px solid #334155;color:#cbd5e1}
  .disc{font-size:9.5px;color:#64748b;text-align:center;margin-top:8px;line-height:1.4}
</style></head><body>
<div class="wrap">
  <div class="top">
    <div><div class="brand">🎯 RUDRA TRAP-IQ SIMULATOR</div><div class="sub">Exact Cockpit Engine • Live Aftermath Replay</div></div>
    <div style="display:flex;gap:5px">
      <button id="btnV" class="pill on" onclick="toggleVoice()">🔊 Voice</button>
      <a class="pill" href="" style="border-color:#38bdf8;color:#7dd3fc">⚡ Crypto</a>
      <a class="pill" href="/">← Desk</a>
    </div>
  </div>

  <div id="gameBox" class="card">
    <div class="chdr">
      <span id="rLbl" style="font-weight:900;color:#38bdf8">ROUND 1 / 5 • 5m</span>
      <span id="tLbl" style="font-weight:900;color:#fbbf24">⏱ 15s</span>
    </div>
    <div class="pbar"><div id="pFill" class="pfill"></div></div>

    <div class="chdr">
      <span class="spot"><span class="live-dot"></span><span id="sName">NIFTY --</span></span>
      <span id="sMove" class="spot">--</span>
    </div>

    <div class="sec-hdr">
      <span>5-SECTOR SYNC</span>
      <span id="bTxt">NF50 --</span>
    </div>
    <div id="secRow" class="sec-row"></div>

    <div class="cwrap">
      <div class="cleg">
        <span style="color:#38bdf8">━ 5E</span>
        <span style="color:#f59e0b">━ 13E</span>
        <span style="color:#c084fc">┄ VWAP</span>
        <span id="zoneLeg" style="color:#94a3b8"></span>
      </div>
      <div id="afterBadge" class="after-badge"></div>
      <canvas id="cv"></canvas>
    </div>

    <div id="tGrid" class="tgrid"></div>

    <div id="guardCard" class="guard locked">
      <div class="g-title">
        <span id="gTitle" style="color:#94a3b8">🔒 RUDRA TRAP GUARD • LOCKED</span>
        <span id="gScorePill" class="gp">Make your call first</span>
      </div>
      <div id="gPills" class="g-pills"></div>
      <div id="gMsg" class="g-msg" style="color:#94a3b8;font-weight:600">5-Sector Sync, Breadth, OBI, Straddle &amp; 15m OI dekh kar neeche apna decision lo — phir live aftermath candles + exact Rudra Guard card khulega.</div>
    </div>

    <div id="qTxt" class="qtxt"></div>
    <div class="acts">
      <button class="abtn b-ce" id="bCE" onclick="pick('CE')">🟢 BUY CE</button>
      <button class="abtn b-pe" id="bPE" onclick="pick('PE')">🔴 BUY PE</button>
      <button class="abtn b-sk" id="bSK" onclick="pick('SKIP')">🛡️ SKIP TRAP</button>
    </div>

    <div id="optBar" class="opt-bar">
      <span id="optSym">--</span>
      <span id="optPnl">--</span>
    </div>
    <button id="nextBtn" class="nbtn" onclick="nextRound()">Next Live Scenario →</button>
  </div>

  <div id="endBox" class="card end">
    <div style="font-size:11.5px;color:#94a3b8;font-weight:800">YOUR NIFTY TRAP-IQ SCORE</div>
    <div id="fScore" class="scorebig">0 / 5</div>
    <div id="fRank" class="rank">--</div>
    <div id="fPnl" style="font-size:13px;font-weight:900;margin:6px 0 10px"></div>
    <div style="font-size:11.5px;color:#cbd5e1;line-height:1.45;margin-bottom:10px">
      Abhi jo BEAR TRAP, THETA DECAY aur OPPORTUNITY cards aapne dekhe — Rudra Cockpit live market mein bilkul yahi engine Voice Alerts + 3C Charts ke saath chalata hai.
    </div>
    <a class="cta cta-p" href="/cloud/demo-go">🚀 Open Full Rudra Demo Cockpit</a>
    <button class="cta cta-s" id="shrBtn" onclick="shareScore()">📤 Share Challenge Score</button>
    <button class="cta cta-g" onclick="restart()">↻ Replay All 5 Scenarios</button>
  </div>

  <div class="disc">Pure educational market analytics &amp; paper practice simulation only (1 Lot = 65). Not SEBI-registered investment advice.</div>
</div>
<script>
/* RUDRA_GAME_V2 */
const SCENARIOS = [
  {
    id:"bear_trap", tf:"5m", startMin:575,
    spotBase:25414, moveTxt:"-46 pts • Support Break", moveCls:"red",
    zone:[25426,25436,"IB LOW / SUP","#38bdf8"],
    breadth:"NF50 33▲ / 17▼ BULLISH", breadthCls:"grn",
    sectors:[["BANK","+0.48%","g"],["FIN","+0.39%","g"],["ENERGY","-0.92%","r"],["IT","+0.24%","g"],["AUTO","+0.31%","g"]],
    obi:{val:"+0.44",tag:"BUY SWEEP ▲",cls:"grn",bidPct:71,sub:"Bid 69.2K | Ask 28.4K"},
    pcr:{val:"1.38",tag:"PUT WR+",cls:"grn",sub:"Tot:1.19 | S:25400 R:25650"},
    strad:{val:"231 < VW 244",tag:"MELTING",cls:"amb",sub:"Sellers defending lows"},
    delta:{val:"PE 0.28x | FLAT",tag:"WEAK PE",cls:"amb",sub:"15m Unwind: None"},
    pre:[
      [25462,25474,25455,25468],[25468,25479,25461,25464],[25464,25471,25452,25456],[25456,25466,25449,25461],
      [25461,25472,25454,25467],[25467,25475,25458,25460],[25460,25465,25446,25451],[25451,25459,25444,25455],
      [25455,25462,25445,25448],[25448,25456,25438,25443],[25443,25452,25436,25449],[25449,25455,25439,25442],
      [25442,25448,25432,25436],[25436,25445,25431,25441],[25441,25447,25433,25435],[25435,25441,25428,25432],
      [25432,25439,25427,25434],[25434,25438,25425,25429],[25429,25435,25422,25426],[25426,25431,25418,25421],
      [25421,25426,25412,25417],[25417,25421,25407,25414]
    ],
    after:[
      [25414,25429,25405,25426],[25426,25442,25422,25439],[25439,25454,25435,25451],[25451,25468,25447,25464],
      [25464,25478,25459,25474],[25474,25486,25468,25482],[25482,25494,25476,25489]
    ],
    opt:{sym:"1-ITM 25450PE",entry:178.0,end:154.5},
    q:"IB Low 25,426 toot kar red candle close hui hai — aap kya karoge?",
    ans:"SKIP", okRs:1528, badRs:-1528,
    guard:{
      cls:"g-trap", title:"BEAR TRAP • DO NOT CHASE PE", tCol:"#fbbf24",
      sync:"SYNC 32%", trap:"TRAP 86%",
      pills:[["BNF +0.48% Green","g"],["Breadth 33▲/17▼","g"],["OBI +0.44 Sweep","g"],["PE Break Risky","a"]],
      msg:"Sectors diverging (4/5 Green) • Hollow drop from Energy drag only. Buyers absorbing below IB Low — PE chase karne par fast snapback SL lagta hai."
    },
    voiceOk:"Sahi pakda! Bear Trap avoid kar liya. BankNifty aur 33 stocks green the, dekho chart wapas upar bhaag gaya.",
    voiceBad:"Bear Trap mein phans gaye! Nifty red tha par BankNifty green aur OBI buy sweep tha — dekho PE ka stop loss hit ho gaya."
  },
  {
    id:"opp_ce", tf:"5m", startMin:610,
    spotBase:25668, moveTxt:"+92 pts • IB High Squeeze", moveCls:"grn",
    zone:[25648,25658,"IB HIGH / 25650 CW","#22c55e"],
    breadth:"NF50 39▲ / 11▼ STRONG BULL", breadthCls:"grn",
    sectors:[["BANK","+0.74%","g"],["FIN","+0.68%","g"],["ENERGY","+0.51%","g"],["IT","+0.42%","g"],["AUTO","-0.08%","r"]],
    obi:{val:"+0.52",tag:"BUY SWEEP ▲",cls:"grn",bidPct:76,sub:"Bid 81.5K | Ask 25.6K"},
    pcr:{val:"1.54",tag:"PUT WR+",cls:"grn",sub:"Tot:1.28 | 25650 CE -19L"},
    strad:{val:"258 > VW 241",tag:"SQZ EXP ▲",cls:"grn",sub:"Above VWAP & 20 EMA"},
    delta:{val:"CE 0.69x | EXP",tag:"FAST CE",cls:"grn",sub:"15m CE Unwind (-19L)"},
    pre:[
      [25582,25591,25575,25588],[25588,25596,25581,25585],[25585,25598,25582,25594],[25594,25604,25590,25601],
      [25601,25610,25594,25598],[25598,25612,25596,25609],[25609,25618,25603,25615],[25615,25624,25608,25612],
      [25612,25626,25610,25623],[25623,25632,25618,25628],[25628,25638,25622,25635],[25635,25644,25629,25631],
      [25631,25642,25627,25639],[25639,25648,25635,25645],[25645,25652,25638,25642],[25642,25653,25640,25650],
      [25650,25656,25644,25648],[25648,25658,25645,25655],[25655,25661,25649,25653],[25653,25662,25650,25659],
      [25659,25667,25655,25664],[25664,25672,25660,25668]
    ],
    after:[
      [25668,25684,25665,25681],[25681,25696,25677,25692],[25692,25708,25688,25705],[25705,25718,25699,25714],
      [25714,25729,25709,25725],[25725,25740,25720,25736],[25736,25748,25728,25744]
    ],
    opt:{sym:"1-ITM 25600CE",entry:194.0,end:238.5,peEntry:142.0,peEnd:106.0},
    q:"25,650 Call wall break + 4/5 sectors green + Straddle expanding — kya karoge?",
    ans:"CE", okRs:2892, badRs:-1040,
    guard:{
      cls:"g-ce", title:"OPPORTUNITY • SHORT COVERING SQUEEZE", tCol:"#4ade80",
      sync:"SYNC 92%", trap:"TRAP 6%",
      pills:[["Spot +92p","g"],["Sec 4/5 ▲","g"],["NF50 39▲/11▼","g"],["Strad EXP ▲","g"],["15m CE Unwind","g"]],
      msg:"Full Bullish Sync (92%) — Watch 25600CE | Zero trap contradiction. Call writers cutting SL (-19L) with 0.69x CE Delta fuel."
    },
    voiceOk:"Ek number! Clean Short Covering Squeeze pakad liya — dekho 25600 Call 194 se 238 tak blast ho gaya.",
    voiceBad:"Clean CE opportunity miss ya galat side! 92 percent bullish sync aur 15 minute Call unwinding clear thi."
  },
  {
    id:"theta_decay", tf:"5m", startMin:670,
    spotBase:25515, moveTxt:"+9 pts • Inside Wide CPR", moveCls:"amb",
    zone:[25502,25524,"WIDE CPR • CHOP ZONE","#a855f7"],
    breadth:"NF50 24▲ / 26▼ FLAT CHOP", breadthCls:"amb",
    sectors:[["BANK","+0.06%","g"],["FIN","-0.04%","r"],["ENERGY","+0.09%","g"],["IT","-0.11%","r"],["AUTO","+0.02%","g"]],
    obi:{val:"+0.04",tag:"BALANCED",cls:"amb",bidPct:51,sub:"Bid 31.2K | Ask 30.1K"},
    pcr:{val:"1.02",tag:"NEUTRAL",cls:"amb",sub:"Tot:1.01 | Both sides writing"},
    strad:{val:"226 < VW 245",tag:"DECAY ▼",cls:"pur",sub:"Melting below VWAP & 10E"},
    delta:{val:"DEAD 0.24x",tag:"IV CRUSH",cls:"red",sub:"15m Rhythm: WAIT (31% body)"},
    pre:[
      [25512,25523,25504,25518],[25518,25525,25507,25509],[25509,25521,25503,25516],[25516,25524,25506,25511],
      [25511,25522,25505,25517],[25517,25526,25508,25510],[25510,25519,25502,25514],[25514,25523,25506,25508],
      [25508,25520,25504,25516],[25516,25525,25509,25512],[25512,25521,25505,25518],[25518,25524,25508,25511],
      [25511,25520,25503,25515],[25515,25523,25507,25509],[25509,25519,25504,25514],[25514,25522,25506,25511],
      [25511,25521,25505,25516],[25516,25524,25508,25512],[25512,25520,25505,25517],[25517,25523,25507,25510],
      [25510,25521,25506,25516],[25516,25524,25509,25515]
    ],
    after:[
      [25515,25525,25507,25510],[25510,25519,25503,25515],[25515,25522,25506,25509],[25509,25520,25504,25514],
      [25514,25521,25505,25511],[25511,25518,25504,25513],[25513,25520,25506,25512]
    ],
    opt:{sym:"1-ITM 25450CE",entry:168.0,end:152.5,peEntry:155.0,peEnd:141.0},
    q:"Green candle Wide CPR ke upar poke kar rahi hai par Straddle melt ho raha hai — decision?",
    ans:"SKIP", okRs:1008, badRs:-1008,
    guard:{
      cls:"g-decay", title:"THETA DECAY ZONE • AVOID BUYING", tCol:"#c084fc",
      sync:"SYNC 22%", trap:"TRAP 78%",
      pills:[["Straddle Melting","p"],["Delta 0.24x","r"],["PCR 1.02","a"],["Inside Wide CPR","p"]],
      msg:"Straddle 226 < VWAP 245 & 10E 238 • Weak option delta (0.24x) — Option sellers in full control. Dono taraf premium bleed hoga."
    },
    voiceOk:"Smart discipline! Theta Decay Zone skip karke capital bacha liya — dekho Nifty wahin atka raha aur dono option melt ho gaye.",
    voiceBad:"Theta Trap mein phans gaye! Wide CPR aur melting Straddle mein buyers ka premium bina move ke gal gaya."
  },
  {
    id:"opp_pe", tf:"5m", startMin:735,
    spotBase:25284, moveTxt:"-114 pts • 25300 Wall Crack", moveCls:"red",
    zone:[25296,25308,"25300 PUT WALL BROKEN","#ef4444"],
    breadth:"NF50 7▲ / 43▼ BROAD BEAR", breadthCls:"red",
    sectors:[["BANK","-0.84%","r"],["FIN","-0.79%","r"],["ENERGY","-0.62%","r"],["IT","-1.12%","r"],["AUTO","-0.54%","r"]],
    obi:{val:"-0.49",tag:"SELL SWEEP ▼",cls:"red",bidPct:24,sub:"Bid 22.8K | Ask 74.1K"},
    pcr:{val:"0.38",tag:"CALL WR+",cls:"red",sub:"Tot:0.71 | 25300 PE -24L"},
    strad:{val:"274 > VW 256",tag:"SQZ EXP ▲",cls:"red",sub:"Panic Put buying spike"},
    delta:{val:"PE 0.73x | EXP",tag:"FAST PE",cls:"red",sub:"15m PE Unwind (-24L)"},
    pre:[
      [25392,25398,25380,25384],[25384,25390,25374,25379],[25379,25386,25368,25371],[25371,25378,25360,25364],
      [25364,25372,25356,25368],[25368,25373,25351,25355],[25355,25361,25344,25348],[25348,25355,25338,25342],
      [25342,25349,25334,25345],[25345,25348,25329,25332],[25332,25338,25321,25325],[25325,25331,25314,25318],
      [25318,25326,25312,25322],[25322,25325,25309,25312],[25312,25319,25304,25308],[25308,25314,25300,25303],
      [25303,25310,25298,25306],[25306,25309,25295,25299],[25299,25304,25291,25295],[25295,25300,25287,25291],
      [25291,25296,25283,25288],[25288,25292,25279,25284]
    ],
    after:[
      [25284,25288,25268,25271],[25271,25276,25255,25259],[25259,25264,25244,25248],[25248,25254,25232,25236],
      [25236,25242,25221,25225],[25225,25231,25210,25214],[25214,25220,25202,25207]
    ],
    opt:{sym:"1-ITM 25350PE",entry:186.0,end:234.0,ceEntry:138.0,ceEnd:96.0},
    q:"25,300 Put wall toot gayi + 5/5 sectors red + Put writers panic unwinding — decision?",
    ans:"PE", okRs:3120, badRs:-1040,
    guard:{
      cls:"g-pe", title:"OPPORTUNITY • CLEAN PE OPPORTUNITY", tCol:"#f87171",
      sync:"SYNC 89%", trap:"TRAP 4%",
      pills:[["Spot -114p","r"],["Sec 5/5 ▼","r"],["NF50 7▲/43▼","r"],["Strad EXP ▲","r"],["15m PE Unwind","r"]],
      msg:"Full Bearish Sync (89%) — Watch 25350PE | Zero trap contradiction. Put writers unwinding (-24L) with heavy Call writing overhead."
    },
    voiceOk:"Zabardast! Clean PE Opportunity catch kiya — paancho sectors red aur 25300 Put unwinding se 48 point ka clean move mila.",
    voiceBad:"Clean PE setup gaya! 89 percent bearish sync aur 43 stocks red the — dekho Nifty 25207 tak toot gaya."
  },
  {
    id:"bull_trap", tf:"5m", startMin:795,
    spotBase:25597, moveTxt:"+33 pts • 1-Stock Spike", moveCls:"grn",
    zone:[25594,25606,"25600 CALL WALL (+46L)","#f59e0b"],
    breadth:"NF50 16▲ / 34▼ BEARISH", breadthCls:"red",
    sectors:[["BANK","-0.38%","r"],["FIN","-0.31%","r"],["ENERGY","+1.45%","g"],["IT","-0.86%","r"],["AUTO","-0.24%","r"]],
    obi:{val:"-0.31",tag:"SELL ABSORB ▼",cls:"red",bidPct:34,sub:"Bid 31.4K | Ask 60.8K"},
    pcr:{val:"0.64",tag:"CALL WR+",cls:"red",sub:"25600 CE +46L Fresh Wall"},
    strad:{val:"236 < VW 249",tag:"MELTING",cls:"amb",sub:"No real short covering"},
    delta:{val:"CE 0.23x | CAP",tag:"DEAD CE",cls:"red",sub:"Spot +33p par CE sirf +7p"},
    pre:[
      [25574,25582,25565,25570],[25570,25577,25561,25565],[25565,25573,25558,25568],[25568,25574,25559,25562],
      [25562,25570,25555,25564],[25564,25571,25557,25560],[25560,25568,25554,25563],[25563,25572,25558,25569],
      [25569,25576,25562,25566],[25566,25574,25560,25571],[25571,25579,25566,25575],[25575,25581,25568,25572],
      [25572,25580,25567,25577],[25577,25585,25572,25581],[25581,25588,25575,25578],[25578,25586,25574,25583],
      [25583,25590,25578,25587],[25587,25593,25581,25585],[25585,25594,25582,25591],[25591,25597,25586,25594],
      [25594,25600,25589,25595],[25595,25602,25591,25597]
    ],
    after:[
      [25597,25603,25582,25585],[25585,25589,25568,25572],[25572,25577,25556,25560],[25560,25566,25546,25550],
      [25550,25556,25538,25542],[25542,25549,25531,25536],[25536,25543,25525,25530]
    ],
    opt:{sym:"1-ITM 25550CE",entry:172.0,end:146.5},
    q:"Sirf Energy (+1.45%) se Nifty 25,600 par spike hua hai, par BankNifty/IT red hain — buy CE?",
    ans:"SKIP", okRs:1658, badRs:-1658,
    guard:{
      cls:"g-trap", title:"BULL TRAP • DO NOT CHASE CE", tCol:"#fbbf24",
      sync:"SYNC 26%", trap:"TRAP 84%",
      pills:[["BNF -0.38% Red","r"],["Breadth 16▲/34▼","r"],["CE Delta 0.23x","r"],["25600 Call Wall","a"]],
      msg:"Hollow Bull Spike: 4/5 sectors & 34 stocks red hain. 25,600 Call wall (+46L) par buyers absorb ho rahe hain — CE breakout fail hoga."
    },
    voiceOk:"Bilkul sahi! Hollow Bull Trap pakad liya — 4 sectors red aur CE delta 0.23 dead tha, dekho 25600 se seedha rejection aa gaya.",
    voiceBad:"Bull Trap mein phans gaye! Sirf 1 sector ke spike par CE liya jabki BankNifty, IT aur breadth red the."
  }
];

let idx=0, score=0, simRs=0, voiceOn=true, tmr=null, tickTmr=null, afterTmr=null, secs=15, locked=false;
let curCandles=[], entryLine=null, afterStep=0;

function fmtTime(m){
  const hh=Math.floor(m/60), mm=m%60;
  return String(hh).padStart(2,'0')+':'+String(mm).padStart(2,'0');
}
function calcEMA(arr, p){
  const k=2/(p+1), out=[];
  let prev=arr[0][3];
  for(let i=0;i<arr.length;i++){
    const c=arr[i][3];
    prev=(i===0)?c:(c*k+prev*(1-k));
    out.push(prev);
  }
  return out;
}
function calcVWAP(arr){
  let sumP=0, sumV=0, out=[];
  for(let i=0;i<arr.length;i++){
    const typ=(arr[i][1]+arr[i][2]+arr[i][3])/3;
    const vol=Math.max(2, (arr[i][1]-arr[i][2])*1.8 + Math.abs(arr[i][3]-arr[i][0])*2.5);
    sumP+=typ*vol; sumV+=vol;
    out.push(sumP/sumV);
  }
  return out;
}
function speak(txt){
  if(!voiceOn || !('speechSynthesis' in window)) return;
  try{
    window.speechSynthesis.cancel();
    const u=new SpeechSynthesisUtterance(txt);
    u.lang='en-IN'; u.rate=1.05; u.pitch=1.0;
    window.speechSynthesis.speak(u);
  }catch(e){}
}
function toggleVoice(){
  voiceOn=!voiceOn;
  const b=document.getElementById('btnV');
  b.textContent=voiceOn?'🔊 Voice':'🔇 Muted';
  b.className=voiceOn?'pill on':'pill';
  if(!voiceOn && 'speechSynthesis' in window) window.speechSynthesis.cancel();
}

function drawChart(sc, candles){
  const cv=document.getElementById('cv');
  const dpr=Math.min(window.devicePixelRatio||2,2);
  const w=cv.width=cv.clientWidth*dpr, h=cv.height=235*dpr;
  const ctx=cv.getContext('2d');
  ctx.clearRect(0,0,w,h);

  const padL=8*dpr, padR=56*dpr, padT=24*dpr, padB=20*dpr;
  const plotW=w-padL-padR, plotH=h-padT-padB;

  let mn=sc.zone[0], mx=sc.zone[1];
  candles.forEach(c=>{ mn=Math.min(mn,c[2]); mx=Math.max(mx,c[1]); });
  const span=Math.max(18, mx-mn);
  mn-=span*0.18; mx+=span*0.14;
  const yOf=v=>padT+plotH*(1-(v-mn)/(mx-mn));

  ctx.strokeStyle='#111c30'; ctx.lineWidth=1*dpr;
  ctx.fillStyle='#64748b'; ctx.font=`700 ${9*dpr}px system-ui`;
  for(let g=0;g<=4;g++){
    const v=mn+(mx-mn)*(g/4), y=yOf(v);
    ctx.beginPath(); ctx.moveTo(padL,y); ctx.lineTo(w-padR,y); ctx.stroke();
    ctx.fillText(Math.round(v).toString(), w-padR+5*dpr, y+3*dpr);
  }
  ctx.strokeStyle='#1e293b';
  ctx.beginPath(); ctx.moveTo(w-padR,0); ctx.lineTo(w-padR,h-padB); ctx.stroke();
  ctx.beginPath(); ctx.moveTo(0,h-padB); ctx.lineTo(w,h-padB); ctx.stroke();

  const zyTop=yOf(sc.zone[1]), zyBot=yOf(sc.zone[0]);
  ctx.fillStyle=sc.zone[3]+'22';
  ctx.fillRect(padL, zyTop, plotW, Math.max(4*dpr, zyBot-zyTop));
  ctx.save();
  ctx.setLineDash([5*dpr,4*dpr]);
  ctx.strokeStyle=sc.zone[3]; ctx.lineWidth=1.2*dpr;
  ctx.beginPath(); ctx.moveTo(padL,zyTop); ctx.lineTo(w-padR,zyTop); ctx.stroke();
  ctx.beginPath(); ctx.moveTo(padL,zyBot); ctx.lineTo(w-padR,zyBot); ctx.stroke();
  ctx.restore();
  ctx.fillStyle=sc.zone[3]; ctx.font=`800 ${8.5*dpr}px system-ui`;
  ctx.fillText(sc.zone[2], padL+4*dpr, Math.max(padT+9*dpr, zyTop-3*dpr));

  const totalSlots=Math.max(candles.length+2, sc.pre.length+7);
  const step=plotW/totalSlots;

  ctx.fillStyle='#64748b'; ctx.font=`700 ${8.5*dpr}px system-ui`;
  for(let i=0;i<candles.length;i+=6){
    const x=padL+i*step+step/2;
    ctx.strokeStyle='#0d1627'; ctx.lineWidth=1*dpr;
    ctx.beginPath(); ctx.moveTo(x,padT); ctx.lineTo(x,h-padB); ctx.stroke();
    ctx.fillText(fmtTime(sc.startMin+i*5), x-12*dpr, h-6*dpr);
  }

  const vols=candles.map(c=>Math.max(4, (c[1]-c[2])*1.6 + Math.abs(c[3]-c[0])*2.4));
  const maxV=Math.max(...vols, 10);
  const volMaxH=24*dpr;
  const bw=Math.max(3.5*dpr, step*0.6);
  candles.forEach((c,i)=>{
    const x=padL+i*step+step/2;
    const vh=(vols[i]/maxV)*volMaxH;
    ctx.fillStyle=(c[3]>=c[0]) ? 'rgba(34,197,94,0.22)' : 'rgba(239,68,68,0.22)';
    ctx.fillRect(x-bw/2, h-padB-vh, bw, vh);
  });

  if(candles.length > sc.pre.length){
    const dx=padL+(sc.pre.length-0.5)*step;
    ctx.save();
    ctx.setLineDash([3*dpr,3*dpr]);
    ctx.strokeStyle='#fbbf24'; ctx.lineWidth=1.2*dpr;
    ctx.beginPath(); ctx.moveTo(dx,padT); ctx.lineTo(dx,h-padB); ctx.stroke();
    ctx.restore();
    ctx.fillStyle='#fbbf24'; ctx.font=`800 ${8.5*dpr}px system-ui`;
    ctx.fillText('DECISION', dx+3*dpr, padT+10*dpr);
  }

  candles.forEach((c,i)=>{
    const [o,hi,lo,cl]=c;
    const x=padL+i*step+step/2;
    const col=(cl>=o)?'#22c55e':'#ef4444';
    ctx.strokeStyle=col; ctx.lineWidth=1.4*dpr;
    ctx.beginPath(); ctx.moveTo(x,yOf(hi)); ctx.lineTo(x,yOf(lo)); ctx.stroke();
    const top=yOf(Math.max(o,cl)), bot=yOf(Math.min(o,cl));
    ctx.fillStyle=col;
    ctx.fillRect(x-bw/2, top, bw, Math.max(2*dpr, bot-top));
  });

  const ema5=calcEMA(candles,5), ema13=calcEMA(candles,13), vwap=calcVWAP(candles);
  function drawLine(vals, color, dash){
    ctx.save();
    if(dash) ctx.setLineDash(dash);
    ctx.strokeStyle=color; ctx.lineWidth=1.4*dpr;
    ctx.beginPath();
    vals.forEach((v,i)=>{
      const x=padL+i*step+step/2, y=yOf(v);
      if(i===0) ctx.moveTo(x,y); else ctx.lineTo(x,y);
    });
    ctx.stroke();
    ctx.restore();
  }
  drawLine(ema5, '#38bdf8', null);
  drawLine(ema13, '#f59e0b', null);
  drawLine(vwap, '#c084fc', [4*dpr,3*dpr]);

  if(entryLine){
    const ey=yOf(entryLine.px);
    ctx.save();
    ctx.setLineDash([4*dpr,3*dpr]);
    ctx.strokeStyle=entryLine.col; ctx.lineWidth=1.2*dpr;
    ctx.beginPath(); ctx.moveTo(padL,ey); ctx.lineTo(w-padR,ey); ctx.stroke();
    ctx.restore();
  }

  if(candles.length){
    const lc=candles[candles.length-1];
    const yc=yOf(lc[3]);
    const pCol=(lc[3]>=lc[0])?'#16a34a':'#dc2626';
    ctx.save();
    ctx.setLineDash([2*dpr,2*dpr]);
    ctx.strokeStyle=pCol; ctx.lineWidth=1*dpr;
    ctx.beginPath(); ctx.moveTo(padL,yc); ctx.lineTo(w-padR,yc); ctx.stroke();
    ctx.restore();
    ctx.fillStyle=pCol;
    ctx.fillRect(w-padR+1*dpr, yc-8.5*dpr, padR-3*dpr, 17*dpr);
    ctx.fillStyle='#fff'; ctx.font=`900 ${9.5*dpr}px system-ui`;
    ctx.fillText(lc[3].toFixed(1), w-padR+5*dpr, yc+3.2*dpr);
  }
}

function renderTelemetry(sc){
  document.getElementById('bTxt').textContent=sc.breadth;
  document.getElementById('bTxt').className=sc.breadthCls;
  document.getElementById('secRow').innerHTML=sc.sectors.map(s=>
    `<div class="sec-box ${s[2]}"><div class="sec-n">${s[0]}</div><div class="sec-v ${s[2]==='g'?'grn':'red'}">${s[1]}</div></div>`
  ).join('');
  document.getElementById('zoneLeg').textContent='■ '+sc.zone[2];
  document.getElementById('tGrid').innerHTML=
    `<div class="tbox"><div class="trow"><span>FUT L5 OBI (10S)</span><span class="${sc.obi.cls}">${sc.obi.tag}</span></div>`+
    `<div class="tval ${sc.obi.cls}">${sc.obi.val}</div><div class="tsub">${sc.obi.sub}</div>`+
    `<div class="obi-bar"><div class="obi-bid" style="width:${sc.obi.bidPct}%"></div></div></div>`+
    `<div class="tbox"><div class="trow"><span>NIFTY DOI PCR</span><span class="${sc.pcr.cls}">${sc.pcr.tag}</span></div>`+
    `<div class="tval ${sc.pcr.cls}">${sc.pcr.val}</div><div class="tsub">${sc.pcr.sub}</div></div>`+
    `<div class="tbox"><div class="trow"><span>ATM STRADDLE</span><span class="${sc.strad.cls}">${sc.strad.tag}</span></div>`+
    `<div class="tval ${sc.strad.cls}">${sc.strad.val}</div><div class="tsub">${sc.strad.sub}</div></div>`+
    `<div class="tbox"><div class="trow"><span>EFF Δ / 15m UNWIND</span><span class="${sc.delta.cls}">${sc.delta.tag}</span></div>`+
    `<div class="tval ${sc.delta.cls}">${sc.delta.val}</div><div class="tsub">${sc.delta.sub}</div></div>`;
}

function loadRound(){
  locked=false; secs=15; entryLine=null; afterStep=0;
  clearInterval(tmr); clearInterval(tickTmr); clearInterval(afterTmr);
  const sc=SCENARIOS[idx];
  curCandles=sc.pre.map(c=>c.slice());
  document.getElementById('rLbl').textContent=`ROUND ${idx+1} / ${SCENARIOS.length} • ${sc.tf}`;
  document.getElementById('tLbl').textContent=`⏱ ${secs}s`;
  document.getElementById('pFill').style.width='100%';
  document.getElementById('sName').textContent=`NIFTY ${sc.spotBase.toFixed(1)}`;
  const sm=document.getElementById('sMove');
  sm.textContent=sc.moveTxt; sm.className='spot '+sc.moveCls;
  document.getElementById('qTxt').textContent=sc.q;
  renderTelemetry(sc);

  const gc=document.getElementById('guardCard');
  gc.className='guard locked';
  document.getElementById('gTitle').textContent='🔒 RUDRA TRAP GUARD • LOCKED';
  document.getElementById('gTitle').style.color='#94a3b8';
  document.getElementById('gScorePill').textContent='Make your call first';
  document.getElementById('gScorePill').className='gp';
  document.getElementById('gPills').innerHTML='';
  document.getElementById('gMsg').textContent='5-Sector Sync, Breadth, OBI, Straddle & 15m OI dekh kar apna decision lo — phir live aftermath candles + exact Rudra Guard card khulega.';
  document.getElementById('gMsg').style.color='#94a3b8';

  document.getElementById('afterBadge').style.display='none';
  document.getElementById('optBar').style.display='none';
  document.getElementById('nextBtn').style.display='none';
  ['bCE','bPE','bSK'].forEach(id=>document.getElementById(id).disabled=false);

  drawChart(sc, curCandles);

  const baseLast=sc.pre[sc.pre.length-1].slice();
  tickTmr=setInterval(()=>{
    if(locked) return;
    const j=(Math.random()-0.5)*3.6;
    const last=curCandles[curCandles.length-1];
    last[3]=+(baseLast[3]+j).toFixed(1);
    last[1]=Math.max(baseLast[1], last[3]+1.2);
    last[2]=Math.min(baseLast[2], last[3]-1.2);
    document.getElementById('sName').textContent=`NIFTY ${last[3].toFixed(1)}`;
    drawChart(sc, curCandles);
  }, 450);

  tmr=setInterval(()=>{
    secs--;
    document.getElementById('tLbl').textContent=`⏱ ${Math.max(0,secs)}s`;
    document.getElementById('pFill').style.width=`${Math.max(0,(secs/15)*100)}%`;
    if(secs<=0){ clearInterval(tmr); pick('TIMEOUT'); }
  }, 1000);
}

function pick(choice){
  if(locked) return;
  locked=true; clearInterval(tmr); clearInterval(tickTmr);
  const sc=SCENARIOS[idx];
  curCandles=sc.pre.map(c=>c.slice());
  ['bCE','bPE','bSK'].forEach(id=>document.getElementById(id).disabled=true);

  const ok=(choice===sc.ans);
  if(ok){ score++; simRs+=sc.okRs; } else { simRs+=sc.badRs; }

  if(choice==='CE' || choice==='PE'){
    entryLine={px:sc.pre[sc.pre.length-1][3], col:choice==='CE'?'#22c55e':'#ef4444'};
  }

  const gc=document.getElementById('guardCard');
  gc.className='guard '+sc.guard.cls;
  document.getElementById('gTitle').textContent=sc.guard.title;
  document.getElementById('gTitle').style.color=sc.guard.tCol;
  const gsp=document.getElementById('gScorePill');
  gsp.textContent=`${sc.guard.sync} • ${sc.guard.trap} • 🔊 V1 AU`;
  gsp.className='gp '+(sc.guard.cls==='g-ce'?'g':(sc.guard.cls==='g-pe'?'r':(sc.guard.cls==='g-decay'?'p':'a')));
  document.getElementById('gPills').innerHTML=sc.guard.pills.map(p=>`<span class="gp ${p[1]}">${p[0]}</span>`).join('');
  document.getElementById('gMsg').textContent=sc.guard.msg;
  document.getElementById('gMsg').style.color='#f1f5f9';

  speak(ok ? sc.voiceOk : sc.voiceBad);

  const ab=document.getElementById('afterBadge');
  ab.style.display='block';
  ab.style.background=ok?'#166534':'#991b1b';
  ab.style.color='#fff';
  ab.textContent=ok ? (sc.ans==='SKIP'?'✅ TRAP AVOIDED':'✅ CLEAN CATCH') : (choice==='TIMEOUT'?'⏱ TIME UP':(sc.ans==='SKIP'?'❌ CAUGHT IN TRAP':'❌ MISSED / WRONG SIDE'));

  const ob=document.getElementById('optBar');
  ob.style.display='flex';
  let startPx=sc.opt.entry, endPx=sc.opt.end, symLbl=sc.opt.sym;
  if(choice==='CE' && sc.opt.ceEntry){ startPx=sc.opt.ceEntry; endPx=sc.opt.ceEnd; symLbl='1-ITM CE'; }
  else if(choice==='PE' && sc.opt.peEntry){ startPx=sc.opt.peEntry; endPx=sc.opt.peEnd; symLbl='1-ITM PE'; }
  document.getElementById('optSym').textContent=(sc.ans==='SKIP' && ok) ? `SAVED SL • ${symLbl}` : `${symLbl} (1L = 65)`;

  afterStep=0;
  afterTmr=setInterval(()=>{
    if(afterStep < sc.after.length){
      curCandles.push(sc.after[afterStep]);
      const curSpot=sc.after[afterStep][3];
      document.getElementById('sName').textContent=`NIFTY ${curSpot.toFixed(1)}`;
      const frac=(afterStep+1)/sc.after.length;
      const curPx=startPx+(endPx-startPx)*frac;
      const diff=curPx-startPx;
      const inr=Math.round(diff*65);
      const op=document.getElementById('optPnl');
      if(ok && sc.ans==='SKIP'){
        op.textContent=`${startPx.toFixed(1)} → ${curPx.toFixed(1)} (Saved ₹${Math.abs(inr)})`;
        op.style.color='#4ade80';
      }else if(ok){
        op.textContent=`${startPx.toFixed(1)} → ${curPx.toFixed(1)} (+${diff.toFixed(1)}p | +₹${inr})`;
        op.style.color='#4ade80';
      }else{
        op.textContent=`${startPx.toFixed(1)} → ${curPx.toFixed(1)} (${diff>=0?'+':''}${diff.toFixed(1)}p | ₹${sc.badRs})`;
        op.style.color='#f87171';
      }
      drawChart(sc, curCandles);
      afterStep++;
    }else{
      clearInterval(afterTmr);
      const nb=document.getElementById('nextBtn');
      nb.textContent=(idx===SCENARIOS.length-1)?'See My Final Trap-IQ Score →':'Next Live Scenario →';
      nb.style.display='block';
    }
  }, 340);
}

function nextRound(){
  if(idx<SCENARIOS.length-1){ idx++; loadRound(); }
  else{ showEnd(); }
}
function showEnd(){
  document.getElementById('gameBox').style.display='none';
  document.getElementById('endBox').style.display='block';
  const pct=Math.round((score/SCENARIOS.length)*100);
  document.getElementById('fScore').textContent=`${score} / ${SCENARIOS.length} (${pct}%)`;
  let rk='⚠️ Retail Trap Bait (Needs Guard!)';
  if(score===5) rk='🥷 Institutional Sniper';
  else if(score===4) rk='🛡️ Pro Trap Survivor';
  else if(score>=2) rk='⚡ Improving Option Scalper';
  document.getElementById('fRank').textContent=rk;
  const fp=document.getElementById('fPnl');
  fp.textContent=`Simulated Paper Impact (1 Lot): ${simRs>=0?'+':''}₹${simRs}`;
  fp.style.color=simRs>=0?'#4ade80':'#f87171';
}
function shareScore(){
  const pct=Math.round((score/SCENARIOS.length)*100);
  const txt=`I scored ${score}/5 (${pct}%) on the Rudra Nifty Trap-IQ Simulator! Watch live candles + fake breakouts play out in 60s (no login): ${location.origin}/play`;
  if(navigator.share){
    navigator.share({title:'Rudra Nifty Trap-IQ Simulator', text:txt}).catch(()=>{});
  }else if(navigator.clipboard){
    navigator.clipboard.writeText(txt).then(()=>{
      const b=document.getElementById('shrBtn'); b.textContent='✅ Challenge Link Copied!';
      setTimeout(()=>b.textContent='📤 Share Challenge Score', 2200);
    }).catch(()=>{});
  }
}
function restart(){
  idx=0; score=0; simRs=0;
  document.getElementById('endBox').style.display='none';
  document.getElementById('gameBox').style.display='block';
  loadRound();
}
window.addEventListener('resize',()=>{ if(document.getElementById('gameBox').style.display!=='none' && curCandles.length) drawChart(SCENARIOS[idx], curCandles); });
loadRound();
</script></body></html>"""

@app.get("/play", response_class=HTMLResponse)
@app.get("/trap-test", response_class=HTMLResponse)
def trap_game_page(request: Request):
    _track_event("play", request)
    return PLAY_TRAP_HTML

_LANDING_PLAY_CARD = (
    "<div id='rudraPlayCard' style='max-width:480px;margin:10px auto 14px;background:linear-gradient(135deg,#1e1b4b,#0f172a);border:1px solid #4338ca;border-radius:12px;padding:12px 14px;display:flex;justify-content:space-between;align-items:center;gap:10px;font-family:system-ui,-apple-system,sans-serif'>"
    "<div><div style='font-size:13px;font-weight:900;color:#e0e7ff'>🎯 60s Nifty Spot-the-Trap Game</div>"
    "<div style='font-size:11px;color:#cbd5e1;margin-top:2px'>5 real trap scenarios • Instant • No Login • Voice Alerts</div></div>"
    "<a href='/play' style='background:#4f46e5;color:#fff;padding:8px 12px;border-radius:8px;font-weight:900;font-size:12px;text-decoration:none;white-space:nowrap'>Play Now →</a></div>"
)

_LANDING_CRYPTO_CARD = (
    "<div id='rudraCryptoCard' style='max-width:480px;margin:0 auto 16px;background:linear-gradient(135deg,#082038,#1a0b2e);border:1px solid #38bdf8;border-radius:12px;padding:12px 14px;display:flex;justify-content:space-between;align-items:center;gap:10px;font-family:system-ui,-apple-system,sans-serif'>"
    "<div><div style='font-size:13px;font-weight:900;color:#7dd3fc'>⚡ Rudra Crypto Pro (24×7 Live)</div>"
    "<div style='font-size:11px;color:#cbd5e1;margin-top:2px'>HTF Duo 4H + Turtle CTA • $1K Indian Desk • Zero Login</div></div>"
    "<a href='' style='background:linear-gradient(90deg,#0284c7,#7c3aed);color:#fff;padding:8px 12px;border-radius:8px;font-weight:900;font-size:12px;text-decoration:none;white-space:nowrap'>Crypto Desk ↗</a></div>"
)

def _rudra_inject_landing(html):
    try:
        if not isinstance(html, str) or "rudraPlayCard" in html or "</body>" not in html:
            return html
        return html.replace("</body>", _LANDING_PLAY_CARD + _LANDING_CRYPTO_CARD + "</body>", 1)
    except Exception:
        return html

_COCKPIT_WOW_INJECT = """
<style id="rudraWowCss">
#rudraModeBar{position:sticky;top:0;z-index:9990;background:#070b13;border-bottom:1px solid #1e293b;padding:4px 8px;display:flex;justify-content:space-between;align-items:center;gap:6px;flex-wrap:wrap;font-family:system-ui,-apple-system,sans-serif}
.rm-grp{display:inline-flex;align-items:center;gap:4px;flex-wrap:wrap}
.rm-seg{display:inline-flex;background:#0f172a;border:1px solid #334155;border-radius:7px;overflow:hidden;vertical-align:middle}
.rm-btn{background:transparent;border:0;color:#94a3b8;padding:3px 8px;font-size:10.5px;font-weight:800;cursor:pointer;line-height:1.2}
.rm-btn.on{background:#1d4ed8;color:#fff}
.rm-pill{background:#0f172a;border:1px solid #334155;color:#38bdf8;padding:3px 8px;border-radius:7px;font-size:10.5px;font-weight:800;cursor:pointer;text-decoration:none;white-space:nowrap;line-height:1.25;display:inline-flex;align-items:center}
.rm-pill.game{color:#e0e7ff;border-color:#4338ca;background:#1e1b4b}
.rm-pill.tour-on{background:#052e16;border-color:#166534;color:#86efac}
body.rudra-simple [data-rudra-pro="1"]{display:none !important}
.rudra-tour-hl{outline:2.5px solid #38bdf8 !important;box-shadow:0 0 0 4px rgba(56,189,248,.38) !important;transition:box-shadow .2s ease}
#rudraTourToast{position:fixed;left:10px;right:10px;bottom:12px;max-width:480px;margin:0 auto;z-index:9999;background:rgba(11,18,32,.96);backdrop-filter:blur(8px);border:1.5px solid #38bdf8;border-radius:12px;padding:10px 12px;box-shadow:0 12px 30px rgba(0,0,0,.72);color:#f8fafc;font-family:system-ui,-apple-system,sans-serif;display:none}
#rudraTourToast .rt-top{display:flex;justify-content:space-between;align-items:center;gap:8px;margin-bottom:5px}
#rudraTourToast .rt-step{font-size:11px;font-weight:900;color:#38bdf8}
#rudraTourToast .rt-txt{font-size:12px;line-height:1.4;color:#e2e8f0}
#rudraTourToast .rt-bar{height:3px;background:#1e293b;border-radius:99px;overflow:hidden;margin:7px 0 6px}
#rudraTourToast .rt-fill{height:100%;background:linear-gradient(90deg,#38bdf8,#22c55e);width:0%;transition:width .25s ease}
#rudraTourToast .rt-act{display:flex;justify-content:space-between;align-items:center;gap:6px}
</style>
<script id="rudraWowJs">
/* RUDRA_TOUR_V2 RUDRA_POLISH_V3 */
(function(){
  if(document.getElementById("rudraModeBar") || document.getElementById("rudraInlineCtrls")) return;

  const bar=document.createElement("div");
  bar.id="rudraModeBar";
  bar.innerHTML=
    '<div id="rudraInlineCtrls" class="rm-grp">'+
    '<div class="rm-seg"><button id="rmSimple" class="rm-btn">Simple</button><button id="rmPro" class="rm-btn on">Pro</button></div>'+
    '<button id="rmTour" class="rm-pill">▶ Full Tour</button>'+
    '<a class="rm-pill game" href="/play">🎯 Trap Game</a></div>';
  document.body.insertBefore(bar, document.body.firstChild);

  const toast=document.createElement("div");
  toast.id="rudraTourToast";
  toast.innerHTML=
    '<div class="rt-top"><span id="rtStep" class="rt-step">AUTO TOUR</span><button id="rtClose" class="rm-pill" style="color:#fca5a5;border-color:#7f1d1d">✕ Stop</button></div>'+
    '<div id="rtTxt" class="rt-txt"></div>'+
    '<div class="rt-bar"><div id="rtFill" class="rt-fill"></div></div>'+
    '<div id="rtAct" class="rt-act"></div>';
  document.body.appendChild(toast);

  let barMerged=false;
  function mergeIntoCloudBar(){
    if(barMerged) return;
    const ctrls=document.getElementById("rudraInlineCtrls");
    if(!ctrls) return;
    const nodes=document.querySelectorAll("div,header,nav");
    let host=null;
    for(const el of nodes){
      if(el.id==="rudraModeBar" || el.id==="rudraTourToast" || el.contains(bar)) continue;
      const r=el.getBoundingClientRect();
      if(r.height < 22 || r.height > 88 || r.top > 130 || r.width < window.innerWidth * 0.5) continue;
      const t=(el.innerText||"").trim();
      if(t.length > 180) continue;
      if(t.includes("Rules") && (t.includes("Home") || (t.includes("Connect Sahi") || t.includes("Connect Broker")))){
        host=el;
      }
    }
    if(!host) return;
    for(const b of host.querySelectorAll("button,a")){
      if(b.id==="rmTour" || b.closest("#rudraInlineCtrls")) continue;
      const bt=(b.textContent||"").trim().toUpperCase();
      if(bt==="TOUR" || bt.endsWith(" TOUR") || bt.includes("TOUR")){
        b.style.display="none";
      }
    }
    host.style.flexWrap="wrap";
    host.style.gap="5px";
    host.style.alignItems="center";
    const firstBtn=host.querySelector("a,button");
    if(firstBtn && firstBtn.parentElement && firstBtn.parentElement !== host){
      firstBtn.parentElement.style.flexWrap="wrap";
      firstBtn.parentElement.style.gap="4px";
      firstBtn.parentElement.insertBefore(ctrls, firstBtn);
    }else{
      host.appendChild(ctrls);
    }
    bar.style.display="none";
    barMerged=true;
  }

  const PRO_KEYS=["NIFTY FUT & BASIS","FUT L5 OBI","NIFTY DOI PCR","BNF DOI PCR","RV / IV & VIX","EFF Δ / ROLL","15m RHYTHM","CPR NARROW","CPR WIDE","CPR NORM","VCPR("];
  const KEEP_KEYS=["DEMO SIM","TRADE OPTION STRIKE","OPPORTUNITY","BEAR TRAP","THETA DECAY","IN CE","IN PE","OI-HEATMAP","OI • HEATMAP","OPEN CHART","CE SETUP","PE SETUP","COCKPIT"];
  const MAIN_CV_IDS=new Set(["cvSpot","cvSpread","cvStrad","cvDelta","cvSplitSpot","cvSplitOpt","cv3cSpot","cv3cOpt","cv3cSub"]);

  function hasMainChart(el){
    if(!el) return false;
    if(el.id==="cardSpot" || el.id==="cardSpread" || el.id==="cardStrad") return true;
    const cvs=el.querySelectorAll("canvas");
    for(const cv of cvs){
      if(MAIN_CV_IDS.has(cv.id)) return true;
      if(cv.classList.contains("main")) return true;
      const h=cv.offsetHeight || parseInt(cv.style.height||"0",10) || 0;
      if(h >= 95) return true;
    }
    return false;
  }

  function tagProCards(){
    const wasSimple=document.body.classList.contains("rudra-simple");
    if(wasSimple) document.body.classList.remove("rudra-simple");
    document.querySelectorAll('[data-rudra-pro="1"]').forEach(el=>el.removeAttribute("data-rudra-pro"));

    ["instBar","mtfStrip","r15Bar"].forEach(id=>{
      const el=document.getElementById(id);
      if(el) el.setAttribute("data-rudra-pro","1");
    });

    const taggedCards=new Set();
    const nodes=document.querySelectorAll("div,section");
    for(const el of nodes){
      if(el.id==="rudraModeBar" || el.id==="rudraTourToast" || el.id==="rudraInlineCtrls") continue;
      if(el.closest("#rudraModeBar") || el.closest("#rudraTourToast")) continue;
      if(hasMainChart(el)) continue;
      const t=(el.innerText||"").trim();
      if(!t || t.length > 360) continue;
      if(KEEP_KEYS.some(k=>t.includes(k))) continue;
      if(!PRO_KEYS.some(k=>t.includes(k))) continue;

      let target=el;
      let p=el.parentElement;
      for(let d=0; d<3 && p && p !== document.body; d++){
        if(hasMainChart(p)) break;
        const pt=(p.innerText||"").trim();
        if(pt.length > 420 || KEEP_KEYS.some(k=>pt.includes(k))) break;
        const ph=p.offsetHeight || 0;
        if(ph > 250) break;
        const cls=(p.className||"").toLowerCase();
        if(cls.includes("card") || cls.includes("kpi") || cls.includes("box") || cls.includes("strip") || p.querySelector("canvas")){
          target=p;
        }
        p=p.parentElement;
      }
      if(!hasMainChart(target)){
        target.setAttribute("data-rudra-pro","1");
        taggedCards.add(target);
      }
    }

    const parents=new Set();
    taggedCards.forEach(c=>{ if(c.parentElement) parents.add(c.parentElement); });
    parents.forEach(par=>{
      if(!par || par===document.body || hasMainChart(par)) return;
      const kids=Array.from(par.children).filter(k=>k.tagName!=="STYLE" && k.tagName!=="SCRIPT");
      if(kids.length >= 2 && kids.every(k=>k.getAttribute("data-rudra-pro")==="1")){
        par.setAttribute("data-rudra-pro","1");
      }
    });

    if(wasSimple) document.body.classList.add("rudra-simple");
  }

  function setUiMode(m){
    tagProCards();
    const isSimple=(m==="simple");
    document.body.classList.toggle("rudra-simple", isSimple);
    document.getElementById("rmSimple").classList.toggle("on", isSimple);
    document.getElementById("rmPro").classList.toggle("on", !isSimple);
    try{ localStorage.setItem("rudra_ui_mode", m); }catch(e){}
    setTimeout(()=>{ try{ window.dispatchEvent(new Event("resize")); }catch(e){} }, 60);
  }
  document.getElementById("rmSimple").onclick=()=>setUiMode("simple");
  document.getElementById("rmPro").onclick=()=>setUiMode("pro");

  function ownUi(el){ return !!(el && (el.closest("#rudraModeBar") || el.closest("#rudraInlineCtrls") || el.closest("#rudraTourToast"))); }
  function isVis(el){ return !!(el && (el.offsetParent !== null || el.getClientRects().length > 0)); }

  function findBtnExact(label){
    const want=label.toUpperCase();
    for(const b of document.querySelectorAll("button")){
      if(ownUi(b)) continue;
      if((b.textContent||"").trim().toUpperCase()===want) return b;
    }
    return null;
  }

  function findTab(kind){
    const byId={
      cockpit:["tabBtnCockpit"],
      split:["tabBtnSplit"],
      oi:["tabBtnOi","tabBtnOI"],
      trades:["tabBtnPaper","tabBtnTrades"]
    };
    for(const id of (byId[kind]||[])){
      const el=document.getElementById(id);
      if(el) return el;
    }
    for(const b of document.querySelectorAll("button")){
      if(ownUi(b)) continue;
      const t=(b.textContent||"").trim().toUpperCase();
      if(kind==="cockpit" && t==="COCKPIT") return b;
      if(kind==="split" && (t==="SPLIT" || t.startsWith("SPLIT "))) return b;
      if(kind==="oi" && t.includes("OI") && t.includes("HEATMAP")) return b;
      if(kind==="trades" && (t.startsWith("TRADES") || t.startsWith("PAPER"))) return b;
    }
    return null;
  }

  function find3CBtn(){
    const cands=[];
    for(const b of document.querySelectorAll("button")){
      if(ownUi(b)) continue;
      const t=(b.textContent||"").trim().toUpperCase();
      const id=(b.id||"").toLowerCase();
      const oc=(b.getAttribute("onclick")||"").toLowerCase();
      if(t==="3C" || t==="3-C" || t.startsWith("3C ") || t.endsWith(" 3C") || t.includes("3-CHART") || t.includes("3 CHART") || id.includes("3c") || oc.includes("3c")){
        cands.push(b);
      }
    }
    return cands.find(isVis) || cands[0] || null;
  }

  let hlEl=null;
  function pulseEl(el){
    if(hlEl) hlEl.classList.remove("rudra-tour-hl");
    hlEl=el||null;
    if(hlEl) hlEl.classList.add("rudra-tour-hl");
  }

  let tourTimer=null, tourIdx=-1, activeSteps=[];

  function buildSteps(){
    const hasDemo=!!(findBtnExact("BEAR TRAP") || findBtnExact("OPP CE"));
    const steps=[];
    if(hasDemo){
      steps.push({
        title:"TRAP GUARD + VOICE",
        txt:"Nifty red hai par BankNifty & Breadth green — Bear Trap Guard aur Voice Alert fake PE chase karne se rokta hai.",
        ms:4200,
        act:()=>{
          const ct=findTab("cockpit"); if(ct) ct.click();
          setTimeout(()=>{
            const b=findBtnExact("BEAR TRAP");
            if(b){ b.click(); pulseEl(b); try{ b.scrollIntoView({behavior:"smooth",block:"center"}); }catch(e){} }
          }, 120);
        }
      });
      steps.push({
        title:"CLEAN OPPORTUNITY SYNC",
        txt:"Jab 5-Sector Sync + Breadth + 15m OI Unwinding align hon, tabhi green Opportunity card + Voice alert fire hota hai.",
        ms:4200,
        act:()=>{
          const b=findBtnExact("OPP CE");
          if(b){ b.click(); pulseEl(b); try{ b.scrollIntoView({behavior:"smooth",block:"center"}); }catch(e){} }
        }
      });
    }
    steps.push({
      title:"SPLIT DESK (SPOT + OPTION)",
      txt:"1-tap SPLIT view mein upar NIFTY Spot aur neeche 1-ITM Option chart half-half screen par live dikhta hai.",
      ms:4000,
      act:()=>{
        const t=findTab("split");
        if(t){ t.click(); pulseEl(t); }
        window.scrollTo({top:0,behavior:"smooth"});
      }
    });
    steps.push({
      title:"3C (3-CHART LAYOUT)",
      txt:"3C press karte hi ek saath 3 live charts (Spot + Option / Spread-Straddle) multi-chart layout mein khul jate hain.",
      ms:4200,
      act:()=>{
        const sp=findTab("split"); if(sp && !sp.classList.contains("on")) sp.click();
        setTimeout(()=>{
          let b3=find3CBtn();
          if(b3 && !isVis(b3)){
            const ct=findTab("cockpit"); if(ct) ct.click();
            b3=find3CBtn();
          }
          if(b3){
            if(!b3.classList.contains("on") && !b3.classList.contains("active")) b3.click();
            pulseEl(b3);
            window.scrollTo({top:0,behavior:"smooth"});
          }
        }, 160);
      }
    });
    steps.push({
      title:"OI • HEATMAP + 15m UNWIND",
      txt:"Yahan Call/Put writers ki last 15-minute unwinding aur strike-wise OI walls real-time mein dikhti hain.",
      ms:4200,
      act:()=>{
        const t=findTab("oi");
        if(t){ t.click(); pulseEl(t); }
        window.scrollTo({top:0,behavior:"smooth"});
      }
    });
    steps.push({
      title:"TRADES • PAPER JOURNAL",
      txt:"1-tap IN CE / IN PE, Auto Hard SL, CTC trail, realistic charges aur 1-Month Live Readiness Scorecard yahin milta hai.",
      ms:4200,
      act:()=>{
        const t=findTab("trades");
        if(t){ t.click(); pulseEl(t); }
        window.scrollTo({top:0,behavior:"smooth"});
      }
    });
    steps.push({
      title:"TOUR COMPLETE — TRY IT LIVE!",
      txt:"Ab khud COCKPIT, SPLIT (3C), OI HEATMAP aur TRADES explore karein — ya 60-second Nifty Spot-the-Trap Game khelein.",
      ms:6500,
      act:()=>{
        const ct=findTab("cockpit"); if(ct){ ct.click(); pulseEl(ct); }
        setTimeout(()=>{
          const lv=findBtnExact("LIVE"); if(lv) lv.click();
          window.scrollTo({top:0,behavior:"smooth"});
        }, 140);
      }
    });
    return steps;
  }

  function stopTour(){
    clearTimeout(tourTimer); tourTimer=null; tourIdx=-1;
    pulseEl(null);
    toast.style.display="none";
    const tb=document.getElementById("rmTour");
    tb.classList.remove("tour-on"); tb.textContent="▶ Full Tour";
  }

  function runStep(i){
    if(i<0) i=0;
    if(i>=activeSteps.length){ stopTour(); return; }
    tourIdx=i;
    const st=activeSteps[i];
    try{ st.act(); }catch(e){}
    document.getElementById("rtStep").textContent=`${i+1}/${activeSteps.length} • ${st.title}`;
    document.getElementById("rtTxt").textContent=st.txt;
    document.getElementById("rtFill").style.width=`${Math.round(((i+1)/activeSteps.length)*100)}%`;
    const act=document.getElementById("rtAct");
    const prevHtml=i>0 ? '<button id="rtPrev" class="rm-pill">← Back</button>' : '<span></span>';
    if(i<activeSteps.length-1){
      act.innerHTML=prevHtml+'<button id="rtNext" class="rm-pill">Next →</button>';
      document.getElementById("rtNext").onclick=()=>{ clearTimeout(tourTimer); runStep(i+1); };
      tourTimer=setTimeout(()=>runStep(i+1), st.ms||4000);
    }else{
      act.innerHTML=prevHtml+'<div style="display:flex;gap:6px"><a class="rm-pill game" href="/play">🎯 Trap Game</a><button id="rtDone" class="rm-pill">Done</button></div>';
      document.getElementById("rtDone").onclick=stopTour;
      tourTimer=setTimeout(stopTour, st.ms||6500);
    }
    const pb=document.getElementById("rtPrev");
    if(pb) pb.onclick=()=>{ clearTimeout(tourTimer); runStep(i-1); };
    toast.style.display="block";
  }

  document.getElementById("rtClose").onclick=stopTour;
  document.getElementById("rmTour").onclick=()=>{
    if(tourIdx>=0){ stopTour(); return; }
    activeSteps=buildSteps();
    const tb=document.getElementById("rmTour");
    tb.classList.add("tour-on"); tb.textContent="⏹ Tour On";
    runStep(0);
  };

  function boot(){
    mergeIntoCloudBar();
    const saved=(()=>{ try{ return localStorage.getItem("rudra_ui_mode")||"pro"; }catch(e){ return "pro"; } })();
    if(saved==="simple") setUiMode("simple");
    else tagProCards();
  }
  setTimeout(boot, 350);
  setTimeout(boot, 1400);
})();
</script>
""".encode("utf-8")

def _rudra_inject_cockpit(full_path, raw):
    try:
        if full_path not in ("", "/"):
            return raw
        if not isinstance(raw, (bytes, bytearray)):
            return raw
        if b"rudraModeBar" in raw or b"</body>" not in raw:
            return raw
        if any(k in raw for k in (b"cvSpot", b"toggleSound", b"btnMode", b"DEMO SIM", b"OI-HEATMAP")):
            return raw.replace(b"</body>", _COCKPIT_WOW_INJECT + b"</body>", 1)
        return raw
    except Exception:
        return raw

@app.get("/admin/ignore")
def admin_ignore_device(key: str = ""):
    if key.strip() != ADMIN_KEY:
        return HTMLResponse("<body style='background:#070b13;color:#f87171;font-family:system-ui;padding:30px;text-align:center'><h3>🔒 Access Denied</h3></body>", status_code=403)
    resp = RedirectResponse(url=f"/admin?key={ADMIN_KEY}", status_code=302)
    resp.set_cookie("rudra_ignore", "1", httponly=True, samesite="lax", path="/", max_age=365*86400)
    return resp

@app.get("/admin/unignore")
def admin_unignore_device(key: str = ""):
    if key.strip() != ADMIN_KEY:
        return HTMLResponse("<body style='background:#070b13;color:#f87171;font-family:system-ui;padding:30px;text-align:center'><h3>🔒 Access Denied</h3></body>", status_code=403)
    resp = RedirectResponse(url=f"/admin?key={ADMIN_KEY}", status_code=302)
    resp.delete_cookie("rudra_ignore", path="/")
    return resp

@app.get("/admin", response_class=HTMLResponse)
def admin_stats(request: Request, key: str = ""):
    if key.strip() != ADMIN_KEY:
        return HTMLResponse("<body style='background:#070b13;color:#f87171;font-family:system-ui;padding:30px;text-align:center'><h3>🔒 Access Denied</h3><p style='color:#94a3b8'>Valid ?key=... required.</p></body>", status_code=403)
    _reap_idle_workers()
    st = _load_stats()
    today = datetime.now(IST).strftime("%Y-%m-%d")
    rec = st.get(today) or {"landing": [], "demo": [], "live": [], "rules": [], "hits": {}, "recent": []}
    u_land = len(rec.get("landing") or [])
    u_demo = len(rec.get("demo") or [])
    u_live = len(rec.get("live") or [])
    u_rules = len(rec.get("rules") or [])
    hits = rec.get("hits") or {}
    act_live = _active_live_count()
    demo_up = "ON" if _is_alive(demo_worker["proc"]) else "SLEEP"
    rows_html = ""
    for ev in reversed(rec.get("recent") or []):
        col = "#4ade80" if ev["k"] == "LIVE" else ("#38bdf8" if ev["k"] == "DEMO" else ("#fbbf24" if ev["k"] == "RULES" else ("#c084fc" if ev["k"] == "PLAY" else "#94a3b8")))
        rows_html += f"<tr><td>{ev['t']}</td><td style='color:{col};font-weight:800'>{ev['k']}</td><td style='color:#94a3b8'>#{ev['u']}</td></tr>"
    if not rows_html:
        rows_html = "<tr><td colspan='3' style='color:#64748b;text-align:center;padding:12px'>No visits logged yet today.</td></tr>"
    hist_html = ""
    for d_k in sorted(st.keys(), reverse=True)[:7]:
        r = st[d_k]
        hist_html += f"<tr><td>{d_k}</td><td>{len(r.get('landing') or [])}</td><td style='color:#38bdf8;font-weight:800'>{len(r.get('demo') or [])}</td><td style='color:#4ade80;font-weight:800'>{len(r.get('live') or [])}</td></tr>"
    if not hist_html:
        hist_html = "<tr><td colspan='4' style='color:#64748b;text-align:center;padding:10px'>No history yet.</td></tr>"
    _is_ign = request.cookies.get("rudra_ignore") == "1"
    if _is_ign:
        ign_bar = (
            "<div class='card' style='display:flex;justify-content:space-between;align-items:center;gap:8px;border-color:#14532d;background:#052e16'>"
            "<div style='font-size:11.5px;color:#86efac;font-weight:700'>✅ This device is ignored<div style='font-size:10px;color:#bbf7d0;font-weight:400'>Your visits, demo &amp; live tests won't count.</div></div>"
            f"<a class='btn' style='color:#fca5a5;border-color:#7f1d1d;white-space:nowrap' href='/admin/unignore?key={ADMIN_KEY}'>Stop Ignoring</a></div>"
        )
    else:
        ign_bar = (
            "<div class='card' style='display:flex;justify-content:space-between;align-items:center;gap:8px;border-color:#78350f;background:#1c1917'>"
            "<div style='font-size:11.5px;color:#fcd34d;font-weight:700'>⚠️ Your device is being counted<div style='font-size:10px;color:#cbd5e1;font-weight:400'>Tap once to exclude this browser.</div></div>"
            f"<a class='btn' style='color:#86efac;border-color:#166534;background:#052e16;white-space:nowrap' href='/admin/ignore?key={ADMIN_KEY}'>🚫 Ignore My Device</a></div>"
        )
    html_body = (
        "<!doctype html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>"
        "<meta name='theme-color' content='#070b13'><title>Rudra Admin Stats</title>"
        "<style>"
        "body{margin:0;background:#070b13;color:#e2e8f0;font-family:system-ui,-apple-system,sans-serif;padding:14px}"
        ".wrap{max-width:480px;margin:0 auto}"
        ".top{display:flex;justify-content:space-between;align-items:center;margin-bottom:12px}"
        ".btn{background:#0f172a;border:1px solid #334155;color:#38bdf8;padding:6px 11px;border-radius:8px;font-weight:800;font-size:12px;text-decoration:none}"
        ".grid{display:grid;grid-template-columns:1fr 1fr;gap:9px;margin-bottom:12px}"
        ".kpi{background:#0f172a;border:1px solid #1e293b;border-radius:12px;padding:12px}"
        ".kpi .lbl{font-size:10.5px;color:#94a3b8;font-weight:700}"
        ".kpi .val{font-size:26px;font-weight:900;margin:2px 0}"
        ".kpi .sub{font-size:10.5px;color:#64748b}"
        ".card{background:#0f172a;border:1px solid #1e293b;border-radius:12px;padding:12px;margin-bottom:11px}"
        "h3{margin:0 0 8px;font-size:13px;color:#f8fafc}"
        "table{width:100%;border-collapse:collapse;font-size:11.5px}"
        "th,td{text-align:left;padding:6px 5px;border-bottom:1px solid #1e293b}"
        "th{color:#94a3b8;font-size:10.5px}"
        "</style></head><body><div class='wrap'>"
        f"<div class='top'><div><div style='font-weight:900;font-size:16px'>📊 Rudra Traffic ({today})</div>"
        f"<div style='font-size:11px;color:#94a3b8'>Active Now: <b style='color:#4ade80'>{act_live}/{MAX_LIVE_USERS} Live</b> • Demo: <b>{demo_up}</b> • Trap Game: <b style='color:#c084fc'>{len(rec.get('play') or [])}</b></div></div>"
        f"<a class='btn' href='/admin?key={ADMIN_KEY}'>↻ Refresh</a></div>"
        f"{ign_bar}"
        "<div class='grid'>"
        f"<div class='kpi'><div class='lbl'>UNIQUE VISITORS</div><div class='val' style='color:#f8fafc'>{u_land}</div><div class='sub'>{hits.get('landing',0)} page opens</div></div>"
        f"<div class='kpi'><div class='lbl'>DEMO USERS TODAY</div><div class='val' style='color:#38bdf8'>{u_demo}</div><div class='sub'>{hits.get('demo',0)} demo launches</div></div>"
        f"<div class='kpi'><div class='lbl'>LIVE SAHI USERS</div><div class='val' style='color:#4ade80'>{u_live}</div><div class='sub'>{hits.get('live',0)} live connects</div></div>"
        f"<div class='kpi'><div class='lbl'>RULES READERS</div><div class='val' style='color:#fbbf24'>{u_rules}</div><div class='sub'>{hits.get('rules',0)} playbook opens</div></div>"
        "</div>"
        f"<div class='card'><h3>📅 Last 7 Days (Unique Users)</h3><table><tr><th>Date</th><th>Visits</th><th>Demo</th><th>Live</th></tr>{hist_html}</table></div>"
        f"<div class='card'><h3>⚡ Recent Activity (IST)</h3><table><tr><th>Time</th><th>Action</th><th>User</th></tr>{rows_html}</table></div>"
        "<div style='font-size:10px;color:#64748b;text-align:center'>Bots, link-preview fetchers &amp; ignored devices are auto-filtered.</div>"
        "</div></body></html>"
    )
    return HTMLResponse(html_body)

@app.api_route("/health", methods=["GET", "HEAD"])
def health():
    _reap_idle_workers()
    return {
        "ok": True,
        "script": os.path.basename(COCKPIT_SCRIPT),
        "demo_running": _is_alive(demo_worker["proc"]),
        "live_users": _active_live_count(),
        "max_live_users": MAX_LIVE_USERS,
    }



RULES_HTML = '<!doctype html>\n<html lang="en"><head>\n<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1">\n<meta name="theme-color" content="#070b13">\n<title>Rudra Cockpit — Demo Guide &amp; Manual Trading Playbook</title>\n<style>\n  *{box-sizing:border-box}\n  body{margin:0;min-height:100vh;background:#070b13;color:#e2e8f0;font-family:system-ui,-apple-system,sans-serif;padding:14px}\n  .wrap{max-width:560px;margin:0 auto 38px}\n  .top{position:sticky;top:0;z-index:20;display:flex;align-items:center;justify-content:space-between;gap:8px;padding:10px 0 12px;background:rgba(7,11,19,.95);backdrop-filter:blur(6px);border-bottom:1px solid #1e293b;margin-bottom:14px}\n  .title{font-weight:900;font-size:15px;color:#f8fafc;letter-spacing:.3px}\n  .acts{display:flex;gap:6px;align-items:center}\n  .btn{border:1px solid #334155;background:#0f172a;color:#e2e8f0;padding:5px 10px;border-radius:8px;font-size:11.5px;font-weight:800;text-decoration:none;cursor:pointer}\n  .btn.on{border-color:#38bdf8;color:#38bdf8;background:rgba(56,189,248,.14)}\n  .btn.go{border:0;background:linear-gradient(90deg,#16a34a,#0ea5e9);color:#fff}\n  .hero{background:linear-gradient(135deg,#0f172a,#091224);border:1px solid #1e293b;border-radius:14px;padding:14px;margin-bottom:12px}\n  .hero h1{margin:0 0 5px;font-size:18px;color:#fff}\n  .hero p{margin:0;font-size:12px;color:#94a3b8;line-height:1.45}\n  .card{background:#0f172a;border:1px solid #1e293b;border-radius:13px;padding:14px;margin-bottom:11px}\n  .card.feat{border-color:#38bdf8;background:linear-gradient(135deg,rgba(14,165,233,.10),#0f172a)}\n  .step{display:inline-block;font-size:10px;font-weight:900;letter-spacing:.5px;padding:2px 8px;border-radius:999px;margin-bottom:6px}\n  .s-cyan{background:rgba(6,182,212,.16);color:#22d3ee;border:1px solid rgba(34,211,238,.4)}\n  .s-blue{background:rgba(56,189,248,.14);color:#38bdf8;border:1px solid rgba(56,189,248,.35)}\n  .s-grn{background:rgba(34,197,94,.14);color:#4ade80;border:1px solid rgba(34,197,94,.35)}\n  .s-amb{background:rgba(245,158,11,.14);color:#fbbf24;border:1px solid rgba(245,158,11,.35)}\n  .s-red{background:rgba(239,68,68,.14);color:#f87171;border:1px solid rgba(239,68,68,.35)}\n  .s-pur{background:rgba(168,85,247,.14);color:#c084fc;border:1px solid rgba(168,85,247,.35)}\n  h2{margin:0 0 8px;font-size:14.5px;color:#f8fafc}\n  ul{margin:0;padding-left:17px}\n  li{font-size:12.3px;line-height:1.5;color:#cbd5e1;margin-bottom:6px}\n  li b{color:#f8fafc}\n  .grid{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:8px}\n  .pill{background:#020617;border:1px solid #1e293b;border-radius:9px;padding:8px 9px}\n  .pill b{display:block;font-size:11.5px;margin-bottom:2px}\n  .pill span{display:block;font-size:11px;color:#94a3b8;line-height:1.35}\n  .g{color:#4ade80}.r{color:#f87171}.a{color:#fbbf24}.p{color:#c084fc}.b{color:#38bdf8}\n  .warn-box{background:rgba(245,158,11,.10);border:1px solid rgba(245,158,11,.38);border-radius:11px;padding:11px 12px;font-size:11.5px;color:#fde68a;line-height:1.45;margin-top:12px}\n  .hi{display:none}\n  body.lang-hi .en{display:none}\n  body.lang-hi .hi{display:block}\n  body.lang-hi span.hi, body.lang-hi b.hi{display:inline}\n  body.lang-hi li.hi{display:list-item}\n  .cta-bar{display:flex;gap:8px;margin-top:14px}\n  .cta-bar a{flex:1;text-align:center;padding:11px;border-radius:10px;font-weight:800;font-size:13px;text-decoration:none}\n</style></head><body>\n<div class="wrap">\n  <div class="top">\n    <div class="title">📖 GUIDE &amp; PLAYBOOK</div>\n    <div class="acts">\n      <button id="btnEn" class="btn on" onclick="setLang(\'en\')">EN</button>\n      <button id="btnHi" class="btn" onclick="setLang(\'hi\')">Hinglish</button>\n      <a href="/" class="btn go">← Desk</a>\n    </div>\n  </div>\n\n  <div class="hero">\n    <h1 class="en">How to Explore Demo &amp; Trade Manually</h1>\n    <h1 class="hi">Demo Kaise Check Karein &amp; Manual Trading Rules</h1>\n    <p class="en">First learn the hidden pro buttons inside Rudra Cockpit (Voice, 3C Layout, Split Desk, OI Heatmap), then follow the 5-step manual trading rules below.</p>\n    <p class="hi">Pehle Rudra Cockpit ke saare pro buttons (Voice Alert, 3C Three-Chart Layout, Split Desk, OI Heatmap) samjhein, phir neeche diye gaye 5 manual trading rules follow karein.</p>\n  </div>\n\n  <div class="card feat">\n    <span class="step s-cyan">START HERE • HOW TO TEST LIVE DEMO (HIDDEN FEATURES)</span>\n    <h2 class="en">6 Pro Features Every New User Must Try</h2>\n    <h2 class="hi">Naye Users Ke Liye 6 Zaroori Features (Demo Mein Try Karein)</h2>\n    <ul>\n      <li class="en"><b>1. Voice Alerts &amp; DEMO SIM:</b> Keep phone volume ON. Scroll to the <b>RUDRA GUARD</b> card and tap <b>OPP CE</b>, <b>OPP PE</b>, <b>BEAR TRAP</b>, or <b>DECAY</b> to test live alerts + voice. Tap <b>🎙 V1</b> to cycle sweet voices / soft chime, or use top bar <b>VOICE</b> &amp; <b>ON</b> pills to mute/unmute.</li>\n      <li class="hi"><b>1. Voice Alerts &amp; DEMO SIM:</b> Phone ka volume ON rakhein. <b>RUDRA GUARD</b> card par <b>OPP CE</b>, <b>OPP PE</b>, <b>BEAR TRAP</b> ya <b>DECAY</b> button dabayein — turant card glow + sweet voice sunai degi. <b>🎙 V1</b> dabakar voice style ya sirf soft chime chun sakte hain.</li>\n      <li class="en"><b>2. SPLIT Tab &amp; 3C (Three-Chart Layout):</b> Tap the <b>SPLIT</b> tab (or tap <b>IN CE / IN PE</b>) to view live Spot + Option charts together with independent timeframes. Tap <b>3C</b> to switch into the <b>3-Chart Layout</b> so you can monitor multiple charts in one glance.</li>\n      <li class="hi"><b>2. SPLIT Tab &amp; 3C (Three-Chart Layout):</b> <b>SPLIT</b> tab (ya <b>IN CE / IN PE</b>) dabayein — upar Spot aur neeche Option chart ek saath khulega. <b>3C</b> button dabane par <b>3-Chart Layout</b> khul jata hai jisme teeno charts ek saath live dekh sakte hain.</li>\n      <li class="en"><b>3. OI • HEATMAP Tab (15m Unwinding):</b> Tap <b>OI • HEATMAP</b> to inspect strike-wise Open Interest, live 15-minute Call/Put writer unwinding, and major Support/Resistance walls (toggle NIFTY / BANKNIFTY).</li>\n      <li class="hi"><b>3. OI • HEATMAP Tab (15m Unwinding):</b> <b>OI • HEATMAP</b> tab kholein — yahan strike-by-strike OI, 15 minute mein Call/Put writers kahan bhaag rahe hain, aur bade Support/Resistance walls dikhte hain.</li>\n      <li class="en"><b>4. Paper Practice (ARM &gt; HIGH &amp; TRADES Tab):</b> Inside <b>SPLIT</b>, tap <b>ARM &gt; HIGH</b> to arm a pending breakout entry above the previous candle high (no premature FOMO fill). Check your live P&amp;L, SL/CTC/Trail, and discipline score in <b>TRADES</b> tab.</li>\n      <li class="hi"><b>4. Paper Practice (ARM &gt; HIGH &amp; TRADES Tab):</b> <b>SPLIT</b> tab mein <b>ARM &gt; HIGH</b> dabane par pichhli candle ke high par pending breakout trigger lag jata hai. Apna live paper P&amp;L, SL/CTC aur discipline score <b>TRADES</b> tab mein dekhein.</li>\n      <li class="en"><b>5. Pro 2D Chart Gestures &amp; Split Handles:</b> Drag the right <b>Price Axis</b> up/down to stretch candles, swipe left/right on the chart to pan, tap <b>A</b> to auto-fit, tap <b>⛶</b> for Full-Screen, and drag the horizontal divider bar between charts (double-tap divider to reset).</li>\n      <li class="hi"><b>5. 2D Chart Zoom &amp; Split Drag:</b> Right side ke <b>Price Axis</b> ko upar-neeche drag karke candles badi/chhoti karein, <b>A</b> se auto-fit, <b>⛶</b> se Full-Screen karein, aur charts ke beech wale handle ko drag karke height adjust karein (double-tap = reset).</li>\n      <li class="en"><b>6. Install as Mobile App (PWA):</b> In Chrome menu (⋮), tap <b>Add to Home screen / Install App</b> to use Rudra Cockpit full-screen like a native app.</li>\n      <li class="hi"><b>6. Mobile App Ki Tarah Install Karein:</b> Chrome ke top-right <b>⋮</b> menu mein <b>Add to Home screen / Install App</b> dabayein — yeh bina Play Store ke full-screen app ban jayega.</li>\n    </ul>\n  </div>\n\n  <div class="card">\n    <span class="step s-blue">STEP 1 • READ RUDRA GUARD FIRST</span>\n    <h2 class="en">Wait for Opportunity — Respect Every Trap</h2>\n    <h2 class="hi">Pehle Rudra Guard Dekhein (Entry vs No-Trade)</h2>\n    <div class="grid">\n      <div class="pill">\n        <b class="g">🟢 OPPORTUNITY CE / PE</b>\n        <span class="en">SYNC 65%+ &amp; TRAP 0-20%. All factors aligned. Look for entry trigger.</span>\n        <span class="hi">SYNC 65%+ aur TRAP 0-20%. Sab factors ek disha mein — entry trigger dekhein.</span>\n      </div>\n      <div class="pill">\n        <b class="a">🟠 BEAR / BULL TRAP</b>\n        <span class="en">Nifty moving against BankNifty, Sectors, or Breadth. DO NOT CHASE.</span>\n        <span class="hi">Nifty aur BankNifty/Sectors ulta chal rahe hain. Fake move — chase mat karein.</span>\n      </div>\n      <div class="pill">\n        <b class="p">🟣 THETA DECAY ZONE</b>\n        <span class="en">Straddle melting below VWAP &amp; 10E. Sellers in control — sit out.</span>\n        <span class="hi">Straddle VWAP aur 10E ke neeche gir raha hai. Option buyers ka SL katega — wait karein.</span>\n      </div>\n      <div class="pill">\n        <b class="b">🔵 PERM CE% / PE%</b>\n        <span class="en">Top bar quick bias. Prefer trades only when your side is 65%+ Green.</span>\n        <span class="hi">Upar ka PERM meter dekhein. Sirf 65%+ Green side par hi focus karein.</span>\n      </div>\n    </div>\n  </div>\n\n  <div class="card">\n    <span class="step s-grn">STEP 2 • 4-POINT ALIGNMENT CHECKLIST</span>\n    <h2 class="en">Confirm At Least 3 of 4 Before Entry</h2>\n    <h2 class="hi">Entry Se Pehle 4 Mein Se Kam Se Kam 3 Match Hon</h2>\n    <ul>\n      <li class="en"><b>5-Sector Sync:</b> At least <b>3 to 4 sectors</b> (especially BANK &amp; FIN) must match your trade direction.</li>\n      <li class="hi"><b>5-Sector Sync:</b> Kam se kam <b>3 se 4 sectors</b> (khaaskar BANK aur FIN) aapki side mein hon.</li>\n      <li class="en"><b>NIFTY 50 Breadth:</b> <b>28+ Green</b> for CE, <b>28+ Red</b> for PE. Avoid trading when breadth is flat (22-27).</li>\n      <li class="hi"><b>NIFTY 50 Breadth:</b> CE ke liye <b>28+ Green</b>, PE ke liye <b>28+ Red</b>. Flat breadth mein trade avoid karein.</li>\n      <li class="en"><b>Straddle Expansion (EXP ▲):</b> ATM Straddle above <b>VWAP / 10E</b> confirms real premium momentum.</li>\n      <li class="hi"><b>Straddle Expansion (EXP ▲):</b> ATM Straddle <b>VWAP / 10E</b> ke upar hona chahiye tabhi option tezi se badhega.</li>\n      <li class="en"><b>15m OI Unwinding (OI • HEATMAP tab):</b> Call writers unwinding fuels CE rally; Put writers unwinding fuels PE fall. Never buy straight into an unbroken heavy OI Wall.</li>\n      <li class="hi"><b>15m OI Unwinding (OI • HEATMAP tab):</b> Call writers bhaagein toh CE fast chalega; Put writers bhaagein toh PE. Mazboot OI Wall ke bilkul saamne entry mat lein jab tak unwind na ho.</li>\n    </ul>\n  </div>\n\n  <div class="card">\n    <span class="step s-amb">STEP 3 • EXACT STRIKE &amp; ENTRY TRIGGER</span>\n    <h2 class="en">No Blind Market Orders — Trigger Entry Only</h2>\n    <h2 class="hi">Sahi Strike Aur Exact Trigger Par Entry</h2>\n    <ul>\n      <li class="en"><b>Strike Selection:</b> Always prefer <b>1-ITM</b> (shown automatically on the Desk) for clean delta and lower decay. Keep <b>9:15 FIX</b> ON to track day reference.</li>\n      <li class="hi"><b>Strike Selection:</b> Hamesha <b>1-ITM</b> strike chunein (Desk par auto dikhti hai) — isme delta achha milta hai aur decay kam hota hai.</li>\n      <li class="en"><b>Trigger 1 (1-ITM High Break):</b> Wait for the 1-ITM option LTP to break above its <b>15m High</b> (or use <b>ARM &gt; HIGH</b> in SPLIT tab to practice disciplined breakout fills).</li>\n      <li class="hi"><b>Trigger 1 (1-ITM High Break):</b> 1-ITM option ko apne <b>15m High</b> ke upar nikalne dein (ya SPLIT tab mein <b>ARM &gt; HIGH</b> se paper practice karein).</li>\n      <li class="en"><b>Trigger 2 (15m Rhythm Sync):</b> Wait for a closed 15m candle where both Spot and 1-ITM option expand together — never chase mid-candle vertical spikes.</li>\n      <li class="hi"><b>Trigger 2 (15m Rhythm Sync):</b> 15m candle close hone par jab Spot aur 1-ITM dono sync mein expand hon tab entry lein — chalti hui badi candle ke peeche mat bhaagein.</li>\n    </ul>\n  </div>\n\n  <div class="card">\n    <span class="step s-red">STEP 4 • STOP-LOSS, CTC &amp; TRAILING RULES</span>\n    <h2 class="en">Protect Capital Like an Institution</h2>\n    <h2 class="hi">SL, CTC Lock Aur Profit Trail Ke Pakke Rules</h2>\n    <ul>\n      <li class="en"><b>Fixed Hard SL:</b> Keep a strict <b>-8p to -12p</b> Stop-Loss on the 1-ITM option premium. <b>Never average down</b> a losing option.</li>\n      <li class="hi"><b>Strict Hard SL:</b> 1-ITM option premium par pakka <b>-8p se -12p</b> ka SL rakhein. Loss mein kabhi quantity average mat karein.</li>\n      <li class="en"><b>CTC Lock (+12p):</b> Once price moves <b>+12 pts</b> in profit, move your SL to <b>Cost (+2p)</b> — never let a green trade turn red.</li>\n      <li class="hi"><b>CTC Lock (+12p):</b> Jaise hi trade <b>+12 pts</b> profit mein aaye, SL ko apne buy price (<b>+2p</b>) par la dein — profit wala trade loss mein nahi jaana chahiye.</li>\n      <li class="en"><b>Partial Book &amp; Trail (+20p):</b> Book <b>50% qty</b> around +20 pts and trail remaining lots by <b>-9 pts</b> from high (or exit immediately if opposite Trap Alert triggers).</li>\n      <li class="hi"><b>Half Book &amp; Trail (+20p):</b> +20 pts par <b>50% profit book</b> karein aur baaki quantity ko high se <b>-9 pts</b> neeche trail karein (ya ulta Trap Alert aate hi exit).</li>\n      <li class="en"><b>Daily 2-SL Cap:</b> Maximum <b>2 Stop-Losses per day</b>. Hit 2 SLs? Close your broker app immediately and only observe/practice on Paper Desk.</li>\n      <li class="hi"><b>Daily 2-SL Limit:</b> Ek din mein max <b>2 SL</b>. Do SL lagte hi real trading band kar dein — revenge trading se bachein aur kal fresh mind se aayein.</li>\n    </ul>\n  </div>\n\n  <div class="card">\n    <span class="step s-pur">STEP 5 • BEST TRADING WINDOWS &amp; PRACTICE</span>\n    <h2 class="en">When to Trade &amp; When to Stay Flat</h2>\n    <h2 class="hi">Kab Trade Karein Aur Kab Screen Se Door Rahein</h2>\n    <ul>\n      <li class="en"><b>Best Sessions:</b> <b>09:30–11:30 AM</b> (opening trend &amp; IB breakouts) and <b>01:30–02:45 PM</b> (writer unwinding moves).</li>\n      <li class="hi"><b>Best Time:</b> <b>09:30–11:30 AM</b> (morning trend aur IB breakout) aur <b>01:30–02:45 PM</b> (dopahar ka unwinding move).</li>\n      <li class="en"><b>Chop Zone (Caution):</b> <b>12:00–01:15 PM</b> often traps buyers unless Straddle is clearly expanding above VWAP.</li>\n      <li class="hi"><b>Chop Zone:</b> <b>12:00–01:15 PM</b> ke beech aksar sideways decay hota hai — jab tak Straddle EXP na ho, trade avoid karein.</li>\n      <li class="en"><b>Paper Practice First:</b> Log at least <b>10–15 disciplined trades</b> on the built-in <b>Paper Desk (IN CE / IN PE / TRADES tab)</b> before risking real capital.</li>\n      <li class="hi"><b>Pehle Paper Practice:</b> Real paise lagane se pehle built-in <b>Paper Desk (IN CE / IN PE / TRADES tab)</b> par 10–15 clean trades practice karke apna discipline score check karein.</li>\n    </ul>\n  </div>\n\n  <div class="warn-box">\n    <b>Disclaimer:</b> Rudra Cockpit is strictly a market analytics, visualization, and paper-practice tool. It does not place real broker orders or provide SEBI-registered investment advice. All manual trading decisions and risk are solely your responsibility.\n  </div>\n\n  <div class="cta-bar">\n    <a href="/cloud/demo-go" class="btn go">🚀 Open Live Demo</a>\n    <a href="/connect" class="btn">🔐 Connect Broker ▾</a>\n  </div>\n</div>\n<script>\nfunction setLang(l){\n  document.body.className = (l === \'hi\') ? \'lang-hi\' : \'\';\n  document.getElementById(\'btnEn\').className = (l === \'en\') ? \'btn on\' : \'btn\';\n  document.getElementById(\'btnHi\').className = (l === \'hi\') ? \'btn on\' : \'btn\';\n  try{ localStorage.setItem(\'rudra_rules_lang\', l); }catch(e){}\n}\ntry{ const sv = localStorage.getItem(\'rudra_rules_lang\'); if(sv === \'hi\') setLang(\'hi\'); }catch(e){}\n</script></body></html>'

@app.get("/rules", response_class=HTMLResponse)
def rules_page(request: Request):
    _track_event('rules', request)
    return RULES_HTML

LIVE_BOOT_HTML = (
    "<!doctype html><html><head><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>"
    "<meta name=theme-color content=#070b13><title>Resuming Live Sahi Cockpit...</title>"
    "<style>body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#070b13;color:#e2e8f0;font-family:system-ui,sans-serif;padding:18px;text-align:center}"
    ".box{max-width:360px;background:#0f172a;border:1px solid #22c55e;border-radius:14px;padding:18px}"
    ".sp{width:30px;height:30px;border:3px solid #1e293b;border-top-color:#22c55e;border-radius:50%;margin:0 auto 12px;animation:spin .8s linear infinite}"
    "@keyframes spin{to{transform:rotate(360deg)}}</style></head><body>"
    "<div class=box><div class=sp></div><div style='font-weight:900;font-size:15px;color:#4ade80'>🟢 Resuming Your Live Sahi Session...</div>"
    "<div style='font-size:12px;color:#94a3b8;margin-top:6px'>Using today's saved token — no API key needed (5-12 sec)</div></div>"
    "<script>async function w(){for(let i=0;i<30;i++){try{const r=await fetch('/cloud/status').then(x=>x.json());if(r.ready){location.replace('/');return;}if(!r.running){location.replace('/connect?new=1');return;}}catch(e){}await new Promise(z=>setTimeout(z,1200));}location.replace('/');}w();</script></body></html>"
)

def _try_resume_live(request: Request):
    _reap_idle_workers()
    sid = request.cookies.get("rudra_sid") or ""
    if not sid:
        return None
    if sid in live_workers and _is_alive(live_workers[sid]["proc"]):
        live_workers[sid]["last_seen"] = time.time()
        resp = RedirectResponse(url="/", status_code=302)
        resp.set_cookie("rudra_mode", "live", httponly=True, samesite="lax", max_age=43200)
        return resp
    user_dir = os.path.join(SESS_ROOT, f"u_{sid}")
    tok_fp = os.path.join(user_dir, "sahi_token.json")
    if os.path.isfile(tok_fp) and _active_live_count() < MAX_LIVE_USERS:
        try:
            td = json.load(open(tok_fp, "r", encoding="utf-8"))
            today = datetime.now(IST).strftime("%Y-%m-%d")
            tok = (td.get("access_token") or td.get("token") or "").strip()
            if tok and td.get("date") == today:
                ensure_cloud_stubs()
                port = _alloc_live_port()
                log_path = os.path.join(user_dir, "cockpit.log")
                log_fh = open(log_path, "w", encoding="utf-8")
                env = os.environ.copy()
                rb = (td.get("broker") or "sahi").strip().lower()
                env["RUDRA_BROKER"] = rb
                if rb == "fyers":
                    env["FYERS_APP_ID"] = (td.get("app_id") or "").strip()
                    env["FYERS_ACCESS_TOKEN"] = tok
                    env["SAHI_ACCESS_TOKEN"] = "FYERS_BRIDGE"
                elif rb == "upstox":
                    env["UPSTOX_ACCESS_TOKEN"] = tok
                    env["SAHI_ACCESS_TOKEN"] = "UPSTOX_BRIDGE"
                else:
                    env["SAHI_ACCESS_TOKEN"] = tok
                env["RUDRA_USER_DIR"] = user_dir
                env["USE_SAHI_API"] = "1"
                env["PYTHONUNBUFFERED"] = "1"
                env["MALLOC_ARENA_MAX"] = "2"
                env["PYTHONPATH"] = BASE_DIR + (os.pathsep + env.get("PYTHONPATH", "") if env.get("PYTHONPATH") else "")
                rcmd = [sys.executable, COCKPIT_SCRIPT, "--port", str(port)] if rb == "sahi" else [sys.executable, os.path.join(BASE_DIR, "broker_boot.py"), COCKPIT_SCRIPT, "--port", str(port)]
                proc = subprocess.Popen(
                    rcmd,
                    cwd=user_dir, env=env, stdout=log_fh, stderr=subprocess.STDOUT,
                )
                live_workers[sid] = {
                    "proc": proc, "port": port, "log_fh": log_fh, "log_path": log_path,
                    "user_dir": user_dir, "last_seen": time.time(), "created": time.time(),
                }
                resp = HTMLResponse(LIVE_BOOT_HTML)
                resp.set_cookie("rudra_mode", "live", httponly=True, samesite="lax", max_age=43200)
                return resp
        except Exception:
            pass
    return None

@app.get("/connect", response_class=HTMLResponse)
def connect_page(request: Request, new: str = ""):
    if new != "1":
        res = _try_resume_live(request)
        if res is not None:
            return res
    return build_landing_html(show_connect=True)


@app.get("/cloud/home")
def cloud_home():
    resp = RedirectResponse(url="/", status_code=302)
    resp.delete_cookie("rudra_mode")
    return resp


DEMO_BOOT_HTML = (
    "<!doctype html><html><head><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>"
    "<meta name=theme-color content=#070b13><title>Opening Rudra Nifty Demo...</title>"
    "<style>body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#070b13;color:#e2e8f0;font-family:system-ui,sans-serif;padding:18px;text-align:center}"
    ".box{max-width:360px;background:#0f172a;border:1px solid #38bdf8;border-radius:14px;padding:18px}"
    ".sp{width:30px;height:30px;border:3px solid #1e293b;border-top-color:#38bdf8;border-radius:50%;margin:0 auto 12px;animation:spin .8s linear infinite}"
    "@keyframes spin{to{transform:rotate(360deg)}}</style></head><body>"
    "<div class=box><div class=sp></div><div style='font-weight:900;font-size:15px;color:#38bdf8'>🚀 Launching Live Nifty Demo...</div>"
    "<div style='font-size:12px;color:#94a3b8;margin-top:6px'>Warming charts, 15m OI &amp; Voice Guard (2-5 sec)</div></div>"
    "<script>async function w(){for(let i=0;i<30;i++){try{const r=await fetch('/cloud/demo-status').then(x=>x.json());if(r.ready){location.replace('/');return;}}catch(e){}await new Promise(z=>setTimeout(z,900));}location.replace('/');}w();</script></body></html>"
)

@app.get("/cloud/demo-go")
async def cloud_demo_go(request: Request, force: str = ""):
    if force != "1":
        res = _try_resume_live(request)
        if res is not None:
            return res
    _track_event('demo', request)
    _start_demo_worker()
    ready = False
    try:
        async with httpx.AsyncClient(timeout=1.2) as cli:
            r = await cli.get(f"http://127.0.0.1:{DEMO_PORT}/api/state")
            ready = (r.status_code == 200)
    except Exception:
        pass
    resp = RedirectResponse(url="/", status_code=302) if ready else HTMLResponse(DEMO_BOOT_HTML)
    resp.set_cookie("rudra_mode", "demo", httponly=True, samesite="lax", max_age=86400)
    return resp


@app.get("/cloud/logout")
def cloud_logout(request: Request):
    sid = request.cookies.get("rudra_sid")
    if sid and sid in live_workers:
        w = live_workers.pop(sid)
        _stop_proc(w["proc"], w.get("log_fh"))
    resp = RedirectResponse(url="/", status_code=302)
    resp.delete_cookie("rudra_mode")
    resp.delete_cookie("rudra_sid")
    return resp


@app.post("/cloud/demo")
async def cloud_demo(request: Request):
    try:
        _track_event('demo', request)
        _start_demo_worker()
        resp = JSONResponse({"ok": True})
        resp.set_cookie("rudra_mode", "demo", httponly=True, samesite="lax", max_age=86400)
        return resp
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)})


@app.get("/cloud/demo-status")
async def cloud_demo_status():
    ready = False
    if _is_alive(demo_worker["proc"]):
        demo_worker["last_seen"] = time.time()
        try:
            async with httpx.AsyncClient(timeout=1.8) as cli:
                r = await cli.get(f"http://127.0.0.1:{DEMO_PORT}/api/state")
                ready = (r.status_code == 200)
        except Exception:
            pass
    return {"running": _is_alive(demo_worker["proc"]), "ready": ready, "logs": _read_tail(demo_worker["log_path"], 15)}


@app.get("/cloud/status")
async def cloud_status(request: Request):
    _reap_idle_workers()
    sid = request.cookies.get("rudra_sid")
    w = live_workers.get(sid) if sid else None
    if not w:
        _tl = ""
        if sid:
            _lp = os.path.join(SESS_ROOT, "u_" + sid, "cockpit.log")
            if os.path.exists(_lp):
                try:
                    _tl = open(_lp, "r", encoding="utf-8", errors="ignore").read()[-2500:]
                except Exception:
                    pass
        return {"running": False, "ready": False, "logs": _tl or "No active live session."}
    running = _is_alive(w["proc"])
    ready = False
    if running:
        w["last_seen"] = time.time()
        try:
            async with httpx.AsyncClient(timeout=2.0) as cli:
                r = await cli.get(f"http://127.0.0.1:{w['port']}/api/state")
                ready = (r.status_code == 200)
        except Exception:
            pass
    return {"running": running, "ready": ready, "logs": _read_tail(w["log_path"], 25)}


@app.post("/cloud/connect")
async def cloud_connect(req: LoginReq, request: Request):
    _reap_idle_workers()
    if INVITE_PIN and req.invite_pin.strip() != INVITE_PIN:
        return JSONResponse({"ok": False, "error": "Invalid Beta Invite PIN"})

    sid = request.cookies.get("rudra_sid") or secrets.token_urlsafe(12)
    if sid not in live_workers and _active_live_count() >= MAX_LIVE_USERS:
        return JSONResponse({
            "ok": False,
            "error": f"Free beta server full ({MAX_LIVE_USERS}/{MAX_LIVE_USERS} live traders active). Try Live Demo or retry in a few minutes."
        })

    try:
        broker = (req.broker or "sahi").strip().lower()
        app_id = (req.app_id or "").strip()
        tok = (req.access_token or "").strip()

        if broker == "groww":
            return JSONResponse({"ok": False, "error": "Groww Trade API Coming Soon hai. Abhi Sahi, Fyers ya Upstox use karein."})
        elif broker == "fyers":
            if ":" in tok and not app_id:
                app_id, tok = tok.split(":", 1)
                app_id, tok = app_id.strip(), tok.strip()
            if not tok and req.fyers_auth_code.strip():
                # RUDRA_FY_AUTHCODE_FIX_V1
                from urllib.parse import parse_qs as _pqs, urlparse as _up, unquote as _unq
                raw_code = req.fyers_auth_code.strip().strip('"').strip("'")
                if "auth_code=" in raw_code:
                    qs_c = _pqs(_up(raw_code).query)
                    if qs_c.get("auth_code"):
                        raw_code = qs_c["auth_code"][0].strip()
                    else:
                        raw_code = raw_code.split("auth_code=", 1)[1].split("&", 1)[0].strip()
                raw_code = _unq(raw_code).split("&", 1)[0].split("#", 1)[0]
                raw_code = "".join(raw_code.split())
                fy_sec = (req.fyers_secret or "").strip()
                if not app_id or not fy_sec:
                    return JSONResponse({"ok": False, "error": "2-Click Fyers Login ke liye App ID aur Secret Key dono daalein"})
                app_hash = _hl.sha256(f"{app_id}:{fy_sec}".encode("utf-8")).hexdigest()
                vr = httpx.post(
                    "https://api-t1.fyers.in/api/v3/validate-authcode",
                    json={"grant_type": "authorization_code", "appIdHash": app_hash, "code": raw_code},
                    timeout=12.0,
                )
                vj = vr.json() if vr.content else {}
                if vj.get("s") != "ok" or not vj.get("access_token"):
                    _pr_fb = httpx.get("https://api-t1.fyers.in/api/v3/profile", headers={"Authorization": f"{app_id}:{raw_code}"}, timeout=8.0)
                    _pj_fb = _pr_fb.json() if _pr_fb.content else {}
                    if _pj_fb.get("s") == "ok":
                        tok = raw_code
                    else:
                        return JSONResponse({"ok": False, "error": f"Fyers auth_code failed: {vj.get('message') or vr.status_code} (Fresh Redirect URL paste karein; auth_code sirf 1 baar chalta hai)"})
                else:
                    tok = str(vj["access_token"]).strip()
            if not app_id or not tok:
                return JSONResponse({"ok": False, "error": "Fyers App ID + Secret Key + Redirect URL/auth_code (ya Daily Access Token) daalein"})
            pr = httpx.get("https://api-t1.fyers.in/api/v3/profile", headers={"Authorization": f"{app_id}:{tok}"}, timeout=10.0)
            pj = pr.json() if pr.content else {}
            if pj.get("s") != "ok":
                return JSONResponse({"ok": False, "error": f"Fyers auth failed: {pj.get('message') or pr.status_code}"})
        elif broker == "upstox":
            # RUDRA_UPX_ANALYTIC_TXT_V1
            if tok.lower().startswith("bearer "):
                tok = tok[7:].strip()
            if not tok:
                return JSONResponse({"ok": False, "error": "Upstox Analytics Token (ya Access Token) daalein"})
            import httpx as _hx
            # RUDRA_UPX_ANALYTICS_V1 (1-Year Analytics Token & Daily Token, no Static IP needed)
            pr = _hx.get(
                "https://api.upstox.com/v2/market-quote/quotes",
                params={"instrument_key": "NSE_INDEX|Nifty 50"},
                headers={"Accept": "application/json", "Authorization": f"Bearer {tok}", "User-Agent": "Mozilla/5.0"},
                timeout=10.0,
            )
            pj = pr.json() if pr.content else {}
            if pr.status_code != 200 or pj.get("status") != "success":
                return JSONResponse({"ok": False, "error": f"Upstox auth failed: {pj.get('errors') or pj.get('message') or pr.status_code}"})
        else:
            broker = "sahi"
            if not tok:
                if not req.key_id.strip() or not req.api_secret.strip() or not req.totp.strip():
                    return JSONResponse({"ok": False, "error": "Key ID, API Secret & 6-Digit TOTP (ya Access Token) daalein"})
                api = SahiAPI.from_credentials(req.key_id.strip(), req.api_secret.strip(), totp=req.totp.strip())
                tok = getattr(api, "access_token", "") or getattr(api, "_access_token", "")
                if not tok and hasattr(api, "get_access_token"):
                    tok = api.get_access_token() or ""
                if not tok:
                    return JSONResponse({"ok": False, "error": "Access token nahi mila"})

        ensure_cloud_stubs()
        if sid in live_workers:
            old_w = live_workers.pop(sid)
            _stop_proc(old_w["proc"], old_w.get("log_fh"))
            port = old_w["port"]
        else:
            port = _alloc_live_port()

        user_dir = os.path.join(SESS_ROOT, f"u_{sid}")
        os.makedirs(user_dir, exist_ok=True)
        today = datetime.now(IST).strftime("%Y-%m-%d")
        with open(os.path.join(user_dir, "sahi_token.json"), "w", encoding="utf-8") as f:
            json.dump({"broker": broker, "app_id": app_id, "access_token": tok, "token": tok, "date": today, "ts": int(time.time())}, f)

        log_path = os.path.join(user_dir, "cockpit.log")
        log_fh = open(log_path, "w", encoding="utf-8")
        env = os.environ.copy()
        env["RUDRA_BROKER"] = broker
        if broker == "fyers":
            env["FYERS_APP_ID"] = app_id
            env["FYERS_ACCESS_TOKEN"] = tok
            env["SAHI_ACCESS_TOKEN"] = "FYERS_BRIDGE"
        elif broker == "upstox":
            env["UPSTOX_ACCESS_TOKEN"] = tok
            env["SAHI_ACCESS_TOKEN"] = "UPSTOX_BRIDGE"
        else:
            env["SAHI_ACCESS_TOKEN"] = tok
        env["RUDRA_USER_DIR"] = user_dir
        env["USE_SAHI_API"] = "1"
        env["PYTHONUNBUFFERED"] = "1"
        env["MALLOC_ARENA_MAX"] = "2"
        env["PYTHONPATH"] = BASE_DIR + (os.pathsep + env.get("PYTHONPATH", "") if env.get("PYTHONPATH") else "")

        cmd = [sys.executable, COCKPIT_SCRIPT, "--port", str(port)] if broker == "sahi" else [sys.executable, os.path.join(BASE_DIR, "broker_boot.py"), COCKPIT_SCRIPT, "--port", str(port)]
        proc = subprocess.Popen(cmd, cwd=user_dir, env=env, stdout=log_fh, stderr=subprocess.STDOUT)
        live_workers[sid] = {
            "proc": proc, "port": port, "log_fh": log_fh, "log_path": log_path,
            "user_dir": user_dir, "last_seen": time.time(), "created": time.time(),
        }
        resp = JSONResponse({"ok": True})
        resp.set_cookie("rudra_sid", sid, httponly=True, samesite="lax", max_age=43200)
        _track_event('live', request)
        resp.set_cookie("rudra_mode", "live", httponly=True, samesite="lax", max_age=43200)
        return resp
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)})


def _resolve_target(request: Request):
    mode = request.cookies.get("rudra_mode") or ""
    sid = request.cookies.get("rudra_sid") or ""
    if mode == "live" and sid in live_workers and _is_alive(live_workers[sid]["proc"]):
        live_workers[sid]["last_seen"] = time.time()
        return f"http://127.0.0.1:{live_workers[sid]['port']}", "live"
    if mode == "demo":
        if not _is_alive(demo_worker["proc"]):
            _start_demo_worker()
        demo_worker["last_seen"] = time.time()
        return f"http://127.0.0.1:{DEMO_PORT}", "demo"
    return None, None



if "build_landing_html" in globals():
    _orig_build_landing_html = build_landing_html
    def build_landing_html(*args, **kwargs):
        return _rudra_inject_landing(_orig_build_landing_html(*args, **kwargs))

# RUDRA_STOCK_ADDON_HOOK_V1 (Zero-touch optional Stock VOL SYNC addon)
try:
    from stock_volsync_addon import mount_stock_addon as _mount_stock_addon
    _mount_stock_addon(app, SESS_ROOT, live_workers)
except Exception as _sae:
    print(f'[STOCK_ADDON_SKIP] {_sae}', flush=True)

@app.api_route("/{full_path:path}", methods=["GET", "POST", "PUT", "DELETE", "HEAD"])
async def proxy_all(full_path: str, request: Request):
    if request.method == "HEAD":
        return Response(status_code=200)
    _reap_idle_workers()
    target_base, active_mode = _resolve_target(request)
    if not target_base:
        if full_path in ("", "/"):
            note = "Your previous live session went idle — tap Demo or reconnect Sahi below." if request.cookies.get("rudra_mode") == "live" else ""
            _track_event('landing', request)
            return HTMLResponse(build_landing_html(show_connect=False, note=note))
        return JSONResponse({"ok": False, "error": "Not connected. Open /"}, status_code=503)

    qs = ("?" + request.url.query) if request.url.query else ""
    target = f"{target_base}/{full_path}{qs}"
    hdrs = {k: v for k, v in request.headers.items() if k.lower() not in ("host", "content-length")}

    if full_path == "stream":
        # RUDRA_ZERO_BUF_SSE_V2: unbuffered raw chunk forward + anti-proxy headers
        async def gen():
            async with httpx.AsyncClient(timeout=None) as cli:
                async with cli.stream("GET", target, headers=hdrs) as r:
                    async for chunk in r.aiter_raw():
                        if not chunk:
                            continue
                        if active_mode == "demo":
                            demo_worker["last_seen"] = time.time()
                        else:
                            sid = request.cookies.get("rudra_sid")
                            if sid in live_workers:
                                live_workers[sid]["last_seen"] = time.time()
                        yield chunk
        return StreamingResponse(
            gen(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache, no-transform",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    body = await request.body()
    r = None
    for attempt in range(3 if active_mode == "demo" and full_path in ("", "/") else 1):
        try:
            async with httpx.AsyncClient(timeout=30.0) as cli:
                r = await cli.request(request.method, target, content=body, headers=hdrs)
            break
        except httpx.RequestError:
            if attempt < 2:
                await asyncio.sleep(1.0)
                continue
            if full_path in ("", "/"):
                return HTMLResponse(build_landing_html(show_connect=(active_mode == "live"), note="Cockpit is warming up — tap again in 3 seconds."))
            return JSONResponse({"ok": False, "error": "Cockpit warming up..."}, status_code=503)

    resp_hdrs = {k: v for k, v in r.headers.items() if k.lower() not in ("content-encoding", "transfer-encoding", "content-length")}
    content = r.content
    ctype = (r.headers.get("content-type") or "").lower()
    if full_path in ("", "/") and "text/html" in ctype:
        try:
            html_s = content.decode("utf-8", errors="ignore")
            ribbon = DEMO_RIBBON if active_mode == "demo" else LIVE_RIBBON
            if "<body" in html_s:
                idx = html_s.find(">", html_s.find("<body"))
                if idx != -1:
                    html_s = html_s[:idx+1] + ribbon + html_s[idx+1:]
                    content = html_s.encode("utf-8")
        except Exception:
            pass
    # RUDRA_GZIP_API_V1: gzip non-HTML API responses (~80% Render egress cut, zero SSE/GA4 impact)
    _out_b = _rudra_inject_cockpit(full_path, content)
    if isinstance(_out_b, str):
        _out_b = _out_b.encode('utf-8')
    _ae = (request.headers.get('accept-encoding') or '').lower()
    if ('gzip' in _ae) and ('text/html' not in ctype) and ('zip' not in ctype) and (len(_out_b) >= 1024):
        _out_b = gzip.compress(_out_b, compresslevel=5)
        resp_hdrs['Content-Encoding'] = 'gzip'
        resp_hdrs['Vary'] = 'Accept-Encoding'
    return Response(content=_out_b, status_code=r.status_code, headers=resp_hdrs)
