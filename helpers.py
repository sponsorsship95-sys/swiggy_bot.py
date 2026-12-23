#!/usr/bin/env python3
"""core.helpers — Swiggy API + Firebase + canonical JSON + proxy manager."""
from __future__ import annotations
import asyncio, contextvars, base64, json, logging, os, random, re, secrets, time, urllib.parse
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
import aiohttp

_BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIREBASE_CONF_FILE = os.path.join(_BASE_DIR, "firebase_conf.json")
ADMIN_CHAT_FILE = os.path.join(_BASE_DIR, "admin_chat.txt")
USERS_FILE = os.path.join(_BASE_DIR, "bot_users.json")
STALE_FILE = os.path.join(_BASE_DIR, "stale_numbers.json")
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "6420941417").split(",") if x.strip().isdigit()}
SIGNUP_NAME = "swiggy"
SEND_CONCURRENCY = int(os.getenv("SEND_CONCURRENCY", "4"))
SEND_COOLDOWN = float(os.getenv("SEND_COOLDOWN", "0.35"))
SMS_WAIT_TIMEOUT = float(os.getenv("SMS_WAIT_TIMEOUT", "45"))
PROGRESS_EDIT_EVERY = int(os.getenv("PROGRESS_EDIT_EVERY", "6"))
ONLINE_MAX_AGE_SEC = int(os.getenv("ONLINE_MAX_AGE_SEC", "1800"))
ONLY_ONLINE = os.getenv("ONLY_ONLINE", "1") == "1"
PROXY_LIST: List[str] = [p.strip() for p in os.getenv("PROXY_LIST", "").split(",") if p.strip()]
PANEL_OTP_BASE = os.getenv("PANEL_OTP_BASE", "").strip()
PANEL_OTP_KEY = os.getenv("PANEL_OTP_KEY", "").strip()
PANEL_OTP_ENABLED = bool(PANEL_OTP_BASE and PANEL_OTP_KEY)
JSON_STORE_DIR = os.getenv("JSON_STORE_DIR", os.path.join(_BASE_DIR, "swiggy_json_store"))
JSON_READY = os.path.join(JSON_STORE_DIR, "ready")
JSON_DONE = os.path.join(JSON_STORE_DIR, "withdrawn")
DONE_LIST = os.path.join(JSON_STORE_DIR, "done_numbers.txt")
PROXIES_FILE = os.path.join(_BASE_DIR, "proxies.json")
log = logging.getLogger("swiggy.core")
DONE_PHONES: set = set()
STALE_NUMBERS: set = set()
active_sessions: Dict[str, Dict] = {}
_proxy_i = 0
_proxy_ctx = contextvars.ContextVar("swiggy_proxy", default="")
_jar_ctx = contextvars.ContextVar("swiggy_jar", default=None)
PROFILE_BASE_URL = "https://profile.swiggy.com"
DEVICE_POOL = [
    {"vendor": "GOOGLE", "hardware": "Pixel 8", "ver": "1940", "sw": "4.140.0"},
    {"vendor": "SAMSUNG", "hardware": "SM-S921B", "ver": "1942", "sw": "4.140.1"},
    {"vendor": "ONEPLUS", "hardware": "CPH2573", "ver": "1938", "sw": "4.139.0"},
]
CLONING_SIGNALS_DATA = {"appFilesDirPathInvalid": 0, "developerModeEnabled": 1, "deviceModelVmos": 0, "emulatorStatus": 0, "packageName": "in.swiggy.android", "workProfileEnabled": 0}
RANDOM_NAMES = ["Rahul Sharma","Amit Kumar","Priya Singh","Neha Patel","Vikram Rao","Ananya Gupta","Rohit Verma","Sneha Nair","Arjun Mehta","Kavya Iyer","Suresh Reddy","Pooja Joshi","Manish Yadav","Divya Pillai","Karan Malhotra"]

@dataclass
class PhoneTask:
    phone: str
    fb_url: str
    device_id: str
    since_ms: int = 0
    pending: Dict = field(default_factory=dict)
    sent_ok: bool = False
    send_error: str = ""
    session: Optional[Dict] = None
    fail_reason: str = ""
    seen_msg_ids: set = field(default_factory=set)
    retried: bool = False
    consumed_msg_id: Optional[int] = None
    was_registered: Optional[bool] = None
    claims: List[Dict] = field(default_factory=list)

# ─── STORE ───
def _ensure_store() -> None:
    os.makedirs(JSON_READY, exist_ok=True); os.makedirs(JSON_DONE, exist_ok=True)

def load_done_phones() -> set:
    _ensure_store(); phones = set()
    if os.path.exists(DONE_LIST):
        with open(DONE_LIST, encoding="utf-8") as fh:
            for line in fh:
                ph = _clean_phone(line.strip())
                if ph: phones.add(ph)
    for folder in (JSON_READY, JSON_DONE):
        if not os.path.isdir(folder): continue
        for name in os.listdir(folder):
            if not name.endswith(".txt"): continue
            ph = _clean_phone(name.split("_", 1)[0])
            if ph: phones.add(ph)
    DONE_PHONES.clear(); DONE_PHONES.update(phones)
    log.info(f"done phones {len(DONE_PHONES)}")
    return DONE_PHONES

def mark_phone_done(phone: str) -> None:
    ph = _clean_phone(phone) or str(phone)
    if not ph or ph in DONE_PHONES: return
    DONE_PHONES.add(ph); _ensure_store()
    with open(DONE_LIST, "a", encoding="utf-8") as fh: fh.write(ph + "\n")

def load_stale() -> None:
    global STALE_NUMBERS
    if os.path.isfile(STALE_FILE):
        try:
            with open(STALE_FILE, encoding="utf-8") as fh: STALE_NUMBERS = set(json.load(fh) or [])
        except Exception: STALE_NUMBERS = set()

def mark_stale(phone: str) -> None:
    ph = _clean_phone(phone) or str(phone)
    if not ph: return
    STALE_NUMBERS.add(ph)
    try:
        with open(STALE_FILE, "w", encoding="utf-8") as fh: json.dump(sorted(STALE_NUMBERS), fh)
    except Exception: pass

def store_session_txt(phone: str, body: str) -> str:
    _ensure_store()
    path = os.path.join(JSON_READY, f"{phone}_{int(time.time() * 1000)}.txt")
    with open(path, "w", encoding="utf-8") as fh: fh.write(phone + "\n" + body.strip() + "\n")
    mark_phone_done(phone); log.info(f"stored json {path}"); return path

def ready_json_files() -> List[str]:
    _ensure_store()
    return sorted(os.path.join(JSON_READY, n) for n in os.listdir(JSON_READY) if n.endswith(".txt"))

def ready_json_count() -> int: return len(ready_json_files())

def take_json_files(qty: int) -> List[str]:
    _ensure_store(); picked = ready_json_files()[:qty]; moved = []
    for src in picked:
        dest = os.path.join(JSON_DONE, os.path.basename(src))
        os.replace(src, dest); moved.append(dest)
    return moved

def wipe_store() -> Dict[str, int]:
    _ensure_store(); counts = {"numbers": 0, "ready": 0, "withdrawn": 0}
    if os.path.exists(DONE_LIST):
        try:
            with open(DONE_LIST, encoding="utf-8") as fh: counts["numbers"] = sum(1 for line in fh if line.strip())
        except Exception: pass
        try: os.remove(DONE_LIST)
        except Exception: open(DONE_LIST, "w").close()
    DONE_PHONES.clear()
    for folder, key in ((JSON_READY, "ready"), (JSON_DONE, "withdrawn")):
        if not os.path.isdir(folder): continue
        for name in os.listdir(folder):
            path = os.path.join(folder, name)
            if os.path.isfile(path):
                try: os.remove(path); counts[key] += 1
                except Exception: pass
    active_sessions.clear(); log.info(f"store wiped {counts}"); return counts

# ─── FIREBASE URL ───
_FB_REGIONS = ("us-central1","us-east1","us-east4","us-west1","us-west2","europe-west1","europe-west2","europe-west3","europe-west6","asia-southeast1","asia-southeast2","asia-northeast1","asia-northeast2","asia-south1","asia-east1","asia-east2","australia-southeast1","southamerica-east1")
_FB_HOST_SUFFIXES = (".firebaseio.com", ".firebasedatabase.app")

def parse_panel_link(link: str) -> Optional[str]:
    if not link: return None
    link = re.sub(r'^\d+\.?\s*', '', link.strip())
    if link.startswith("https://") and ("firebaseio.com" in link or "firebasedatabase.app" in link):
        return link if link.endswith("/") else link + "/"
    if "firebaseio.com" in link or "firebasedatabase.app" in link:
        if not link.startswith("http"): link = "https://" + link
        return link if link.endswith("/") else link + "/"
    try:
        parsed = urllib.parse.urlparse(link); qs = urllib.parse.parse_qs(parsed.query)
        if "s" not in qs: return None
        s_param = qs["s"][0] + "=" * ((4 - len(qs["s"][0]) % 4) % 4)
        decoded = base64.b64decode(s_param).decode("utf-8")
        if "|||" in decoded: decoded = decoded.split("|||")[0]
        if not decoded.startswith("http"): decoded = "https://" + decoded
        return decoded if decoded.endswith("/") else decoded + "/"
    except Exception: return None

def _normalize_fb_url(url: str) -> str:
    url = (url or "").strip().strip("`").strip('"').strip("'")
    if not url: raise ValueError("empty URL")
    if "?s=" in url or "&s=" in url:
        decoded = parse_panel_link(url)
        if decoded: return _normalize_fb_url(decoded)
    if re.fullmatch(r"[a-z0-9][a-z0-9-]*", url, re.I):
        low = url.lower()
        for region in _FB_REGIONS:
            if low.endswith(f"-{region}"): return f"https://{url}.firebasedatabase.app"
        return f"https://{url}-default-rtdb.firebaseio.com"
    if not url.startswith(("http://", "https://")):
        if "firebaseio" in url or "firebasedatabase" in url: url = "https://" + url.lstrip("/")
        else: raise ValueError(f"not a Firebase URL: {url[:60]}")
    p = urllib.parse.urlparse(url); host = (p.netloc or "").lower().strip("/")
    if not host: raise ValueError(f"invalid URL: {url[:60]}")
    if host.endswith(".firebaseio"): host = host + ".com"
    if not any(host.endswith(s) for s in _FB_HOST_SUFFIXES): raise ValueError(f"not a Firebase URL: {host[:60]}")
    return f"https://{host}"

def extract_urls_from_text(text: str) -> List[str]:
    urls = []
    for pat in [r'https?://[a-zA-Z0-9\.\-]+\.(?:firebaseio\.com|firebasedatabase\.app)(?:/[^\s]*)?', r'[a-zA-Z0-9\.\-]+\.(?:firebaseio\.com|firebasedatabase\.app)(?:/[^\s]*)?', r'https?://[^\s]+\?s=[A-Za-z0-9+/=%]+']:
        for m in re.findall(pat, text):
            u = m.strip().rstrip('.,;:!?)$\'"')
            if not u.startswith('http'): u = 'https://' + u
            if not u.endswith('/'): u += '/'
            urls.append(u)
    return list(dict.fromkeys(urls))

def _collect_panels_from_text(text: str) -> List[str]:
    out: List[str] = []
    for raw in text.splitlines():
        raw = raw.strip()
        if not raw: continue
        extracted = extract_urls_from_text(raw)
        if extracted:
            for e in extracted:
                p = parse_panel_link(e) or e
                if p: out.append(p)
            continue
        u = parse_panel_link(raw)
        if u: out.append(u)
    return list(dict.fromkeys(out))

# ─── HELPERS ───
def _random_device_id() -> str: return secrets.token_hex(8)

def _random_email(name: str = "") -> str:
    slug = re.sub(r"[^a-z]", "", (name or "user").lower())[:10] or "swiggyuser"
    return f"{slug}{random.randint(10000, 99999)}@gmail.com"

def _decode_token_payload(jwt_str: str) -> Dict[str, Any]:
    try:
        chunks = str(jwt_str or "").strip().split(".")
        if len(chunks) < 2: return {}
        pad = chunks[1] + "=" * (4 - len(chunks[1]) % 4)
        return json.loads(base64.urlsafe_b64decode(pad.encode("utf-8")).decode("utf-8", errors="ignore"))
    except Exception: return {}

def _fetch_user_id_from_jwt(jwt_str: str) -> Optional[str]:
    if not jwt_str: return None
    payload = _decode_token_payload(jwt_str); uid = payload.get("user_id")
    if uid is not None and str(uid).strip() not in ("", "0", "None", "null"): return str(uid).strip()
    for k in ("customerId","customer_id","userId","sub","uid","id"):
        val = payload.get(k)
        if val is not None and str(val).strip() not in ("", "0", "None", "null"): return str(val).strip()
    return None

def _clean_phone(s: Any) -> Optional[str]:
    if s is None: return None
    num = re.sub(r"[^\d]", "", str(s).split('-')[0].split('|')[0])
    if len(num) == 12 and num.startswith("91"): num = num[2:]
    elif len(num) == 11 and num.startswith("0"): num = num[1:]
    if len(num) == 10 and num[0] in "6789": return num
    return None

def _short(fb_url: str) -> str:
    try: return fb_url.split("//", 1)[1].split(".", 1)[0]
    except Exception: return fb_url[:20]

def _extract_ts_ms(value: Any) -> int:
    if value is None or value == "" or isinstance(value, bool): return 0
    if isinstance(value, (int, float)):
        v = int(value); return v * 1000 if 0 < v < 10_000_000_000 else v
    try:
        v = int(float(str(value).strip())); return v * 1000 if 0 < v < 10_000_000_000 else v
    except (ValueError, TypeError): pass
    try: return int(datetime.fromisoformat(str(value).strip().replace("Z", "+00:00")).timestamp() * 1000)
    except Exception: return 0

def _check_online(info: Dict) -> Optional[bool]:
    if not isinstance(info, dict): return None
    now_ms = int(time.time() * 1000); cutoff = now_ms - ONLINE_MAX_AGE_SEC * 1000
    for key in ("lastSeen","last_seen","lastSeenAt","lastActive","last_active","lastOnline","last_online","updatedAt","updated_at","lastPing","last_ping","lastupdate"):
        if key in info:
            ts = _extract_ts_ms(info[key])
            if ts > 0: return ts >= cutoff
    for key in ("status","Status","online","Online","is_online","isOnline"):
        if key in info:
            v = info[key]
            if isinstance(v, bool): return v
            if isinstance(v, (int, float)): return bool(v)
            if isinstance(v, str):
                low = v.lower().strip()
                if low in ("true","online","1","yes","active"): return True
                if low in ("false","offline","0","no","inactive"): return False
    for nest in ("Info","info","deviceInfo","DeviceInfo","meta","Meta","device"):
        sub = info.get(nest)
        if isinstance(sub, dict):
            r = _check_online(sub)
            if r is not None: return r
    return None

def _is_online(info: Dict) -> bool:
    r = _check_online(info); return True if r is None else r

def _build_dynamic_headers(device_id: Optional[str] = None) -> Dict[str, str]:
    chosen = secrets.choice(DEVICE_POOL); rand_uuid = str(device_id or secrets.token_hex(8))
    return {"user-agent": "Swiggy-Android", "content-type": "application/json; charset=utf-8", "accept": "application/json; charset=utf-8", "version-code": chosen["ver"], "app-version": chosen["sw"], "manufacturer": chosen["vendor"], "model-name": chosen["hardware"], "swuid": rand_uuid, "deviceid": rand_uuid}

# ─── CANONICAL JSON ───
CANONICAL_KEYS = ("customerId", "deviceId", "mobile", "sid", "tid", "token")

def canonical_session(session: Dict) -> Dict[str, str]:
    if not isinstance(session, dict): session = {}
    tid = str(session.get("tid") or session.get("token") or "")
    token = str(session.get("token") or session.get("tid") or "")
    cid = (session.get("customerId") or session.get("userid") or session.get("user_id") or session.get("customer_id") or _fetch_user_id_from_jwt(tid) or "")
    cid_s = str(cid).strip()
    if cid_s in ("0", "None", "null"): cid_s = ""
    return {"customerId": cid_s, "deviceId": str(session.get("deviceId") or session.get("device_id") or "").strip(), "mobile": str(session.get("mobile") or session.get("phone") or "").strip(), "sid": str(session.get("sid") or "").strip(), "tid": tid, "token": token}

def session_json_text(session: Dict) -> str:
    return json.dumps(canonical_session(session), indent=4, ensure_ascii=False)

# ─── PROXY ───
def _sticky_proxy(phone: str) -> Optional[str]:
    if not PROXY_LIST: return None
    raw = PROXY_LIST[0].strip()
    if raw.startswith("https://"): raw = "http://" + raw[len("https://"):]
    m = re.match(r"(https?://)([^:@/]+)(:)([^@]+)@(.+)$", raw)
    if not m: return raw
    scheme, user, colon, pw, host = m.groups()
    host_only, _, port_str = host.partition(":")
    try: port_int = int(port_str) if port_str else 0
    except ValueError: port_int = 0
    if not (10000 <= port_int <= 19999): return raw
    digits = re.sub(r"\D", "", str(phone)) or "10000"
    port = 10000 + (int(digits) % 10000); sid = digits[:12] or "1"
    base_user = user.split(";sessid.")[0]
    return f"{scheme}{base_user};sessid.{sid}{colon}{pw}@{host_only}:{port}"

def _next_proxy() -> Optional[str]:
    global _proxy_i
    pinned = _proxy_ctx.get()
    if pinned: return pinned
    if not PROXY_LIST: return None
    p = PROXY_LIST[_proxy_i % len(PROXY_LIST)]; _proxy_i += 1
    if p.startswith("https://"): p = "http://" + p[len("https://"):]
    return p

def _normalize_proxy(line: str) -> Optional[str]:
    line = (line or "").strip().strip("`").strip('"').strip("'")
    if not line: return None
    low = line.lower()
    for scheme in ("https://", "http://", "socks5://", "socks4://"):
        if low.startswith(scheme):
            real = scheme[:-3]
            if real == "https": real = "http"
            return f"{real}://{line[len(scheme):]}"
    parts = line.split(":")
    if len(parts) == 4 and parts[1].isdigit():
        h, p, u, pw = parts; return f"http://{u}:{pw}@{h}:{p}"
    if "@" in line: return f"http://{line}"
    if len(parts) == 2 and parts[1].isdigit(): return f"http://{line}"
    return None

def _save_proxy_file(items: List[str]) -> None:
    try:
        with open(PROXIES_FILE, "w") as f: json.dump({"proxies": list(items)}, f, indent=2)
    except Exception as e: log.warning(f"save proxies: {e}")

def load_proxies_into_memory() -> List[str]:
    items: List[str] = []; file_loaded = False
    if os.path.isfile(PROXIES_FILE):
        try:
            with open(PROXIES_FILE) as f: data = json.load(f)
            if isinstance(data, list): items.extend(str(x) for x in data if x); file_loaded = True
            elif isinstance(data, dict) and "proxies" in data: items.extend(str(x) for x in data["proxies"] if x); file_loaded = True
        except Exception: pass
    if not file_loaded:
        env_raw = os.getenv("PROXY_LIST", "").strip()
        if env_raw: items.extend(p.strip() for p in env_raw.split(",") if p.strip())
    seen = set(); merged: List[str] = []
    for item in items:
        n = _normalize_proxy(item)
        if n and n not in seen: seen.add(n); merged.append(n)
    PROXY_LIST.clear(); PROXY_LIST.extend(merged)
    log.info(f"loaded {len(PROXY_LIST)} proxies"); return PROXY_LIST

def proxy_add(line: str) -> Tuple[bool, str]:
    n = _normalize_proxy(line)
    if not n: return False, f"invalid proxy format: {line[:60]}"
    if n in PROXY_LIST: return False, "already exists"
    PROXY_LIST.append(n); _save_proxy_file(PROXY_LIST); return True, n

def proxy_remove(idx: int) -> Tuple[bool, str]:
    if not (0 <= idx < len(PROXY_LIST)): return False, "invalid index"
    removed = PROXY_LIST.pop(idx); _save_proxy_file(PROXY_LIST); return True, removed

def proxy_clear() -> None:
    PROXY_LIST.clear(); _save_proxy_file(PROXY_LIST)

def proxy_list() -> List[str]: return list(PROXY_LIST)

def mask_proxy(p: str) -> str:
    try:
        if "@" in p:
            scheme, rest = p.split("://", 1); auth, hostport = rest.rsplit("@", 1)
            if ":" in auth:
                user, _pw = auth.split(":", 1); return f"{scheme}://{user}:***@{hostport}"
    except Exception: pass
    return p

# ─── HTTP ───
async def _http_json(method, url, *, headers=None, params=None, json_body=None, timeout=20, use_proxy=True) -> Tuple[int, Dict]:
    last_status, last_data = 0, {}
    attempts = 2 if _proxy_ctx.get() else (max(3, min(5, len(PROXY_LIST) or 1)) if use_proxy and PROXY_LIST else 2)
    for attempt in range(attempts):
        proxy = _next_proxy() if use_proxy else None
        try:
            jar = _jar_ctx.get()
            if jar is None: jar = aiohttp.CookieJar(unsafe=True); _jar_ctx.set(jar)
            async with aiohttp.ClientSession(cookie_jar=jar, connector=aiohttp.TCPConnector(ssl=False, limit=20), trust_env=False) as http:
                kw = dict(headers=headers or {}, params=params, json=json_body, timeout=aiohttp.ClientTimeout(total=min(timeout, 18), sock_connect=8, sock_read=12))
                if proxy: kw["proxy"] = proxy
                async with http.request(method, url, **kw) as resp:
                    raw = await resp.read()
                    try: data = json.loads(raw.decode("utf-8", errors="ignore")) if raw else {}
                    except Exception: data = {}
                    if not isinstance(data, dict): data = {"_raw": str(data)[:200]}
                    ht = resp.headers.get("token") or resp.headers.get("Token") or resp.headers.get("x-swiggy-auth") or ""
                    if not ht:
                        for _hk, hv in resp.headers.items():
                            if isinstance(hv, str) and "eyJ" in hv: ht = hv[hv.find("eyJ"):].split(";")[0].strip(); break
                    if ht: data["_hdr_token"] = ht
                    if resp.headers.get("tid") or resp.headers.get("Tid"): data["_hdr_tid"] = resp.headers.get("tid") or resp.headers.get("Tid")
                    if resp.headers.get("sid") or resp.headers.get("Sid"): data["_hdr_sid"] = resp.headers.get("sid") or resp.headers.get("Sid")
                    if resp.status in (403, 429, 502, 503, 520, 521, 522, 524) and attempt + 1 < attempts and not _proxy_ctx.get():
                        await asyncio.sleep(0.6 + 0.3 * attempt); continue
                    return resp.status, data
        except Exception as e:
            log.debug(f"http {method} {url} proxy={proxy}: {type(e).__name__}: {e}")
            last_status, last_data = 0, {"error": str(e)}
            await asyncio.sleep(0.4 + 0.2 * attempt)
    return last_status, last_data

async def _http_raw(method, url, *, headers=None, params=None, json_body=None, timeout=30, use_proxy=True) -> Tuple[int, Any]:
    last_status, last_data = 0, None
    attempts = max(3, min(6, len(PROXY_LIST) or 1)) if use_proxy and PROXY_LIST else 2
    for attempt in range(attempts):
        proxy = _next_proxy() if use_proxy else None
        try:
            async with aiohttp.ClientSession(cookie_jar=aiohttp.CookieJar(unsafe=True), connector=aiohttp.TCPConnector(ssl=False, limit=20), trust_env=False) as http:
                kw = dict(headers=headers or {"User-Agent": "Mozilla/5.0"}, params=params, json=json_body, timeout=aiohttp.ClientTimeout(total=min(timeout, 18), sock_connect=8, sock_read=12))
                if proxy: kw["proxy"] = proxy
                async with http.request(method, url, **kw) as resp:
                    if resp.status == 423: return 423, None
                    raw = await resp.read()
                    try: data = json.loads(raw.decode("utf-8", errors="ignore")) if raw else None
                    except Exception: data = None
                    if resp.status in (403, 429, 502, 503) and attempt + 1 < attempts:
                        await asyncio.sleep(0.5); continue
                    return resp.status, data
        except Exception as e:
            log.debug(f"http_raw {method} {url}: {e}")
            await asyncio.sleep(0.3)
    return last_status, last_data

# ─── FIREBASE READ ───
async def fb_get_client_payload(fb_url: str, path: str) -> Any:
    status, data = await _http_raw("GET", f"{fb_url.rstrip('/')}/{path}", timeout=15)
    if status != 200: return None
    return data

async def fetch_clients(fb_url: str, online_only: Optional[bool] = None) -> List[Dict]:
    if online_only is None: online_only = ONLY_ONLINE
    data = await fb_get_client_payload(fb_url, "clients.json")
    if not isinstance(data, dict): return []
    out: List[Dict] = []; total = 0; online_count = 0; skipped = 0
    for cid, info in data.items():
        if not isinstance(info, dict): continue
        total += 1; is_on = _is_online(info)
        if is_on: online_count += 1
        if online_only and not is_on: skipped += 1; continue
        out.append({"id": cid, "name": info.get("modelName") or info.get("model") or cid, "phone": info.get("mobNo") or info.get("mobile") or None, "online": is_on})
    short = fb_url.split("//")[-1][:30]
    log.info(f"fetch_clients {short} total={total} online={online_count} kept={len(out)} skipped={skipped} (online_only={online_only})")
    return out

async def fetch_phone_from_messages(fb_url: str, client_id: str) -> Optional[str]:
    base = fb_url.rstrip("/")
    paths = [f"{base}/messages/{client_id}.json?orderBy=\"$key\"&limitToLast=10", f"{base}/All_User/Sms/{client_id}.json", f"{base}/All_Users/Sms/{client_id}.json", f"{base}/user_sms/{client_id}.json"]
    text_fields = ("body", "message", "text", "sms", "msg", "content")
    pats = [re.compile(r"\b(?:\+91|91|0)?([6-9]\d{9})\b"), re.compile(r"\b(?:phone|mobile|number)[\s:]*([6-9]\d{9})\b", re.IGNORECASE)]
    for url in paths:
        status, data = await _http_raw("GET", url, timeout=10)
        if status != 200 or not isinstance(data, dict): continue
        for mid in sorted(data.keys(), reverse=True):
            msg = data[mid]
            if not isinstance(msg, dict): continue
            text = ""
            for f in text_fields:
                v = msg.get(f)
                if v: text = str(v); break
            if not text: continue
            for pat in pats:
                m = pat.search(text)
                if m:
                    num = re.sub(r"\D", "", m.group(1) or m.group(0))
                    if len(num) == 12 and num.startswith("91"): num = num[2:]
                    if len(num) == 10 and num[0] in "6789": return num
    return None

OTP_KEYWORDS = ["swiggy", "otp", "code", "verification", "login"]
OTP_PATTERNS = [re.compile(r"Use OTP (\d{6}) to log into your Swiggy account", re.IGNORECASE), re.compile(r"(\d{6})\s+is your Swiggy", re.IGNORECASE), re.compile(r"Swiggy.*?OTP.*?(\d{6})", re.IGNORECASE), re.compile(r"login code[:\s]*(\d{6})", re.IGNORECASE), re.compile(r"verification code[:\s]*(\d{6})", re.IGNORECASE), re.compile(r"(?<!\d)(\d{6})(?!\d)")]

async def fetch_otp_from_firebase(fb_url: str, client_id: str, trigger_ms: int, timeout: float = SMS_WAIT_TIMEOUT, exclude: Optional[set] = None) -> Optional[str]:
    exclude = exclude or set(); start = time.time(); floor = int(trigger_ms) - 5000
    base = fb_url.rstrip("/")
    paths = [f"{base}/messages/{client_id}.json", f"{base}/All_User/Sms/{client_id}.json", f"{base}/All_Users/Sms/{client_id}.json", f"{base}/user_sms/{client_id}.json", f"{base}/sms/{client_id}.json", f"{base}/Sms/{client_id}.json"]
    text_fields = ("body", "message", "text", "sms", "msg", "content", "message_body", "Message", "Body", "Text", "SMS")
    while time.time() - start < timeout:
        for url in paths:
            status, data = await _http_raw("GET", url, timeout=8)
            if status != 200 or not isinstance(data, dict) or not data: continue
            for mid in sorted(data.keys(), reverse=True):
                msg = data[mid]
                if not isinstance(msg, dict): continue
                try:
                    if int(mid) < floor: continue
                except (ValueError, TypeError): pass
                text = ""
                for f in text_fields:
                    v = msg.get(f)
                    if v: text = str(v); break
                if not text: continue
                if not any(kw in text.lower() for kw in OTP_KEYWORDS): continue
                for pat in OTP_PATTERNS:
                    m = pat.search(text)
                    if m:
                        otp = m.group(1) if m.groups() else m.group(0)
                        otp = re.sub(r"\D", "", otp)
                        if len(otp) == 6 and otp not in exclude:
                            log.info(f"OTP {otp} found via {url.split('/')[-1]} mid={mid}")
                            return otp
        await asyncio.sleep(0.5)
    log.warning(f"OTP not found for {client_id} — tried {len(paths)} paths in {int(timeout)}s")
    return None

# ─── SWIGGY AUTH ───
async def request_otp(phone: str) -> Dict:
    dev_id = secrets.token_hex(8); headers = _build_dynamic_headers(dev_id)
    status, data = await _http_json("GET", f"{PROFILE_BASE_URL}/api/v3/app/sms_otp", headers=headers, params={"mobile": phone}, timeout=15)
    if status == 200 and data.get("statusCode") == 0:
        tid = data.get("tid"); sid = data.get("sid")
        if not sid and tid: sid = _decode_token_payload(tid).get("sid")
        return {"ok": True, "tid": tid, "sid": sid, "deviceId": str(data.get("deviceId") or dev_id), "phone": phone, "headers": headers}
    return {"ok": False, "msg": data.get("statusMessage") or data.get("error") or f"HTTP {status}"}

async def complete_signup_if_needed(session: Dict, pending: Dict, phone: str, name: Optional[str] = None) -> None:
    nm = name or SIGNUP_NAME; email = _random_email(nm)
    dev_id = str(session.get("deviceId") or pending.get("deviceId") or secrets.token_hex(8))
    headers = dict(pending.get("headers") or _build_dynamic_headers(dev_id))
    headers["swuid"] = dev_id; headers["deviceid"] = dev_id
    if session.get("tid"): headers["tid"] = str(session["tid"])
    if session.get("sid"): headers["sid"] = str(session["sid"])
    if session.get("token"): headers["token"] = str(session["token"])
    for url, payload in [(f"{PROFILE_BASE_URL}/api/v2/user/finish_signup", {"name": nm, "email": email, "mobile": phone, "referral_code": "", "cloningSignalsData": CLONING_SIGNALS_DATA}), (f"{PROFILE_BASE_URL}/api/v3/app/register", {"name": nm, "email": email, "mobile": phone, "referral_code": "", "cloningSignalsData": CLONING_SIGNALS_DATA})]:
        status, data = await _http_json("POST", url, headers=headers, json_body=payload, timeout=15)
        if not isinstance(data, dict): continue
        inner = data.get("data") if isinstance(data.get("data"), dict) else {}
        for key in ("token", "tid", "sid"):
            if inner.get(key): session[key] = inner[key]
            elif data.get(key): session[key] = data[key]
        if data.get("_hdr_tid") and not inner.get("tid"): session["tid"] = data["_hdr_tid"]
        if data.get("_hdr_token") and not inner.get("token"): session["token"] = data["_hdr_token"]
        if data.get("_hdr_sid") and not inner.get("sid"): session["sid"] = data["_hdr_sid"]
        uid = (_fetch_user_id_from_jwt(str(session.get("tid") or "")) or _fetch_user_id_from_jwt(str(session.get("token") or "")) or inner.get("customer_id") or inner.get("customerId") or inner.get("user_id") or data.get("customer_id"))
        if uid and str(uid).strip() not in ("", "0", "None", "null"):
            uid_s = str(uid).strip(); session["userid"] = uid_s; session["customerId"] = uid_s
            if not session.get("sid") and session.get("tid"): session["sid"] = _decode_token_payload(session["tid"]).get("sid") or session.get("sid")
            log.info(f"signup completed {phone} → userid={uid_s}"); return

async def verify_otp(pending: Dict, otp: str, *, name: Optional[str] = None) -> Dict:
    phone_num = str(pending.get("phone") or ""); dev_id = str(pending.get("deviceId") or secrets.token_hex(8))
    headers = dict(pending.get("headers") or _build_dynamic_headers(dev_id))
    if pending.get("tid"): headers["tid"] = pending["tid"]
    if pending.get("sid"): headers["sid"] = str(pending["sid"])
    headers["swuid"] = dev_id; headers["deviceid"] = dev_id
    payload = {"cloningSignalsData": CLONING_SIGNALS_DATA, "otp": str(otp)}
    status, data = await _http_json("POST", f"{PROFILE_BASE_URL}/api/v3/app/login/verify", headers=headers, params={"otp_source": "Sms-manual"}, json_body=payload, timeout=15)
    if not isinstance(data, dict): data = {}
    if status != 200 or data.get("statusCode") != 0:
        return {"ok": False, "msg": data.get("statusMessage", f"Verification failed (HTTP {status})"), "raw": data}
    session: Dict[str, Any] = {}; inner = data.get("data") if isinstance(data.get("data"), dict) else {}
    for key in ("token", "tid", "sid"):
        if inner.get(key): session[key] = inner[key]
        elif data.get(key): session[key] = data[key]
    if not session.get("tid") and data.get("_hdr_tid"): session["tid"] = data["_hdr_tid"]
    if not session.get("token") and data.get("_hdr_token"): session["token"] = data["_hdr_token"]
    if not session.get("sid"): session["sid"] = data.get("_hdr_sid") or _decode_token_payload(str(session.get("tid") or "")).get("sid") or pending.get("sid") or ""
    session["deviceId"] = str(data.get("deviceId") or inner.get("deviceId") or dev_id)
    session["mobile"] = phone_num; session["phone"] = phone_num
    uid = (_fetch_user_id_from_jwt(str(session.get("tid") or "")) or _fetch_user_id_from_jwt(str(session.get("token") or "")) or inner.get("customer_id") or inner.get("customerId") or inner.get("user_id"))
    if uid and str(uid).strip() not in ("", "0", "None", "null"):
        uid_s = str(uid).strip(); session["userid"] = uid_s; session["customerId"] = uid_s
    else:
        await complete_signup_if_needed(session, pending, phone_num, name=name)
        uid2 = (session.get("userid") or _fetch_user_id_from_jwt(str(session.get("tid") or "")) or _fetch_user_id_from_jwt(str(session.get("token") or "")))
        if uid2 and str(uid2).strip() not in ("", "0", "None", "null"):
            uid_s = str(uid2).strip(); session["userid"] = uid_s; session["customerId"] = uid_s
    if not session.get("token") and session.get("tid"): session["token"] = session["tid"]
    log.info(f"verify_otp {phone_num} -> userid={session.get('userid')} token={bool(session.get('token'))}")
    return {"ok": True, "session": session, "raw": data}

def _auth_headers(session: Dict) -> Dict[str, str]:
    device = str(session.get("deviceId") or _random_device_id())
    access = str(session.get("token") or ""); tid = str(session.get("tid") or ""); sid = str(session.get("sid") or "")
    h = _build_dynamic_headers(device)
    if access: h["x-swiggy-auth"] = access; h["token"] = access
    elif tid: h["token"] = tid
    if tid: h["Tid"] = tid; h["tid"] = tid
    if sid: h["sid"] = sid
    cid = str(session.get("customerId") or session.get("userid") or "")
    if cid and cid != "0": h["customerId"] = cid; h["userId"] = cid
    return h

DELETE_STATUS = {0: "ok", 9: "otp_limit_exceeded", 23: "user_eligible_for_archive", 24: "user_not_found", 25: "cancellation_charges_present", 26: "active_order_present", 28: "archive_otp_initiated", 29: "invalid_otp", 30: "archive_failed", 31: "logout_failed", 32: "validating_exception", 33: "archive_success", 34: "swiggy_pay_balance_present", 999: "session_invalid"}

def _sc(data: Dict) -> int:
    try: return int(data.get("statusCode")) if data.get("statusCode") is not None else -1
    except Exception: return -1

def _merge_session_tokens(session: Dict, data: Dict) -> None:
    if not isinstance(data, dict): return
    inner = data.get("data") if isinstance(data.get("data"), dict) else {}
    for src in (data, inner):
        for k in ("token", "tid", "sid"):
            if src.get(k): session[k] = src[k]
        for k in ("deviceId", "device_id"):
            if src.get(k): session["deviceId"] = str(src[k])
    uid = _fetch_user_id_from_jwt(str(session.get("tid") or ""))
    if uid: session["userid"] = uid; session["customerId"] = uid

async def request_delete_otp(session: Dict) -> Dict:
    if not session.get("token") and not session.get("tid"): return {"ok": False, "msg": "No session token — login first"}
    url = f"{PROFILE_BASE_URL}/api/v1/delete/user_check"; h = _auth_headers(session)
    status, data = await _http_json("GET", url, headers=h, timeout=22)
    if not isinstance(data, dict): data = {}
    sc = _sc(data); msg = data.get("statusMessage") or data.get("statusTitle") or f"HTTP {status}"
    _merge_session_tokens(session, data)
    if status == 200 and sc == 28: return {"ok": True, "statusCode": 28, "msg": msg, "data": data}
    if sc == 999: return {"ok": False, "statusCode": 999, "msg": "session_invalid", "data": data}
    if sc in (25, 26, 34): return {"ok": False, "blocked": True, "statusCode": sc, "msg": f"{DELETE_STATUS.get(sc, msg)} — {msg}", "data": data}
    if sc == 24: return {"ok": False, "statusCode": 24, "msg": "user_not_found (not registered)", "data": data}
    if sc == 9: return {"ok": False, "blocked": True, "statusCode": 9, "msg": f"otp_limit_exceeded — {msg}", "data": data}
    return {"ok": False, "statusCode": sc, "msg": f"user_check_fail: sc={sc} {msg}", "data": data}

async def confirm_delete(session: Dict, otp: str) -> Dict:
    otp = re.sub(r"\D", "", str(otp or ""))
    if not (4 <= len(otp) <= 8): return {"ok": False, "msg": "Invalid OTP format"}
    url = f"{PROFILE_BASE_URL}/api/v1/delete/user"; h = _auth_headers(session)
    status, data = await _http_json("POST", url, headers=h, json_body={"otp": otp}, timeout=22)
    if not isinstance(data, dict): data = {}
    sc = _sc(data); msg = data.get("statusMessage") or data.get("statusTitle") or f"HTTP {status}"
    _merge_session_tokens(session, data)
    if status == 200 and sc == 33: return {"ok": True, "statusCode": 33, "msg": "archive_success", "data": data}
    if sc == 29: return {"ok": False, "statusCode": 29, "msg": "invalid_otp", "data": data}
    if sc == 999: return {"ok": False, "statusCode": 999, "msg": "session_invalid", "data": data}
    if sc in (25, 26, 34): return {"ok": False, "blocked": True, "statusCode": sc, "msg": f"blocked: {DELETE_STATUS.get(sc, msg)}", "data": data}
    return {"ok": False, "statusCode": sc, "msg": f"delete_fail: sc={sc} {msg}", "data": data}

async def signup_account(phone: str, name: str, session: Dict) -> Dict:
    url = f"{PROFILE_BASE_URL}/api/v3/app/signup"; h = _auth_headers(session); h["x-network-quality"] = "MODERATE"
    payload = {"cloningSignalsData": CLONING_SIGNALS_DATA, "signUp": {"mobile": phone, "name": name}}
    status, data = await _http_json("POST", url, headers=h, json_body=payload, timeout=20)
    if status != 200: return {"ok": False, "msg": f"HTTP {status}"}
    sc = _sc(data) if isinstance(data, dict) else -1
    msg = str((data or {}).get("statusMessage", "")).lower()
    if sc == 0:
        inner = data.get("data") or {}
        if isinstance(inner, dict):
            for k in ("token", "tid", "sid"):
                if inner.get(k): session[k] = inner[k]
        _merge_session_tokens(session, data)
        return {"ok": True, "raw": data}
    if sc == 3 or "already exist" in msg: return {"ok": False, "msg": "ALREADY_EXIST", "raw": data}
    return {"ok": False, "msg": str(data)[:120], "raw": data}

def _ensure_token(session: Dict) -> Dict:
    if not str(session.get("token") or "").strip() and session.get("tid"): session["token"] = session["tid"]
    if not str(session.get("tid") or "").strip() and session.get("token"): session["tid"] = session["token"]
    if not str(session.get("sid") or "").strip() and session.get("tid"):
        sid_jwt = _decode_token_payload(str(session.get("tid") or "")).get("sid")
        if sid_jwt: session["sid"] = str(sid_jwt)
    uid = (session.get("userid") or session.get("customerId") or _fetch_user_id_from_jwt(str(session.get("tid") or "")) or _fetch_user_id_from_jwt(str(session.get("token") or "")))
    if uid and str(uid).strip() not in ("", "0", "None", "null"):
        session["userid"] = str(uid).strip(); session["customerId"] = str(uid).strip()
    return session