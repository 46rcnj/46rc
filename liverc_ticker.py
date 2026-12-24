#!/usr/bin/env python3
"""
LiveRC Race Ticker  v2.0
========================
Connects to LiveRC/LiveTime (Socket.IO v0.9) and serves a live JSON feed
at http://localhost:8080/data for the OBS browser source ticker.html.

INSTALL:  pip install websocket-client requests
RUN:      python liverc_ticker.py
OBS:      Add Browser Source → URL: http://localhost:8080
"""

import json, re, time, threading, requests
import os, sys
import websocket
from datetime import datetime
from http.server import HTTPServer, BaseHTTPRequestHandler
from socketserver import ThreadingMixIn

class ThreadedHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        # Suppress harmless broken-pipe / connection-reset errors from browsers
        # closing the connection before the response is fully sent (e.g. on refresh).
        import sys
        exc = sys.exc_info()[1]
        if isinstance(exc, (BrokenPipeError, ConnectionResetError)):
            return
        super().handle_error(request, client_address)

# ── CONFIG ────────────────────────────────────────────────────────────────────
TRACK_SUBDOMAIN = "lcrc"
TRACK_ID        = "t5057"
USER_TYPE       = "scoring"

SOCKET_HOST = "livedata.liveracemedia.com"
ORIGIN      = f"https://{TRACK_SUBDOMAIN}.liverc.com"
REFERER     = f"https://{TRACK_SUBDOMAIN}.liverc.com/live/scoring/"

HTTP_PORT    = 8080   # OBS Browser Source → http://localhost:8080
VERBOSE      = False
RESULTS_DIR  = "results"   # folder where finished-race HTML pages are saved
STATUS_FILE  = "race_status.txt"  # OBS Advanced Scene Switcher watches this file
DRIVERS_DIR  = "headshots"   # folder containing driver photos, e.g. johnsmith.jpg
DRIVERS_TXT_DIR = "drivers"  # folder containing driver brand txt files, e.g. johnsmith.txt
BRANDS_DIR   = "brands"    # folder containing brand logos, e.g. teamassociated.png
OP_DRIVER_TIMEOUT = 45     # seconds before an idle driver is removed in Open Practice
USE_SUPABASE = True        # photos + profile txt from the 46RC Supabase profiles (headshots.py);
                           # the local headshots/ and drivers/ folders are used as the fallback
# ─────────────────────────────────────────────────────────────────────────────

# Supabase driver profiles (headshots.py must sit next to this script)
try:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import headshots as _supa
except ImportError:
    _supa = None

def _title(s):
    return " ".join(w[:1].upper() + w[1:].lower() for w in (s or "").split())

def _card_txt(card):
    """Supabase profile → the same 'KEY: value' txt format the overlay pages already read."""
    lines = [("FIRSTNAME", _title(card.get("first_name"))), ("LASTNAME", _title(card.get("last_name"))),
             ("HOMETOWN", card.get("hometown")), ("STATE", card.get("state")),
             ("SPONSORS", card.get("sponsors")), ("CHASSIS", card.get("chassis"))]
    return "\n".join(f"{k}: {' '.join(str(v).split())}" for k, v in lines if v) + "\n"

class C:
    RESET="\033[0m"; BOLD="\033[1m"; GREEN="\033[92m"
    YELLOW="\033[93m"; CYAN="\033[96m"; RED="\033[91m"
    MAGENTA="\033[95m"; WHITE="\033[97m"; DIM="\033[2m"

def ts():
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]

# ── LOG FILE SETUP ─────────────────────────────────────────────────────────────
_ANSI_RE = re.compile(r'\x1b\[[0-9;]*[mK]')

class _Tee:
    """Mirror stdout to a log file, stripping ANSI colour codes."""
    def __init__(self, stream, logfile):
        self._stream  = stream
        self._logfile = logfile
    def write(self, data):
        self._stream.write(data)
        self._logfile.write(_ANSI_RE.sub('', data))
    def flush(self):
        self._stream.flush()
        self._logfile.flush()
    def isatty(self):
        return False

_LOG_DIR = "logs"
os.makedirs(_LOG_DIR, exist_ok=True)
_log_path = os.path.join(_LOG_DIR, datetime.now().strftime("liverc_ticker_%Y%m%d_%H%M%S.log"))
_log_fh   = open(_log_path, "w", encoding="utf-8", buffering=1)
sys.stdout = _Tee(sys.__stdout__, _log_fh)
print(f"Log file : {_log_path}")
# ─────────────────────────────────────────────────────────────────────────────

# Matches projected-laps/finish-time, e.g. "15/4:02.644" or "18/4:04.800 (1)"
_PROJ_RE = re.compile(r'^(\d+/\d+:\d{2}\.\d+)')

def _gap_to_secs(gap_str):
    """Parse a gap string like '4:12.0' or '1:04.7' to total seconds."""
    if not gap_str or gap_str in ("0", "0.0", ""):
        return 0.0
    try:
        if ":" in gap_str:
            m, s = gap_str.split(":", 1)
            return int(m) * 60 + float(s)
        return float(gap_str)
    except (ValueError, IndexError):
        return 0.0

def _find_proj(fields):
    """Return the projected 'laps/time' value from a pipe-split driver field list."""
    for v in fields:
        m = _PROJ_RE.match(v)
        if m:
            return m.group(1)   # strip any trailing " (1)" suffix
    return ""

def fmt_secs(s):
    if s is None: return "--:--"
    s = int(s)
    return f"{s//60}:{s%60:02d}"

# ── Race state (shared between socket thread and HTTP server) ─────────────────
race = {
    "class_name":  "",
    "event_name":  "",
    "race_id":     "",
    "status":      "waiting",
    "duration":    0,
    "elapsed":     0,
    "remaining":   0,
    "round_type":  "",   # e.g. "Q" / "M" / "P"
    "round_num":   "",   # e.g. "2"  (Qualifier 2)
    "race_num":    "",   # e.g. "16"
    "total_races": "",   # e.g. "26"
    "drivers":     [],   # list for JSON output; source of truth is _drivers_by_name
}
_drivers_by_name = {}    # name -> driver dict; persists across partial updates
_race_lock = threading.Lock()
_field_dump_done       = False
_race_data_dump_done   = False   # dump all updateRaceData fields once
_heat_driver_names     = set()   # accumulates EPD names for the current heat
_epd_first_fired       = False   # True once first EPD event arrives for this heat
_epd_positions         = {}      # name -> estimated overall position (int)
_epd_prev              = {}      # name -> previous EPD position (for trend)
_grid_positions        = {}      # name -> grid/starting position within heat (from EPD f[0])

# ── Tolerant driver-name matching ─────────────────────────────────────────────
# The EPD (roster) event and the live driver event can spell a name differently
# when a driver has a nickname, e.g.  Roie "Gator" Gat  vs  Roie Gat.
def _name_tokens(n):
    n = re.sub(r'["\'“”‘’(\[][^"\'“”‘’)\]]*["\'“”‘’)\]]', ' ', n or "")  # drop "nickname" / (nickname)
    return re.findall(r'[a-z0-9]+', n.lower())

def _same_driver(a, b):
    if a == b:
        return True
    ta, tb = _name_tokens(a), _name_tokens(b)
    if not ta or not tb:
        return False
    if "".join(ta) == "".join(tb):
        return True
    # Same first and last name (a nickname or middle name may differ)
    return len(ta) > 1 and len(tb) > 1 and ta[0] == tb[0] and ta[-1] == tb[-1]

def _in_roster(name):
    return name in _heat_driver_names or any(_same_driver(name, r) for r in _heat_driver_names)

def _name_lookup(d, name):
    """dict lookup by driver name, falling back to a tolerant match."""
    if name in d:
        return d[name]
    for k, v in d.items():
        if _same_driver(name, k):
            return v
    return None
_staging_page_done     = False   # True once staging page written for this heat
_last_elapsed          = 0       # last non-zero elapsed; frozen on race finish
_tq_name               = ""     # last confirmed TQ driver name (from eqp1.html generation)

def set_race(**kwargs):
    with _race_lock:
        race.update(kwargs)

def get_race_json():
    with _race_lock:
        out = dict(race)
    out["tq_name"] = _tq_name
    return json.dumps(out)

def _flush_drivers():
    """Rebuild race['drivers'] list from the persistent dict (call inside lock)."""
    status      = race.get("status", "waiting")
    elapsed     = race.get("elapsed", 0)
    dur         = race.get("duration", 0)
    current_rid = race.get("race_id", "")
    drivers     = list(_drivers_by_name.values())
    is_live     = status in ("running", "racing")
    is_op       = race.get("round_type", "").upper().startswith("OP")

    # ── Wrong-heat eviction (primary guard) ──────────────────────────────────
    # Every driver entry is stamped with the race_id it arrived with. If that
    # stamp doesn't match the current race, the packet was a late arrival from
    # a previous heat — evict regardless of status or lap count.
    if current_rid and not is_op:
        wrong_heat = {d["name"] for d in drivers
                      if d.get("race_id", "") not in ("", current_rid)}
        if wrong_heat:
            for n in wrong_heat:
                _drivers_by_name.pop(n, None)
            drivers = [d for d in drivers if d["name"] not in wrong_heat]
            print(f"{ts()} {C.YELLOW}[STALE wrong-heat] {wrong_heat}{C.RESET}")

    # ── Stale-driver filter (secondary guard) — skip for Open Practice ────────
    is_staging = status in ("staging", "waiting")

    if is_staging and not is_op:
        # During staging/waiting nobody in the CURRENT heat should have laps yet.
        stale_prev = {d["name"] for d in drivers if d.get("laps", 0) > 0}
        if stale_prev:
            for n in stale_prev:
                _drivers_by_name.pop(n, None)
            drivers = [d for d in drivers if d["name"] not in stale_prev]
            print(f"{ts()} {C.YELLOW}[STALE prev-heat lapped] {stale_prev}{C.RESET}")

    # Remove 0-lap drivers not in EPD roster — skip for Open Practice
    if _heat_driver_names and not is_op:
        stale = {d["name"] for d in drivers
                 if d.get("laps", 0) == 0 and not _in_roster(d["name"])}
        if stale:
            for n in stale:
                _drivers_by_name.pop(n, None)
            drivers = [d for d in drivers if d["name"] not in stale]
            print(f"{ts()} {C.YELLOW}[STALE not-in-roster] {stale}{C.RESET}")

    # In Open Practice, evict drivers who haven't sent an update recently
    if is_op:
        now = time.time()
        timed_out = {d["name"] for d in drivers
                     if now - d.get("last_seen", now) > OP_DRIVER_TIMEOUT}
        if timed_out:
            for n in timed_out:
                _drivers_by_name.pop(n, None)
            drivers = [d for d in drivers if d["name"] not in timed_out]
            print(f"{ts()} {C.YELLOW}[OP TIMEOUT] removed idle drivers: {timed_out}{C.RESET}")

    # Merge current EPD estimated positions + trend into driver entries
    for d in drivers:
        name = d["name"]
        epd  = _name_lookup(_epd_positions, name)
        prev = _name_lookup(_epd_prev, name)
        d["epd"] = epd if epd is not None else ""
        # change = old - new: positive = moved up (better), negative = dropped
        d["epd_change"] = (prev - epd) if (epd is not None and prev is not None and d.get("laps", 0) >= 2) else 0

    race["drivers"] = sorted(drivers, key=lambda d: d["pos"])

    # Generate staging page once we have a confirmed driver list while staging.
    # NOTE: _flush_drivers is always called inside _race_lock, so read race directly.
    global _staging_page_done
    if not _staging_page_done and status in ("staging", "waiting") and drivers:
        _staging_page_done = True
        snapshot = dict(race)   # already inside _race_lock — no nested acquire
        ordered = [d["name"] for d in sorted(drivers, key=lambda d: d["pos"])]
        # Record the pre-race grid positions (pos during staging = starting grid slot)
        for grid_slot, d in enumerate(sorted(drivers, key=lambda d: d["pos"]), start=1):
            _grid_positions[d["name"]] = grid_slot
        threading.Thread(target=generate_staging_page, args=(snapshot, ordered), daemon=True).start()

# ── Embedded HTML ─────────────────────────────────────────────────────────────
TICKER_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>LiveRC Ticker</title>
<style>
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    background: transparent;
    font-family: 'Arial Narrow', Arial, sans-serif;
    color: #fff;
    width: 198px;
    overflow: hidden;
    user-select: none;
    margin-left: 8px;
  }
  #header {
    background: #111122;
    border-left: 3px solid #ff8c00;
    padding: 6px 8px 5px;
  }
  #class-name {
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.3px;
    text-transform: uppercase;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    line-height: 1.2;
  }
  #header-meta {
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    gap: 2px;
    margin-top: 3px;
  }
  #race-badge {
    font-size: 13px;
    font-weight: 700;
    letter-spacing: 0.5px;
    color: #ff8c00;
    white-space: nowrap;
  }
  #status-badge {
    font-size: 8px;
    font-weight: 700;
    letter-spacing: 1.5px;
    text-transform: uppercase;
    padding: 1px 5px;
    border-radius: 3px;
    background: #555;
  }
  #status-badge.racing   { background: #27ae60; animation: pulse 2s infinite; }
  #status-badge.staging  { background: #e67e22; }
  #status-badge.finished { background: #8e44ad; }
  @keyframes pulse { 0%,100%{opacity:1}50%{opacity:0.7} }
  #clock-bar {
    background: #0d0d1a;
    border-bottom: 1px solid #1a1a2e;
    display: flex;
    justify-content: space-between;
    padding: 3px 8px;
  }
  .clock-cell {
    text-align: center;
  }
  .clock-cell .lbl { display: block; font-size: 7px; color: #fff; text-transform: uppercase; letter-spacing: 1px; }
  .clock-cell .val { display: block; font-size: 12px; font-weight: 700; color: #fff; }
  #progress-track { height: 2px; background: #1a1a1a; }
  #progress-fill {
    height: 100%;
    background: #ff8c00;
    width: 0%;
    transition: width 1s linear;
  }
  #col-header {
    background: #080810;
    border-bottom: 1px solid #111;
    display: grid;
    grid-template-columns: 26px 7px 1fr 55px 21px;
    padding: 3px 3px;
    font-size: 7px;
    color: #fff;
    letter-spacing: 1px;
    text-transform: uppercase;
  }
  #col-rotate-hdr { text-align: right; transform: translateX(-10px); }
  .col-fl { font-size: 0.91em; line-height: 1; background: transparent; transform: translateX(2px); }
  #drivers { display: flex; flex-direction: column; }
  .driver-row {
    display: grid;
    grid-template-columns: 26px 7px 1fr 55px 21px;
    align-items: center;
    padding: 1px 3px;
    border-bottom: 1px solid #0d0d1a;
    background: rgba(10,10,26,0.95);
  }
  .driver-row.new-lap { animation: lapflash 1.2s ease-out; }
  @keyframes lapflash {
    0%   { background: rgba(39,174,96,0.45); }
    100% { background: rgba(10,10,26,0.95); }
  }
  .col-pos { font-size:13px; font-weight:900; color:#fff; white-space:nowrap; overflow:hidden; }
  .col-car  { font-size:9px; color:#fff; font-weight:700; margin-left:-7px; }
  .col-name { font-size:11px; font-weight:700; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; padding-left:5px; padding-right:4px; color:#fff; text-transform:uppercase; }
  #col-header div:nth-child(2) { margin-left:-7px; }
  #col-header div:nth-child(3) { padding-left:5px; }
  .col-rotate { font-size:10px; text-align:right; font-variant-numeric:tabular-nums; transition: color 0.4s; transform: translateX(-10px); }
  #waiting {
    background: rgba(10,10,26,0.95);
    border-left: 3px solid #333;
    padding: 14px 10px;
    font-size: 10px;
    color: #444;
    letter-spacing: 1px;
    text-transform: uppercase;
  }
  #waiting::after { content:''; animation: dots 1.5s infinite; }
  @keyframes dots { 0%{content:''} 33%{content:'.'} 66%{content:'..'} 100%{content:'...'} }
</style>
</head>
<body>
<div id="header">
  <div id="header-meta">
    <span id="race-badge"></span>
    <span id="status-badge">-</span>
  </div>
</div>
<div id="clock-bar">
  <div class="clock-cell"><span class="lbl">Elapsed</span><span class="val" id="elapsed">-</span></div>
  <div class="clock-cell"><span class="lbl">Remaining</span><span class="val" id="remaining">-</span></div>
</div>
<div id="progress-track"><div id="progress-fill"></div></div>
<div id="col-header">
  <div>Pos</div><div>Car</div><div>Driver</div>
  <div id="col-rotate-hdr">Lps</div><div></div>
</div>
<div id="drivers"><div id="waiting">Waiting for race data</div></div>
<script>
function fmtSecs(s){
  if(s==null||s===0||s<0)return'–';
  s=Math.floor(s);
  return Math.floor(s/60)+':'+String(s%60).padStart(2,'0');
}
function fmtTime(secs){
  if(!secs)return'–';
  const ms=Math.round(secs*1000);
  const m=Math.floor(ms/60000),s=Math.floor((ms%60000)/1000),mil=ms%1000;
  return m?m+':'+String(s).padStart(2,'0')+'.'+String(mil).padStart(3,'0')
          :s+'.'+String(mil).padStart(3,'0');
}
// Keyed by stable driver name — rows are never moved, only updated in place.
// CSS `order` property handles visual reordering silently.
const prevLaps={};       // name -> last known lap count
const prevPos={};        // name -> last known race position
const posChangeDir={};   // name -> 'up'|'down'
const posChangeTime={};  // name -> timestamp of last pos change
const POS_ARROW_MS=10000; // how long to show the arrow
const driverRows={}; // name -> DOM row element

// ── Local clock — fully client-managed ───────────────────────────────────
// When the race goes live we start our own 1-second interval.
// The server's elapsed/remaining values are ignored for display once running;
// they are only used to seed the clock on the first live poll.
let _localElapsed   = 0;
let _localRemaining = 0;
let _localDuration  = 0;
let _localTimer     = null;
let _lastPollStatus = '';

function _updateClockDisplay(){
  document.getElementById('elapsed').textContent   = fmtSecs(_localElapsed);
  document.getElementById('remaining').textContent = fmtSecs(_localRemaining < 0 ? -1 : _localRemaining);
  const pct = _localDuration > 0 ? Math.min(100, (_localElapsed / _localDuration) * 100) : 0;
  document.getElementById('progress-fill').style.width = pct + '%';
}

function _startLocalClock(duration, seedElapsed){
  if(_localTimer) clearInterval(_localTimer);
  _localDuration  = duration;
  _localElapsed   = seedElapsed || 0;
  _localRemaining = Math.max(0, duration - _localElapsed);
  _updateClockDisplay();
  _localTimer = setInterval(()=>{
    if(_localElapsed < _localDuration){
      _localElapsed++;
      _localRemaining = Math.max(0, _localRemaining - 1);
    } else {
      // Race time reached — freeze and stop ticking
      _localElapsed   = _localDuration;
      _localRemaining = 0;
      clearInterval(_localTimer);
      _localTimer = null;
    }
    _updateClockDisplay();
  }, 1000);
}

function _stopLocalClock(){
  if(_localTimer){ clearInterval(_localTimer); _localTimer = null; }
}

// Format seconds as lap time: m:ss.mmm or ss.mmm (module scope)
function fmtLap(secs){
  if(!secs||secs<=0) return '–';
  const m=Math.floor(secs/60), s=secs%60;
  return m ? m+':'+String(Math.floor(s)).padStart(2,'0')+'.'+String(Math.round((s%1)*1000)).padStart(3,'0')
           : Math.floor(s)+'.'+String(Math.round((s%1)*1000)).padStart(3,'0');
}

function render(d){
  // ── Header & clock (always safe to update) ────────────────────────────────
  // Build "Qualifying 2  18/26" style badge from round/race fields
  const raceBadge=document.getElementById('race-badge');
  const typeMap={'P':'Practice Round','Q':'Qualifier Round','M':'Main','S':'Seeding Round','OP':'Open Practice'};
  let rb='';
  if(d.round_type){
    const m=d.round_type.match(/^([A-Za-z]+)(\\d*)$/);
    if(m){
      const full=typeMap[m[1].toUpperCase()]||m[1];
      rb=full+(m[2]?' '+m[2]:'');
    } else { rb=d.round_type; }
  }
  if(d.race_num||d.total_races) rb+=(rb?'  ':'')+`[${d.race_num||'?'}/${d.total_races||'?'}]`;
  raceBadge.textContent=rb;
  const badge=document.getElementById('status-badge');
  badge.textContent=(d.status||'waiting').toUpperCase();
  badge.className=d.status||'';

  // ── Local clock management ────────────────────────────────────────────────
  const isOP = (d.round_type||'').toUpperCase().startsWith('OP');
  const live = d.status==='running' || d.status==='racing' || isOP;
  const wasLive = _lastPollStatus==='running' || _lastPollStatus==='racing' || (d.round_type||'').toUpperCase().startsWith('OP');
  const finished = d.status==='complete'||d.status==='finished'||d.status==='done';
  const staging  = !isOP && (d.status==='staging' || d.status==='waiting');

  if(live && !wasLive){
    // Race just started — seed from server elapsed in case we joined mid-race,
    // then let the local timer run freely from here.
    _startLocalClock(d.duration||0, d.elapsed||0);
  } else if(!live && wasLive){
    // Race just ended or was stopped.
    _stopLocalClock();
    if(finished){
      // Show full duration as elapsed, remaining as –
      _localElapsed   = d.duration || _localElapsed;
      _localRemaining = -1;
    } else {
      _localRemaining = -1;
    }
    _updateClockDisplay();
  } else if(staging && !wasLive){
    // New race staged — reset display and clear done state
    _stopLocalClock();
    _localElapsed   = 0;
    _localRemaining = d.duration || 0;
    _localDuration  = d.duration || 0;
    _updateClockDisplay();
  }
  _lastPollStatus = d.status||'';
  // Extract leading letter from round_type (e.g. "Q2" → "Q", "M1" → "M")
  const rtMatch = (d.round_type||'').match(/^([A-Za-z]+)/);
  _roundTypeKey = rtMatch ? rtMatch[1].toUpperCase() : '';
  _raceStaging  = !isOP && (d.status==='staging' || d.status==='waiting');
  document.getElementById('col-rotate-hdr').style.visibility = _raceStaging ? 'hidden' : 'visible';

  // ── Driver rows ────────────────────────────────────────────────────────────

  const container=document.getElementById('drivers');
  const allDrivers=(d.drivers||[]).sort((a,b)=>a.pos-b.pos);
  const drivers=isOP ? allDrivers.slice(0,15) : allDrivers;

  if(!drivers.length){
    // Only rebuild the waiting state if we had live rows before
    if(Object.keys(driverRows).length){
      container.innerHTML='<div id="waiting">Waiting for race data</div>';
      Object.keys(driverRows).forEach(k=>delete driverRows[k]);
      Object.keys(prevLaps).forEach(k=>delete prevLaps[k]);
      Object.keys(prevPos).forEach(k=>delete prevPos[k]);
      Object.keys(posChangeDir).forEach(k=>delete posChangeDir[k]);
      Object.keys(posChangeTime).forEach(k=>delete posChangeTime[k]);
    }
    return;
  }

  // Remove the static waiting placeholder the first time we have live rows
  const waitEl=document.getElementById('waiting');
  if(waitEl) waitEl.remove();

  // ── Calculate gap-to-leader from proj values ───────────────────────────
  function projSecs(proj){
    if(!proj||proj==='–') return null;
    const m=proj.match(/^(\\d+)\\/(\\d+):(\\d{2})\\.(\\d+)/);
    if(!m) return null;
    return {laps:parseInt(m[1]), secs:parseInt(m[2])*60+parseFloat(m[3]+'.'+m[4])};
  }
  function fmtGap(s){
    if(s<60) return '+'+s.toFixed(1)+'s';
    const m=Math.floor(s/60), r=s%60;
    return '+'+m+':'+(r<10?'0':'')+r.toFixed(1);
  }
  const p1=drivers.find(d=>d.pos===1);
  const p1Proj=p1?projSecs(p1.proj):null;
  const gapMap={};
  for(const drv of drivers){
    if(drv.pos===1){ gapMap[drv.name]='–'; continue; }
    // Use ACTUAL laps to determine if a driver is laps down — not projected laps.
    // A slower driver projects fewer total laps but may still be on the same lap.
    const actualLapDiff=(p1?p1.laps:0)-drv.laps;
    if(actualLapDiff>0){
      gapMap[drv.name]='+'+actualLapDiff+' Lap'+(actualLapDiff>1?'s':'');
      continue;
    }
    // Same lap — show time gap from projected finish times
    if(!p1Proj){ gapMap[drv.name]='–'; continue; }
    const dp=projSecs(drv.proj);
    if(!dp){ gapMap[drv.name]='–'; continue; }
    const diff=dp.secs-p1Proj.secs;
    gapMap[drv.name]=diff>0?fmtGap(diff):'–';
  }
  // ── Calculate separation (pace gap to driver directly ahead) ─────────
  const sepMap={};
  const byPos=[...drivers].sort((a,b)=>a.pos-b.pos);
  for(let i=0;i<byPos.length;i++){
    const drv=byPos[i];
    if(i===0){ sepMap[drv.name]='–'; continue; }
    const ahead=byPos[i-1];
    const lapDiff=ahead.laps-drv.laps;
    if(lapDiff>0){ sepMap[drv.name]='+'+lapDiff+' Lap'+(lapDiff>1?'s':''); continue; }
    const aProj=projSecs(ahead.proj);
    const dProj=projSecs(drv.proj);
    if(!aProj||!dProj){ sepMap[drv.name]='–'; continue; }
    const diff=dProj.secs-aProj.secs;
    sepMap[drv.name]=diff>0?fmtGap(diff):'–';
  }
  // ──────────────────────────────────────────────────────────────────────

  // Find the driver with the fastest (lowest) best_lap across the field
  let _flName=null, _flTime=Infinity;
  for(const drv of drivers){
    if(drv.laps>=2 && drv.best_lap && drv.best_lap>0 && drv.best_lap<_flTime){
      _flTime=drv.best_lap; _flName=drv.name;
    }
  }

  const seenKeys=new Set();

  for(const drv of drivers){
    // Use driver name as stable key so rows survive position changes
    const key=drv.name||String(drv.pos);
    seenKeys.add(key);

    const isNew=prevLaps[key]!==undefined&&drv.laps>prevLaps[key];
    prevLaps[key]=drv.laps;



    const pc=drv.pos<=3?' p'+drv.pos:'';
    let row=driverRows[key];

    if(!row){
      // First time we see this driver — create the row and append once
      row=document.createElement('div');
      row.innerHTML=
        '<div class="col-pos"></div>'
        +'<div class="col-car"></div>'
        +'<div class="col-name"></div>'
        +'<div class="col-rotate"></div>'
        +'<div class="col-fl" style="text-align:center;"></div>';
      container.appendChild(row);
      driverRows[key]=row;
    }

    // Update cells in place — no DOM movement
    const staging=d.status==='staging'||d.status==='waiting';
    const c=row.children;
    // Position cell with trend arrow (held for POS_ARROW_MS after change)
    const oldPos=prevPos[key];
    if(!staging&&oldPos!==undefined&&oldPos!==drv.pos&&drv.laps>=2){
      posChangeDir[key]  = drv.pos<oldPos?'up':'down';
      posChangeTime[key] = Date.now();
    }
    prevPos[key]=drv.pos;
    const active=posChangeTime[key]&&(Date.now()-posChangeTime[key]<POS_ARROW_MS);
    const dir=active?posChangeDir[key]:'';
    const posArrow=dir==='up'?' ↑':dir==='down'?' ↓':'';
    const posColor=dir==='up'?'#2ecc71':dir==='down'?'#e74c3c':'';
    c[0].textContent=drv.pos+posArrow;
    c[0].style.color=posColor;
    c[1].textContent=drv.car_num||'';
    c[2].textContent=drv.name;
    const isFl=!staging && drv.name===_flName;
    c[4].textContent=isFl ? '⏱' : '';
    c[4].style.background='';
    c[4].style.borderRadius='';
    // Cache laps, proj and gap so the rotation timer can update without a poll
    row.dataset.laps = staging ? '' : (drv.laps || 0);
    row.dataset.proj = staging ? '' : (drv.proj || '–');
    row.dataset.gap  = staging ? '' : (gapMap[drv.name] || '–');
    row.dataset.sep  = staging ? '' : (sepMap[drv.name] || '–');
    row.dataset.fl   = staging ? '' : fmtLap(drv.best_lap || 0);
    const epdVal = (drv.epd !== undefined && drv.epd !== '') ? drv.epd : null;
    const epdArrow = drv.epd_change > 0 ? ' ↑' : drv.epd_change < 0 ? ' ↓' : '';
    row.dataset.epd       = epdVal !== null ? epdVal + epdArrow : '–';
    row.dataset.epdChange = drv.epd_change || 0;
    _applyColMode(row);


    // Position class and visual sort order — no DOM reordering needed
    row.className='driver-row'+pc;
    row.style.order=drv.pos;

    // Flash only the row that just completed a lap
    if(isNew){
      row.classList.remove('new-lap');
      void row.offsetWidth;  // force reflow so animation restarts cleanly
      row.classList.add('new-lap');
    }
  }

  // Remove any rows for drivers who dropped out
  Object.keys(driverRows).forEach(k=>{
    if(!seenKeys.has(k)){driverRows[k].remove();delete driverRows[k];}
  });
}
function esc(s){return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}
async function poll(){
  let json=null;
  try{const r=await fetch('/data',{cache:'no-store'});if(r.ok)json=await r.json();}
  catch(e){console.warn('[poll fetch error]',e);}
  if(json) try{render(json);}catch(e){console.error('[render error]',e);}
}
// ── Column rotation ───────────────────────────────────────────────────────
// Q / P / S  →  rotate Laps ↔ Proj (pace)
// M          →  rotate Laps ↔ Gap
let _colMode       = 'laps';  // 'laps', 'alt', or 'epd'
let _roundTypeKey  = '';      // leading letter of round_type, e.g. 'Q', 'M'
let _raceStaging   = true;    // true while race is staging/waiting

function _isMain(){ return _roundTypeKey === 'M'; }

function _applyColMode(row){
  const cell = row.children[3];
  if(_raceStaging){ cell.textContent=''; cell.style.color=''; return; }
  if(_colMode === 'laps'){
    cell.textContent = row.dataset.laps ?? '';
    cell.style.color = '#aaa';
  } else if(_colMode === 'epd'){
    cell.textContent = row.dataset.epd || '–';
    const chg = parseInt(row.dataset.epdChange || '0');
    cell.style.color = chg > 0 ? '#2ecc71' : chg < 0 ? '#e74c3c' : '#aaa';
  } else if(_colMode === 'sep'){
    cell.textContent = row.dataset.sep || '–';
    cell.style.color = '#e056fd';   // purple for separation
  } else if(_colMode === 'fl'){
    cell.textContent = row.dataset.fl || '–';
    cell.style.color = '#fd9644';   // orange for fastest lap
  } else if(_isMain()){
    cell.textContent = row.dataset.gap || '–';
    cell.style.color = '#f39c12';   // orange for gap
  } else {
    cell.textContent = row.dataset.proj || '–';
    cell.style.color = '#74b9ff';   // blue for pace
  }
}

const _colCycle = ['laps', 'alt', 'epd', 'sep', 'fl'];
const _qmOnly   = new Set(['epd','sep']);   // only show in Q and M
const _qOnly    = new Set(['epd']);          // EPD only in Q (not M)
function _rotateColumns(){
  const total = _colCycle.length;
  let idx = (_colCycle.indexOf(_colMode) + 1) % total;
  // Skip modes not applicable to current round type
  for(let guard=0; guard<total; guard++){
    const next = _colCycle[idx];
    const isQM = _roundTypeKey==='Q' || _roundTypeKey==='M';
    const skip = (_qmOnly.has(next) && !isQM)          // sep/epd: Q+M only
              || (_qOnly.has(next) && _roundTypeKey==='M'); // epd: skip in M
    if(!skip) break;
    idx = (idx + 1) % total;
  }
  _colMode = _colCycle[idx];
  let hdr = 'Lps';
  if(_colMode === 'alt') hdr = _isMain() ? 'Gap' : 'Pace';
  if(_colMode === 'epd') hdr = _roundTypeKey==='Q' ? 'EQP' : 'EPD';
  if(_colMode === 'sep') hdr = 'Sep';
  if(_colMode === 'fl')  hdr = 'Best';
  document.getElementById('col-rotate-hdr').textContent = hdr;
  Object.values(driverRows).forEach(row => _applyColMode(row));
}
setInterval(_rotateColumns, 5000);

setInterval(poll,100);poll();
</script>
</body>
</html>"""

# ── Driver card overlay ──────────────────────────────────────────────────────
# Served at http://localhost:8080/driver?pos=N
# Photos loaded from DRIVERS_DIR/johnsmith.jpg (name lowercased, spaces stripped)
DRIVER_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>LiveRC Driver Card</title>
<style>
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  html, body {
    width: 100%; height: 100%;
    background: transparent; overflow: hidden;
    display: flex; align-items: center; justify-content: flex-start;
  }
  #card {
    display: inline-flex;
    align-items: center;
    height: 25%;           /* quarter of the browser source height */
    width: fit-content;
    background: rgba(8,8,16,0.92);
    gap: 16px;
    padding: 8px 20px 8px 8px;
    transition: opacity 0.4s ease;
  }
  #card.fade { opacity: 0; }
  #pos-badge {
    font-family: 'Arial Narrow', Arial, sans-serif;
    font-size: 72px; font-weight: 900;
    color: #ff8c00;
    min-width: 80px;
    text-align: center;
    flex-shrink: 0;
  }
  #driver-photo {
    height: 100%;
    width: auto;
    object-fit: cover;
    object-position: top center;
    flex-shrink: 0;
  }
  #name-brand {
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    gap: 8px;
  }
  #driver-name {
    font-family: 'Arial Narrow', Arial, sans-serif;
    font-size: 72px; font-weight: 900;
    color: #fff;
    text-transform: uppercase;
    letter-spacing: 1px;
    line-height: 1.1;
  }
  #chassis-row {
    display: none;   /* hidden until brand loads */
    align-items: center;
    gap: 12px;
  }
  #chassis-label {
    font-family: 'Arial Narrow', Arial, sans-serif;
    font-size: 28px; font-weight: 700;
    color: #ff8c00;
    text-transform: uppercase;
    letter-spacing: 2px;
    white-space: nowrap;
  }
  #brand-logo {
    height: 60px;
    width: auto;
    object-fit: contain;
  }
</style>
</head>
<body>
<div id="card">
  <div id="pos-badge">P?</div>
  <img id="driver-photo" alt=""/>
  <div id="name-brand">
    <div id="driver-name"></div>
    <div id="chassis-row">
      <span id="chassis-label">Chassis</span>
      <img id="brand-logo" alt=""/>
    </div>
  </div>
</div>
<script>
// Inline SVG silhouette used when no photo file exists for a driver
const SILHOUETTE="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 200 240'%3E%3Crect width='200' height='240' fill='%230a0a12'/%3E%3Ccircle cx='100' cy='82' r='48' fill='%23303040'/%3E%3Cellipse cx='100' cy='200' rx='76' ry='56' fill='%23303040'/%3E%3C/svg%3E";

const params   = new URLSearchParams(window.location.search);
const targetPos= parseInt(params.get('pos')||'1');
let currentName= null;

const card        = document.getElementById('card');
const photo       = document.getElementById('driver-photo');
const nameEl      = document.getElementById('driver-name');
const brandLogo   = document.getElementById('brand-logo');
const chassisRow  = document.getElementById('chassis-row');
const posEl       = document.getElementById('pos-badge');

posEl.textContent = 'P'+targetPos;
photo.src = '/images/noimage.jpg';
chassisRow.style.display = 'none';

function nameToFile(name){
  return '/images/'+name.toLowerCase().replace(/[^a-z0-9]/g,'')+'.jpg';
}
function setBrandLogo(src){
  brandLogo.onerror=()=>{
    console.log('[BRAND] failed to load: '+brandLogo.src);
    brandLogo.onerror=null;
    chassisRow.style.display='none';
  };
  chassisRow.style.display='flex';
  brandLogo.src=src;
  console.log('[BRAND] loading: '+src);
}
async function applyDriver(driver){
  if(!driver){
    photo.src='/images/noimage.jpg';
    nameEl.textContent='';
    chassisRow.style.display='none';
    brandLogo.src='';
    return;
  }
  photo.onerror=()=>{ photo.src='/images/noimage.jpg'; photo.onerror=null; };
  photo.src=nameToFile(driver.name);
  nameEl.textContent=driver.name.toUpperCase();
  // Fetch brand name from txt file, then load brand logo image
  const base=driver.name.toLowerCase().replace(/[^a-z0-9]/g,'');
  try{
    const r=await fetch('/images/'+base+'.txt',{cache:'no-store'});
    if(r.ok){
      const raw=(await r.text());
      const chassisMatch=raw.match(/^CHASSIS:\\s*(.+)$/im);
      const brandName=chassisMatch?chassisMatch[1].trim():'';
      if(!brandName){ console.log('[BRAND] no CHASSIS line in txt'); setBrandLogo('/brands/nobrand.png'); return; }
      const brandFile=brandName.toLowerCase().replace(/[^a-z0-9]/g,'');
      console.log('[BRAND] chassis='+brandName+' → file='+brandFile+'.png');
      setBrandLogo('/brands/'+brandFile+'.png');
    } else {
      console.log('[BRAND] no txt file for '+base+', hiding chassis row');
      chassisRow.style.display='none';
      brandLogo.src='';
    }
  }catch(e){
    console.log('[BRAND] fetch error: '+e);
    setBrandLogo('/brands/nobrand.png');
  }
}
async function poll(){
  try{
    const r=await fetch('/data',{cache:'no-store'});
    if(!r.ok) return;
    const d=await r.json();
    const driver=(d.drivers||[]).find(dr=>dr.pos===targetPos)||null;
    const name=driver?driver.name:null;
    if(name===currentName) return;
    const firstLoad=(currentName===null);
    currentName=name;
    if(firstLoad){
      applyDriver(driver);
    } else {
      card.classList.add('fade');
      setTimeout(()=>{ applyDriver(driver); card.classList.remove('fade'); },400);
    }
  }catch(e){}
}
setInterval(poll,500); poll();
</script>
</body>
</html>"""

# ── Driver Detail overlay ─────────────────────────────────────────────────────
# Served at http://localhost:8080/driverdetail?pos=N
# Square panel (50vw × 50vw): photo top-centre, starting position, then txt fields.
DRIVERDETAIL_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>LiveRC Driver Detail</title>
<style>
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  html, body {
    width: 100%; height: 100%;
    background: transparent; overflow: hidden;
    display: flex; align-items: flex-start; justify-content: flex-start;
  }
  #card {
    width: 50vw;
    height: 62vw;
    min-width: 50vw;
    max-width: 50vw;
    min-height: 62vw;
    max-height: 62vw;
    flex-shrink: 0;
    display: flex;
    flex-direction: column;
    align-items: center;
    background: rgba(8,8,16,0.92);
    overflow: hidden;
    transition: opacity 0.4s ease;
    padding: 0 0 16px 0;
  }
  #card.fade { opacity: 0; }
  #driver-photo {
    width: 100%;
    height: 52%;
    object-fit: contain;
    object-position: top center;
    display: block;
    flex-shrink: 0;
  }
  #lower {
    width: 100%;
    flex: 1;
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    padding: 10px 20px 10px;
    gap: 6px;
    overflow: hidden;
  }
  #start-block {
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    line-height: 1;
    border-bottom: 2px solid #ff8c00;
    padding-bottom: 6px;
    width: 100%;
  }
  #start-label {
    font-family: 'Arial Narrow', Arial, sans-serif;
    font-size: 1.2vw; font-weight: 700;
    color: #ff8c00;
    text-transform: uppercase;
    letter-spacing: 2px;
  }
  #start-pos {
    font-family: 'Arial Narrow', Arial, sans-serif;
    font-size: 3.5vw; font-weight: 900;
    color: #fff;
    letter-spacing: 1px;
  }
  #driver-name {
    font-family: 'Arial Narrow', Arial, sans-serif;
    font-size: 2.6vw; font-weight: 900;
    color: #fff;
    text-transform: uppercase;
    letter-spacing: 1px;
    width: 100%;
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
  #fields {
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    gap: 3px;
    width: 100%;
    overflow: hidden;
  }
  .field-row {
    display: flex;
    align-items: baseline;
    gap: 8px;
    font-family: 'Arial Narrow', Arial, sans-serif;
    width: 100%;
  }
  .field-key {
    font-size: 1.0vw; font-weight: 700;
    color: #ff8c00;
    text-transform: uppercase;
    letter-spacing: 1.5px;
    flex-shrink: 0;
    min-width: 6vw;
  }
  .field-val {
    font-size: 1.4vw; font-weight: 600;
    color: #fff;
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
</style>
</head>
<body>
<div id="card">
  <img id="driver-photo" alt=""/>
  <div id="lower">
    <div id="start-block">
      <span id="start-label">Starting</span>
      <span id="start-pos">–</span>
    </div>
    <div id="driver-name"></div>
    <div id="fields"></div>
  </div>
</div>
<script>
const SILHOUETTE="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 200 240'%3E%3Crect width='200' height='240' fill='%230a0a12'/%3E%3Ccircle cx='100' cy='82' r='48' fill='%23303040'/%3E%3Cellipse cx='100' cy='200' rx='76' ry='56' fill='%23303040'/%3E%3C/svg%3E";

const params    = new URLSearchParams(window.location.search);
const targetPos = parseInt(params.get('pos')||'1');
let currentName = null;

const card      = document.getElementById('card');
const photo     = document.getElementById('driver-photo');
const nameEl    = document.getElementById('driver-name');
const fieldsEl  = document.getElementById('fields');
const startPos  = document.getElementById('start-pos');

// Brand logo is created once and moved into the CHASSIS field-row each time
const brandLogo = document.createElement('img');
brandLogo.id = 'brand-logo';
brandLogo.alt = '';
brandLogo.style.cssText = 'height:2.8vw;width:auto;object-fit:contain;display:none;';

startPos.textContent = 'P' + targetPos;
photo.src = SILHOUETTE;

function nameToFile(name){
  return '/images/'+name.toLowerCase().replace(/[^a-z0-9]/g,'')+'.jpg';
}
function parseTxt(raw){
  const lines = raw.split(/\\r?\\n/);
  const pairs = [];
  for(const line of lines){
    const m = line.match(/^([A-Za-z_]+):\\s*(.*)$/);
    if(m && m[2].trim()) pairs.push({key: m[1].toUpperCase(), val: m[2].trim()});
  }
  return pairs;
}

async function applyDriver(driver){
  if(!driver){
    photo.src = SILHOUETTE;
    nameEl.textContent = '';
    fieldsEl.innerHTML = '';
    startPos.textContent = 'P' + targetPos;
    return;
  }
  startPos.textContent = 'P' + (driver.pos || targetPos);
  photo.onerror = ()=>{ photo.src=SILHOUETTE; photo.onerror=null; };
  photo.src = nameToFile(driver.name);
  nameEl.textContent = driver.name.toUpperCase();
  fieldsEl.innerHTML = '';
  brandLogo.style.display = 'none';
  brandLogo.src = '';

  const base = driver.name.toLowerCase().replace(/[^a-z0-9]/g,'');
  try{
    const r = await fetch('/images/'+base+'.txt', {cache:'no-store'});
    if(!r.ok) return;
    const pairs = parseTxt(await r.text());
    for(const {key, val} of pairs){
      const row = document.createElement('div');
      row.className = 'field-row';
      if(key === 'CHASSIS'){
        // Show key label with brand logo stacked below it
        row.style.flexDirection = 'column';
        row.style.alignItems = 'flex-start';
        row.innerHTML = '<span class="field-key">'+key+'</span>';
        const brandFile = val.toLowerCase().replace(/[^a-z0-9]/g,'');
        brandLogo.style.display = 'none';
        brandLogo.onload  = ()=>{ brandLogo.style.display='block'; };
        brandLogo.onerror = ()=>{ brandLogo.style.display='none'; brandLogo.onerror=null; };
        brandLogo.src = '/brands/'+brandFile+'.png';
        row.appendChild(brandLogo);
      } else {
        row.innerHTML = '<span class="field-key">'+key+'</span><span class="field-val">'+val+'</span>';
        if(key === 'SPONSORS'){
          const v = row.querySelector('.field-val');
          v.style.whiteSpace = 'normal';
          v.style.overflow = 'visible';
          v.style.textOverflow = 'clip';
          v.style.flex = '1';
          v.style.minWidth = '0';
        }
      }
      fieldsEl.appendChild(row);
    }
  }catch(e){ console.log('[DETAIL] txt error: '+e); }
}

async function poll(){
  try{
    const r = await fetch('/data',{cache:'no-store'});
    if(!r.ok) return;
    const d = await r.json();
    const driver = (d.drivers||[]).find(dr=>dr.pos===targetPos)||null;
    const name = driver ? driver.name : null;
    if(name === currentName) return;
    const firstLoad = (currentName === null);
    currentName = name;
    if(firstLoad){
      applyDriver(driver);
    } else {
      card.classList.add('fade');
      setTimeout(()=>{ applyDriver(driver); card.classList.remove('fade'); }, 400);
    }
  }catch(e){}
}
setInterval(poll, 500); poll();
</script>
</body>
</html>"""

# ── Title bar overlay ────────────────────────────────────────────────────────
BATTLE_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>LiveRC Battle</title>
<style>
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  html, body {
    width: 100%; height: 100%;
    background: transparent; overflow: hidden;
    display: flex; flex-direction: column;
    align-items: center; justify-content: center;
    gap: 12px;
  }
  #battle-header {
    font-family: 'Arial Narrow', Arial, sans-serif;
    font-size: 42px; font-weight: 900;
    color: #ff8c00;
    text-transform: uppercase;
    letter-spacing: 4px;
    background: rgba(8,8,16,0.92);
    padding: 6px 32px;
    text-align: center;
  }
  #drivers-row {
    display: flex;
    flex-direction: row;
    align-items: center;
    gap: 40px;
  }
  .driver-panel {
    display: flex;
    flex-direction: row;
    align-items: center;
    background: rgba(8,8,16,0.92);
    padding: 8px 16px 8px 8px;
    gap: 12px;
    transition: opacity 0.4s ease;
  }
  .driver-panel.fade { opacity: 0; }
  .pos-badge {
    font-family: 'Arial Narrow', Arial, sans-serif;
    font-size: 72px; font-weight: 900;
    color: #ff8c00;
    min-width: 80px;
    text-align: center;
    flex-shrink: 0;
  }
  .driver-photo {
    height: 120px;
    width: auto;
    object-fit: cover;
    object-position: top center;
    flex-shrink: 0;
  }
  .driver-name {
    font-family: 'Arial Narrow', Arial, sans-serif;
    font-size: 52px; font-weight: 900;
    color: #fff;
    text-transform: uppercase;
    letter-spacing: 1px;
    white-space: nowrap;
  }
</style>
</head>
<body>
<div id="battle-header">Battle for Bump</div>
<div id="drivers-row">
  <div class="driver-panel" id="panel-a">
    <div class="pos-badge" id="pos-a">P2</div>
    <img class="driver-photo" id="photo-a" alt=""/>
    <div class="driver-name" id="name-a"></div>
  </div>
  <div class="driver-panel" id="panel-b">
    <div class="pos-badge" id="pos-b">P3</div>
    <img class="driver-photo" id="photo-b" alt=""/>
    <div class="driver-name" id="name-b"></div>
  </div>
</div>
<script>
const posA  = document.getElementById('pos-a');
const posB  = document.getElementById('pos-b');
const photoA = document.getElementById('photo-a');
const photoB = document.getElementById('photo-b');
const nameA  = document.getElementById('name-a');
const nameB  = document.getElementById('name-b');
const panelA = document.getElementById('panel-a');
const panelB = document.getElementById('panel-b');

const params = new URLSearchParams(window.location.search);
const PA = parseInt(params.get('pa') || '2');
const PB = parseInt(params.get('pb') || '3');
posA.textContent = 'P'+PA;
posB.textContent = 'P'+PB;

let prevNameA = null, prevNameB = null;

function nameToFile(name){
  return '/images/'+name.toLowerCase().replace(/[^a-z0-9]/g,'')+'.jpg';
}
function setDriver(panel, photoEl, nameEl, prevName, driver){
  const name = driver ? driver.name : null;
  if(name === prevName) return prevName;
  const firstLoad = (prevName === null);
  function apply(){
    if(!driver){
      photoEl.src = '/images/noimage.jpg';
      nameEl.textContent = '';
    } else {
      photoEl.onerror = ()=>{ photoEl.src='/images/noimage.jpg'; photoEl.onerror=null; };
      photoEl.src = nameToFile(driver.name);
      nameEl.textContent = driver.name.toUpperCase();
    }
  }
  if(firstLoad){
    apply();
  } else {
    panel.classList.add('fade');
    setTimeout(()=>{ apply(); panel.classList.remove('fade'); }, 400);
  }
  return name;
}

async function poll(){
  try{
    const r = await fetch('/data', {cache:'no-store'});
    if(!r.ok) return;
    const d = await r.json();
    const drivers = d.drivers || [];
    const dA = drivers.find(dr => dr.pos === PA) || null;
    const dB = drivers.find(dr => dr.pos === PB) || null;
    prevNameA = setDriver(panelA, photoA, nameA, prevNameA, dA);
    prevNameB = setDriver(panelB, photoB, nameB, prevNameB, dB);
  }catch(e){}
}
setInterval(poll, 500); poll();
</script>
</body>
</html>"""

STAGING2_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>LiveRC Staging Grid</title>
<style>
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  html, body {
    width: 100%; height: 100%;
    background: transparent;
    font-family: 'Arial Narrow', Arial, sans-serif;
    color: #fff;
    overflow: hidden;
    display: flex;
    flex-direction: column;
  }
  #race-header {
    display: flex;
    align-items: center;
    gap: 16px;
    padding: 8px 16px;
    background: rgba(8,8,24,0.95);
    border-bottom: 2px solid #ff8c00;
    flex-shrink: 0;
  }
  #race-badge {
    background: #ff8c00;
    color: #000;
    font-size: 16px; font-weight: 900;
    padding: 3px 10px;
    border-radius: 3px;
    white-space: nowrap;
    flex-shrink: 0;
  }
  #race-type {
    font-size: 18px; font-weight: 700;
    color: #fff;
    text-transform: uppercase;
    letter-spacing: 2px;
    white-space: nowrap;
  }
  #race-number {
    font-size: 18px; font-weight: 700;
    color: #ff8c00;
    white-space: nowrap;
  }
  #race-class {
    font-size: 18px; font-weight: 700;
    color: #ff8c00;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    text-transform: uppercase;
    letter-spacing: 2px;
    flex: 1;
  }
  #page-indicator {
    font-size: 13px; font-weight: 700;
    color: rgba(255,255,255,0.45);
    white-space: nowrap;
    flex-shrink: 0;
  }
  #stage {
    flex: 1;
    overflow: hidden;
    position: relative;
  }
  #reel {
    display: flex;
    flex-direction: column;
    position: absolute;
    top: 0; left: 0; right: 0;
    transition: transform 0.7s cubic-bezier(0.4,0,0.2,1);
  }
  .driver-row {
    display: flex;
    flex-direction: row;
    gap: 6px;
    padding: 6px;
    flex-shrink: 0;
    box-sizing: border-box;
  }
  .driver-card {
    flex: 1;
    display: flex;
    flex-direction: column;
    background: rgba(20,20,36,0.95);
    border: 1px solid rgba(255,255,255,0.08);
    overflow: hidden;
  }
  .driver-photo {
    width: 100%;
    height: 68%;
    object-fit: contain;
    object-position: top center;
    display: block;
    flex-shrink: 0;
    background: rgba(0,0,0,0.3);
  }
  .driver-lower {
    flex: 1;
    padding: 8px 12px;
    display: flex;
    flex-direction: column;
    justify-content: center;
    gap: 4px;
    overflow: hidden;
  }
  .driver-pos {
    font-size: 22px; font-weight: 900;
    color: #ff8c00;
    letter-spacing: 1px;
  }
  .driver-name {
    font-size: 28px; font-weight: 900;
    color: #fff;
    text-transform: uppercase;
    letter-spacing: 0.5px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .divider {
    height: 1px;
    background: rgba(241,196,15,0.35);
    margin: 2px 0;
    flex-shrink: 0;
  }
  .detail-row {
    display: flex;
    align-items: baseline;
    gap: 6px;
    min-width: 0;
  }
  .detail-key {
    font-size: 14px; font-weight: 700;
    color: #ff8c00;
    text-transform: uppercase;
    letter-spacing: 1.5px;
    flex-shrink: 0;
    min-width: 80px;
  }
  .detail-val {
    font-size: 20px; font-weight: 600;
    color: #fff;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    min-width: 0;
  }
  .detail-val.wrap {
    white-space: normal;
    text-overflow: clip;
    overflow: visible;
  }
  .brand-logo {
    height: 34px;
    width: auto;
    object-fit: contain;
    display: none;
    align-self: center;
  }
</style>
</head>
<body>
<div id="race-header">
  <div id="race-badge">–</div>
  <div id="race-type">–</div>
  <div id="race-number"></div>
  <div id="race-class"></div>
  <div id="page-indicator"></div>
</div>
<div id="stage"></div>
<script>
const SILHOUETTE="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 200 240'%3E%3Crect width='200' height='240' fill='%230a0a12'/%3E%3Ccircle cx='100' cy='82' r='48' fill='%23303040'/%3E%3Cellipse cx='100' cy='200' rx='76' ry='56' fill='%23303040'/%3E%3C/svg%3E";
const typeMap={'P':'Practice Round','Q':'Qualifier Round','M':'Main','S':'Seeding Round','OP':'Open Practice'};

const badge    = document.getElementById('race-badge');
const raceType = document.getElementById('race-type');
const raceNum  = document.getElementById('race-number');
const raceCls  = document.getElementById('race-class');
const pageInd  = document.getElementById('page-indicator');
const stage    = document.getElementById('stage');

const PAGE_SIZE = 2;   // drivers shown at once (one row)
const PAGE_SECS = 3;   // seconds before scrolling to next row

let allDrivers = [];
let txtCache   = {};
let stepIndex  = 0;    // current row index (0-based)
let pageTimer  = null;
let rowHeight  = 0;    // calculated height of one row

function nameToBase(n){ return n.toLowerCase().replace(/[^a-z0-9]/g,''); }
function nameToImg(n){ return '/images/'+nameToBase(n)+'.jpg'; }

function parseTxt(raw){
  const pairs=[];
  for(const line of (raw||'').split(/\\r?\\n/)){
    const m=line.match(/^([A-Za-z_]+):\\s*(.+)$/);
    if(m) pairs.push({key:m[1].toUpperCase(), val:m[2].trim()});
  }
  return pairs;
}
async function loadTxt(name){
  if(txtCache[name]!==undefined) return txtCache[name];
  try{
    const r=await fetch('/images/'+nameToBase(name)+'.txt',{cache:'no-store'});
    txtCache[name]=r.ok?parseTxt(await r.text()):[];
  }catch(e){txtCache[name]=[];}
  return txtCache[name];
}

function buildCard(driver, pairs){
  const card=document.createElement('div');
  card.className='driver-card';

  const img=document.createElement('img');
  img.className='driver-photo';
  img.onerror=()=>{img.src='/images/noimage.jpg';img.onerror=null;};
  img.src=nameToImg(driver.name);
  card.appendChild(img);

  const lower=document.createElement('div');
  lower.className='driver-lower';
  lower.innerHTML='<div class="driver-pos">STARTING P'+driver.pos+'</div>'
                 +'<div class="driver-name">'+driver.name.toUpperCase()+'</div>'
                 +'<div class="divider"></div>';

  const pairMap={};
  for(const {key,val} of pairs) pairMap[key]=val;

  // HOMETOWN + STATE on one line
  const hometown=pairMap['HOMETOWN']||'';
  const state=pairMap['STATE']||'';
  const location=[hometown,state].filter(Boolean).join(', ');
  if(location){
    const row=document.createElement('div');
    row.className='detail-row';
    row.innerHTML='<span class="detail-key">HOMETOWN</span>'
                 +'<span class="detail-val">'+location+'</span>';
    lower.appendChild(row);
  }

  // SPONSORS (wrapping)
  if(pairMap['SPONSORS']){
    const row=document.createElement('div');
    row.className='detail-row';
    row.innerHTML='<span class="detail-key">SPONSORS</span>'
                 +'<span class="detail-val wrap">'+pairMap['SPONSORS']+'</span>';
    lower.appendChild(row);
  }

  // CHASSIS — label + logo
  if(pairMap['CHASSIS']){
    const row=document.createElement('div');
    row.className='detail-row';
    row.style.alignItems='center';
    row.innerHTML='<span class="detail-key">CHASSIS</span>';
    const logo=document.createElement('img');
    logo.className='brand-logo';
    const bf=pairMap['CHASSIS'].toLowerCase().replace(/[^a-z0-9]/g,'');
    logo.onload=()=>{logo.style.display='block';};
    logo.onerror=()=>{logo.style.display='none';logo.onerror=null;};
    logo.src='/brands/'+bf+'.png';
    row.appendChild(logo);
    lower.appendChild(row);
  }
  card.appendChild(lower);
  return card;
}

async function buildReel(){
  const reel=document.createElement('div');
  reel.id='reel';
  const totalRows=Math.ceil(allDrivers.length/PAGE_SIZE);
  for(let i=0;i<totalRows;i++){
    const slice=allDrivers.slice(i*PAGE_SIZE,(i+1)*PAGE_SIZE);
    const pairs=await Promise.all(slice.map(d=>loadTxt(d.name)));
    const drow=document.createElement('div');
    drow.className='driver-row';
    slice.forEach((d,j)=>drow.appendChild(buildCard(d,pairs[j])));
    reel.appendChild(drow);
  }
  stage.innerHTML='';
  stage.appendChild(reel);

  // Set each row's height to exactly fill the stage viewport — no gaps between rows
  const stageH=stage.clientHeight;
  rowHeight=stageH;
  reel.querySelectorAll('.driver-row').forEach(r=>{
    r.style.height=stageH+'px';
  });
  pageInd.textContent='1 / '+totalRows;
}

function scrollToStep(idx, animate){
  const reel=document.getElementById('reel');
  if(!reel) return;
  const rows=reel.querySelectorAll('.driver-row');
  const totalRows=rows.length;
  if(!totalRows) return;
  idx=((idx%totalRows)+totalRows)%totalRows;
  stepIndex=idx;
  const offset=idx*(stage.clientHeight);
  reel.style.transition=animate?'transform 0.7s cubic-bezier(0.4,0,0.2,1)':'none';
  reel.style.transform='translateY(-'+offset+'px)';
  pageInd.textContent=(idx+1)+' / '+totalRows;
}

function startTimer(){
  if(pageTimer) clearInterval(pageTimer);
  pageTimer=setInterval(()=>{
    const reel=document.getElementById('reel');
    const totalRows=reel?reel.querySelectorAll('.driver-row').length:0;
    if(!totalRows) return;
    const next=(stepIndex+1)%totalRows;
    scrollToStep(next, true);
  }, PAGE_SECS*1000);
}

let lastKey2='';
async function poll(){
  try{
    const r=await fetch('/data',{cache:'no-store'});
    if(!r.ok) return;
    const d=await r.json();
    const rtMatch=(d.round_type||'').match(/^([A-Za-z]+)/);
    const rtKey=rtMatch?rtMatch[1].toUpperCase():'';
    badge.textContent    =rtKey||'?';
    raceType.textContent =typeMap[rtKey]||d.round_type||'Staging';
    raceNum.textContent  =(d.race_num&&d.total_races)?'['+d.race_num+'/'+d.total_races+']':(d.race_num?'['+d.race_num+']':'');
    raceCls.textContent  =d.class_name||'';

    const drivers=(d.drivers||[]).sort((a,b)=>a.pos-b.pos);
    const key=drivers.map(dr=>dr.pos+'|'+dr.name).join(',');
    if(key===lastKey2) return;
    lastKey2=key;
    allDrivers=drivers;
    txtCache={};
    stepIndex=0;
    await buildReel();
    scrollToStep(0,false);
    startTimer();
  }catch(e){}
}
setInterval(poll,500); poll();
</script>
</body>
</html>"""

TITLE_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>LiveRC Title</title>
<style>
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    background: transparent;
    font-family: 'Arial Narrow', Arial, sans-serif;
    color: #fff;
    overflow: hidden;
  }
  #title-bar {
    background: rgba(8,8,16,0.92);
    border-bottom: 2px solid #ff8c00;
    padding: 6px 10px 5px;
  }
  #class-name {
    font-size: 15px;
    font-weight: 900;
    text-transform: uppercase;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    color: #fff;
    letter-spacing: 0.5px;
  }
  #tq-line {
    display: none;
    margin-top: 3px;
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.4px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  #tq-label {
    color: #ff8c00;
    margin-right: 4px;
  }
  #tq-name {
    color: #fff;
  }
</style>
</head>
<body>
<div id="title-bar">
  <div id="class-name">Waiting for race data</div>
  <div id="tq-line"><span id="tq-label">TQ</span><span id="tq-name"></span></div>
</div>
<script>
async function poll(){
  try{
    const r=await fetch('/data',{cache:'no-store'});
    if(!r.ok) return;
    const d=await r.json();
    document.getElementById('class-name').textContent=d.class_name||'Waiting for race data';
    const isQ = (d.round_type||'').toUpperCase().startsWith('Q');
    const tqLine = document.getElementById('tq-line');
    if(isQ && d.tq_name){
      document.getElementById('tq-name').textContent=d.tq_name;
      tqLine.style.display='block';
    } else {
      tqLine.style.display='none';
    }
  } catch(e){}
}
setInterval(poll,500);poll();
</script>
</body>
</html>"""

HOTLAPS_HTML = """<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<title>Hot Laps</title>
<style>
  *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    background: transparent;
    font-family: 'Arial Narrow', Arial, sans-serif;
    color: #fff;
    width: 300px;
    user-select: none;
  }
  #header {
    background: #111122;
    border-left: 3px solid #ff8c00;
    padding: 6px 10px 5px;
  }
  #class-name {
    font-size: 12px;
    font-weight: 700;
    letter-spacing: 0.3px;
    text-transform: uppercase;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    color: #aaa;
  }
  #section-title {
    font-size: 17px;
    font-weight: 900;
    letter-spacing: 1.5px;
    text-transform: uppercase;
    color: #ff8c00;
    margin-top: 2px;
  }
  #col-header {
    background: #080810;
    border-bottom: 1px solid #111;
    display: grid;
    grid-template-columns: 26px 85px 1fr;
    padding: 3px 8px;
    font-size: 8px;
    color: #666;
    letter-spacing: 1px;
    text-transform: uppercase;
  }
  #col-header .ch-time { padding-left: 2px; }
  #col-header .ch-name { padding-left: 8px; }
  #rows { display: flex; flex-direction: column; }
  .hl-row {
    display: grid;
    grid-template-columns: 26px 85px 1fr;
    align-items: center;
    padding: 6px 8px;
    border-bottom: 1px solid #0d0d1a;
    background: rgba(10,10,26,0.95);
  }
  .hl-row.pos1 { border-left: 3px solid #ff8c00; padding-left: 5px; }
  .hl-row.new-best { animation: bestflash 1.5s ease-out; }
  @keyframes bestflash {
    0%   { background: rgba(66,200,245,0.45); }
    100% { background: rgba(10,10,26,0.95); }
  }
  .col-rank { font-size: 16px; font-weight: 900; color: #ff8c00; }
  .col-lap  { font-size: 19px; font-weight: 900; font-variant-numeric: tabular-nums; color: #fff; }
  .col-name { font-size: 14px; font-weight: 700; text-transform: uppercase;
               white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
               color: #ccc; padding-left: 8px; }
  #waiting {
    background: rgba(10,10,26,0.95);
    padding: 14px 10px;
    font-size: 11px;
    color: #444;
    letter-spacing: 1px;
    text-transform: uppercase;
  }
  #waiting::after { content:''; animation: dots 1.5s infinite; }
  @keyframes dots { 0%{content:''} 33%{content:'.'} 66%{content:'..'} 100%{content:'...'} }
</style>
</head>
<body>
<div id="header">
  <div id="class-name">–</div>
  <div id="section-title">Hot Laps</div>
</div>
<div id="col-header">
  <div></div>
  <div class="ch-time">Time</div>
  <div class="ch-name">Driver</div>
</div>
<div id="rows"><div id="waiting">Waiting for lap data</div></div>
<script>
const TOP_N = 5;
const prevBest = {};

function fmtLap(s) {
  if (!s || s <= 0) return '–';
  const ms = Math.round(s * 1000);
  const m = Math.floor(ms / 60000);
  const sec = Math.floor((ms % 60000) / 1000);
  const mil = ms % 1000;
  return m ? m + ':' + String(sec).padStart(2,'0') + '.' + String(mil).padStart(3,'0')
           : sec + '.' + String(mil).padStart(3,'0');
}

function poll() {
  fetch('/data').then(r => r.json()).then(d => {
    const isRunning = d.status === 'running' || d.status === 'racing';
    document.body.style.visibility = isRunning ? 'visible' : 'hidden';
    if (!isRunning) return;

    document.getElementById('class-name').textContent = d.class_name || '–';

    const drivers = Object.values(d.drivers || {});
    const ranked = drivers
      .filter(drv => drv.best_lap && drv.best_lap > 0)
      .sort((a, b) => a.best_lap - b.best_lap)
      .slice(0, TOP_N);

    const container = document.getElementById('rows');
    if (ranked.length === 0) {
      container.innerHTML = '<div id="waiting">Waiting for lap data</div>';
      Object.keys(prevBest).forEach(k => delete prevBest[k]);
      return;
    }

    const activeIds = new Set();

    ranked.forEach((drv, i) => {
      const rank = i + 1;
      const rowId = 'hl-' + drv.name.replace(/[^a-zA-Z0-9]/g, '_');
      activeIds.add(rowId);
      let row = document.getElementById(rowId);

      if (!row) {
        row = document.createElement('div');
        row.id = rowId;
        row.innerHTML = '<div class="col-rank"></div>'
                      + '<div class="col-lap"></div>'
                      + '<div class="col-name"></div>';
        container.appendChild(row);
      }

      const improved = prevBest[drv.name] !== undefined && drv.best_lap < prevBest[drv.name];
      prevBest[drv.name] = drv.best_lap;

      row.className = 'hl-row' + (rank === 1 ? ' pos1' : '');
      if (improved) {
        void row.offsetWidth; // force reflow to re-trigger animation
        row.classList.add('new-best');
      }

      row.querySelector('.col-rank').textContent = rank;
      row.querySelector('.col-lap').textContent  = fmtLap(drv.best_lap);
      row.querySelector('.col-name').textContent = drv.name;

      // Re-order in DOM to match rank
      container.appendChild(row);
    });

    // Remove rows that fell out of top N
    container.querySelectorAll('.hl-row').forEach(r => {
      if (!activeIds.has(r.id)) r.remove();
    });

  }).catch(() => {});
}
setInterval(poll, 1000);
poll();
</script>
</body>
</html>"""

# ── HTTP server ───────────────────────────────────────────────────────────────
class TickerHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path in ("/", "/index.html"):
            body = TICKER_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", len(body))
            self.end_headers()
            self.wfile.write(body)

        elif self.path.startswith("/driverdetail"):
            body = DRIVERDETAIL_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", len(body))
            self.end_headers()
            self.wfile.write(body)

        elif self.path.startswith("/driver"):
            body = DRIVER_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", len(body))
            self.end_headers()
            self.wfile.write(body)

        elif self.path.startswith("/images/"):
            import os as _os, re as _re
            filename = self.path[8:]   # strip /images/
            # Block path traversal — allow only safe filenames
            if not _re.match(r'^[a-zA-Z0-9._-]+$', filename):
                self.send_response(403); self.end_headers(); return
            ext = filename.rsplit(".", 1)[-1].lower()
            stem = filename.rsplit(".", 1)[0]
            # 1) Supabase profile first: /images/tobyhamson.jpg → photo, /images/tobyhamson.txt → profile
            if USE_SUPABASE and _supa and ext in ("jpg", "jpeg", "png", "txt") and not stem.lower().startswith("noimage"):
                try:
                    if ext == "txt":
                        with _race_lock:
                            _cls = race.get("class_name", "")    # chassis is chosen per class (Box Stock -> Kyosho, etc.)
                        card = _supa.driver_card(stem, _cls)
                        data, ct = ((_card_txt(card).encode("utf-8"), "text/plain; charset=utf-8") if card else (None, None))
                    else:
                        data, ct = _supa.headshot_bytes(stem)
                    if data:
                        if VERBOSE:
                            print(f"[IMAGES] supabase {filename!r} ({len(data)} bytes)")
                        self.send_response(200)
                        self.send_header("Content-Type", ct)
                        self.send_header("Content-Length", len(data))
                        self.send_header("Cache-Control", "no-cache")   # new kiosk photos show up
                        self.end_headers()
                        self.wfile.write(data)
                        return
                except Exception as _e:
                    print(f"[IMAGES] supabase lookup failed for {filename!r}: {_e} — using local files")
            # 2) Local files (previous behaviour)
            filepath = _os.path.join(DRIVERS_TXT_DIR if ext == "txt" else DRIVERS_DIR, filename)
            # Fallback: if not found in headshots dir, check the script's own directory
            if not _os.path.isfile(filepath) and ext != "txt":
                fallback = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), filename)
                if _os.path.isfile(fallback):
                    filepath = fallback
            if _os.path.isfile(filepath):
                ct  = {"jpg":"image/jpeg","jpeg":"image/jpeg",
                       "png":"image/png","gif":"image/gif",
                       "txt":"text/plain; charset=utf-8"}.get(ext,"application/octet-stream")
                if ext == "txt":
                    with open(filepath, "r", encoding="utf-8") as _ft:
                        brand_content = _ft.read().strip()
                    print(f"[IMAGES] txt {filename!r} → brand name: {brand_content!r}")
                with open(filepath, "rb") as _f:
                    data = _f.read()
                self.send_response(200)
                self.send_header("Content-Type", ct)
                self.send_header("Content-Length", len(data))
                self.end_headers()
                self.wfile.write(data)
            else:
                if filename.endswith(".txt"):
                    print(f"[IMAGES] 404 txt not found: {_os.path.abspath(filepath)!r}")
                self.send_response(404); self.end_headers()

        elif self.path.startswith("/brands/"):
            import os as _os, re as _re
            filename = self.path[8:]   # strip /brands/
            if not _re.match(r'^[a-zA-Z0-9._-]+$', filename):
                print(f"[BRANDS] 403 bad filename: {filename!r}")
                self.send_response(403); self.end_headers(); return
            filepath = _os.path.join(BRANDS_DIR, filename)
            abs_filepath = _os.path.abspath(filepath)
            if _os.path.isfile(filepath):
                print(f"[BRANDS] 200 serving: {abs_filepath}")
                ext = filename.rsplit(".", 1)[-1].lower()
                ct  = {"jpg":"image/jpeg","jpeg":"image/jpeg",
                       "png":"image/png","gif":"image/gif"}.get(ext,"application/octet-stream")
                with open(filepath, "rb") as _f:
                    data = _f.read()
                self.send_response(200)
                self.send_header("Content-Type", ct)
                self.send_header("Content-Length", len(data))
                self.end_headers()
                self.wfile.write(data)
            else:
                print(f"[BRANDS] 404 not found: {abs_filepath}")
                print(f"[BRANDS]   BRANDS_DIR={_os.path.abspath(BRANDS_DIR)!r}  exists={_os.path.isdir(BRANDS_DIR)}")
                print(f"[BRANDS]   files in dir: {_os.listdir(BRANDS_DIR) if _os.path.isdir(BRANDS_DIR) else 'DIR MISSING'}")
                self.send_response(404); self.end_headers()

        elif self.path.startswith("/race_staging2"):
            body = STAGING2_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", len(body))
            self.end_headers()
            self.wfile.write(body)

        elif self.path == "/hotlaps":
            body = HOTLAPS_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", len(body))
            self.end_headers()
            self.wfile.write(body)

        elif self.path.startswith("/battle"):
            body = BATTLE_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", len(body))
            self.end_headers()
            self.wfile.write(body)

        elif self.path == "/title":
            body = TITLE_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", len(body))
            self.end_headers()
            self.wfile.write(body)

        elif self.path == "/data":
            body = get_race_json().encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Content-Length", len(body))
            self.end_headers()
            self.wfile.write(body)

        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, *args):
        pass  # suppress HTTP access logs

def start_http_server():
    try:
        server = ThreadedHTTPServer(("localhost", HTTP_PORT), TickerHandler)
    except OSError as e:
        print(f"\n{C.RED}✖ Cannot start HTTP server on port {HTTP_PORT}: {e}\n"
              f"  Another copy of this script is probably still running — stop it and retry.{C.RESET}\n")
        os._exit(1)
    server.serve_forever()

# ── Terminal scoreboard ───────────────────────────────────────────────────────
def print_scoreboard():
    with _race_lock:
        drivers = sorted(race["drivers"], key=lambda d: d["pos"])
        status  = race["status"]
        elapsed = race["elapsed"]
        remaining = race["remaining"]
        duration  = race["duration"]
        class_name = race["class_name"]

    sc = C.GREEN if status == "racing" else C.YELLOW if status == "staging" else C.MAGENTA
    print(f"\n{C.BOLD}{C.CYAN}{'═'*70}{C.RESET}")
    print(f"  {C.BOLD}{C.WHITE}{class_name}{C.RESET}  {sc}[{status.upper()}]{C.RESET}")
    print(f"  {C.DIM}Elapsed {fmt_secs(elapsed)}  "
          f"Remaining {fmt_secs(remaining)}  "
          f"Duration {fmt_secs(duration)}{C.RESET}")
    print(f"{C.DIM}  {'POS':<4}{'CAR':<6}{'DRIVER':<24}{'LAPS':<6}"
          f"{'BEST LAP':<11}{'GAP'}{C.RESET}")
    print(f"{C.BOLD}{C.CYAN}{'─'*70}{C.RESET}")
    for d in drivers:
        c = C.GREEN if d["pos"] == 1 else C.YELLOW if d["pos"] <= 3 else C.WHITE
        bl = f"{d['best_lap']:.3f}" if d.get("best_lap") else "-"
        print(f"  {c}{d['pos']:<4}{d['car_num']:<6}{d['name'][:22]:<24}"
              f"{d['laps']:<6}{bl:<11}{d.get('gap','')}{C.RESET}")
    print(f"{C.BOLD}{C.CYAN}{'═'*70}{C.RESET}\n")

# ── Event parsers ─────────────────────────────────────────────────────────────
def generate_staging_page(snapshot, roster_names):
    """Write a self-contained HTML staging/lineup page for an upcoming race."""
    import os
    os.makedirs(RESULTS_DIR, exist_ok=True)

    class_name  = snapshot.get("class_name", "Race")
    event_name  = snapshot.get("event_name", "")
    round_type  = snapshot.get("round_type", "")
    race_num    = snapshot.get("race_num", "")
    total_races = snapshot.get("total_races", "")
    staged_at   = datetime.now().strftime("%Y-%m-%d %H:%M")

    _type_map = {"P": "Practice Round", "Q": "Qualifier Round", "M": "Main", "S": "Seeding Round", "OP": "Open Practice"}
    import re as _re
    _m = _re.match(r'^([A-Za-z]+)(\d*)$', round_type) if round_type else None
    if _m:
        _full = _type_map.get(_m.group(1).upper(), _m.group(1))
        round_label = _full + (" " + _m.group(2) if _m.group(2) else "")
    else:
        round_label = round_type
    if race_num or total_races:
        round_label += ("  " if round_label else "") + f"[{race_num or '?'}/{total_races or '?'}]"

    filename = os.path.join(RESULTS_DIR, "race_staging.html")

    # Build driver rows — use _drivers_by_name for car numbers if available
    with _race_lock:
        drv_map = dict(_drivers_by_name)

    rows_html = ""
    import re as _re_s
    for i, name in enumerate(roster_names, 1):
        car = drv_map.get(name, {}).get("car_num", "")
        car_str = f"#{car}" if car else "–"
        img_base = _re_s.sub(r'[^a-z0-9]', '', name.lower())
        img_src  = f"../headshots/{img_base}.jpg"
        rows_html += f"""
        <tr>
          <td class="photo"><img src="{img_src}" onerror="this.src='../headshots/noimage.jpg';this.onerror=null;" alt=""/></td>
          <td class="pos">{i}</td>
          <td class="car">{car_str}</td>
          <td class="name">{name}</td>
        </tr>"""

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>{class_name} — Staging</title>
<style>
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{
    background: #0a0a12;
    color: #fff;
    font-family: 'Arial Narrow', Arial, sans-serif;
    padding: 24px 16px;
    min-height: 100vh;
  }}
  .outer  {{ display: inline-block; min-width: 0; }}
  .header {{
    border-left: 4px solid #e67e22;
    padding: 10px 14px;
    background: #111122;
    border-radius: 0 6px 6px 0;
    margin-bottom: 20px;
    text-align: center;
  }}
  .class   {{ font-size: 28px; font-weight: 700; text-transform: uppercase; }}
  .round   {{ font-size: 24px; font-weight: 700; color: #ff8c00; margin-top: 6px; }}
  table    {{ border-collapse: collapse; width: 100%; }}
  thead th {{
    font-size: 13px; color: #fff; letter-spacing: 1px; text-transform: uppercase;
    padding: 8px 12px; text-align: center; border-bottom: 1px solid #1a1a2e;
    background: #000;
  }}
  tbody tr {{
    border-left: 3px solid #222;
    border-bottom: 1px solid #0d0d1a;
    background: rgba(10,10,26,0.95);
  }}
  tbody td    {{ padding: 2px 12px; font-size: 20px; white-space: nowrap; text-align: center; }}
  td.photo    {{ width: 56px; padding: 3px 6px; }}
  td.photo img {{ width: 48px; height: 48px; object-fit: cover; border-radius: 50%; border: 2px solid #ff8c00; display: block; }}
  td.pos      {{ font-size: 26px; font-weight: 900; color: #fff; width: 50px; }}
  td.car      {{ font-size: 22px; color: #fff; font-weight: 700; width: 64px; }}
  td.name     {{ font-weight: 700; color: #fff; text-align: left; text-transform: uppercase; }}
</style>
</head>
<body>
<div class="outer">
  <div class="header">
    <div class="class">{class_name}</div>
    {f'<div class="round">{round_label}</div>' if round_label else ''}
  </div>
  <table>
    <thead>
      <tr><th></th><th>Grid</th><th>Car</th><th>Driver</th></tr>
    </thead>
    <tbody>{rows_html}
    </tbody>
  </table>
</div>
</body>
</html>"""

    with open(filename, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"{ts()} {C.GREEN}[STAGING] Saved → {filename}{C.RESET}")


def write_race_status(status):
    """Write normalised race status to STATUS_FILE for OBS Scene Switcher."""
    # Normalise to one of: staging | running | complete
    s = status.lower()
    if s in ("complete", "finished", "done"):
        label = "complete"
    elif s in ("running", "racing"):
        label = "running"
    else:
        label = "staging"
    try:
        with open(STATUS_FILE, "w", encoding="utf-8") as f:
            f.write(label)
        if VERBOSE:
            print(f"{ts()} [STATUS FILE] {label}")
    except Exception as e:
        print(f"{ts()} [STATUS FILE] write error: {e}")


def generate_results_page(snapshot):
    """Write a self-contained HTML results page for a finished race."""
    import os
    os.makedirs(RESULTS_DIR, exist_ok=True)

    class_name  = snapshot.get("class_name", "Race")
    event_name  = snapshot.get("event_name", "")
    round_type  = snapshot.get("round_type", "")
    race_num    = snapshot.get("race_num", "")
    total_races = snapshot.get("total_races", "")
    drivers     = snapshot.get("drivers", [])
    finished_at = datetime.now().strftime("%Y-%m-%d %H:%M")

    # Build round label e.g. "Qualifying 2  18/25"
    _type_map = {"P": "Practice Round", "Q": "Qualifier Round", "M": "Main", "S": "Seeding Round", "OP": "Open Practice"}
    import re as _re
    _m = _re.match(r'^([A-Za-z]+)(\d*)$', round_type) if round_type else None
    if _m:
        _full = _type_map.get(_m.group(1).upper(), _m.group(1))
        round_label = _full + (" " + _m.group(2) if _m.group(2) else "")
    else:
        round_label = round_type
    if race_num or total_races:
        round_label += ("  " if round_label else "") + f"[{race_num or '?'}/{total_races or '?'}]"

    filename = os.path.join(RESULTS_DIR, "race_results.html")

    def fmt_bl(secs):
        if not secs:
            return "–"
        m = int(secs // 60)
        s = secs % 60
        return f"{m}:{s:06.3f}" if m else f"{s:.3f}"

    def _proj_sort_key(d):
        """Sort key: most laps first, then least projected time.
        proj is only trusted when its lap count matches actual laps — a stale
        proj on a DNF driver would otherwise inflate their finishing position."""
        actual_laps = d.get("laps", 0)
        proj = d.get("proj", "") or ""
        import re as _re2
        m = _re2.match(r'^(\d+)/(\d+):(\d{2})\.(\d+)', proj)
        if m:
            proj_laps = int(m.group(1))
            secs      = int(m.group(2)) * 60 + float(f"{m.group(3)}.{m.group(4)}")
            # Only use proj when lap count is plausible (within 1 of actual)
            if abs(proj_laps - actual_laps) <= 1:
                return (0, -proj_laps, secs)
        # Fallback: sort by actual laps desc
        return (1, -actual_laps, 0)

    sorted_drivers = sorted(drivers, key=_proj_sort_key)

    def name_to_img(name):
        base = _re.sub(r'[^a-z0-9]', '', name.lower())
        return f"../headshots/{base}.jpg"

    def start_pos_label(d):
        name = d.get("name", "")
        grid = _grid_positions.get(name)
        if grid is not None:
            return f"P{grid}"
        car = d.get("car_num", "")
        return f"#{car}" if car else "–"

    border_colors  = {1: "#ff8c00", 2: "#bdc3c7", 3: "#cd7f32"}
    is_qualifying  = round_type.upper().startswith("Q")

    total_drivers = len(sorted_drivers)
    cards_html = ""
    for finish_pos, d in enumerate(sorted_drivers, start=1):
        name      = d.get("name", "")
        best_lap  = fmt_bl(d.get("best_lap"))
        proj      = d.get("proj", "–") or "–"
        img_src   = name_to_img(name)
        start_lbl = start_pos_label(d)
        border    = border_colors.get(finish_pos, "#2c2c3e")
        epd_val   = d.get("epd", "")
        eqp_inline = f'&nbsp;&nbsp;<span class="lbl">EQP</span><span class="val">{epd_val}</span>' \
                     if is_qualifying and epd_val not in ("", None) else ""
        # Insert invisible spacer(s) before the last row's cards to center them:
        #   % 3 == 1: one spacer → lone card lands in column 2
        #   % 3 == 2: one spacer → pair lands in columns 2 and 3
        if finish_pos == total_drivers and total_drivers % 3 == 1:
            cards_html += '\n    <div style="visibility:hidden"></div>'
        elif finish_pos == total_drivers - 1 and total_drivers % 3 == 2:
            cards_html += '\n    <div style="visibility:hidden"></div>'

        cards_html += f"""
    <div class="card" style="border-left-color:{border}">
      <div class="finish-pos" style="color:#ffffff">{finish_pos}</div>
      <img class="driver-photo" src="{img_src}"
           onerror="this.src='../headshots/noimage.jpg';this.onerror=null;" alt=""/>
      <div class="driver-info">
        <div class="driver-name">{name.upper()}</div>
        <div class="detail-row">
          <span class="lbl">Started</span><span class="val">{start_lbl}</span>{eqp_inline}
        </div>
        <div class="detail-row">
          <span class="lbl">Best</span><span class="val">{best_lap}</span>
        </div>
        <div class="detail-row proj-row">
          <span class="val-proj">{proj}</span>
        </div>
      </div>
    </div>"""

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>{class_name} — Results</title>
<style>
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{
    background: #0a0a12;
    color: #fff;
    font-family: 'Arial Narrow', Arial, sans-serif;
    padding: 24px 16px;
    min-height: 100vh;
  }}
  .header {{
    border-left: 4px solid #ff8c00;
    padding: 10px 20px;
    background: #111122;
    border-radius: 0 6px 6px 0;
    margin-bottom: 24px;
  }}
  .class-name {{ font-size: 28px; font-weight: 700; text-transform: uppercase; color: #fff; }}
  .round-label {{ font-size: 20px; font-weight: 700; color: #ff8c00; margin-top: 4px; }}
  .grid {{
    display: grid;
    grid-template-columns: 1fr 1fr 1fr;
    gap: 8px;
  }}
  .card {{
    display: flex;
    flex-direction: row;
    align-items: center;
    gap: 8px;
    background: rgba(18,18,32,0.98);
    border-left: 5px solid #333;
    padding: 8px 10px 8px 8px;
    border-radius: 0 6px 6px 0;
    min-width: 0;
  }}
  .finish-pos {{
    font-size: 44px;
    font-weight: 900;
    min-width: 48px;
    text-align: center;
    flex-shrink: 0;
    line-height: 1;
  }}
  .driver-photo {{
    height: 64px;
    width: auto;
    object-fit: cover;
    object-position: top center;
    flex-shrink: 0;
    border-radius: 3px;
  }}
  .driver-info {{
    display: flex;
    flex-direction: column;
    gap: 3px;
    min-width: 0;
    flex: 1;
  }}
  .driver-name {{
    font-size: 18px;
    font-weight: 900;
    color: #fff;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    letter-spacing: 0.5px;
  }}
  .detail-row {{
    display: flex;
    align-items: baseline;
    gap: 6px;
    font-size: 15px;
  }}
  .lbl {{
    color: #888;
    font-weight: 700;
    text-transform: uppercase;
    font-size: 11px;
    letter-spacing: 1px;
    min-width: 34px;
  }}
  .val {{
    color: #e0e0e0;
    font-variant-numeric: tabular-nums;
  }}
  .proj-row {{ margin-top: 2px; }}
  .val-proj {{
    color: #74b9ff;
    font-size: 17px;
    font-weight: 700;
    font-variant-numeric: tabular-nums;
  }}
  .finished-at {{
    margin-top: 18px;
    font-size: 13px;
    color: #555;
    text-align: right;
  }}
</style>
</head>
<body>
  <div class="header">
    <div class="class-name">{class_name}</div>
    {f'<div class="round-label">{round_label}</div>' if round_label else ''}
  </div>
  <div class="grid">{cards_html}
  </div>
  <div class="finished-at">Finished {finished_at}</div>
</body>
</html>"""

    with open(filename, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"{ts()} {C.GREEN}[RESULTS] Saved → {filename}{C.RESET}")


def generate_eqp_page(snapshot):
    """Write a per-class EQP #1 spotlight page (qualifying only)."""
    import os, re as _re
    round_type = snapshot.get("round_type", "")
    if not round_type.upper().startswith("Q"):
        return  # only for qualifying heats

    drivers    = snapshot.get("drivers", [])
    class_name = snapshot.get("class_name", "")

    # Find the driver holding EQP position 1
    eqp1 = next((d for d in drivers if d.get("epd") == 1), None)
    if not eqp1:
        print(f"{ts()} {C.YELLOW}[EQP] No EQP-1 driver found — skipping page{C.RESET}")
        return

    global _tq_name
    name  = eqp1.get("name", "")
    _tq_name = name
    print(f"{ts()} {C.CYAN}[TQ] Set → {_tq_name!r}{C.RESET}")
    proj  = eqp1.get("proj", "") or ""
    # Extract pace (time portion of "15/4:02.644")
    _pm = _re.match(r'^\d+/(\d+:\d{2}\.\d+)', proj)
    pace = _pm.group(1) if _pm else proj

    # Driver photo path (relative to results dir)
    img_base = _re.sub(r'[^a-z0-9]', '', name.lower())
    img_src  = f"../headshots/{img_base}.jpg"

    # Filename: strip "(Heat X/Y)" and sanitise class name
    base_class = _re.sub(r'\s*\(Heat \d+/\d+\)', '', class_name).strip()
    safe_class = _re.sub(r'[^a-zA-Z0-9]', '', base_class.lower())
    os.makedirs(RESULTS_DIR, exist_ok=True)
    filename = os.path.join(RESULTS_DIR, "eqp1.html")

    html = f"""<!DOCTYPE html>
<html><head><meta charset="utf-8">
<title>EQP #1 – {base_class}</title>
<style>
  * {{ margin:0; padding:0; box-sizing:border-box; }}
  body {{
    background: #0d0d1a;
    color: #fff;
    font-family: 'Arial Narrow', Arial, sans-serif;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    height: 100vh;
    text-align: center;
  }}
  .badge {{
    font-size: 18px;
    font-weight: 700;
    letter-spacing: 4px;
    color: #ff8c00;
    text-transform: uppercase;
    margin-bottom: 12px;
  }}
  .class-label {{
    font-size: 20px;
    color: #fff;
    letter-spacing: 2px;
    text-transform: uppercase;
    margin-bottom: 24px;
  }}
  .photo {{
    width: 180px;
    height: 180px;
    object-fit: cover;
    border-radius: 50%;
    border: 4px solid #ff8c00;
    margin-bottom: 20px;
  }}
  .driver-name {{
    font-size: 36px;
    font-weight: 900;
    letter-spacing: 2px;
    text-transform: uppercase;
    margin-bottom: 10px;
  }}
  .pace-row {{
    font-size: 20px;
    color: #aaa;
  }}
  .pace-val {{
    color: #2ecc71;
    font-weight: 700;
    margin-left: 8px;
  }}
</style>
</head>
<body>
  <div class="badge">Class Top Qualifier</div>
  <div class="class-label">{base_class}</div>
  <img class="photo" src="{img_src}"
       onerror="this.src='../headshots/noimage.jpg';this.onerror=null;" alt=""/>
  <div class="driver-name">{name.upper()}</div>
  <div class="pace-row">Pace <span class="pace-val">{pace}</span></div>
</body>
</html>"""

    with open(filename, "w", encoding="utf-8") as fh:
        fh.write(html)
    print(f"{ts()} {C.GREEN}[EQP] Saved → {filename}{C.RESET}")


def parse_race_data(raw):
    global _field_dump_done, _race_data_dump_done
    f = raw.split("|")
    g = lambda i, d="": f[i] if i < len(f) else d
    new_id         = g(1)
    new_class_name = g(0)   # includes heat e.g. "40+ 2wd Buggy (Heat 2/4)"
    new_status     = g(2)

    # One-time field dump so we can identify qualifier/race-number field positions
    if not _race_data_dump_done:
        print(f"{ts()} {C.CYAN}[RACE DATA FIELDS]{C.RESET}")
        for i, v in enumerate(f):
            print(f"  [{i}] = {repr(v)}")
        _race_data_dump_done = True

    with _race_lock:
        old_id         = race.get("race_id", "")
        old_class_name = race.get("class_name", "")
        old_status     = race.get("status", "")

    import re as _re2
    def _base_class(name):
        return _re2.sub(r'\s*\(Heat \d+/\d+\)', '', name).strip()

    if _base_class(new_class_name) != _base_class(old_class_name):
        global _tq_name
        _tq_name = ""
        print(f"{ts()} {C.YELLOW}[TQ] Cleared — class changed to {_base_class(new_class_name)!r}{C.RESET}")

    # Generate results page when race transitions into a finished state
    _finished_states = ("complete", "finished", "done")
    if new_status.lower() in _finished_states and old_status.lower() not in _finished_states:
        with _race_lock:
            snapshot = dict(race)
        threading.Thread(target=generate_results_page, args=(snapshot,), daemon=True).start()
        threading.Thread(target=generate_eqp_page,     args=(snapshot,), daemon=True).start()

    # Only clear drivers when a genuinely new race is staging/waiting.
    # Ignore race_id changes that are just the server marking a race complete —
    # those transitions keep the same class_name and arrive with a non-staging status.
    heat_changed = (new_id != old_id or new_class_name != old_class_name)

    if heat_changed:
        # Always reset the EPD roster on any heat change so stale drivers
        # from a previous heat can never bleed through via _heat_driver_names.
        global _epd_first_fired, _field_dump_done, _staging_page_done, _last_elapsed
        _heat_driver_names.clear()
        _epd_positions.clear()
        _epd_prev.clear()
        _grid_positions.clear()
        _epd_first_fired   = False
        _field_dump_done   = False
        _staging_page_done = False
        _last_elapsed      = 0

    incoming_new_race = heat_changed and new_status in ("staging", "waiting", "")
    if incoming_new_race:
        with _race_lock:
            _drivers_by_name.clear()
            race["drivers"] = []
        print(f"{ts()} {C.CYAN}[NEW HEAT] Cleared driver list → {new_class_name}{C.RESET}")

    # Field positions for round/race info (confirmed via [RACE DATA FIELDS] dump)
    # Typical LiveRC layout: [4]=round_num [5]=total_rounds [6]=race_num [7]=total_races [8]=round_type
    def parse_duration(val):
        """Parse duration as plain seconds ('300') or m:ss ('5:00')."""
        val = (val or "").strip()
        if not val:
            return 0
        if ":" in val:
            try:
                m, s = val.split(":", 1)
                return int(m) * 60 + int(s)
            except (ValueError, TypeError):
                return 0
        try:
            return int(val)
        except (ValueError, TypeError):
            return 0

    dur = parse_duration(g(3))
    set_race(
        class_name   = g(0),
        race_id      = new_id,
        status       = new_status,
        duration     = dur,
        event_name   = g(12),
        round_type   = g(6),    # e.g. "Q2", "M1"
        round_num    = "",      # embedded in round_type
        race_num     = g(4),    # e.g. "18"
        total_races  = g(5),    # e.g. "25"
    )
    write_race_status(new_status)
    sc = C.GREEN if new_status == "racing" else C.YELLOW if new_status == "staging" else C.MAGENTA
    print(f"{ts()} {sc}[RACE] {g(0)}  status={new_status}  "
          f"duration={fmt_secs(dur)}{C.RESET}")

_FINISHED_STATES = ("complete", "finished", "done")

def parse_clock_data(raw):
    # The browser now manages its own 1-second local clock, so the server value
    # is only used to seed elapsed when the race first goes live (mid-race join).
    # We still update the JSON so the browser can read it on that first live poll.
    f = raw.split("|")
    new_elapsed = int(f[0]) if f and f[0].isdigit() else 0
    with _race_lock:
        dur    = race["duration"]
        status = race["status"]
    if status.lower() in _FINISHED_STATES:
        return   # browser handles frozen display; don't overwrite with server 0
    remaining = max(0, dur - new_elapsed)
    set_race(elapsed=new_elapsed, remaining=remaining)

_lap_hist_printed = False   # debug: print raw format once

def _parse_last_lap(lap_history):
    """Extract last lap time (seconds) from field[22] tilde/slash lap history."""
    global _lap_hist_printed
    if not lap_history:
        return None
    if not _lap_hist_printed:
        print(f"{ts()} {C.CYAN}[LAP HIST raw] {repr(lap_history[:300])}{C.RESET}")
        _lap_hist_printed = True
    segments = [s for s in lap_history.split("/") if s.strip()]
    if not segments:
        return None
    parts = segments[-1].split("~")
    if len(parts) < 2:
        return None
    try:
        val = float(parts[-2])          # second-to-last tilde field
        return val if val > 0 else None
    except (ValueError, IndexError):
        return None


def parse_driver_data(raw):
    global _field_dump_done

    try:
        obj = json.loads(raw)
    except json.JSONDecodeError:
        return

    def to_secs(v):
        try:
            v = float(v)
            return v if v > 0 else None
        except (ValueError, TypeError):
            return None

    # Field dump — fires once when P1 has completed at least 1 lap (so lap
    # history fields are populated and we can identify the last-lap field).
    if not _field_dump_done:
        for key, value in obj.items():
            if key == "p1":
                fields = value.split("|")
                laps = int(fields[3]) if len(fields) > 3 and fields[3].isdigit() else 0
                if laps > 0:
                    print(f"\n{C.CYAN}── RAW FIELD MAP (p1, laps={laps}) ─────────────────{C.RESET}")
                    for i, v in enumerate(fields[:30]):
                        print(f"  [{i:2d}] {repr(v)}")
                    print(f"{C.CYAN}────────────────────────────────────────────────────{C.RESET}\n")
                    _field_dump_done = True
                break

    with _race_lock:
        for key, value in obj.items():
            if not key.startswith("p"):
                continue
            pos = int(key[1:])
            f   = value.split("|")
            g   = lambda i, d="": f[i] if i < len(f) else d

            name = g(1)
            if not name:
                continue

            # Skip drivers not in the current heat's EPD roster (not applied in Open Practice)
            is_op = race.get("round_type", "").upper().startswith("OP")
            if _heat_driver_names and not is_op and not _in_roster(name):
                print(f"{ts()} {C.YELLOW}[FILTER] '{name}' (p{pos}) not in EPD roster — "
                      f"roster={sorted(_heat_driver_names)}{C.RESET}")
                continue

            # Retrieve existing entry so partial updates don't wipe previous data
            entry = _drivers_by_name.get(name, {
                "name":     name,
                "pos":      pos,
                "grid_pos": pos,   # starting grid position — locked once laps > 0
                "car_num":  "",
                "laps":     0,
                "last_lap": None,
                "best_lap": None,
                "proj":     "",
                "race_id":  race.get("race_id", ""),
            })

            # Confirmed field mapping from raw field dump:
            # [1] = driver name   [2] = car number   [3] = laps completed
            # [4] = best lap (s)  [5] = driver elapsed (not gap) [22] = lap history
            # proj = auto-detected "laps/time" field, e.g. "15/4:02.644"
            # gap is calculated client-side from proj values relative to P1
            new_car      = g(2)                   # field[2] = car number
            new_laps     = int(g(3) or 0)         # field[3] = laps completed
            new_best_lap = to_secs(g(4))          # field[4] = best lap time (seconds)
            new_last_lap = _parse_last_lap(g(22)) # field[22] = lap history
            new_proj     = _find_proj(f)          # auto-detect projected laps/time

            entry["pos"]  = pos
            entry["laps"] = new_laps if new_laps > 0 else entry.get("laps", 0)
            if new_proj:
                entry["proj"] = new_proj

            # Only overwrite times when the incoming value is non-null
            if new_last_lap:
                entry["last_lap"] = new_last_lap
            if new_best_lap:
                # Best lap should only ever decrease; guard against bad values
                if entry["best_lap"] is None or new_best_lap < entry["best_lap"]:
                    entry["best_lap"] = new_best_lap
            if new_car:
                entry["car_num"] = new_car

            entry["race_id"]  = race.get("race_id", "")
            entry["last_seen"] = time.time()
            _drivers_by_name[name] = entry

        _flush_drivers()

    if race.get("status") not in ("running", "racing"):
        print_scoreboard()

def parse_epd_driver(raw):
    global _epd_first_fired
    try:
        obj = json.loads(raw)
    except json.JSONDecodeError:
        return
    if not obj:
        return

    # EPD key is e1, e2, e3... where the number IS the estimated overall position.
    # f[3]=name (same layout as driver data p1/p2 keys)
    new_entries = {}   # name -> estimated_position (int)
    for key, value in obj.items():
        if not key.startswith("e"):
            continue
        try:
            epd_pos = int(key[1:])   # e1 -> 1, e12 -> 12
        except (ValueError, IndexError):
            continue
        f    = value.split("|")
        name = f[3] if len(f) > 3 else ""
        if not name:
            continue
        new_entries[name] = epd_pos
        if VERBOSE:
            print(f"  EPD key={key} pos={epd_pos} name={name} raw={value[:60]}")

    if VERBOSE:
        for key, value in sorted(obj.items()):
            f = value.split("|")
            print(f"  {C.DIM}EPD {key}: grid={f[0] if f else '?'}  "
                  f"name={f[3] if len(f)>3 else ''}{C.RESET}")

    if new_entries:
        _heat_driver_names.update(new_entries.keys())
        for name, new_pos in new_entries.items():
            old_pos = _epd_positions.get(name)
            if old_pos is not None and old_pos != new_pos:
                _epd_prev[name] = old_pos   # remember where they were
            _epd_positions[name] = new_pos
        if not _epd_first_fired:
            _epd_first_fired = True
            ordered = [name for name, _ in sorted(new_entries.items(), key=lambda x: x[1])]
            print(f"{ts()} {C.CYAN}[EPD ROSTER] {len(ordered)} drivers: {ordered}{C.RESET}")

# ── Event router ──────────────────────────────────────────────────────────────
EVENT_MAP = {
    "updateRaceData":                    parse_race_data,
    "updateClockData":                   parse_clock_data,
    "updateDriverData":                  parse_driver_data,
    "updateEstimatedPositionDataDriver": parse_epd_driver,
}

SILENT_EVENTS = {
    "updateSeasonPointsDataDriver",
    "updateEstimatedPositionDataHeader",
    "joinedRoom",
}

# ── Record / replay harness ───────────────────────────────────────────────────
# Record:  python liverc_ticker.py --record            (live, saves to recordings/)
# Replay:  python liverc_ticker.py --replay FILE [--speed 4] [--loop]
# Each line of a recording is JSON: {"t": seconds_since_start, "event": ..., "args": [...]}
_rec_fh    = None
_rec_start = 0.0
_rec_lock  = threading.Lock()
_rec_count = 0

def start_recording(path=None):
    global _rec_fh, _rec_start
    os.makedirs("recordings", exist_ok=True)
    path = path or os.path.join("recordings",
                                datetime.now().strftime("race_%Y%m%d_%H%M%S.jsonl"))
    _rec_fh    = open(path, "w", encoding="utf-8", buffering=1)
    _rec_start = time.time()
    print(f"{ts()} {C.MAGENTA}[REC] Recording events → {path}{C.RESET}")
    return path

def _record_event(event, args):
    if _rec_fh is None:
        return
    line = json.dumps({"t": round(time.time() - _rec_start, 3),
                       "event": event, "args": args})
    global _rec_count
    with _rec_lock:
        _rec_fh.write(line + "\n")
        _rec_count += 1
        n = _rec_count
    if n in (1, 5, 25) or n % 100 == 0:
        print(f"{ts()} {C.MAGENTA}[REC] {n} events recorded{C.RESET}")

def replay_file(path, speed=1.0, loop=False):
    """Feed a recording through dispatch() with the original timing (divided by speed)."""
    with open(path, "r", encoding="utf-8") as fh:
        events = [json.loads(l) for l in fh if l.strip()]
    if not events:
        print(f"{ts()} {C.RED}[REPLAY] {path} is empty{C.RESET}")
        return
    print(f"{ts()} {C.MAGENTA}[REPLAY] {len(events)} events, "
          f"{events[-1]['t']:.0f}s of data, speed x{speed}{C.RESET}")
    while True:
        t0 = time.time()
        for ev in events:
            wait = ev["t"] / speed - (time.time() - t0)
            if wait > 0:
                time.sleep(wait)
            dispatch(ev["event"], ev["args"], _replaying=True)
        print(f"{ts()} {C.MAGENTA}[REPLAY] finished{C.RESET}")
        if not loop:
            break
        time.sleep(2)

def dispatch(event, args, _replaying=False):
    if not _replaying:
        _record_event(event, args)
    data = args[0] if args else ""
    if VERBOSE:
        print(f"{ts()} {C.DIM}[{event}] {str(data)[:200]}{C.RESET}")
    handler = EVENT_MAP.get(event)
    if handler:
        try:
            handler(data)
        except Exception as ex:
            print(f"{ts()} {C.RED}Handler error ({event}): {ex}{C.RESET}")
    elif event not in SILENT_EVENTS:
        print(f"{ts()} {C.YELLOW}[unknown event: {event}] {str(data)[:200]}{C.RESET}")

# ── Socket.IO v0.9 ────────────────────────────────────────────────────────────
_heartbeat_interval = 25

def emit(ws, event, *args):
    payload = json.dumps({"name": event, "args": list(args)})
    ws.send(f"5:::{payload}")

def start_heartbeat(ws, interval):
    def beat():
        while True:
            time.sleep(max(interval - 5, 10))
            try:
                ws.send("2::")
            except Exception:
                break
    threading.Thread(target=beat, daemon=True).start()

def on_open(ws):
    print(f"{ts()} {C.GREEN}✔ WebSocket connected{C.RESET}")
    start_heartbeat(ws, _heartbeat_interval)
    emit(ws, "joinTrack", TRACK_ID)

def on_message(ws, message):
    parts    = message.split(":", 3)
    msg_type = parts[0]
    data     = parts[3] if len(parts) > 3 else ""

    if msg_type == "1":
        print(f"{ts()} {C.GREEN}✔ Socket.IO session established{C.RESET}")
    elif msg_type == "2":
        ws.send("2::")
    elif msg_type == "5":
        try:
            payload = json.loads(data)
            dispatch(payload.get("name", ""), payload.get("args", []))
        except json.JSONDecodeError:
            if VERBOSE:
                print(f"{ts()} {C.DIM}[unparseable] {message[:200]}{C.RESET}")
    elif msg_type == "0":
        print(f"{ts()} {C.RED}[server disconnect] {data}{C.RESET}")

def on_error(ws, error):
    print(f"{ts()} {C.RED}[ws error] {error}{C.RESET}")

def on_close(ws, code, msg):
    print(f"{ts()} {C.RED}[ws closed] code={code}{C.RESET}")

# ── Handshake + connect ───────────────────────────────────────────────────────
def connect():
    global _heartbeat_interval
    hdrs = {
        "Origin": ORIGIN, "Referer": REFERER,
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                      "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    }
    hs_url = (f"https://{SOCKET_HOST}/socket.io/1/"
              f"?userType={USER_TYPE}&t={int(time.time()*1000)}")
    print(f"Handshaking...")
    r = requests.get(hs_url, headers=hdrs, timeout=10)
    r.raise_for_status()
    parts = r.text.strip().split(":")
    session_id = parts[0]
    if len(parts) > 1 and parts[1].isdigit():
        _heartbeat_interval = int(parts[1])
    print(f"  session={session_id}  heartbeat={_heartbeat_interval}s")

    ws_url = (f"wss://{SOCKET_HOST}/socket.io/1/websocket/{session_id}"
              f"?userType={USER_TYPE}")
    print(f"  ws={ws_url}\n")

    ws = websocket.WebSocketApp(
        ws_url,
        on_open=on_open, on_message=on_message,
        on_error=on_error, on_close=on_close,
        header=[f"Origin: {ORIGIN}", f"Referer: {REFERER}",
                "User-Agent: Mozilla/5.0 Chrome/124.0.0.0 Safari/537.36"],
    )
    ws.run_forever(ping_interval=0)

# ── Main ──────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="LiveRC race ticker")
    ap.add_argument("--record", nargs="?", const="", metavar="FILE",
                    help="record live events to recordings/ (or FILE)")
    ap.add_argument("--replay", metavar="FILE", help="replay a recording instead of connecting")
    ap.add_argument("--speed", type=float, default=1.0, help="replay speed multiplier")
    ap.add_argument("--loop",  action="store_true", help="loop the replay forever")
    ap.add_argument("--track",    help="track subdomain override, e.g. elite")
    ap.add_argument("--track-id", help="track ID override, e.g. t1234")
    args = ap.parse_args()

    if args.track:
        TRACK_SUBDOMAIN = args.track
        ORIGIN  = f"https://{TRACK_SUBDOMAIN}.liverc.com"
        REFERER = f"https://{TRACK_SUBDOMAIN}.liverc.com/live/scoring/"
    if args.track_id:
        TRACK_ID = args.track_id

    print(f"{C.BOLD}{C.CYAN}LiveRC Race Ticker{C.RESET}")
    print(f"Track : {TRACK_SUBDOMAIN}.liverc.com  |  Track ID: {TRACK_ID}")
    print(f"Socket: {SOCKET_HOST}")
    print(f"HTTP  : http://localhost:{HTTP_PORT}               ← OBS ticker")
    print(f"        http://localhost:{HTTP_PORT}/title         ← OBS title bar")
    print(f"        http://localhost:{HTTP_PORT}/driver?pos=1  ← OBS driver card")
    if USE_SUPABASE and _supa:
        print(f"Photos: Supabase profiles ({_supa.SUPABASE_URL}), local folders as fallback\n")
    elif USE_SUPABASE:
        print(f"{C.YELLOW}Photos: headshots.py not found next to this script — using local folders only{C.RESET}\n")
    else:
        print("Photos: local folders only (USE_SUPABASE = False)\n")

    threading.Thread(target=start_http_server, daemon=True).start()
    print(f"{C.GREEN}✔ HTTP server started at http://localhost:{HTTP_PORT}{C.RESET}\n")

    if args.replay:
        try:
            replay_file(args.replay, args.speed, args.loop)
            print("Replay done — HTTP server still running. Ctrl+C to quit.")
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\nStopped.")
        raise SystemExit

    if args.record is not None:
        start_recording(args.record or None)

    while True:
        try:
            connect()
        except KeyboardInterrupt:
            print("\nStopped.")
            break
        except Exception as e:
            print(f"{ts()} {C.RED}Error: {e} — retrying in 5s{C.RESET}")
            time.sleep(5)
