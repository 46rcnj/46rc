"""
headshots.py — driver profiles + headshot photos from Supabase, for liverc_ticker.py

Drop this file next to liverc_ticker.py. Standard library only (no pip installs).

    import headshots
    card = headshots.driver_card("TOBY HAMSON")     # dict or None
    path = headshots.headshot_file("TOBY HAMSON")   # local .jpg path (or your no-image file)

Photos are downloaded once and kept in ./headshot_cache, so OBS gets them instantly
and the ticker keeps working if the venue internet drops. A driver who takes a new
photo at the kiosk gets a new file name, so the new photo is picked up automatically
(profiles are re-checked every few minutes).

Quick test from Terminal:
    python3 headshots.py "TOBY HAMSON"
"""
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

# ▼▼ Same values as index.html / admin.html (publishable key — never the secret/service_role key) ▼▼
SUPABASE_URL = os.environ.get("SUPABASE_URL", "https://vzzfmwixeyclbbgpqaku.supabase.co")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "sb_publishable_wDj1CbxQhR3ig0FIlvTttg_2L7A2Hen")
# ▲▲ ------------------------------------------------------------------------------------- ▲▲

BUCKET = "headshots"
CACHE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "headshot_cache")
NO_IMAGE = os.environ.get("HEADSHOT_NO_IMAGE", "")   # optional path to a placeholder image
FOUND_TTL = 300      # seconds before re-checking a driver's profile (picks up new kiosk photos)
MISSING_TTL = 120    # seconds before re-checking a name that wasn't found
TIMEOUT = 5          # seconds per network request

_cards = {}          # (name key, class key) -> (expires_at, card or None)
_lock = threading.Lock()


def _key(name):
    """Same person = same letters in 'first then last' order: 'HAMSON, TOBY' == 'TOBY HAMSON'."""
    name = (name or "").strip().upper()
    if "," in name:
        last, first = name.split(",", 1)
        name = first + last
    return re.sub(r"[^A-Z]", "", name)


def _request(url, data=None):
    headers = {"apikey": SUPABASE_KEY, "Authorization": "Bearer " + SUPABASE_KEY}
    if data is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(data).encode()
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
        return r.read()


def _class_key(class_name):
    """'17.5 2WD Buggy (Heat 2/4)' and '17.5 2wd buggy' are the same class."""
    c = re.sub(r"\(\s*heat\s*\d+\s*/\s*\d+\s*\)", "", (class_name or "").lower())
    return re.sub(r"[^a-z0-9]", "", c)


def driver_card(name, class_name=None):
    """Profile for a LiveRC name ('TOBY HAMSON' or 'HAMSON, TOBY'), or None if not found.
    Pass the current LiveRC class name to get the chassis the driver runs IN THAT CLASS
    (a class with a fixed brand, e.g. Box Stock -> Kyosho, wins; then the driver's entry for
    that class; then their default brand).
    Keys: liverc_name, first_name, last_name, hometown, state, sponsors, photo_path, chassis, photo_url"""
    k = _key(name)
    if not k:
        return None
    ck = (k, _class_key(class_name))
    now = time.time()
    with _lock:
        hit = _cards.get(ck)
        if hit and hit[0] > now:
            return hit[1]
    try:
        body = {"p_name": name}
        if ck[1]:
            body["p_class"] = class_name
        try:
            rows = json.loads(_request(f"{SUPABASE_URL}/rest/v1/rpc/driver_card", body))
        except urllib.error.HTTPError as e:     # old driver_card(p_name) without p_class: retry without it
            if "p_class" not in body or e.code not in (400, 404):
                raise
            rows = json.loads(_request(f"{SUPABASE_URL}/rest/v1/rpc/driver_card", {"p_name": name}))
        card = rows[0] if rows else None
        if card:
            card["photo_url"] = photo_url(card.get("photo_path"))
        ttl = FOUND_TTL if card else MISSING_TTL
    except Exception as e:                       # network down etc.: keep using what we had
        print(f"[headshots] lookup failed for {name!r}: {e}")
        return hit[1] if hit else None
    with _lock:
        _cards[ck] = (now + ttl, card)
    return card


def photo_url(photo_path):
    """Public web address of a stored headshot (usable directly in an OBS Browser source)."""
    if not photo_path:
        return None
    return f"{SUPABASE_URL}/storage/v1/object/public/{BUCKET}/{urllib.parse.quote(photo_path)}"


def headshot_file(name):
    """Local file path of the driver's current headshot (downloaded once, then reused).
    Returns NO_IMAGE (or None) if the driver has no photo or can't be found."""
    card = driver_card(name)
    if not card or not card.get("photo_path"):
        return NO_IMAGE or None
    os.makedirs(CACHE_DIR, exist_ok=True)
    local = os.path.join(CACHE_DIR, card["photo_path"].replace("/", "_"))
    if not os.path.exists(local):
        try:
            data = _request(card["photo_url"])
            tmp = local + ".part"
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, local)
        except Exception as e:
            print(f"[headshots] photo download failed for {name!r}: {e}")
            return NO_IMAGE or None
    return local


def headshot_bytes(name):
    """(bytes, content_type) of the headshot, for serving from your own HTTP handler; (None, None) if none."""
    path = headshot_file(name)
    if not path or not os.path.exists(path):
        return None, None
    ctype = "image/png" if path.lower().endswith(".png") else "image/jpeg"
    with open(path, "rb") as f:
        return f.read(), ctype


def prefetch(names):
    """Warm the cache for a whole heat in the background (call when a new race/heat loads)."""
    def run():
        for n in names:
            headshot_file(n)
    threading.Thread(target=run, daemon=True).start()


if __name__ == "__main__":
    import sys
    who = " ".join(sys.argv[1:]) or "TOBY HAMSON"
    c = driver_card(who)
    print(json.dumps(c, indent=2) if c else f"No profile found for {who!r}")
    print("Local photo:", headshot_file(who))
