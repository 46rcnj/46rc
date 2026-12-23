#!/usr/bin/env bash
# =============================================================================
# liverc_names.sh - pull every driver name from a LiveRC track's Entry Lists,
#                   load them into the kiosk's public.liverc_names table, and
#                   record which drivers raced at that track (public.track_drivers).
#
# Usage:
#   ./liverc_names.sh <track> [options]
#
#   <track>            the LiveRC subdomain, e.g. lcrc  ->  https://lcrc.liverc.com
#
# Options:
#   -t, --track NAME   the kiosk track this LiveRC site belongs to, as named on the
#                      admin page (e.g. "Park Lane"). Only needed the first time for
#                      a site whose name differs from the track's; it's remembered.
#                      Without it, "lcrc" finds the track named LCRC.
#   -o, --out FILE     SQL file to write        (default: liverc_names_<track>.sql)
#       --csv FILE     also write a CSV: Driver,Last Name,First Name,Class
#       --load         run the SQL against your database with psql afterwards
#   -j, --jobs N       pages to download at once (default: 4)
#       --keep         keep the downloaded pages (printed at the end)
#       --from-dir DIR re-use pages kept by an earlier --keep run (no download)
#   -h, --help         show this help
#
# Examples:
#   ./liverc_names.sh lcrc                                       # writes liverc_names_lcrc.sql
#   ./liverc_names.sh parklanehobbies --track "Park Lane" --load # first run for Park Lane
#   ./liverc_names.sh parklanehobbies --load                     # later runs
#   ./liverc_names.sh lcrc --csv lcrc_classes.csv
#
# Before the first run, run track_drivers_setup.sql once in Supabase -> SQL Editor.
#
# Loading (--load) needs psql and your Supabase database connection string:
#   Supabase -> Project Settings -> Database -> Connection string -> "Session pooler"
#   (looks like postgresql://postgres.<project-id>:<password>@aws-0-....pooler.supabase.com:5432/postgres)
# The script asks for it each time and never saves it. To skip the prompt for one
# terminal session you can run:  export LIVERC_DB_URL='postgresql://...'
#
# Without --load, open the .sql file in Supabase -> SQL Editor and press Run.
# It only ADDS names (existing names are left alone) and refreshes that track's
# driver list, so it is safe to run every week.
#
# Needs: bash, curl, python3 (standard library only); psql only for --load.
# =============================================================================
set -euo pipefail

usage() { sed -n '2,/^# =====/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit "${1:-0}"; }
die()   { echo "Error: $*" >&2; exit 1; }

TRACK=""; KIOSK_TRACK=""; OUT=""; CSV=""; LOAD=0; JOBS=4; KEEP=0; FROM_DIR=""
while [ $# -gt 0 ]; do
  case "$1" in
    -t|--track) KIOSK_TRACK="${2:?--track needs the kiosk track name}"; shift 2 ;;
    -o|--out)   OUT="${2:?--out needs a file name}"; shift 2 ;;
    --csv)      CSV="${2:?--csv needs a file name}"; shift 2 ;;
    --load)     LOAD=1; shift ;;
    -j|--jobs)  JOBS="${2:?--jobs needs a number}"; shift 2 ;;
    --keep)     KEEP=1; shift ;;
    --from-dir) FROM_DIR="${2:?--from-dir needs a folder}"; shift 2 ;;
    -h|--help)  usage 0 ;;
    -*)         echo "Unknown option: $1" >&2; usage 1 ;;
    *)          [ -z "$TRACK" ] || die "only one track at a time (got '$TRACK' and '$1')"; TRACK="$1"; shift ;;
  esac
done
[ -n "$TRACK" ] || usage 1

# accept "lcrc", "lcrc.liverc.com" or "https://lcrc.liverc.com/events/"
TRACK=$(printf '%s' "$TRACK" | tr 'A-Z' 'a-z' | sed -E 's#^https?://##; s#\.liverc\.com.*$##; s#/.*$##')
printf '%s' "$TRACK" | grep -Eq '^[a-z0-9-]+$' || die "'$TRACK' doesn't look like a LiveRC track name"
case "$JOBS" in ''|*[!0-9]*) die "--jobs must be a number" ;; esac
[ "$JOBS" -ge 1 ] && [ "$JOBS" -le 8 ] || die "--jobs must be between 1 and 8"

OUT="${OUT:-liverc_names_${TRACK}.sql}"
BASE="https://${TRACK}.liverc.com"

for c in curl python3; do command -v "$c" >/dev/null || die "$c is not installed"; done
[ "$LOAD" -eq 0 ] || command -v psql >/dev/null || die "--load needs psql (Mac: brew install libpq && brew link --force libpq)"

CURL=(curl -sS -L --fail --retry 3 --retry-delay 2 --connect-timeout 15 --max-time 60
      -A "liverc_names.sh (kiosk driver list)")

# -----------------------------------------------------------------------------
# 1. Download the events list and every Entry List page
# -----------------------------------------------------------------------------
if [ -n "$FROM_DIR" ]; then
  WORK="$FROM_DIR"
  [ -f "$WORK/events.html" ] || die "$WORK/events.html not found"
  echo "Re-using pages in $WORK"
else
  WORK=$(mktemp -d "${TMPDIR:-/tmp}/liverc_${TRACK}.XXXXXX")
  [ "$KEEP" -eq 1 ] || trap 'rm -rf "$WORK"' EXIT
  mkdir -p "$WORK/entries"

  echo "Reading events list: $BASE/events/"
  "${CURL[@]}" "$BASE/events/" -o "$WORK/events.html" \
    || die "couldn't open $BASE/events/ - check the track name (it's the part before .liverc.com)"
  grep -q 'view_event' "$WORK/events.html" \
    || die "no events found at $BASE/events/ - is '$TRACK' the right LiveRC track name?"
fi

# event ids that have entries (events with 0 entries are skipped)
python3 - "$WORK/events.html" > "$WORK/event_ids.txt" <<'PY'
import re, sys, html
page = open(sys.argv[1], encoding="utf-8", errors="replace").read()
seen = set()
for row in re.findall(r"<tr[^>]*>(.*?)</tr>", page, re.S | re.I):
    m = re.search(r"view_event&(?:amp;)?id=(\d+)", row)
    if not m or m.group(1) in seen:
        continue
    cells = re.findall(r"<td[^>]*>(.*?)</td>", row, re.S | re.I)
    entries = re.sub(r"<[^>]+>|\s", "", html.unescape(cells[2])) if len(cells) > 2 else ""
    if entries == "0":
        continue
    seen.add(m.group(1))
    print(m.group(1))
PY
N=$(wc -l < "$WORK/event_ids.txt" | tr -d ' ')
[ "$N" -gt 0 ] || die "no events with entries at $BASE"

if [ -z "$FROM_DIR" ]; then
  echo "Downloading $N Entry Lists ($JOBS at a time)..."
  export BASE WORK
  CURL_STR=$(printf '%q ' "${CURL[@]}"); export CURL_STR
  # shellcheck disable=SC2016
  xargs -P "$JOBS" -n 1 sh -c '
    id="$1"; f="$WORK/entries/$id.html"
    if eval "$CURL_STR" "\"$BASE/results/?p=view_entry_list&id=$id\"" -o "\"$f.part\""; then
      mv "$f.part" "$f"
    else
      rm -f "$f.part"; echo "  failed: event $id" >&2
    fi
    sleep 0.2' _ < "$WORK/event_ids.txt" || true
fi

GOT=$(ls "$WORK/entries" 2>/dev/null | grep -c '\.html$' || true)
echo "Entry Lists read: $GOT of $N"
[ "$GOT" -gt 0 ] || die "no Entry List pages could be downloaded"
if [ "$GOT" -lt "$N" ]; then
  if [ -n "$FROM_DIR" ]; then echo "Note: $((N - GOT)) Entry List page(s) are not in $FROM_DIR." >&2
  else echo "Warning: $((N - GOT)) page(s) failed. Re-run later to pick them up; nothing is duplicated." >&2; fi
fi

# -----------------------------------------------------------------------------
# 2. Pull the names out and write the SQL (and optional CSV)
# -----------------------------------------------------------------------------
python3 - "$WORK" "$TRACK" "$OUT" "$CSV" "$KIOSK_TRACK" <<'PY'
import csv, glob, html, os, re, sys
from datetime import date
from html.parser import HTMLParser

work, track, out_sql, out_csv, kiosk_track = sys.argv[1:6]

class EntryList(HTMLParser):
    """Collects (class, registered 'LAST, FIRST', display name) from an Entry List page."""
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.rows = []; self.cls = ""; self.in_head = False
        self.in_body = False; self.td = 0; self.in_hidden = False
        self.grab_cls = False; self.hidden = ""; self.text = ""
    def handle_starttag(self, tag, a):
        a = dict(a)
        if tag == "table": self.cls = ""
        elif tag == "thead": self.in_head = True
        elif tag == "tbody": self.in_body = True
        elif tag == "div" and self.in_head and "class_header" in (a.get("class") or "").split():
            self.grab_cls = True
        elif tag == "tr" and self.in_body: self.td = 0
        elif tag == "td" and self.in_body:
            self.td += 1
            if self.td == 2: self.hidden = ""; self.text = ""
        elif tag == "span" and self.in_body and self.td == 2 and "hidden" in (a.get("class") or "").split():
            self.in_hidden = True
    def handle_endtag(self, tag):
        if tag == "thead": self.in_head = False
        elif tag == "tbody": self.in_body = False
        elif tag == "div": self.grab_cls = False
        elif tag == "span": self.in_hidden = False
        elif tag == "td" and self.in_body and self.td == 2:
            self.rows.append((clean(self.cls), clean(self.hidden), clean(self.text)))
    def handle_data(self, d):
        if self.grab_cls: self.cls += d
        elif self.in_body and self.td == 2:
            if self.in_hidden: self.hidden += d
            else: self.text += d

def clean(s): return re.sub(r"\s+", " ", html.unescape(s or "")).strip()

# Event dates from the events list (LiveRC shows "2019-05-04" on older events, "May 4, 2025" on newer)
MONTHS = {m: i + 1 for i, m in enumerate("jan feb mar apr may jun jul aug sep oct nov dec".split())}
event_date = {}
page = open(os.path.join(work, "events.html"), encoding="utf-8", errors="replace").read()
for row in re.findall(r"<tr[^>]*>(.*?)</tr>", page, re.S | re.I):
    m = re.search(r"view_event&(?:amp;)?id=(\d+)", row)
    if not m or m.group(1) in event_date:
        continue
    text = clean(re.sub(r"<[^>]+>", " ", row))
    d = None
    iso = re.search(r"\b(\d{4})-(\d{2})-(\d{2})\b", text)
    mdy = re.search(r"\b(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.? (\d{1,2}), (\d{4})\b", text, re.I)
    try:
        if iso:   d = date(int(iso.group(1)), int(iso.group(2)), int(iso.group(3)))
        elif mdy: d = date(int(mdy.group(3)), MONTHS[mdy.group(1).lower()[:3]], int(mdy.group(2)))
    except ValueError:
        d = None
    event_date[m.group(1)] = d

names = {}          # sort_name -> [last, first, {display: count}]
stats = {}          # sort_name -> {"events": set(), "entries": n, "dates": [dates]}
pairs = set()       # (sort_name, display, class) for the CSV
entries = 0
for f in sorted(glob.glob(os.path.join(work, "entries", "*.html"))):
    ev_id = os.path.basename(f)[:-5]
    p = EntryList(); p.feed(open(f, encoding="utf-8", errors="replace").read())
    for cls, hidden, display in p.rows:
        if not (hidden or display): continue
        entries += 1
        if "," in hidden:
            last, first = (x.strip() for x in hidden.split(",", 1))
        else:                                   # no registered name: use the display name
            parts = display.split()
            last, first = (parts[-1], " ".join(parts[:-1])) if parts else ("", "")
        last, first = last.upper(), first.upper()
        if not last and not first: continue
        sort_name = f"{last}, {first}" if first else last
        rec = names.setdefault(sort_name, [last, first, {}])
        rec[2][display] = rec[2].get(display, 0) + 1
        pairs.add((sort_name, display.upper(), cls))
        st = stats.setdefault(sort_name, {"events": set(), "entries": 0, "dates": []})
        st["events"].add(ev_id); st["entries"] += 1
        if event_date.get(ev_id): st["dates"].append(event_date[ev_id])

if not names:
    sys.exit("Error: no driver names found in the Entry Lists - LiveRC's page layout may have changed")

q = lambda s: "'" + s.replace("'", "''") + "'"
qd = lambda d: f"'{d.isoformat()}'" if d else "null"
values = ",\n".join(
    f"({q(k)},{q(v[0])},{q(v[1])},{len(stats[k]['events'])},{stats[k]['entries']},"
    f"{qd(min(stats[k]['dates'], default=None))},{qd(max(stats[k]['dates'], default=None))})"
    for k, v in sorted(names.items()))
# same name match used everywhere: exact registered name, or same last + first name in any format
MATCH = ("(upper(regexp_replace(trim(x.sort_name), '\\s+', ' ', 'g')) = i.sort_name"
         " or (upper(trim(x.last_name)) = i.last_name and upper(trim(x.first_name)) = i.first_name))")
sql = f"""-- LiveRC drivers for {track}.liverc.com -> public.liverc_names + public.track_drivers
-- {len(names)} registered names from {entries} class entries across every Entry List.
-- Run in Supabase -> SQL Editor (or psql). Safe to re-run.
-- Needs track_drivers_setup.sql to have been run once.
begin;

do $$ begin
  if to_regclass('public.track_drivers') is null then
    raise exception 'public.track_drivers not found - run track_drivers_setup.sql once in the SQL Editor first';
  end if;
end $$;

create temporary table incoming (
  sort_name text primary key, last_name text, first_name text,
  events int, entries int, first_seen date, last_seen date) on commit drop;
insert into incoming values
{values};

create temporary table run_stats (names_added int default 0, drivers_linked int default 0) on commit drop;
insert into run_stats default values;

-- 1. New names into liverc_names (names already there are left alone)
with added as (
  insert into public.liverc_names (sort_name, last_name, first_name)
  select i.sort_name, i.last_name, i.first_name from incoming i
  where not exists (select 1 from public.liverc_names x where {MATCH})
  on conflict (sort_name) do nothing
  returning 1
)
update run_stats set names_added = (select count(*) from added);

-- 1b. Racers who were added at the kiosk and are now in LiveRC: no longer "kiosk" names
do $do$ begin
  if exists (select 1 from information_schema.columns
             where table_schema = 'public' and table_name = 'liverc_names' and column_name = 'added_from') then
    execute $q$ update public.liverc_names x set added_from = 'liverc'
                from incoming i where x.added_from = 'kiosk' and {MATCH} $q$;
  end if;
end $do$;

-- 2. Which kiosk track is this LiveRC site?
create temporary table this_track on commit drop as
select id, name from public.tracks
where lower(liverc_subdomain) = {q(track)}
   or lower(name) = lower({q(kiosk_track or track)})
order by (lower(liverc_subdomain) = {q(track)}) desc nulls last
limit 1;

do $$ begin
  if not exists (select 1 from this_track) then
    raise exception 'No kiosk track matches LiveRC site "{track}". Re-run with --track "<track name as on the admin page>"';
  end if;
end $$;

update public.tracks set liverc_subdomain = {q(track)}
where id = (select id from this_track) and liverc_subdomain is distinct from {q(track)};

-- 3. Link every driver to this track
with linked as (
  insert into public.track_drivers (track_id, liverc_name, events, entries, first_seen, last_seen, updated_at)
  select t.id, l.sort_name, i.events, i.entries, i.first_seen, i.last_seen, now()
  from incoming i
  cross join this_track t
  join lateral (
    select x.sort_name from public.liverc_names x
    where {MATCH}
    order by (upper(regexp_replace(trim(x.sort_name), '\\s+', ' ', 'g')) = i.sort_name) desc
    limit 1
  ) l on true
  on conflict (track_id, liverc_name) do update set
    events     = excluded.events,
    entries    = excluded.entries,
    first_seen = least(public.track_drivers.first_seen, excluded.first_seen),
    last_seen  = greatest(public.track_drivers.last_seen, excluded.last_seen),
    updated_at = now()
  returning 1
)
update run_stats set drivers_linked = (select count(*) from linked);

select (select name from this_track)                as track,
       (select count(*) from incoming)              as names_from_liverc,
       names_added,
       (select count(*) from incoming) - names_added as already_there,
       drivers_linked                               as drivers_linked_to_track,
       (select count(*) from public.liverc_names)   as total_names_in_table
from run_stats;

commit;
"""
open(out_sql, "w", encoding="utf-8").write(sql)
dated = sum(1 for d in event_date.values() if d)
print(f"Found {len(names)} driver names in {entries} class entries -> {out_sql}")
print(f"Event dates found for {dated} of {len(event_date)} events")

if out_csv:
    with open(out_csv, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh); w.writerow(["Driver", "Last Name", "First Name", "Class"])
        for sort_name, display, cls in sorted(pairs, key=lambda r: (names[r[0]][0], names[r[0]][1], r[1], r[2].lower())):
            w.writerow([display, names[sort_name][0], names[sort_name][1], cls])
    print(f"Wrote {len(pairs)} driver/class rows -> {out_csv}")
PY

# -----------------------------------------------------------------------------
# 3. Optionally load it
# -----------------------------------------------------------------------------
if [ "$LOAD" -eq 1 ]; then
  DB_URL="${LIVERC_DB_URL:-}"
  if [ -z "$DB_URL" ]; then
    printf 'Supabase connection string (not saved): '
    read -r -s DB_URL; echo
  fi
  [ -n "$DB_URL" ] || die "no connection string given; the SQL file is still at $OUT"
  echo "Loading into public.liverc_names and public.track_drivers..."
  psql "$DB_URL" -v ON_ERROR_STOP=1 -X -q -P pager=off -f "$OUT"
  unset DB_URL
fi

if [ "$KEEP" -eq 1 ] && [ -z "$FROM_DIR" ]; then
  echo "Downloaded pages kept in: $WORK   (re-use with --from-dir \"$WORK\")"
fi
echo "Done."
