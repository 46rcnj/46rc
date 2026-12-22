#!/usr/bin/env bash
# =============================================================================
# liverc_names.sh - pull every driver name from a LiveRC track's Entry Lists
#                   and load them into the kiosk's public.liverc_names table.
#
# Usage:
#   ./liverc_names.sh <track> [options]
#
#   <track>            the LiveRC subdomain, e.g. lcrc  ->  https://lcrc.liverc.com
#
# Options:
#   -o, --out FILE     SQL file to write        (default: liverc_names_<track>.sql)
#       --csv FILE     also write a CSV: Driver,Last Name,First Name,Class
#       --load         run the SQL against your database with psql afterwards
#   -j, --jobs N       pages to download at once (default: 4)
#       --keep         keep the downloaded pages (printed at the end)
#       --from-dir DIR re-use pages kept by an earlier --keep run (no download)
#   -h, --help         show this help
#
# Examples:
#   ./liverc_names.sh lcrc                      # writes liverc_names_lcrc.sql
#   ./liverc_names.sh parklanehobbies --load    # scrape and load in one go
#   ./liverc_names.sh lcrc --csv lcrc_classes.csv
#
# Loading (--load) needs psql and your Supabase database connection string:
#   Supabase -> Project Settings -> Database -> Connection string -> "Session pooler"
#   (looks like postgresql://postgres.<project-id>:<password>@aws-0-....pooler.supabase.com:5432/postgres)
# The script asks for it each time and never saves it. To skip the prompt for one
# terminal session you can run:  export LIVERC_DB_URL='postgresql://...'
#
# Without --load, open the .sql file in Supabase -> SQL Editor and press Run.
# Either way it only ADDS names: names already in liverc_names are left alone,
# so it is safe to run every week.
#
# Needs: bash, curl, python3 (standard library only); psql only for --load.
# =============================================================================
set -euo pipefail

usage() { sed -n '2,/^# =====/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit "${1:-0}"; }
die()   { echo "Error: $*" >&2; exit 1; }

TRACK=""; OUT=""; CSV=""; LOAD=0; JOBS=4; KEEP=0; FROM_DIR=""
while [ $# -gt 0 ]; do
  case "$1" in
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
python3 - "$WORK" "$TRACK" "$OUT" "$CSV" <<'PY'
import csv, glob, html, os, re, sys
from html.parser import HTMLParser

work, track, out_sql, out_csv = sys.argv[1:5]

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

names = {}          # sort_name -> (last, first, {display: count})
pairs = set()       # (sort_name, display, class) for the CSV
entries = 0
for f in sorted(glob.glob(os.path.join(work, "entries", "*.html"))):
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

if not names:
    sys.exit("Error: no driver names found in the Entry Lists - LiveRC's page layout may have changed")

q = lambda s: "'" + s.replace("'", "''") + "'"
values = ",\n".join(f"({q(k)},{q(v[0])},{q(v[1])})" for k, v in sorted(names.items()))
sql = f"""-- LiveRC drivers for {track}.liverc.com -> public.liverc_names
-- {len(names)} registered names from {entries} class entries across every Entry List.
-- Run in Supabase -> SQL Editor (or psql). Safe to re-run: existing names are left as they are.
with incoming(sort_name, last_name, first_name) as (values
{values}
), added as (
  insert into public.liverc_names (sort_name, last_name, first_name)
  select i.sort_name, i.last_name, i.first_name from incoming i
  where not exists (select 1 from public.liverc_names x
                    where upper(regexp_replace(trim(x.sort_name), '\\s+', ' ', 'g')) = i.sort_name)
  on conflict (sort_name) do nothing
  returning 1
)
select (select count(*) from incoming)                                as names_from_liverc,
       (select count(*) from added)                                   as added,
       (select count(*) from incoming) - (select count(*) from added) as already_there,
       (select count(*) from public.liverc_names)
         + (select count(*) from added)                               as total_in_table_now;
"""
open(out_sql, "w", encoding="utf-8").write(sql)
print(f"Found {len(names)} driver names in {entries} class entries -> {out_sql}")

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
  echo "Loading into public.liverc_names..."
  psql "$DB_URL" -v ON_ERROR_STOP=1 -X -q -P pager=off -f "$OUT"
  unset DB_URL
fi

if [ "$KEEP" -eq 1 ] && [ -z "$FROM_DIR" ]; then
  echo "Downloaded pages kept in: $WORK   (re-use with --from-dir \"$WORK\")"
fi
echo "Done."
