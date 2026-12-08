#!/usr/bin/env python3
# sweep_history_everef.py — v1.1 — Last updated 2026-12-08
#
# v1.1 (PR #6 review): the archive header is checked (a schema change refuses the day); the volume divisor is the days actually
# loaded (an unusable day is a gap, not a zero-trade day); the types-with-trades floor and a 90%-of-previous-publish rule are
# checked BEFORE carried rows are added; a newest usable day older than MAX_LAG_DAYS (4) refuses (EVE Ref stopped publishing);
# read_json and every accepted day log their numbers. Not done, on purpose: ESI gap fill for no-trade types (previous price is
# carried instead) and a "stale-kept" meta marker (a refusal falls back to the ESI sweep, so nothing stale is kept).
#
# Trailing-30-day traded volume and median price per type for The Forge, from EVE Ref's daily
# market-history archives instead of one ESI request per type.
#
#   sweep_history.py (ESI)        ~18,000 requests, ~10 min   (still here: the fallback and `source=esi`)
#   sweep_history_everef.py       31 requests (30 day files of ~0.6 MB + totals.json), about a minute
#
# Same output as sweep_history.py: market/jitaHistory.json rows [typeID, avgDailyVolume, medianPrice] and the
# same meta.json keys, so nothing downstream changes. Checked 2026-12-08 against ESI itself for 60 sampled
# types over the same 30-day window: volume and median price identical for all 60.
#
# How EVE Ref archives behave (see eve-pi-manager-v2 docs/handoffs/2026-12-08-everef-totals-gated-history-ingest.md):
#   - one archive per day, written partial, amended in place for about 2 days; complete files appear ~2 days after the date
#   - no Last-Modified / ETag since 2026-10-20, so market-history/totals.json (record count per day) is the change signal
#   - so: a day is used only when its total is at least PARTIAL_SHARE of the recent median day, and its archive row count
#     equals totals.json (otherwise it is mid-write). The window ends at the newest usable day, not at "yesterday".
#
# Window: the WINDOW_DAYS calendar days ending at the newest usable day D. avgDailyVolume = units traded in the window /
# WINDOW_DAYS (3 decimals), exactly as sweep_history.py. medianPrice = median of the day averages in the window.
#
# Types on the book that have no trade in the window are not in the archives. sweep_history.py kept those with volume 0 and
# the median of their last 30 older records; this carries the PREVIOUS published row forward with volume 0 instead (no
# request), so those rows keep their last known price. A type with no previous row either is omitted, as before.
#
# Fails (non-zero exit, nothing written) when totals.json is unusable, more than MAX_MISSING_DAYS of the window are
# unusable, or fewer than MIN_TYPES types come out. The workflow then falls back to the ESI sweep, so history never goes stale.

import bz2
import csv
import datetime
import io
import json
import os
import statistics
import sys
import time
import urllib.error
import urllib.request

REGION_ID = os.environ.get("REGION_ID", "10000002")            # The Forge, as text: the CSV column is text
OUT_DIR = os.environ.get("OUT_DIR", "market")
WINDOW_DAYS = int(os.environ.get("WINDOW_DAYS", "30"))
MIN_TYPES = int(os.environ.get("MIN_TYPES", "5000"))           # sanity floor, same as sweep_history.py
MAX_MISSING_DAYS = int(os.environ.get("MAX_MISSING_DAYS", "2"))  # unusable days tolerated inside the window
PARTIAL_SHARE = 0.80   # measured 2026-12-08: of 1,739 finished days the lowest was 0.905 of its 30-day median; a partial day was 0.14
REF_DAYS = 30          # days of totals the median is taken over
RETRIES = 3
BACKOFF_S = 2.0
WAIT_CAP_S = 60.0

BASE = "https://data.everef.net/market-history"
TOTALS_URL = BASE + "/totals.json"
DAY_URL = BASE + "/{y}/market-history-{d}.csv.bz2"
USER_AGENT = os.environ.get(
    "EVEREF_USER_AGENT", "eve-pi-market-data (+https://github.com/marks-lolcode/eve-pi-market-data)"
)
HISTORY_COLUMNS = ["typeID", "avgDailyVolume", "medianPrice"]
REQUIRED_COLUMNS = ["average", "date", "volume", "region_id", "type_id"]   # EVE Ref archive columns this script reads
MAX_LAG_DAYS = int(os.environ.get("MAX_LAG_DAYS", "4"))   # newest usable day older than today - this: refuse (EVE Ref stopped publishing)
MIN_KEPT_RATIO = float(os.environ.get("MIN_KEPT_RATIO", "0.90"))   # types with trades vs the previous publish's types with trades


def log(msg):
    print(msg, flush=True)


# ---------------------------------------------------------------------------
# Pure helpers (unit tested in test_everef_history.py)
# ---------------------------------------------------------------------------

def reference(totals, today, ref_days=REF_DAYS):
    """Median record count of the last ref_days positive days before today, or 0 when there are none."""
    recent = [totals[d] for d in sorted(totals) if d < today and totals[d] > 0][-ref_days:]
    return statistics.median(recent) if recent else 0


def usable_days(totals, today, partial_share=PARTIAL_SHARE):
    """Days before today whose total reaches partial_share of the recent median day (0 = not published, skipped too)."""
    ref = reference(totals, today)
    if ref <= 0:
        return set()
    return {d for d, n in totals.items() if d < today and n > 0 and n >= partial_share * ref}


def pick_window(usable, window_days=WINDOW_DAYS):
    """(end_day, [window days newest first], [missing days]) for the window ending at the newest usable day.
    end_day is None when no day is usable."""
    if not usable:
        return None, [], []
    end = max(usable)
    window = [end - datetime.timedelta(days=i) for i in range(window_days)]
    return end, window, [d for d in window if d not in usable]


def parse_day(text_rows, region=REGION_ID):
    """{typeID: (average, volume)} for one region from an archive's decoded text lines, and the row count of the whole file.
    A row with an unparseable number is skipped and counted."""
    out = {}
    total_rows = 0
    bad = 0
    reader = csv.DictReader(text_rows)
    missing_cols = [c for c in REQUIRED_COLUMNS if c not in (reader.fieldnames or [])]
    if missing_cols:   # a schema change must not read as "no trades": refuse the day
        raise ValueError("archive header lacks columns %s (has %s)" % (missing_cols, reader.fieldnames))
    for r in reader:
        total_rows += 1
        if r.get("region_id") != region:
            continue
        try:
            out[int(r["type_id"])] = (float(r["average"]), int(r["volume"]))
        except (KeyError, TypeError, ValueError):
            bad += 1
    return out, total_rows, bad


def aggregate(days_data, window_days=WINDOW_DAYS):
    """{typeID: [typeID, avgDailyVolume, medianPrice]} from {date: {typeID: (average, volume)}}.
    Volume is the total / window_days (3 decimals); median is over the days the type traded. main() passes the number
    of days actually loaded, so an unusable day is a gap in the data and not a zero-trade day."""
    per_type = {}
    for d in days_data:
        for t, (avg, vol) in days_data[d].items():
            per_type.setdefault(t, []).append((avg, vol))
    rows = {}
    for t, recs in per_type.items():
        total = sum(v for _, v in recs)
        rows[t] = [t, round(total / float(window_days), 3), round(statistics.median(a for a, _ in recs), 2)]
    return rows


def carry_forward(rows, previous, on_book):
    """Rows for on-book types with no trade in the window: the previous published row with volume 0.
    Returns (rows added as {typeID: row}, [on-book types with neither a window row nor a previous row])."""
    added = {}
    none = []
    for t in on_book:
        if t in rows:
            continue
        prev = previous.get(t)
        if prev is not None:
            added[t] = [t, 0, prev[2]]
        else:
            none.append(t)
    return added, none


# ---------------------------------------------------------------------------
# I/O
# ---------------------------------------------------------------------------

def http_get(url):
    """GET bytes with bounded retries (timeout, connection error, 429, 5xx). Raises once the retries are spent."""
    wait = BACKOFF_S
    for attempt in range(1, RETRIES + 1):
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return resp.read()
        except urllib.error.HTTPError as e:
            if e.code != 429 and e.code < 500:
                raise
            ra = e.headers.get("Retry-After") if e.headers else None
            if ra:
                try:
                    wait = float(ra)
                except ValueError:
                    pass
            err = e
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            err = e
        if attempt == RETRIES:
            log("  %s gave up after %d attempts (%s)" % (url, attempt, err))
            raise err
        log("  %s attempt %d/%d failed (%s); waiting %.0fs" % (url, attempt, RETRIES, err, min(wait, WAIT_CAP_S)))
        time.sleep(min(wait, WAIT_CAP_S))
        wait = min(wait * 2, WAIT_CAP_S)


def fetch_totals():
    """{date: record count} from totals.json. Raises ValueError when it is not a usable date -> count object."""
    data = json.loads(http_get(TOTALS_URL).decode("utf-8"))
    if not isinstance(data, dict) or not data:
        raise ValueError("totals.json is not a non-empty object")
    totals = {datetime.date.fromisoformat(k): int(v) for k, v in data.items()}
    if not any(v > 0 for v in totals.values()):
        raise ValueError("totals.json has no positive count")
    return totals


def fetch_day(day, expected_total):
    """{typeID: (average, volume)} for one day, or None when the archive cannot be used (error, or row count differs from
    totals.json, meaning it is mid-write). Every refusal is logged with its numbers."""
    url = DAY_URL.format(y=day.year, d=day.isoformat())
    try:
        raw = http_get(url)
        text = bz2.decompress(raw).decode("utf-8")
        data, total_rows, bad = parse_day(io.StringIO(text))
    except (urllib.error.URLError, TimeoutError, ConnectionError, OSError, ValueError) as e:
        log("  %s unusable: %s" % (day, e))
        return None
    if total_rows != expected_total:
        log("  %s unusable: archive has %d rows, totals.json says %d (mid-write)" % (day, total_rows, expected_total))
        return None
    log("  %s ok: %d rows (= totals.json), %d forge types, %d forge rows skipped (unparseable number), %d bytes" % (
        day, total_rows, len(data), bad, len(raw)))
    return data


def read_json(path, default):
    """Parsed JSON at path, or default when it is missing or unreadable. Every fallback is logged: a silent default here would
    drop every carried-forward row (jitaHistory.json) or reset the provenance keys (meta.json)."""
    try:
        with open(path) as f:
            return json.load(f)
    except OSError as e:
        log("read_json: %s not readable (%s); using the default" % (path, e))
    except ValueError as e:
        log("read_json: %s is not valid JSON (%s); using the default" % (path, e))
    return default


def main():
    started = time.time()
    snapshot_path = os.path.join(OUT_DIR, "jitaSnapshot.json")
    if not os.path.exists(snapshot_path):
        raise SystemExit("%s missing — run the order sweep first" % snapshot_path)
    with open(snapshot_path) as f:
        on_book = [row[0] for row in json.load(f)]
    previous = {r[0]: r for r in read_json(os.path.join(OUT_DIR, "jitaHistory.json"), [])}

    today = datetime.datetime.now(datetime.timezone.utc).date()
    try:
        totals = fetch_totals()
    except Exception as e:
        raise SystemExit("totals.json unusable (%s: %s) — falling back to ESI" % (type(e).__name__, e))
    usable = usable_days(totals, today)
    end, window, missing = pick_window(usable)
    log("totals: %d days; reference %s/day; newest usable day %s; window %d days; unusable inside window: %s" % (
        len(totals), reference(totals, today), end, len(window), [str(d) for d in missing]))
    if end is None:
        raise SystemExit("no usable day in totals.json — falling back to ESI")
    if (today - end).days > MAX_LAG_DAYS:   # the published stamp is "now", so stale data must not look fresh to the sheet
        raise SystemExit("newest usable day %s is %d days old (> %d): EVE Ref has stopped publishing — falling back to ESI" % (
            end, (today - end).days, MAX_LAG_DAYS))
    if len(missing) > MAX_MISSING_DAYS:
        raise SystemExit("%d of %d window days are not usable (> %d) — falling back to ESI" % (len(missing), len(window), MAX_MISSING_DAYS))

    days_data = {}
    for d in window:
        if d in missing:
            continue
        data = fetch_day(d, totals[d])
        if data is None:
            missing.append(d)
            continue
        days_data[d] = data
    if len(missing) > MAX_MISSING_DAYS:
        raise SystemExit("%d of %d window days failed to load (> %d) — falling back to ESI" % (len(missing), len(window), MAX_MISSING_DAYS))

    rows = aggregate(days_data, len(days_data))
    book = set(on_book)
    rows = {t: r for t, r in rows.items() if t in book}
    traded = len(rows)
    # Checked BEFORE carrying previous rows forward: carried rows must not be able to satisfy the floor and republish stale data.
    prev_traded = sum(1 for r in previous.values() if r[1] > 0)
    log("types with trades %d (floor %d); previous publish had %d with trades (min ratio %.2f)" % (traded, MIN_TYPES, prev_traded, MIN_KEPT_RATIO))
    if traded < MIN_TYPES:
        raise SystemExit("only %d types with trades (floor %d) — falling back to ESI" % (traded, MIN_TYPES))
    if prev_traded and traded < MIN_KEPT_RATIO * prev_traded:
        raise SystemExit("%d types with trades is under %.0f%% of the previous publish's %d — falling back to ESI" % (
            traded, MIN_KEPT_RATIO * 100, prev_traded))
    added, none = carry_forward(rows, previous, on_book)
    rows.update(added)
    log("window %s..%s days used %d; types with trades %d; carried forward %d; on book with no row %d" % (
        min(days_data), max(days_data), len(days_data), traded, len(added), len(none)))

    out = [rows[t] for t in sorted(rows)]
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "jitaHistory.json"), "w") as f:
        json.dump(out, f, separators=(",", ":"))

    meta_path = os.path.join(OUT_DIR, "meta.json")
    meta = read_json(meta_path, {})
    meta.update({
        "historyGeneratedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "historyTypes": len(out),
        "historyOnBook": len(on_book),
        "historyRequested": 0,
        "historyNoData": len(none),
        # noHistoryTypes.json is the ESI sweep's 404 list and is left as the last ESI run wrote it, so this count is that run's.
        # historyNoData below means "on the book with no row", which is not the same thing under EVE Ref.
        "historyKnownEmpty": meta.get("historyKnownEmpty", 0),
        "historyFailed": 0,
        "historyThrottleEvents": 0,
        "historyWindowDays": WINDOW_DAYS,
        "historyVolumeBasis": "calendar",
        "historyColumns": HISTORY_COLUMNS,
        "historySeconds": round(time.time() - started, 1),
        "historySource": "everef",
        "historyWindowEnd": end.isoformat(),
        "historyDaysUsed": len(days_data),
        "historyDaysMissing": sorted(d.isoformat() for d in missing),
        "historyCarriedForward": len(added),
    })
    with open(meta_path, "w") as f:
        json.dump(meta, f, indent=2)
    log("history types=%d of %d on book, window end %s, seconds=%.1f" % (len(out), len(on_book), end, time.time() - started))


if __name__ == "__main__":
    sys.exit(main())
