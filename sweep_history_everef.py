#!/usr/bin/env python3
# sweep_history_everef.py — v1.0 — Last updated 2026-12-08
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
    for r in csv.DictReader(text_rows):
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
    Volume is the window total / window_days (3 decimals); median is over the days the type traded."""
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
    except (urllib.error.URLError, TimeoutError, ConnectionError, OSError, ValueError) as e:
        log("  %s unusable: %s" % (day, e))
        return None
    data, total_rows, bad = parse_day(io.StringIO(text))
    if total_rows != expected_total:
        log("  %s unusable: archive has %d rows, totals.json says %d (mid-write)" % (day, total_rows, expected_total))
        return None
    if bad:
        log("  %s: %d forge rows skipped (unparseable number)" % (day, bad))
    return data


def read_json(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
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

    rows = aggregate(days_data)
    book = set(on_book)
    rows = {t: r for t, r in rows.items() if t in book}
    added, none = carry_forward(rows, previous, on_book)
    rows.update(added)
    log("window %s..%s days used %d; types with trades %d; carried forward %d; on book with no row %d" % (
        min(days_data), max(days_data), len(days_data), len(rows) - len(added), len(added), len(none)))
    if len(rows) < MIN_TYPES:
        raise SystemExit("only %d types (floor %d) — refusing to publish" % (len(rows), MIN_TYPES))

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
