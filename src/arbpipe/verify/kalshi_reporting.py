#!/usr/bin/env python
"""Verify every Kalshi tape against Kalshi's PUBLISHED TRADE REPORTS.

THE SOURCE. `kalshi-public-docs.s3.amazonaws.com/reporting/trade_data_<date>.json`
is a public, anonymous S3 bucket holding one file per day, every trade on the
exchange that day: ticker, timestamp, contracts, price. 1,978 daily files
covering 2021-06-28 to present. It is Kalshi's own published trade record,
produced by a different system than the trading API, so agreement between it
and a tape pulled from `/historical/trades` is real evidence of completeness.

WHY THIS MATTERS. `notes/completeness_audit.md` previously recorded that Kalshi
"exposes no second source", so the Kalshi side could only be re-walked against
the same endpoint it came from. That claim was wrong, and this closes the hole
it described.

WHY THE DATE RANGE COMES FROM THE MARKET, NOT THE TAPE. A check whose days are
derived from the tape it is checking cannot see a tape missing whole days at
either end. Days here run from the market's own open_time to close_time
(`kalshi_open_ts`/`kalshi_close_ts`, backfilled by scripts/add_kalshi_windows.py),
so a day our tape never knew about is still fetched and still compared.

COST. One pass per day serves every event, so days shared between events are
fetched once. Files are small through 2024 (~2.6 MB/day) and large in 2026
(~590 MB/day), hence --tier: 2024 is 0.8 GB, 2025 adds 18 GB, 2026 adds 80 GB.
Only rows for our tickers are cached, so the on-disk cost is a few MB and a
second run of the same tier is free.

    python arb.py verify-kalshi-report --tier 2024
    python arb.py verify-kalshi-report --tier all --workers 6
    python arb.py verify-kalshi-report --compare-only
"""

import argparse
import csv
import gzip
import json
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from arbpipe.eventlib import EVENTS_DIR, ROOT, load_event

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

BUCKET = "https://kalshi-public-docs.s3.amazonaws.com"
PREFIX = "reporting/trade_data_"
HEADERS = {"User-Agent": "arb-research/0.1", "Accept": "*/*"}
CACHE = ROOT / "cache" / "kalshi_reporting"

# Padding for an event whose market window is unknown (see day_span).
PAD_DAYS = 14

# Kalshi stamps create_ts in NEW YORK LOCAL TIME WITH DST: the 2024-10-31 file
# reads -04:00 and the 2024-11-05 file -05:00, either side of that year's
# change. An earlier version of this module assumed a fixed -05:00; applied to
# both sides it stayed self-consistent, but it mislabelled every summer day by
# an hour and shifted the edges of a tier window. The US rule is computed here
# rather than taken from zoneinfo, which needs the tzdata package on Windows.
REPORT_TZ = timezone(timedelta(hours=-5))      # EST, for day-boundary maths
_DST_CACHE = {}


def _nth_weekday(year, month, weekday, n):
    """UTC-naive date of the nth given weekday of a month (Monday==0)."""
    d = datetime(year, month, 1)
    shift = (weekday - d.weekday()) % 7
    return d.replace(day=1 + shift + 7 * (n - 1))


def _dst_bounds(year):
    """(begin, end) epochs of US DST: 2nd Sun Mar 02:00 -> 1st Sun Nov 02:00."""
    if year not in _DST_CACHE:
        beg = _nth_weekday(year, 3, 6, 2).replace(hour=7)   # 02:00 EST = 07:00Z
        end = _nth_weekday(year, 11, 6, 1).replace(hour=6)  # 02:00 EDT = 06:00Z
        _DST_CACHE[year] = (beg.replace(tzinfo=timezone.utc).timestamp(),
                            end.replace(tzinfo=timezone.utc).timestamp())
    return _DST_CACHE[year]


def ny_offset_seconds(ts):
    """-4h inside US daylight time, else -5h."""
    year = datetime.fromtimestamp(int(ts), timezone.utc).year
    beg, end = _dst_bounds(year)
    return -4 * 3600 if beg <= ts < end else -5 * 3600


_print_lock = threading.Lock()


def log(msg):
    with _print_lock:
        print(msg, flush=True)


def report_day(ts):
    """The report date a trade belongs to, by Kalshi's own local-day rule."""
    ts = int(ts)
    shifted = ts + ny_offset_seconds(ts)
    return datetime.fromtimestamp(shifted, timezone.utc).strftime("%Y-%m-%d")


def all_tickers():
    """Every ticker any event names, whether or not it has a tape yet.

    The extraction pattern must cover these, not just the ones with a clean
    tape: a ticker left out of the pattern yields an empty result that reads
    exactly like "this market never traded". `cache_tickers` records what was
    actually covered so that silence can be told from absence.
    """
    out = set()
    for p in sorted(EVENTS_DIR.glob("*/event.json")):
        t = json.loads(p.read_text(encoding="utf-8")).get("kalshi_ticker")
        if t:
            out.add(t)
    return out


MANIFEST = "_tickers.json"


def load_manifest():
    """{day: {ticker, ...}} -- which tickers each cached day was extracted for.

    PER DAY, not one global set. Days are cached by whichever pattern was
    current when they were fetched, so coverage is a property of the day, not
    of the cache. A global set can only ever report the intersection across
    every day on disk, which makes one ticker added later invisible even for
    the days it WAS extracted for -- and re-extracting the whole cache to fix
    that would mean streaming the expensive tiers again. Per-day lets a single
    market's own window be topped up.

    A legacy manifest (a flat list) is read as applying to every day then on
    disk, which is exactly what it meant.
    """
    p = CACHE / MANIFEST
    if not p.exists():
        return None
    raw = json.loads(p.read_text(encoding="utf-8"))
    if isinstance(raw, list):
        days = [q.name[len("trade_"):-len(".jsonl.gz")]
                for q in CACHE.glob("trade_*.jsonl.gz")]
        return {d: set(raw) for d in days}
    return {d: set(v) for d, v in raw.items()}


def cache_tickers(days=None):
    """Tickers covered across EVERY one of `days` (the intersection).

    None if nothing is recorded at all. A day with no manifest entry covers
    nothing, so it empties the intersection -- silence must never read as
    coverage. With no `days`, answers for the whole cache.
    """
    man = load_manifest()
    if man is None:
        return None
    if days is None:
        days = list(man)
    if not days:
        return set()
    out = None
    for d in days:
        have = man.get(d, set())
        out = have if out is None else (out & have)
    return out or set()


def record_tickers(days, tickers):
    """Record which tickers these freshly fetched days were extracted for."""
    CACHE.mkdir(parents=True, exist_ok=True)
    man = load_manifest() or {}
    for d in days:
        man[d] = sorted(set(tickers))
    (CACHE / MANIFEST).write_text(
        json.dumps({d: sorted(v) for d, v in sorted(man.items())}, indent=1),
        encoding="utf-8")


def report_uncovered(days, tickers):
    """Say which of `tickers` the cached `days` cannot speak for."""
    have = cache_tickers([d for d in days if cache_path(d).exists()])
    if have is None:
        return
    gap = sorted(set(tickers) - have)
    if gap:
        log(f"  NOTE {len(gap)} ticker(s) are not covered by every day "
            f"already cached and are not claimed: {', '.join(gap)}")
        log("       re-fetch those days (delete their cache files) to cover "
            "them; the manifest is per day, so only that market's window "
            "need be re-streamed")


def events_with_kalshi(slugs=None):
    out = []
    for p in sorted(EVENTS_DIR.glob("*/event.json")):
        slug = p.parent.name
        if slugs and slug not in slugs:
            continue
        ev = load_event(slug)
        if not ev.kalshi_ticker or not ev.kalshi_clean_csv.exists():
            continue
        out.append((slug, ev, json.loads(p.read_text(encoding="utf-8"))))
    return out


def day_span(ev, cfg):
    """Days to fetch: the MARKET's lifetime, independent of our tape."""
    o, c = cfg.get("kalshi_open_ts"), cfg.get("kalshi_close_ts")
    derived = False
    if not (o and c):
        # No window on file: TIKTOKBAN-25APR30 and RECSSNBER-25 are absent
        # from BOTH market endpoints (live and historical) -- only their trades
        # survive. Fall back to the tape, padded by PAD_DAYS either side so
        # genuinely unseen days are probed rather than assumed empty, and say
        # so in the output. This is a weaker bound than a market window and is
        # reported as such.
        with ev.kalshi_clean_csv.open(encoding="utf-8") as fh:
            ts = [int(r["unix_ts"]) for r in csv.DictReader(fh)]
        o, c = min(ts) - PAD_DAYS * 86400, max(ts) + PAD_DAYS * 86400
        derived = True
    d0 = date.fromisoformat(report_day(o))
    d1 = date.fromisoformat(report_day(c))
    days = [(d0 + timedelta(i)).isoformat() for i in range((d1 - d0).days + 1)]
    return days, derived


def build_pattern(tickers):
    """One compiled scan for all tickers at once.

    Records are flat JSON objects, so [^{}]* cannot run past a record
    boundary. Tickers are [A-Z0-9-] only, so they need no escaping -- and
    re.escape would turn '-' into an escape sequence for no benefit.
    """
    alt = b"|".join(sorted((t.encode() for t in tickers), key=len, reverse=True))
    # Kalshi serves these COMPACT through mid-2025 and PRETTY-PRINTED
    # after, so the colon may be followed by spaces or a newline. The
    # class is built from character codes to keep the pattern literal.
    ws = b"[" + bytes([32, 9, 13, 10]) + b"]*"
    return re.compile(rb'[{][^{}]*?"ticker_name":' + ws
                      + rb'"(?:' + alt + rb')"[^{}]*[}]')


def cache_path(day):
    return CACHE / ("trade_" + day + ".jsonl.gz")


def fetch_day(day, pattern, retries=4):
    """Stream one day's report, keep matching records, cache them gzipped.

    Written to a .part file and renamed only on success, so an interrupted
    run can never leave a short cache file that later looks complete.
    """
    out = cache_path(day)
    if out.exists():
        return day, -1, 0
    url = BUCKET + "/" + PREFIX + day + ".json"
    tmp = out.with_suffix(".part")
    for attempt in range(retries):
        kept = nbytes = 0
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=300) as resp, \
                    gzip.open(tmp, "wt", encoding="utf-8") as fh:
                tail = b""
                while True:
                    chunk = resp.read(1 << 22)
                    if not chunk:
                        break
                    nbytes += len(chunk)
                    buf = tail + chunk
                    last = 0
                    for m in pattern.finditer(buf):
                        # compact re-dump: guarantees one record per line even when
                        # the source is pretty-printed, and validates the match as
                        # real JSON before it ever enters the cache
                        rec = json.loads(m.group(0).decode("utf-8"))
                        fh.write(json.dumps(rec, separators=(",", ":")) + "\n")
                        kept += 1
                        last = m.end()
                    # keep a short tail so a record split across chunks is not
                    # lost; 4096 bytes is far longer than any single record
                    tail = buf[max(last, len(buf) - 4096):]
            tmp.replace(out)
            return day, kept, nbytes
        except urllib.error.HTTPError as e:
            tmp.unlink(missing_ok=True)
            if e.code == 404:
                # no file published for that date; record the absence so the
                # day is not refetched, and so compare() sees zero, not a gap
                with gzip.open(tmp, "wt", encoding="utf-8") as fh:
                    fh.write("")
                tmp.replace(out)
                return day, 0, 0
            if attempt == retries - 1:
                raise
            time.sleep(2 * (attempt + 1))
        except Exception:
            tmp.unlink(missing_ok=True)
            if attempt == retries - 1:
                raise
            time.sleep(2 * (attempt + 1))
    return day, 0, 0


def load_cached(days, tickers):
    """{ticker: Counter[(epoch, contracts, price_cents)]} from the cache."""
    per = defaultdict(Counter)
    for day in days:
        p = cache_path(day)
        if not p.exists():
            continue
        with gzip.open(p, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                o = json.loads(line)
                t = o.get("ticker_name")
                if t not in tickers:
                    continue
                ts = int(datetime.fromisoformat(o["create_ts"]).timestamp())
                per[t][(ts, float(o["contracts_traded"]), int(o["price"]))] += 1
    return per


def our_tape(ev):
    out = Counter()
    with ev.kalshi_clean_csv.open(encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            out[(int(r["unix_ts"]), float(r["quantity"]),
                 round(float(r["yes_price"]) * 100))] += 1
    return out


def compare(slug, ev, cfg, rep, days, derived):
    """Three levels, so price rounding cannot masquerade as a missing trade."""
    mine = our_tape(ev)
    covered = set(days)
    rep = Counter({k: v for k, v in rep.items() if report_day(k[0]) in covered})
    mine = Counter({k: v for k, v in mine.items() if report_day(k[0]) in covered})

    def proj(c, n):
        out = Counter()
        for k, v in c.items():
            out[k[:n]] += v
        return out

    res = {"slug": slug, "ticker": ev.kalshi_ticker, "days": len(days),
           "window_from_tape": derived,
           "n_report": sum(rep.values()), "n_ours": sum(mine.values()),
           "contracts_report": sum(k[1] * v for k, v in rep.items()),
           "contracts_ours": sum(k[1] * v for k, v in mine.items())}
    for lvl, n in (("l2_ts_qty", 2), ("l3_ts_qty_px", 3)):
        a, b = proj(rep, n), proj(mine, n)
        res[lvl + "_only_report"] = sum((a - b).values())
        res[lvl + "_only_ours"] = sum((b - a).values())
    dr, dm = Counter(), Counter()
    for k, v in rep.items():
        dr[report_day(k[0])] += k[1] * v
    for k, v in mine.items():
        dm[report_day(k[0])] += k[1] * v
    bad = sorted(d for d in set(dr) | set(dm) if abs(dr[d] - dm[d]) > 1e-6)
    res["days_with_volume_diff"] = len(bad)
    res["missing_days"] = [d for d in bad if dm[d] == 0 and dr[d] > 0]
    res["worst_days"] = [(d, dr[d], dm[d]) for d in
                         sorted(bad, key=lambda x: -abs(dr[x] - dm[x]))[:5]]
    return res


def main():
    ap = argparse.ArgumentParser(description="Verify Kalshi tapes against "
                                             "Kalshi's published trade reports.")
    ap.add_argument("slugs", nargs="*",
                    help="events (default: all with a Kalshi tape)")
    ap.add_argument("--tier", default="2024",
                    choices=["2024", "2025", "2026", "through2025", "all"],
                    help="which report years to fetch (cost grows steeply)")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--compare-only", action="store_true",
                    help="compare using whatever is cached; fetch nothing")
    ap.add_argument("--json-out", type=Path)
    args = ap.parse_args()

    CACHE.mkdir(parents=True, exist_ok=True)
    evs = events_with_kalshi(set(args.slugs) if args.slugs else None)
    if not evs:
        raise SystemExit("no events with a Kalshi tape")

    spans = {}
    for slug, ev, cfg in evs:
        spans[slug] = day_span(ev, cfg)
    # extract for every ticker the project names, so a later event does not
    # read an un-extracted ticker as a market that never traded
    tickers = all_tickers()

    all_days = sorted({d for s, _ in spans.values() for d in s})
    bounds = {"2024": ("0000", "2025-01-01"),
              "2025": ("2025-01-01", "2026-01-01"),
              "2026": ("2026-01-01", "9999"),
              "through2025": ("0000", "2026-01-01"),
              "all": ("0000", "9999")}
    lo, hi = bounds[args.tier]
    want = [d for d in all_days if lo <= d < hi]

    print(f"{len(evs)} events, {len(tickers)} distinct tickers, "
          f"{len(all_days)} days across all market windows; "
          f"tier {args.tier} -> {len(want)} days")

    if not args.compare_only:
        todo = [d for d in want if not cache_path(d).exists()]
        print(f"{len(want) - len(todo)} already cached, fetching {len(todo)}")
        pattern = build_pattern(tickers)
        report_uncovered(want, tickers)
        t0 = time.time()
        done = tot_b = tot_k = 0
        fetched = []
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            for day, kept, nb in pool.map(lambda d: fetch_day(d, pattern), todo):
                done += 1
                if kept >= 0:
                    # recorded only once the day's file is on disk, so an
                    # interrupted run never claims coverage it does not have
                    fetched.append(day)
                    record_tickers([day], tickers)
                tot_b += nb
                tot_k += max(kept, 0)
                if done % 10 == 0 or done == len(todo):
                    el = time.time() - t0
                    rate = tot_b / 1e6 / max(el, 1e-9)
                    eta = (len(todo) - done) * (el / max(done, 1)) / 60
                    log(f"  {done}/{len(todo)} days  {tot_b / 1e9:.2f} GB  "
                        f"{rate:.1f} MB/s  kept={tot_k:,}  ~{eta:.0f} min left")

    rep_all = load_cached(want, tickers)
    rows = []
    for slug, ev, cfg in evs:
        days, derived = spans[slug]
        days = [d for d in days if lo <= d < hi]
        if not days:
            continue
        rows.append(compare(slug, ev, cfg, rep_all[ev.kalshi_ticker],
                            days, derived))

    print()
    hdr = (f"{'event':<28}{'days':>5}{'report':>9}{'ours':>9}"
           f"{'only-rep':>9}{'only-ours':>10}{'vol-diff':>9}  verdict")
    print(hdr)
    print("-" * len(hdr))
    clean = 0
    for r in sorted(rows, key=lambda x: (-x["l2_ts_qty_only_report"], x["slug"])):
        ok = (r["l2_ts_qty_only_report"] == 0 and r["l2_ts_qty_only_ours"] == 0
              and r["days_with_volume_diff"] == 0)
        clean += ok
        if ok:
            v = "IDENTICAL"
        elif (r["l2_ts_qty_only_report"] == 0 and r["l2_ts_qty_only_ours"] == 0):
            v = "price-rounding only"
        else:
            v = "DIFFERS"
        flag = "" if not r["window_from_tape"] else " [tape-derived window]"
        print(f"{r['slug']:<28}{r['days']:>5}{r['n_report']:>9,}{r['n_ours']:>9,}"
              f"{r['l2_ts_qty_only_report']:>9,}{r['l2_ts_qty_only_ours']:>10,}"
              f"{r['days_with_volume_diff']:>9}  {v}{flag}")
    print(f"\n{clean}/{len(rows)} tapes identical to Kalshi's published reports "
          f"on (timestamp, contracts) and on daily volume")
    tr = sum(r["n_report"] for r in rows)
    to = sum(r["n_ours"] for r in rows)
    print(f"trades compared: report {tr:,} vs ours {to:,} (difference {to - tr:+,})")
    for r in rows:
        if r["days_with_volume_diff"]:
            print(f"\n  {r['slug']}: {r['days_with_volume_diff']} day(s) "
                  f"differ on volume")
            if r["missing_days"]:
                print(f"      ENTIRELY MISSING from our tape: "
                      f"{r['missing_days'][:8]}")
            for d, a, b in r["worst_days"]:
                print(f"      {d}  report {a:>14,.0f}   ours {b:>14,.0f}   "
                      f"diff {b - a:+,.0f}")
    if args.json_out:
        args.json_out.write_text(json.dumps(rows, indent=2), encoding="utf-8")
        print(f"\nwrote {args.json_out}")


if __name__ == "__main__":
    main()
