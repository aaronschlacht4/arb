#!/usr/bin/env python
"""Per-day volume for every one of our Kalshi markets, from the PUBLISHED
`market_data` reports -- the cheap, exhaustive completeness check.

WHAT IT ANSWERS. `trade_data_<date>.json` proves our tape matches the
published trades on the days we fetch. `market_data_<date>.json` is a
different, much smaller file (3 MB/day in 2024 against 2.6 MB for trades, but
one row per market-day rather than one per trade) carrying `daily_volume` for
EVERY market on EVERY day. Scanning it over a market's whole history finds
days it traded that our tape does not know about at all -- including days
BEFORE our tape begins, which is the one failure mode no re-walk of a
newest-first endpoint can detect.

WHY THE DATE RANGE DEFAULTS TO 2024 AND EARLIER. These files are tiny through
2024 (0.17 GB for all of 2023, 1.1 GB for all of 2024) and then explode:
172 MB/day in 2025 and 410 MB/day in 2026, because Kalshi now lists millions
of market-days. So the exhaustive sweep is run over the cheap era, where it
costs about two minutes, and the expensive era is covered by the trade-level
check instead.

    python scripts/kalshi_market_data_scan.py
    python scripts/kalshi_market_data_scan.py --from 2021-06-28 --to 2025-12-31
"""
import argparse
import csv
import gzip
import json
import re
import sys
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from arbpipe.eventlib import EVENTS_DIR, load_event  # noqa: E402
from arbpipe.verify.kalshi_reporting import report_day  # noqa: E402

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

BUCKET = "https://kalshi-public-docs.s3.amazonaws.com"
HEADERS = {"User-Agent": "arb-research/0.1", "Accept": "*/*"}
CACHE = ROOT / "cache" / "kalshi_market_data"


def build_pattern(tickers):
    alt = b"|".join(sorted((t.encode() for t in tickers), key=len, reverse=True))
    # Kalshi serves these COMPACT through mid-2025 and PRETTY-PRINTED
    # after, so the colon may be followed by spaces or a newline. The
    # class is built from character codes to keep the pattern literal.
    ws = b"[" + bytes([32, 9, 13, 10]) + b"]*"
    return re.compile(rb'[{][^{}]*?"ticker_name":' + ws
                      + rb'"(?:' + alt + rb')"[^{}]*[}]')


def cache_path(day):
    return CACHE / ("market_" + day + ".jsonl.gz")


def fetch_day(day, pattern, retries=4):
    out = cache_path(day)
    if out.exists():
        return day, -1, 0
    url = f"{BUCKET}/reporting/market_data_{day}.json"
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
                    tail = buf[max(last, len(buf) - 4096):]
            tmp.replace(out)
            return day, kept, nbytes
        except urllib.error.HTTPError as e:
            tmp.unlink(missing_ok=True)
            if e.code == 404:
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


def main():
    ap = argparse.ArgumentParser(description="market_data sweep for our tickers")
    ap.add_argument("--from", dest="d_from", default="2021-06-28")
    ap.add_argument("--to", dest="d_to", default="2024-12-31")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--compare-only", action="store_true")
    args = ap.parse_args()

    CACHE.mkdir(parents=True, exist_ok=True)
    evs = []
    for p in sorted(EVENTS_DIR.glob("*/event.json")):
        ev = load_event(p.parent.name)
        if ev.kalshi_ticker and ev.kalshi_clean_csv.exists():
            evs.append((p.parent.name, ev))
    tickers = sorted({ev.kalshi_ticker for _, ev in evs})

    d0, d1 = date.fromisoformat(args.d_from), date.fromisoformat(args.d_to)
    days = [(d0 + timedelta(i)).isoformat() for i in range((d1 - d0).days + 1)]
    print(f"{len(tickers)} tickers, {len(days)} days {args.d_from}..{args.d_to}")

    if not args.compare_only:
        todo = [d for d in days if not cache_path(d).exists()]
        print(f"{len(days) - len(todo)} cached, fetching {len(todo)}")
        pat = build_pattern(tickers)
        t0, done, tb = time.time(), 0, 0
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            for day, kept, nb in pool.map(lambda d: fetch_day(d, pat), todo):
                done += 1
                tb += nb
                if done % 50 == 0 or done == len(todo):
                    el = time.time() - t0
                    print(f"  {done}/{len(todo)}  {tb/1e9:.2f} GB  "
                          f"{tb/1e6/max(el,1e-9):.1f} MB/s  "
                          f"~{(len(todo)-done)*(el/max(done,1))/60:.0f} min left",
                          flush=True)

    # published daily volume per (ticker, day)
    pub = defaultdict(dict)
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
                pub[o["ticker_name"]][o["date"]] = (
                    float(o.get("daily_volume") or 0),
                    float(o.get("block_volume") or 0))

    hdr = (f"{'event':<28}{'pub days':>9}{'pub vol':>14}{'our vol':>14}"
           f"{'unseen days':>12}{'short days':>11}  verdict")
    print()
    print(hdr)
    print("-" * len(hdr))
    issues = []
    for slug, ev in evs:
        pv = pub.get(ev.kalshi_ticker, {})
        traded = {d: v for d, (v, _) in pv.items() if v > 0}
        ours = Counter()
        with ev.kalshi_clean_csv.open(encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                ours[report_day(r["unix_ts"])] += float(r["quantity"])
        # only judge days inside the scanned range
        unseen = sorted(d for d, v in traded.items() if ours.get(d, 0) == 0)
        short = sorted((d for d, v in traded.items()
                        if 0 < ours.get(d, 0) < v - 1e-6),
                       key=lambda d: -(traded[d] - ours.get(d, 0)))
        pub_tot = sum(traded.values())
        our_tot = sum(v for d, v in ours.items() if d in traded)
        print(f"{slug:<28}{len(traded):>9}{pub_tot:>14,.0f}{our_tot:>14,.0f}"
              f"{len(unseen):>12}{len(short):>11}  "
              f"{'OK' if not unseen and not short else 'GAP'}")
        if unseen or short:
            issues.append((slug, ev.kalshi_ticker, traded, ours, unseen, short))

    print(f"\n{len(evs) - len(issues)}/{len(evs)} markets fully accounted for "
          f"in {args.d_from}..{args.d_to}")
    for slug, tick, traded, ours, unseen, short in issues:
        print(f"\n  {slug} [{tick}]")
        if unseen:
            print(f"    {len(unseen)} day(s) the exchange reports volume our "
                  f"tape has NO trade for:")
            for d in unseen[:6]:
                print(f"       {d}  published {traded[d]:>12,.0f}   ours 0")
        for d in short[:6]:
            print(f"       {d}  published {traded[d]:>12,.0f}   "
                  f"ours {ours.get(d, 0):>12,.0f}   "
                  f"short {traded[d]-ours.get(d,0):>12,.0f}")


if __name__ == "__main__":
    main()
