#!/usr/bin/env python
"""Backfill each event.json with its Kalshi market's own open/close times.

WHY: any completeness check whose date range is derived from the tape it is
checking cannot detect a tape that is missing whole days at either end. The
market's own lifetime is an EXTERNAL bound, so a check built on it can.

NOTE `/historical/markets?ticker=X` silently IGNORES the ticker filter and
returns unrelated markets (same failure mode as Gamma's singular
`condition_id`). The only working path is `?series_ticker=` plus a
client-side match, which is what this does.

    python scripts/add_kalshi_windows.py [slug ...]
"""
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from arbpipe.eventlib import EVENTS_DIR, load_event  # noqa: E402

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

H = {"User-Agent": "arb-research/0.1", "Accept": "application/json"}
B = "https://api.elections.kalshi.com/trade-api/v2"


def get(url, tries=5):
    for i in range(tries):
        try:
            with urllib.request.urlopen(
                    urllib.request.Request(url, headers=H), timeout=90) as r:
                return json.load(r)
        except Exception as e:
            if i == tries - 1:
                raise RuntimeError(f"{type(e).__name__}: {e}") from e
            time.sleep(2 * (i + 1))


def to_ts(s):
    """Kalshi stamps are ISO-8601 Z, sometimes with fractional seconds."""
    s = s.replace("Z", "+00:00")
    if "." in s:
        head, rest = s.split(".", 1)
        frac = rest.split("+")[0]
        s = f"{head}.{frac[:6]}+00:00"
    return int(datetime.fromisoformat(s).astimezone(timezone.utc).timestamp())


def find_market(ticker, cap_pages=200):
    """Page a series and return OUR market object, or None."""
    series = ticker.split("-")[0]
    cursor, pages = None, 0
    while pages < cap_pages:
        q = {"series_ticker": series, "limit": 1000}
        if cursor:
            q["cursor"] = cursor
        d = get(f"{B}/historical/markets?{urllib.parse.urlencode(q)}")
        for m in d.get("markets") or []:
            if m.get("ticker") == ticker:
                return m
        pages += 1
        cursor = d.get("cursor")
        if not cursor:
            return None
    return None


def main():
    slugs = sys.argv[1:] or sorted(
        p.parent.name for p in EVENTS_DIR.glob("*/event.json"))
    ok = miss = 0
    for slug in slugs:
        ev = load_event(slug)
        tick = ev.kalshi_ticker
        if not tick:
            continue
        path = EVENTS_DIR / slug / "event.json"
        cfg = json.loads(path.read_text(encoding="utf-8"))
        if cfg.get("kalshi_open_ts") and cfg.get("kalshi_close_ts"):
            print(f"{slug:<28} already has window"); ok += 1
            continue
        try:
            m = find_market(tick)
        except Exception as e:
            print(f"{slug:<28} ERROR {e}"); miss += 1
            continue
        if not m:
            print(f"{slug:<28} {tick:<30} NOT FOUND in series"); miss += 1
            continue
        o, c = to_ts(m["open_time"]), to_ts(m["close_time"])
        cfg["kalshi_open_ts"] = o
        cfg["kalshi_close_ts"] = c
        cfg["kalshi_status"] = m.get("status")
        cfg["kalshi_result"] = m.get("result")
        path.write_text(json.dumps(cfg, indent=2) + "\n", encoding="utf-8")
        print(f"{slug:<28} {tick:<30} "
              f"{datetime.utcfromtimestamp(o):%Y-%m-%d} -> "
              f"{datetime.utcfromtimestamp(c):%Y-%m-%d}  "
              f"status={m.get('status')} result={m.get('result')}")
        ok += 1
    print(f"\n{ok} with windows, {miss} unresolved")


if __name__ == "__main__":
    main()
