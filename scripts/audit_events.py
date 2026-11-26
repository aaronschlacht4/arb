#!/usr/bin/env python
"""Completeness and accuracy audit across every event.

WHY THIS EXISTS, beyond validate_event.py. The validator's Polymarket check
reconciles share volume against Gamma, but its KALSHI checks are structural
only (duplicate ids, ordering, price bounds, "newest trade matches the API
head"). Kalshi pages NEWEST -> OLDEST, so a tape truncated at the OLD end still
has a matching newest trade and passes. That hole is what this closes.

Checks per event:

  K1 raw vs clean      every raw Kalshi record accounted for (kept + dropped)
  K2 independent repage re-page /historical/trades from scratch and compare the
                       TRADE SET and contract count to the tape on disk. This is
                       the real completeness test for Kalshi.
  K3 coverage          tape's first/last trade vs the market's open/close time
  P1 checkpoint        raw line count == checkpoint "written", and done == true
  P2 raw vs clean      raw records accounted for (kept + dropped)
  P3 gamma             clean shares vs Gamma volumeNum
  P4 cursor-trap       flags a tape that is a suspicious exact multiple of the
                       1000-row page size, the signature of the v2 cursor
                       silently dropping the market filter
  P5 independent refetch (--deep, small events only) re-walk the v2 API and
                       compare the trade set

    python scripts/audit_events.py                 # all events
    python scripts/audit_events.py --deep          # + re-fetch Polymarket
    python scripts/audit_events.py --only iowa-2024
"""
import argparse
import csv
import json
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from arbpipe.eventlib import (EVENTS_DIR, load_event, open_raw,  # noqa: E402
                              raw_path, read_checkpoint)

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
H = {"User-Agent": "arb-research/0.1", "Accept": "application/json"}
KB = "https://api.elections.kalshi.com/trade-api/v2"
GAMMA = "https://gamma-api.polymarket.com"
PB = "https://data-api.polymarket.com/v2/trades"


def get(url, tries=4, timeout=90):
    for i in range(tries):
        try:
            with urllib.request.urlopen(
                    urllib.request.Request(url, headers=H), timeout=timeout) as r:
                return json.load(r)
        except Exception as e:
            if i == tries - 1:
                raise RuntimeError(f"{type(e).__name__}: {str(e)[:70]}") from e
            time.sleep(2 * (i + 1))


def iso_to_ts(s):
    if not s:
        return None
    s = s.replace("Z", "+00:00")
    try:
        return int(datetime.fromisoformat(s).timestamp())
    except ValueError:
        return None


# --------------------------------------------------------------------------
def kalshi_repage(ticker):
    """{trade_id: (contracts, price)} straight from the API, fresh."""
    out, cursor, pages = {}, None, 0
    while pages < 6000:
        q = {"ticker": ticker, "limit": 1000}
        if cursor:
            q["cursor"] = cursor
        d = get(f"{KB}/historical/trades?{urllib.parse.urlencode(q)}")
        ts = d.get("trades") or []
        for t in ts:
            out[t.get("trade_id")] = (
                float(t.get("count_fp") or t.get("count") or 0),
                str(t.get("yes_price_dollars") or t.get("yes_price")))
        pages += 1
        cursor = d.get("cursor")
        if not cursor or not ts:
            break
    return out, pages


def poly_refetch(cid, cap_rows):
    """Trade keys from a fresh v2 walk. None if the market is too big."""
    keys, cursor, rows = set(), None, 0
    while True:
        q = {"condition_id": cid, "limit": 1000, "taker_only": "true"}
        if cursor:
            q["cursor"] = cursor
        d = get(f"{PB}?{urllib.parse.urlencode(q)}")
        data = d.get("data") or []
        for t in data:
            keys.add((t.get("transaction_hash"), t.get("token_id"),
                      t.get("side"), str(t.get("price")), str(t.get("size")),
                      t.get("proxy_wallet"), str(t.get("timestamp"))))
        rows += len(data)
        pg = d.get("pagination") or {}
        cursor = pg.get("next_cursor")
        if not pg.get("has_more") or not data or rows > cap_rows:
            break
    return keys, rows


def gamma_shares(cid):
    r = get(f"{GAMMA}/markets?condition_ids={urllib.parse.quote(cid)}"
            f"&closed=true") or []
    for m in r:
        if (m.get("conditionId") or "").lower() == cid.lower():
            return float(m.get("volumeNum") or 0)
    return None


# --------------------------------------------------------------------------
def audit(slug, deep, max_refetch=60000):
    ev = load_event(slug)
    out = {"slug": slug, "problems": [], "notes": []}

    # ---------------- KALSHI ----------------
    if ev.kalshi_clean_csv.exists():
        tape = {}
        with ev.kalshi_clean_csv.open(encoding="utf-8") as f:
            for r in csv.DictReader(f):
                tape[r["trade_id"]] = (float(r["quantity"]),
                                       f'{float(r["yes_price"]):.4f}')
        out["k_rows"] = len(tape)
        out["k_contracts"] = sum(v[0] for v in tape.values())

        kraw = raw_path(ev.kalshi_raw_jsonl, False)
        if kraw.exists():
            n = sum(1 for line in kraw.open(encoding="utf-8") if line.strip())
            out["k_raw"] = n
            if n < len(tape):
                out["problems"].append(
                    f"K1 clean({len(tape):,}) > raw({n:,}) - impossible")
            elif n != len(tape):
                out["notes"].append(f"K1 {n - len(tape):,} raw rows dropped by "
                                    f"the cleaner")

        try:
            api, pages = kalshi_repage(ev.kalshi_ticker)
            out["k_api"] = len(api)
            out["k_api_contracts"] = sum(v[0] for v in api.values())
            miss = set(api) - set(tape)
            extra = set(tape) - set(api)
            bad = [i for i in (set(api) & set(tape)) if api[i] != tape[i]]
            if miss:
                out["problems"].append(
                    f"K2 {len(miss):,} trades on the API are MISSING from our "
                    f"tape")
            if extra:
                out["problems"].append(
                    f"K2 {len(extra):,} trades in our tape are not on the API")
            if bad:
                out["problems"].append(
                    f"K2 {len(bad):,} shared trade_ids disagree on "
                    f"count/price")
            out["k_match"] = not (miss or extra or bad)
        except Exception as e:
            out["problems"].append(f"K2 repage failed: {e}")

        km = None
        try:
            d = get(f"{KB}/historical/markets?tickers="
                    f"{urllib.parse.quote(ev.kalshi_ticker)}")
            km = ((d or {}).get("markets") or [None])[0]
        except Exception:
            pass
        if km and tape:
            ots, cts = iso_to_ts(km.get("open_time")), iso_to_ts(km.get("close_time"))
            with ev.kalshi_clean_csv.open(encoding="utf-8") as f:
                stamps = [int(r["unix_ts"]) for r in csv.DictReader(f)]
            lo, hi = min(stamps), max(stamps)
            if ots and lo < ots - 3600:
                out["notes"].append("K3 trades before the stated open_time")
            if ots and (lo - ots) > 86400 * 7:
                out["notes"].append(
                    f"K3 first trade is {(lo - ots) / 86400:.1f}d after open "
                    f"(thin start, or missing early history)")
            if cts and (cts - hi) > 86400 * 7:
                out["notes"].append(
                    f"K3 last trade is {(cts - hi) / 86400:.1f}d before close")

    # ---------------- POLYMARKET ----------------
    poly_clean = ev.poly_clean_csv()
    if poly_clean is not None and poly_clean == ev.poly_dataapi_clean_csv:
        ck = read_checkpoint(
            ev.poly_dataapi_raw_jsonl.with_suffix(".checkpoint.json"))
        praw = raw_path(ev.poly_dataapi_raw_jsonl, ev.poly_raw_gzip)
        nraw = 0
        if praw.exists():
            with open_raw(ev.poly_dataapi_raw_jsonl, "rt", ev.poly_raw_gzip) as f:
                for line in f:
                    if line.strip():
                        nraw += 1
        out["p_raw"] = nraw
        if ck is None:
            out["problems"].append("P1 no checkpoint - cannot confirm the fetch "
                                   "ran to completion")
        else:
            if ck.get("done") is not True:
                out["problems"].append(
                    f"P1 checkpoint done={ck.get('done')} - PARTIAL TAPE")
            w = ck.get("written")
            if w is not None and int(w) != nraw:
                out["problems"].append(
                    f"P1 checkpoint written({int(w):,}) != raw lines({nraw:,})")

        n = 0
        shares = 0.0
        with poly_clean.open(encoding="utf-8") as f:
            for r in csv.DictReader(f):
                n += 1
                shares += float(r["quantity"])
        out["p_rows"] = n
        out["p_shares"] = shares
        if nraw and n > nraw:
            out["problems"].append(f"P2 clean({n:,}) > raw({nraw:,})")

        try:
            g = gamma_shares(ev.poly_condition_id)
            out["gamma"] = g
            if g:
                ratio = shares / g
                out["p_ratio"] = ratio
                if ratio < 0.99:
                    out["problems"].append(
                        f"P3 shares are {(1 - ratio) * 100:.2f}% BELOW Gamma - "
                        f"truncation")
                elif ratio > 1.01:
                    out["notes"].append(
                        f"P3 shares {(ratio - 1) * 100:.2f}% above Gamma "
                        f"(Gamma under-reports; see migration notes)")
        except Exception as e:
            out["notes"].append(f"P3 gamma lookup failed: {e}")

        if nraw in (1000, 2000, 3000) or (nraw and nraw % 1000 == 0):
            out["problems"].append(
                f"P4 raw is exactly {nraw:,} rows - an exact page multiple is "
                f"the v2 cursor-trap signature; verify by re-fetching")

        if deep and nraw and nraw <= max_refetch:
            try:
                keys, rows = poly_refetch(ev.poly_condition_id,
                                          max(max_refetch * 2, 10000))
                out["p_api_rows"] = rows
                out["p5_complete"] = rows <= max_refetch * 2
                mine = set()
                with open_raw(ev.poly_dataapi_raw_jsonl, "rt",
                              ev.poly_raw_gzip) as f:
                    for line in f:
                        line = line.strip()
                        if not line:
                            continue
                        t = json.loads(line)
                        mine.add((t.get("transaction_hash"), t.get("token_id"),
                                  t.get("side"), str(t.get("price")),
                                  str(t.get("size")), t.get("proxy_wallet"),
                                  str(t.get("timestamp"))))
                miss = keys - mine
                if miss:
                    out["problems"].append(
                        f"P5 {len(miss):,} trades on the API are MISSING from "
                        f"our raw tape")
                elif out.get("p5_complete"):
                    out["p5_ok"] = True
                else:
                    out["notes"].append(
                        f"P5 re-fetch hit its row cap at {rows:,} - the "
                        f"comparison covered only the newest rows, NOT the "
                        f"whole tape; raise --max-refetch to verify fully")
            except Exception as e:
                out["notes"].append(f"P5 refetch failed: {e}")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", nargs="*")
    ap.add_argument("--deep", action="store_true")
    ap.add_argument("--max-refetch", type=int, default=60000,
                    help="largest Polymarket tape to re-fetch in a "
                         "--deep run (rows)")
    a = ap.parse_args()

    slugs = a.only or sorted(p.parent.name
                             for p in EVENTS_DIR.glob("*/event.json"))
    results = []
    for s in slugs:
        try:
            r = audit(s, a.deep, a.max_refetch)
        except Exception as e:
            r = {"slug": s, "problems": [f"audit crashed: {e}"], "notes": []}
        results.append(r)
        flag = "FAIL" if r["problems"] else "ok"
        print(f"[{flag:>4}] {s}", flush=True)
        for p in r["problems"]:
            print(f"        !! {p}", flush=True)
        for n in r["notes"]:
            print(f"         - {n}", flush=True)

    print(f"\n{'=' * 104}\nAUDIT TABLE\n{'=' * 104}")
    print(f"{'event':<26}{'k rows':>9}{'k api':>9}{'k set':>7}"
          f"{'p rows':>10}{'p raw':>10}{'gamma ratio':>13}  flags")
    print("-" * 104)
    for r in results:
        km = ("same" if r.get("k_match") else
              ("DIFF" if "k_api" in r else "-"))
        ratio = (f"{r['p_ratio']:.4f}" if r.get("p_ratio") else "-")
        print(f"{r['slug']:<26}"
              f"{r.get('k_rows', 0):>9,}{r.get('k_api', 0):>9,}{km:>7}"
              f"{r.get('p_rows', 0):>10,}{r.get('p_raw', 0):>10,}"
              f"{ratio:>13}  "
              f"{'FAIL' if r['problems'] else ''}")
    nf = sum(1 for r in results if r["problems"])
    print(f"\n{len(results)} events audited, {nf} with problems")
    (EVENTS_DIR / "_audit.json").write_text(json.dumps(results, indent=2),
                                            encoding="utf-8")
    print("wrote events/_audit.json")
    raise SystemExit(1 if nf else 0)


if __name__ == "__main__":
    main()
