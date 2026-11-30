"""
Collect RAW Polymarket on-chain trades for an event's market by scanning the
neg-risk CTF Exchange's `OrderFilled` events directly from an Alchemy Polygon
RPC node, and saving each matching log VERBATIM to JSONL.

WHY A FULL SCAN: `OrderFilled` does not index the token id (only orderHash,
maker, taker are indexed), so `eth_getLogs` cannot filter by market. We must
pull every neg-risk `OrderFilled` log in the block range and keep only those
whose makerAssetId/takerAssetId is one of THIS market's two token ids. Unlike
the subgraph path, the on-chain log carries `logIndex`, so this is the way to
get Wendy's exact `tx;logIndex` poly ids.

The scan is RESUMABLE: a checkpoint file records the last fully-scanned block,
so re-running continues where it left off and appends to the same raw file.

Run (event-driven; block range from event.json or --start/--end):
    python arb.py fetch-poly-rpc mamdani-dem-nomination
    python arb.py fetch-poly-rpc mamdani-dem-nomination --start 66069504 --end 73352394
"""

import argparse
import gzip
import http.client
import json
import os
import re
import time
import urllib.request
from pathlib import Path

from arbpipe.eventlib import load_event

PROJECT_ROOT = Path(__file__).resolve().parents[3]
ENV_PATH = PROJECT_ROOT / ".env"

ORDER_FILLED_TOPIC = "0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6"


def load_rpc_url() -> str:
    for line in ENV_PATH.read_text().splitlines():
        if line.startswith("ALCHEMY_POLYGON_URL="):
            return line.split("=", 1)[1].strip()
    raise SystemExit("ALCHEMY_POLYGON_URL not found in .env")


class _RpcError(Exception):
    def __init__(self, err):
        self.err = err
        super().__init__(str(err))


class _RpcTransportError(RuntimeError):
    """Every retry of one request failed at the transport, not with an error.

    Named separately from RuntimeError so the adaptive chunker can treat it as
    what it usually is -- A CHUNK TOO BIG TO DELIVER -- without also swallowing
    genuine bugs. The endpoint caps on data volume, and when a response is too
    large to stream it does not always come back as a parseable "response too
    large"; it comes back as IncompleteRead, a reset connection, or a read
    timeout partway through the body.
    """


def rpc(url: str, method: str, params: list, tries: int = 8):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method,
                       "params": params}).encode()
    last = None
    for attempt in range(tries):
        try:
            req = urllib.request.Request(url, data=body,
                                         headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=60) as resp:
                out = json.loads(resp.read().decode("utf-8"))
            if "error" in out:
                raise _RpcError(out["error"])
            return out["result"]
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504):
                last = e
                time.sleep(1.0 * (attempt + 1))
                continue
            if e.code == 400:
                try:
                    b = json.loads(e.read().decode("utf-8"))
                except Exception:
                    raise
                if "error" in b:
                    raise _RpcError(b["error"])
            raise
        except _RpcError:
            raise
        except (OSError, http.client.HTTPException, json.JSONDecodeError) as e:
            last = e
            time.sleep(1.5 * (attempt + 1))
            continue
    raise _RpcTransportError(f"RPC {method} failed after {tries} tries: {last}")


def write_checkpoint(path, payload):
    """Replace the checkpoint ATOMICALLY: write a sibling, then rename.

    `path.write_text` truncates and then writes, which leaves two windows
    where the file on disk is not a valid checkpoint, and both have bitten:

      * A READER sees an empty or half-written file. Every reader here treats
        unparseable as "no checkpoint", so the sweep's own progress report
        went BACKWARDS between two samples a minute apart.
      * A WORKER KILLED inside that window leaves the file unparseable for
        good. The resume then raises on startup, the supervisor relaunches it,
        and it raises again -- a crash loop that never scans a block. This
        sweep has had 19 relaunches, so being killed mid-write is not a
        hypothetical.

    os.replace is atomic on Windows and POSIX alike for a same-directory
    rename, so a reader sees either the old checkpoint or the new one.
    """
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload))
    os.replace(tmp, path)


def read_checkpoint(path):
    """The stored checkpoint, or None if there is nothing usable there.

    An unreadable checkpoint is reported and treated as absent rather than
    raised. Rescanning a range is SAFE -- the assembler deduplicates on
    (transactionHash, logIndex), which is what makes a resumed scan correct in
    the first place -- whereas raising here is a crash loop, and deleting the
    file by hand to escape one is a manual step nobody will be awake for.
    """
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text())
    except (ValueError, OSError) as e:
        print(f"  WARNING {path.name} is unreadable ({type(e).__name__}): "
              f"treating it as absent and rescanning this range. Duplicate "
              f"logs are deduplicated at merge, so this costs time, not "
              f"correctness.", flush=True)
        return None


def get_logs_adaptive(url: str, lo: int, hi: int, span: int, exchange: str):
    """Yield raw OrderFilled logs for [lo, hi], halving span on 'response too large'."""
    suggest_re = re.compile(r"\[(0x[0-9a-fA-F]+),\s*(0x[0-9a-fA-F]+)\]")
    block = lo
    while block <= hi:
        end = min(block + span - 1, hi)
        while True:
            params = [{"fromBlock": hex(block), "toBlock": hex(end),
                       "address": exchange, "topics": [ORDER_FILLED_TOPIC]}]
            try:
                logs = rpc(url, "eth_getLogs", params)
                break
            except _RpcError as e:
                msg = str(e.err)
                m = suggest_re.search(msg)
                if m and int(m.group(2), 16) >= block:
                    end = int(m.group(2), 16)
                    continue
                if end > block:
                    end = block + (end - block) // 2
                    continue
                raise
            except _RpcTransportError:
                # SHRINK, DO NOT DIE. This was measured, not guessed: over the
                # 30-market sweep, workers were being killed by
                # `IncompleteRead(4815660 bytes read)` after all 8 retries --
                # three processes in the first ten minutes. Retrying the same
                # oversized chunk eight times cannot succeed, because the
                # chunk, not the network, is the problem. Halving it does.
                # A single block that still cannot be fetched is a real
                # failure and is allowed to propagate.
                if end > block:
                    end = block + (end - block) // 2
                    continue
                raise
        yield block, end, logs
        width = end - block + 1
        block = end + 1
        span = min(width * 2, 100_000) if len(logs) < 2000 else max(width, 1)


def block_at_timestamp(url: str, want: int, lo: int = 1, hi: int = None) -> int:
    """The first Polygon block at or after `want`, by binary search.

    Only 3 of 38 events carry hand-computed block bounds, and Polygon's block
    time is not constant enough to interpolate safely across two years (a
    5% drift over 12M blocks is 600k blocks, hours of scanning or a silently
    truncated window). A search costs ~25 `eth_getBlockByNumber` calls with
    no bodies -- about a second -- and is exact.
    """
    if hi is None:
        hi = int(rpc(url, "eth_blockNumber", []), 16)

    def ts_of(n):
        b = rpc(url, "eth_getBlockByNumber", [hex(n), False])
        return int(b["timestamp"], 16)

    if ts_of(hi) < want:
        return hi
    while lo < hi:
        mid = (lo + hi) // 2
        if ts_of(mid) < want:
            lo = mid + 1
        else:
            hi = mid
    return lo


def window_blocks(url: str, ev, pad_blocks: int = 2_000):
    """Block bounds for an event, from the TIMESTAMPS the result depends on.

    Prefers the event's own matched window (`start_ts`/`end_ts`), which is the
    only region a Net is computed over; falls back to the extent of the
    Polymarket tape. Padded either side so a boundary trade cannot fall
    outside the scan -- the padding is cheap and a missed edge trade is not.
    """
    lo_ts, hi_ts = ev.start_ts, ev.end_ts
    source = "event matched window"
    if not (lo_ts and hi_ts):
        import csv as _csv
        pc = ev.poly_clean_csv()
        if pc is None:
            raise SystemExit("no start_ts/end_ts and no Polymarket tape to "
                             "derive a window from")
        with pc.open(encoding="utf-8") as fh:
            ts = [int(r["unix_ts"]) for r in _csv.DictReader(fh)]
        lo_ts, hi_ts = min(ts), max(ts)
        source = "extent of the Polymarket tape"
    lo = max(block_at_timestamp(url, lo_ts) - pad_blocks, 1)
    hi = block_at_timestamp(url, hi_ts) + pad_blocks
    return lo, hi, source


def keep_if_ours(log: dict, token_hex: set) -> bool:
    data = log["data"]
    return any(tok in data for tok in token_hex)


def token_owners(evs):
    """{token hex: [slug, ...]} for a one-pass scan over several markets.

    A list and not a single owner because two events can hold the SAME
    Polymarket market -- presidential-2024 and -v2 share a condition id and
    both token ids -- and a log for that market belongs in both tapes.
    """
    owners = {}
    for e in evs:
        for t in e.poly_token_ids:
            owners.setdefault(f"{int(t):064x}", []).append(e.slug)
    return owners


def route_log(log, owners):
    """Which events' tapes this log belongs to. Empty list if none.

    Stops at the first matching token on purpose: an `OrderFilled` log has one
    USDC side (assetId 0) and one market token, so at most one market token
    can appear in it. Verified empirically -- a one-pass scan of three markets
    over the same range produced byte-identical output to three separate
    single-market scans.
    """
    data = log["data"]
    for tok, slugs in owners.items():
        if tok in data:
            return slugs
    return []


def main() -> None:
    ap = argparse.ArgumentParser(
        description="Scan raw Polymarket OrderFilled logs for one or more "
                    "markets in a SINGLE pass over the block range.")
    ap.add_argument("events", nargs="+",
                    help="one or more event slugs. Several slugs are scanned "
                         "in ONE pass over the union of their windows, which "
                         "is the whole point: the expensive part of a scan is "
                         "pulling every OrderFilled log in the range, and "
                         "those logs are the same logs for every market.")
    ap.add_argument("--start", type=int, help="start block")
    ap.add_argument("--end", type=int, help="end block")
    ap.add_argument("--span", type=int, default=10_000,
                    help="initial block chunk size")
    ap.add_argument("--suffix", default="",
                    help="output-file suffix for parallel range workers")
    ap.add_argument("--only", default=None,
                    help="manifest of '<id> <lo> <hi>' intervals to scan "
                         "INSIDE --start/--end; blocks outside them are "
                         "skipped. Used to scan only where a Kalshi trade "
                         "falls within window_seconds, which cuts the "
                         "neg-risk phase's data by 5.9x.")
    ap.add_argument("--window", action="store_true",
                    help="derive the range from each event's matched window "
                         "(start_ts/end_ts), or the extent of its Polymarket "
                         "tape if it has none; with several events, their "
                         "union")
    args = ap.parse_args()

    url = load_rpc_url()
    evs = [load_event(s) for s in args.events]

    # eth_getLogs filters by contract ADDRESS, so one pass can only cover
    # markets on the same exchange. Refuse a mixed set rather than silently
    # scanning the wrong contract for some of them.
    exchanges = {e.poly_exchange.lower() for e in evs}
    if len(exchanges) > 1:
        groups = {}
        for e in evs:
            groups.setdefault(e.poly_exchange.lower(), []).append(e.slug)
        msg = "; ".join(f"{k}: {' '.join(v)}" for k, v in groups.items())
        raise SystemExit("these events are on different exchanges, so one "
                         "pass cannot serve them. Run one group at a time -- "
                         + msg)
    exchange = evs[0].poly_exchange

    owners = token_owners(evs)

    start_block, end_block = args.start, args.end
    if args.window or not (start_block and end_block):
        los, his = [], []
        for e in evs:
            lo, hi, src = window_blocks(url, e)
            los.append(lo)
            his.append(hi)
            print(f"  {e.slug:<28}{lo:>11,}..{hi:<12,} ({src})")
        start_block, end_block = min(los), max(his)
    if not (start_block and end_block):
        raise SystemExit("Provide --start/--end or --window")
    print(f"scanning blocks {start_block:,}..{end_block:,} "
          f"({end_block - start_block + 1:,}) for {len(evs)} market(s) "
          f"in one pass")

    def out_for(ev):
        """Where this event's logs go. GZIPPED -- see Event.poly_rpc_raw.

        11x on this data (196 MB -> 17.8 MB), which is what makes a full sweep
        fit on disk at all: one market-month is 4.3 GB plain. gzip members
        concatenate, so appending per chunk keeps the scan resumable and a
        reader still sees one stream.
        """
        p = ev.poly_rpc_raw_gz
        if args.suffix:
            base = ev.poly_rpc_raw_jsonl.stem      # strips only ".jsonl"
            p = p.with_name(base + args.suffix + ".jsonl.gz")
        return p

    # ONE checkpoint for the whole pass: every output advances together, so a
    # per-file checkpoint could not express the pass's progress. It records
    # the slug list, and a resume whose list differs is refused rather than
    # resumed into the wrong set of files.
    if len(evs) == 1:
        # .with_suffix on a ".jsonl.gz" name would only replace ".gz", so
        # build the checkpoint name off the plain stem instead.
        o = out_for(evs[0])
        ckpt_path = o.with_name(o.name.replace(".jsonl.gz", "")
                                + ".checkpoint.json")
    else:
        tag = f"multiscan_{len(evs)}markets{args.suffix}"
        ckpt_path = evs[0].poly_rpc_raw_jsonl.parent / (tag + ".checkpoint.json")

    start = start_block
    ck = read_checkpoint(ckpt_path)
    if ck is not None:
        if sorted(ck.get("slugs", [e.slug for e in evs])) != sorted(
                e.slug for e in evs):
            raise SystemExit(f"{ckpt_path} was written for a different set of "
                             f"events ({', '.join(ck.get('slugs', []))}); "
                             f"refusing to resume into these files")
        start = ck["next_block"]
        print(f"Resuming from checkpoint at block {start:,}")

    # The SEGMENTS this worker will actually fetch. Without --only that is
    # one contiguous run; with it, only the sub-intervals where a match is
    # possible. Everything downstream -- the checkpoint, the progress
    # percentage, the ETA -- is computed over these, so a skipped block is
    # never counted as scanned and never counted as outstanding either.
    segments = [(start, end_block)]
    if args.only:
        want = []
        for line in Path(args.only).read_text().splitlines():
            if line.strip() and not line.startswith("#"):
                _, a, b = line.split()[:3]
                want.append((int(a), int(b)))
        segments = []
        for a, b in sorted(want):
            a, b = max(a, start), min(b, end_block)
            if a <= b:
                segments.append((a, b))
        skipped = (end_block - start + 1) - sum(b - a + 1
                                                for a, b in segments)
        print(f"--only {Path(args.only).name}: {len(segments)} segment(s), "
              f"{sum(b - a + 1 for a, b in segments):,} blocks to scan, "
              f"{skipped:,} skipped")

    handles = {e.slug: gzip.open(out_for(e), "at", encoding="utf-8")
               for e in evs}
    matched = {e.slug: 0 for e in evs}
    total_blocks = sum(b - a + 1 for a, b in segments) or 1
    done_before = 0
    t0 = time.time()
    try:
        for seg_lo, seg_hi in segments:
            for blk_lo, blk_hi, logs in get_logs_adaptive(
                    url, seg_lo, seg_hi, args.span, exchange):
                for log in logs:
                    slugs = route_log(log, owners)
                    if not slugs:
                        continue
                    line = json.dumps(log) + "\n"
                    for slug in slugs:
                        handles[slug].write(line)
                        matched[slug] += 1
                for h in handles.values():
                    h.flush()
                write_checkpoint(ckpt_path, {
                    "next_block": blk_hi + 1, "matched": matched,
                    "slugs": [e.slug for e in evs]})
                # Progress counts SCANNED blocks, not distance travelled.
                # With --only, blk_hi - start_block would count every skipped
                # block as done and report a job nearly finished while most
                # of its segments are still untouched.
                done = done_before + (blk_hi - seg_lo + 1)
                pct = 100.0 * done / total_blocks
                rate = done / max(1e-9, time.time() - t0)
                eta = (total_blocks - done) / max(1e-9, rate) / 60
                tot = sum(matched.values())
                print(f"  blocks {blk_lo}-{blk_hi}  ({pct:5.1f}%)  "
                      f"matched={tot}  ~{eta:.0f}min left", flush=True)
            done_before += seg_hi - seg_lo + 1
    finally:
        for h in handles.values():
            h.close()

    print()
    for e in evs:
        print(f"Done. {matched[e.slug]:,} matching OrderFilled logs -> "
              f"{out_for(e)}")


if __name__ == "__main__":
    main()
