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
import http.client
import json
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
    raise RuntimeError(f"RPC {method} failed after {tries} tries: {last}")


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


def main() -> None:
    ap = argparse.ArgumentParser(description="Scan raw Polymarket OrderFilled logs for an event's market.")
    ap.add_argument("event", help="Event slug, e.g. mamdani-dem-nomination")
    ap.add_argument("--start", type=int, help="start block (else event.json poly_start_block)")
    ap.add_argument("--end", type=int, help="end block (else event.json poly_end_block)")
    ap.add_argument("--span", type=int, default=10_000, help="initial block chunk size")
    ap.add_argument("--suffix", default="", help="output-file suffix for parallel range workers (e.g. .part2)")
    ap.add_argument("--window", action="store_true",
                    help="derive --start/--end from the event's matched "
                         "window (start_ts/end_ts), or from the extent of "
                         "its Polymarket tape if it has none")
    args = ap.parse_args()

    ev = load_event(args.event)
    exchange = ev.poly_exchange
    token_hex = {f"{int(t):064x}" for t in ev.poly_token_ids}
    out_path = ev.poly_rpc_raw_jsonl
    if args.suffix:
        out_path = out_path.with_name(out_path.stem + args.suffix + ".jsonl")
    ckpt_path = out_path.with_suffix(".checkpoint.json")

    url = load_rpc_url()

    start_block = args.start or ev.cfg.get("poly_start_block")
    end_block = args.end or ev.cfg.get("poly_end_block")
    if args.window:
        start_block, end_block, src = window_blocks(url, ev)
        print(f"window from {src}: blocks {start_block:,}..{end_block:,} "
              f"({end_block - start_block + 1:,})")
    if not start_block or not end_block:
        raise SystemExit("Provide --start/--end or --window, or set "
                         "poly_start_block/poly_end_block in event.json")

    # resume from checkpoint if present
    start = start_block
    if ckpt_path.exists():
        start = json.loads(ckpt_path.read_text())["next_block"]
        print(f"Resuming from checkpoint at block {start}")
    matched = sum(1 for _ in out_path.open()) if out_path.exists() else 0

    total_blocks = end_block - start_block + 1
    t0 = time.time()
    with out_path.open("a", encoding="utf-8") as f:
        for blk_lo, blk_hi, logs in get_logs_adaptive(url, start, end_block, args.span, exchange):
            for log in logs:
                if keep_if_ours(log, token_hex):
                    f.write(json.dumps(log) + "\n")
                    matched += 1
            f.flush()
            ckpt_path.write_text(json.dumps({"next_block": blk_hi + 1, "matched": matched}))
            done = blk_hi - start_block + 1
            pct = 100.0 * done / total_blocks
            rate = done / max(1e-9, time.time() - t0)
            eta_min = (total_blocks - done) / max(1e-9, rate) / 60
            print(f"  blocks {blk_lo}-{blk_hi}  ({pct:5.1f}%)  matched={matched}  ~{eta_min:.0f}min left",
                  flush=True)

    print(f"\nDone. {matched} matching OrderFilled logs -> {out_path}")


if __name__ == "__main__":
    main()
