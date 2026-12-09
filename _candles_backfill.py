"""_candles_backfill.py - recover the price action around past trades.

Why: trade_context.py takes its candles from GeckoTerminal, which has been
429ing this PC. Measured 2026-12-06 over 145 fills: 1m candles in 26% of fill
snapshots, 5m in 9%, and only 13 fills had the 10 minutes BEFORE entry in any
snapshot. That run-up is what tells a pullback from a breakout.

Jupiter's chart API (datapi.jup.ag/v2/charts) still serves 15s / 30s / 1m
candles for trades at least ~40 days old, so that history is recoverable now,
but not forever. This pulls it for every confirmed trade in trades.jsonl.

Writes candles_backfill.jsonl, one row per trade signature. Never touches
trades.jsonl or trade_context.jsonl. Safe to re-run: signatures already in the
output are skipped. Paced at ~1.5 req/s; stops on a rate limit instead of
hammering.

    python _candles_backfill.py            # last 60 days
    python _candles_backfill.py --days 90
"""
import argparse
import json
import os
import sys
import time

import requests

HERE = os.path.dirname(os.path.abspath(__file__))
TRADES = os.path.join(HERE, "trades.jsonl")
OUT = os.path.join(HERE, "candles_backfill.jsonl")
URL = "https://datapi.jup.ag/v2/charts/{mint}"

# (label, Jupiter interval, seconds AFTER the trade the window ends at).
# 300 candles per request, so each window reaches back 300 bars from its end:
#   30s: he trades this chart. ends +30m -> starts ~2h before the trade
#   1m : older coins.          ends +2h  -> starts ~3h before the trade
#   15s: finer read on the entry itself, ends +5m -> ~70m before
WINDOWS = [("30s", "30_SECOND", 1800), ("1m", "1_MINUTE", 7200),
           ("15s", "15_SECOND", 300)]
PACE_S = 0.7

S = requests.Session()
S.headers.update({"Accept": "application/json", "User-Agent": "Mozilla/5.0"})


def fetch(mint, interval, end_ts):
    r = S.get(URL.format(mint=mint),
              params={"interval": interval, "to": int(end_ts * 1000),
                      "candles": 300, "type": "price"}, timeout=15)
    if r.status_code == 429:
        raise RuntimeError("rate limited")
    if r.status_code != 200:
        return None, f"HTTP {r.status_code}"
    c = (r.json() or {}).get("candles") or []
    return [[k["time"], k["open"], k["high"], k["low"], k["close"], k.get("volume")]
            for k in c], None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=float, default=60)
    a = ap.parse_args()

    done = set()
    if os.path.exists(OUT):
        with open(OUT, encoding="utf-8") as f:
            for line in f:
                try:
                    done.add(json.loads(line)["sig"])
                except Exception:
                    pass

    cut = time.time() - a.days * 86400
    trades = []
    with open(TRADES, encoding="utf-8") as f:
        for line in f:
            try:
                r = json.loads(line)
            except Exception:
                continue
            if (r.get("status") == "confirmed" and r.get("ts", 0) >= cut
                    and r.get("sig") and r["sig"] not in done):
                trades.append(r)
    print(f"{len(trades)} trades to backfill ({len(done)} already done)")

    wrote = empty = 0
    for i, t in enumerate(trades, 1):
        row = {"sig": t["sig"], "mint": t["mint"], "side": t.get("side"),
               "trade_ts": t["ts"], "sol": t.get("sol"),
               "token_raw": t.get("token_raw"), "fetched_ts": round(time.time(), 3),
               "source": "jup-datapi", "candles": {}, "errors": {}}
        for label, interval, after in WINDOWS:
            end = min(t["ts"] + after, time.time())
            try:
                c, err = fetch(t["mint"], interval, end)
            except RuntimeError:
                print(f"rate limited at trade {i}/{len(trades)}; stopping. "
                      f"Re-run later to continue (done rows are kept).")
                return
            except Exception as e:
                c, err = None, str(e)[:80]
            if c:
                row["candles"][label] = c
            if err:
                row["errors"][label] = err
            time.sleep(PACE_S)
        # bars at or before the trade, on the chart he trades
        pre = [k for k in row["candles"].get("30s", []) if k[0] <= t["ts"]]
        row["pre_entry_30s_bars"] = len(pre)
        with open(OUT, "a", encoding="utf-8") as f:
            f.write(json.dumps(row) + "\n")
        wrote += 1
        empty += not row["candles"]
        if i % 25 == 0:
            print(f"  {i}/{len(trades)}")
    print(f"done: {wrote} written, {empty} with no candles at all")


if __name__ == "__main__":
    sys.exit(main())
