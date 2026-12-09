"""Replay a "dump guard" over his real positions before choosing its defaults.

Rule tested: while a position is held, sell everything when the price falls
DROP% below its highest close of the last WINDOW seconds (since entry).

Data: Jupiter datapi 1-second candles for each closed position in
trade_outcomes.jsonl (cached in dump_replay_cache.json). The guard sells at the
close LAT seconds after the trigger bar (send + land time). Both the guard's
exit and his real exit are measured on the same candles, so slippage and fees
roughly cancel: the delta is what the rule would have changed.

    python _dump_replay.py            # grid
    python _dump_replay.py --lat 3    # slower landing
"""
import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import _trade_outcomes as T  # noqa: E402

CACHE = os.path.join(HERE, "dump_replay_cache.json")


def load_paths(rows):
    cache = json.load(open(CACHE, encoding="utf-8")) if os.path.exists(CACHE) else {}
    for r in rows:
        if r["id"] in cache:
            continue
        bars = T.candles_range(r["mint"], "1_SECOND", r["entry_ts"] - 2, r["exit_ts"] + 5)
        cache[r["id"]] = [[b[0] / 1000 if b[0] > 1e12 else b[0], b[4]] for b in bars]
        json.dump(cache, open(CACHE, "w", encoding="utf-8"))
    return cache


def close_at(path, ts):
    """Last close at or before ts."""
    px = None
    for t, c in path:
        if t > ts:
            break
        px = c
    return px


def sim(path, entry_ts, exit_ts, drop, window, lat):
    held = [(t, c) for t, c in path if entry_ts <= t <= exit_ts]
    for i, (t, c) in enumerate(held):
        hi = max(cc for tt, cc in held[: i + 1] if tt >= t - window)
        if c <= hi * (1 - drop / 100.0):
            fill = close_at(path, t + lat)
            return t, fill
    return None, None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lat", type=float, default=2.0)
    a = ap.parse_args()
    rows = [json.loads(l) for l in open(os.path.join(HERE, "trade_outcomes.jsonl"), encoding="utf-8")]
    rows = [r for r in rows if r.get("closed") and r.get("price_ok") and r.get("exit_ts")]
    paths = load_paths(rows)
    usable = []
    for r in rows:
        p = paths.get(r["id"]) or []
        his = close_at(p, r["exit_ts"])
        ent = close_at(p, r["entry_ts"] + 0.5) or (p[0][1] if p else None)
        if len(p) >= 3 and his and ent:
            usable.append((r, p, ent, his))
    print("positions with 1s paths: %d of %d" % (len(usable), len(rows)))
    print("guard sells at the close %.0fs after the trigger bar\n" % a.lat)
    print("%5s %6s | %5s %5s %5s | %9s %9s | %s" % (
        "drop%", "win s", "fires", "help", "hurt", "SOL delta", "per fire", "older/newer half SOL"))
    half = len(usable) // 2
    for drop in (10, 15, 20, 25, 30, 40):
        for win in (5, 10, 20, 30, 60):
            n = helped = hurt = 0
            tot = h1 = h2 = 0.0
            for i, (r, p, ent, his) in enumerate(usable):
                t, fill = sim(p, r["entry_ts"], r["exit_ts"], drop, win, a.lat)
                if t is None or not fill:
                    continue
                n += 1
                d = r["sol_in"] * (fill - his) / ent
                tot += d
                if i < half:
                    h1 += d
                else:
                    h2 += d
                if fill > his * 1.005:
                    helped += 1
                elif fill < his * 0.995:
                    hurt += 1
            print("%5d %6d | %5d %5d %5d | %+9.3f %+9.4f | %+.3f / %+.3f" % (
                drop, win, n, helped, hurt, tot, tot / n if n else 0, h1, h2))
    print("\nhelp = guard sold higher than his real exit; hurt = it sold lower (he would have done better holding).")
    print("SOL delta is approximate: partial sells are treated as one exit at his final sell.")


if __name__ == "__main__":
    main()
