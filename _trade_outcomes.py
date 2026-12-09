"""Per-position outcome log: one row per closed position in trade_outcomes.jsonl.

Raw path facts, not a verdict. Every TP/SL or entry-filter idea can be scored
later from these rows without refetching anything.

    python _trade_outcomes.py              # add any newly closed positions
    python _trade_outcomes.py --days 60    # how far back to look (default 60)
    python _trade_outcomes.py --rebuild    # recompute every row
    python _trade_outcomes.py --summary    # print the "so far" tables

Sources:
  trades.jsonl         chain-verified fills (status confirmed)
  trade_context.jsonl  DexScreener snapshot at each fill (buy/sell counts, mcap)
  tpsl_fires.jsonl     marks sells that the TP/SL engine fired (pre 12-07 rows)
  datapi.jup.ag        1s candles (to ~45 days back), 15s fallback, 30s pre-entry,
                       SOL/USD from the SOL 1m chart. Keyless; never touches the
                       trader's Jupiter key.

A position = first buy while flat -> sells until >= 99% of bought tokens are gone.
Prices are USD per whole token; the fill price uses on-chain decimals and the
SOL/USD minute close. Rows whose fill/candle ratio is outside 0.7-1.5 get
price_ok=false and no path metrics (unit mismatch, not a trade fact).

Caveats written into every summary:
  * 1s highs include single prints a sell of his size can't hit; use the
    *_close and hold3 fields for anything rule-like.
  * buys_m5/sells_m5 are DexScreener 5-minute counts captured seconds after the
    fill (snap_age_s). On a coin a few minutes old that is roughly its whole life.
  * Round trip costs about 1-3% (fees + slippage), so "left on the table" is
    an upper bound.
"""
import argparse
import bisect
import collections
import json
import os
import sys
import time

import requests

HERE = os.path.dirname(os.path.abspath(__file__))
TRADES = os.path.join(HERE, "trades.jsonl")
CTX = os.path.join(HERE, "trade_context.jsonl")
FIRES = os.path.join(HERE, "tpsl_fires.jsonl")
OUT = os.path.join(HERE, "trade_outcomes.jsonl")
DEC_CACHE = os.path.join(HERE, "token_decimals.json")

SOL_MINT = "So11111111111111111111111111111111111111112"
CHART = "https://datapi.jup.ag/v2/charts/{mint}"
POST_EXIT_S = 600          # watch 10 min after the last sell
SETTLE_S = POST_EXIT_S + 60  # only finalize once that window has passed
HORIZONS = (10, 30, 60, 120, 300, 600)
PEAK_WINDOWS = (30, 60, 120, 300, 600)
PACE_S = 0.35
TP_LEVELS = (1.1, 1.2, 1.3, 1.5, 2.0)
SL_LEVELS = (0.9, 0.85, 0.8, 0.7)
COST = 0.02                # round-trip fees + slippage assumed in replays

HTTP = requests.Session()
HTTP.headers.update({"User-Agent": "solseller-outcomes/1", "Accept": "application/json"})
_last_call = [0.0]


def _get(url, params, tries=4):
    for i in range(tries):
        wait = PACE_S - (time.time() - _last_call[0])
        if wait > 0:
            time.sleep(wait)
        _last_call[0] = time.time()
        try:
            r = HTTP.get(url, params=params, timeout=15)
        except requests.RequestException:
            time.sleep(1 + i)
            continue
        if r.status_code == 429:
            time.sleep(5 * (i + 1))
            continue
        if r.status_code != 200:
            return None
        return r.json()
    return None


def candles(mint, interval, to_ts, n):
    j = _get(CHART.format(mint=mint), {"interval": interval, "to": int(to_ts * 1000),
                                       "candles": n, "type": "price"})
    out = []
    for k in ((j or {}).get("candles") or []):
        out.append((int(k["time"]), k["open"], k["high"], k["low"], k["close"]))
    return out


def candles_range(mint, interval, start_ts, end_ts, n=1000, max_pages=8):
    """All bars in [start_ts, end_ts]. candles=N counts back from `to`, so a hot
    coin can push the bars near entry out of one request; page back."""
    bars = {}
    to = end_ts
    for _ in range(max_pages):
        got = candles(mint, interval, to, n)
        if not got:
            break
        new = [b for b in got if b[0] not in bars]
        for b in got:
            bars[b[0]] = b
        earliest = min(b[0] for b in got)
        if earliest <= start_ts or not new or len(got) < n * 0.9:
            break
        to = earliest
    return [bars[t] for t in sorted(bars) if start_ts - 1 <= t <= end_ts]


# ---- decimals + SOL/USD -------------------------------------------------
_dec = None


def decimals(mint):
    global _dec
    if _dec is None:
        try:
            _dec = json.load(open(DEC_CACHE, encoding="utf-8"))
        except Exception:
            _dec = {}
    if mint in _dec:
        return _dec[mint]
    j = _get("https://lite-api.jup.ag/tokens/v2/search", {"query": mint})
    d = None
    for x in (j or []):
        if x.get("id") == mint and x.get("decimals") is not None:
            d = int(x["decimals"])
    if d is None and mint.endswith("pump"):
        d = 6
    if d is not None:
        _dec[mint] = d
        with open(DEC_CACHE, "w", encoding="utf-8") as f:
            json.dump(_dec, f)
    return d


_solusd = {}


def sol_usd(ts):
    """SOL/USD close of the minute containing ts (cached per hour)."""
    hour = int(ts // 3600) * 3600
    if hour not in _solusd:
        bars = candles(SOL_MINT, "1_MINUTE", hour + 3600 + 60, 70)
        _solusd[hour] = {b[0]: b[4] for b in bars}
    m = _solusd[hour]
    if not m:
        return None
    keys = sorted(m)
    i = bisect.bisect_right(keys, ts) - 1
    return m[keys[max(i, 0)]]


# ---- loading ------------------------------------------------------------
def load_jsonl(path):
    out = []
    if not os.path.exists(path):
        return out
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except ValueError:
                    pass
    return out


def positions(days):
    cutoff = time.time() - days * 86400
    rows = [t for t in load_jsonl(TRADES)
            if t.get("status") == "confirmed" and t.get("ts", 0) >= cutoff
            and t.get("side") in ("buy", "sell") and t.get("token_raw")]
    by = collections.defaultdict(list)
    for t in rows:
        by[(t.get("wallet"), t["mint"])].append(t)
    eps = []
    for (wallet, mint), rs in by.items():
        rs.sort(key=lambda r: r["ts"])
        cur, held = None, 0
        for r in rs:
            if r["side"] == "buy":
                if cur is None:
                    cur = {"wallet": wallet, "mint": mint, "buys": [], "sells": []}
                cur["buys"].append(r)
                held += r["token_raw"]
            elif cur is not None:          # sells with no buy in the window: skip
                cur["sells"].append(r)
                held -= r["token_raw"]
                if held <= 0.01 * sum(b["token_raw"] for b in cur["buys"]):
                    cur["closed"] = True
                    eps.append(cur)
                    cur, held = None, 0
        if cur is not None:
            cur["closed"] = False
            eps.append(cur)
    return eps


def _ratio(b, s):
    try:
        return round(b / (b + s), 4) if (b + s) > 0 else None
    except TypeError:
        return None


def snap_fields(snap, prefix):
    if not snap:
        return {}
    m = snap.get("market") or {}
    return {
        prefix + "mcap": m.get("mcap"), prefix + "liq_usd": m.get("liq_usd"),
        prefix + "vol_m5": m.get("vol_m5"), prefix + "chg_m5": m.get("chg_m5"),
        prefix + "chg_h1": m.get("chg_h1"),
        prefix + "buys_m5": m.get("buys_m5"), prefix + "sells_m5": m.get("sells_m5"),
        prefix + "buy_ratio_m5": _ratio(m.get("buys_m5"), m.get("sells_m5")),
        prefix + "buy_ratio_h1": _ratio(m.get("buys_h1"), m.get("sells_h1")),
        prefix + "age_min": m.get("age_min"), prefix + "dex": m.get("dex"),
        prefix + "snap_age_s": snap.get("age_s"),
    }


# ---- path metrics -------------------------------------------------------
def path_metrics(bars, entry_ts, entry_px, exit_ts, exit_px, res_s):
    """bars: (t,o,h,l,c) after entry. Multiples are vs entry fill price."""
    r = {}
    post = [b for b in bars if b[0] + res_s > entry_ts]
    if not post:
        return r
    r["first_bar_lag_s"] = round(post[0][0] - entry_ts, 1)

    def win(lo, hi):
        return [b for b in post if lo <= b[0] - entry_ts < hi]

    for w in PEAK_WINDOWS:
        ws = win(-res_s, w)
        if ws:
            r["peak_high_%ds" % w] = round(max(b[2] for b in ws) / entry_px, 4)
            r["peak_close_%ds" % w] = round(max(b[4] for b in ws) / entry_px, 4)
            r["low_%ds" % w] = round(min(b[3] for b in ws) / entry_px, 4)
    for h in HORIZONS:
        upto = [b for b in post if b[0] - entry_ts <= h]
        if upto and post[-1][0] - entry_ts >= h * 0.5:
            r["close_at_%ds" % h] = round(upto[-1][4] / entry_px, 4)
    ten = win(-res_s, 600)
    if ten:
        closes = [b[4] for b in ten]
        ip = max(range(len(ten)), key=lambda i: closes[i])
        r["t_peak_close_s"] = round(ten[ip][0] - entry_ts, 1)
        r["dip_before_peak"] = round(min(b[3] for b in ten[:ip + 1]) / entry_px, 4)
        # a level held for 3 consecutive bars: what a real sell could have hit
        held = [min(closes[i:i + 3]) for i in range(max(len(closes) - 2, 1))]
        r["peak_hold3_600s"] = round(max(held) / entry_px, 4)
        # first time each level was reached, for TP/SL replays (needs order, not peaks)
        r["t_tp"], r["t_sl"] = {}, {}
        for lv in TP_LEVELS:
            for i in range(max(len(closes) - 2, 1)):
                if min(closes[i:i + 3]) >= lv * entry_px:
                    r["t_tp"][str(lv)] = round(ten[min(i + 2, len(ten) - 1)][0] - entry_ts, 1)
                    break
        for lv in SL_LEVELS:
            for b in ten:
                if b[4] <= lv * entry_px:
                    r["t_sl"][str(lv)] = round(b[0] - entry_ts, 1)
                    break
    if exit_ts:
        held_bars = [b for b in post if b[0] <= exit_ts]
        if held_bars:
            r["peak_close_while_held"] = round(max(b[4] for b in held_bars) / entry_px, 4)
            r["low_while_held"] = round(min(b[3] for b in held_bars) / entry_px, 4)
        after = [b for b in bars if exit_ts < b[0] <= exit_ts + POST_EXIT_S]
        if after and exit_px:
            r["after_exit_peak_close"] = round(max(b[4] for b in after) / exit_px, 4)
            r["after_exit_low"] = round(min(b[3] for b in after) / exit_px, 4)
            r["after_exit_close_600s"] = round(after[-1][4] / exit_px, 4)
            ac = [x[4] for x in after]
            r["after_exit_hold3"] = round(max(min(ac[i:i + 3]) for i in range(max(len(ac) - 2, 1))) / exit_px, 4)
    return r


def pre_entry(mint, entry_ts, entry_px):
    r = {}
    bars = candles(mint, "30_SECOND", entry_ts, 60)
    prior = [b for b in bars if b[0] + 30 <= entry_ts]
    r["pre_bars_30s"] = len(prior)
    if not prior:
        return r
    hi30 = max(b[2] for b in prior)
    lo30 = min(b[3] for b in prior)
    r["pre_high_30m_mult"] = round(hi30 / entry_px, 4)      # >1 = entry below the high
    r["pullback_from_high_pct"] = round(100 * (entry_px / hi30 - 1), 2)
    r["runup_from_low_pct"] = round(100 * (entry_px / lo30 - 1), 2)
    i_hi = max(range(len(prior)), key=lambda i: prior[i][2])
    r["high_age_s"] = round(entry_ts - prior[i_hi][0], 1)
    ten = [b for b in prior if entry_ts - b[0] <= 600]
    if ten:
        r["above_prior_high_10m"] = entry_px > max(b[2] for b in ten)
    for s in (60, 300):
        ref = [b for b in prior if b[0] <= entry_ts - s]
        if ref:
            r["pre_chg_%ds_pct" % s] = round(100 * (entry_px / ref[-1][4] - 1), 2)
    return r


def fill_px(t, dec):
    su = sol_usd(t["ts"])
    if not su or not dec:
        return None
    return t["sol"] * su / (t["token_raw"] / 10 ** dec)


def build(ep, ctx_by_sig, tpsl_sigs):
    b0, bl = ep["buys"][0], ep["buys"][-1]
    sells = ep["sells"]
    sol_in = sum(b["sol"] for b in ep["buys"])
    sol_out = sum(s["sol"] for s in sells)
    row = {
        "id": b0["sig"], "mint": ep["mint"], "wallet": ep["wallet"],
        "symbol": next((x.get("symbol") for x in ep["buys"] + sells if x.get("symbol")), None),
        "closed": ep["closed"], "entry_ts": b0["ts"],
        "exit_ts": sells[-1]["ts"] if sells else None,
        "n_buys": len(ep["buys"]), "n_sells": len(sells),
        "sol_in": round(sol_in, 6), "sol_out": round(sol_out, 6),
        "pnl_sol": round(sol_out - sol_in, 6),
        "exit_mult": round(sol_out / sol_in, 4) if sol_in and ep["closed"] else None,
        "hold_s": round(sells[-1]["ts"] - b0["ts"], 1) if sells else None,
        "setup": next((b.get("setup") for b in ep["buys"] if b.get("setup")), None),
        "entry_source": b0.get("source"),
        "exit_sources": sorted({("tpsl" if s["sig"] in tpsl_sigs else (s.get("source") or "unknown"))
                                for s in sells}),
        "entry_fee_mode": b0.get("fee_mode"),
        "built_ts": round(time.time(), 1),
    }
    row.update(snap_fields(ctx_by_sig.get(b0["sig"]), "entry_"))
    if sells:
        row.update(snap_fields(ctx_by_sig.get(sells[-1]["sig"]), "exit_"))

    dec = decimals(ep["mint"])
    row["decimals"] = dec
    tok_in = sum(b["token_raw"] for b in ep["buys"])
    tok_out = sum(s["token_raw"] for s in sells)
    su_in = sol_usd(b0["ts"])
    if not dec or not su_in:
        row["price_ok"] = False
        row["price_note"] = "no decimals" if not dec else "no SOL/USD"
        return row
    entry_px = sol_in * su_in / (tok_in / 10 ** dec)       # avg fill, USD/token
    exit_px = None
    if sells and tok_out:
        su_out = sol_usd(sells[-1]["ts"]) or su_in
        exit_px = sol_out * su_out / (tok_out / 10 ** dec)
    row["entry_px_usd"] = entry_px
    row["exit_px_usd"] = exit_px
    row["sol_usd"] = su_in

    entry_ts = b0["ts"]
    exit_ts = sells[-1]["ts"] if sells else None
    end = max(entry_ts + 600, (exit_ts or entry_ts) + POST_EXIT_S)
    end = min(end, entry_ts + 3 * 3600)
    res, res_s = "1s", 1
    bars = candles_range(ep["mint"], "1_SECOND", entry_ts - 30, end)
    if not bars or bars[0][0] > entry_ts + 30:
        res, res_s = "15s", 15
        bars = candles_range(ep["mint"], "15_SECOND", entry_ts - 60, end)
    row["path_res"] = res if bars else None
    row["path_bars"] = len(bars)
    if not bars:
        row["price_ok"] = False
        row["price_note"] = "no candles"
        return row
    # fill vs the bar at (or just before) the first buy
    at = [b for b in bars if b[0] <= entry_ts] or bars[:1]
    ref = at[-1][4]
    ratio = entry_px / ref if ref else None
    row["entry_vs_candle"] = round(ratio, 4) if ratio else None
    if not ratio or not (0.7 <= ratio <= 1.5):
        row["price_ok"] = False
        row["price_note"] = "fill/candle %.3f outside 0.7-1.5" % (ratio or 0)
        return row
    row["price_ok"] = True
    row.update(path_metrics(bars, entry_ts, entry_px, exit_ts, exit_px, res_s))
    if row.get("peak_close_while_held") and row.get("exit_mult"):
        pk = row["peak_close_while_held"]
        row["captured_of_peak"] = round((row["exit_mult"] - 1) / (pk - 1), 3) if pk >= 1.05 else None
    row.update(pre_entry(ep["mint"], entry_ts, entry_px))
    return row


def run(days, rebuild):
    eps = positions(days)
    ctx_by_sig = {}
    for c in load_jsonl(CTX):
        if c.get("phase") == "fill" and c.get("sig"):
            ctx_by_sig[c["sig"]] = c
    tpsl_sigs = set()
    for f in load_jsonl(FIRES):
        for k in ("sig", "fired_sig", "sig_leg1"):
            if f.get(k):
                tpsl_sigs.add(f[k])
    done = {} if rebuild else {r["id"]: r for r in load_jsonl(OUT)}
    now = time.time()
    todo = []
    for ep in eps:
        if not ep["closed"]:
            continue                                    # open: wait for the exit
        if now - ep["sells"][-1]["ts"] < SETTLE_S:
            continue                                    # post-exit window not over
        if ep["buys"][0]["sig"] in done:
            continue
        todo.append(ep)
    print("positions: %d (closed %d), new to build: %d"
          % (len(eps), sum(e["closed"] for e in eps), len(todo)), flush=True)
    rows = list(done.values()) if not rebuild else []
    new = []
    for i, ep in enumerate(sorted(todo, key=lambda e: e["buys"][0]["ts"])):
        try:
            r = build(ep, ctx_by_sig, tpsl_sigs)
        except Exception as e:                           # one bad coin never stops the run
            r = None
            print("  skip %s: %s" % (ep["mint"][:8], e), flush=True)
        if r:
            new.append(r)
            print("  %3d/%d %s x%.3f res=%s ok=%s" % (i + 1, len(todo), ep["mint"][:6],
                  r.get("exit_mult") or 0, r.get("path_res"), r.get("price_ok")), flush=True)
    if rebuild:
        with open(OUT + ".tmp", "w", encoding="utf-8") as f:
            for r in sorted(new, key=lambda r: r["entry_ts"]):
                f.write(json.dumps(r) + "\n")
        os.replace(OUT + ".tmp", OUT)
    else:
        with open(OUT, "a", encoding="utf-8") as f:
            for r in new:
                f.write(json.dumps(r) + "\n")
    return len(new)


# ---- summary ------------------------------------------------------------
def _pct(x):
    return "%5.1f%%" % (100 * x)


def summary():
    rows = [r for r in load_jsonl(OUT) if r.get("closed")]
    rows.sort(key=lambda r: r["entry_ts"])
    ok = [r for r in rows if r.get("price_ok")]
    print("positions %d, with clean price path %d (1s: %d, 15s: %d)" % (
        len(rows), len(ok), sum(r.get("path_res") == "1s" for r in ok),
        sum(r.get("path_res") == "15s" for r in ok)))
    sin = sum(r["sol_in"] for r in rows)
    sout = sum(r["sol_out"] for r in rows)
    print("net %+.3f SOL on %.2f in (%+.1f%%), wins %d/%d" % (
        sout - sin, sin, 100 * (sout - sin) / sin, sum(r["exit_mult"] > 1 for r in rows), len(rows)))
    half = len(ok) // 2
    parts = [("all", ok), ("older half", ok[:half]), ("newer half", ok[half:])]

    def replay(r, tp, sl):
        """Hold up to 10 min: first of TP (3-bar held close) or SL (a close at/below)."""
        tt = (r.get("t_tp") or {}).get(str(tp)) if tp else None
        ts_ = (r.get("t_sl") or {}).get(str(sl)) if sl else None
        if tt is not None and (ts_ is None or tt <= ts_):
            return tp - COST
        if ts_ is not None:
            return sl - COST            # fills at the stop level at best
        end = r.get("close_at_600s")
        return (end if end is not None else r["exit_mult"]) - COST

    print("\nTP/SL replay: hold up to 10 min, exit at the first of TP (level held 3 bars)")
    print("or SL (a 1s close at/below), else the 10-min close; %d%% cost on every trade." % (100 * COST))
    print("Your actual average exit: all x%.3f, older x%.3f, newer x%.3f" % tuple(
        sum(r["exit_mult"] for r in rs) / len(rs) for _, rs in parts))
    for tp in TP_LEVELS + (None,):
        for sl in (None,) + SL_LEVELS:
            vals = []
            for name, rs in parts:
                v = [replay(r, tp, sl) for r in rs if r.get("t_tp") is not None]
                vals.append("%s x%.3f" % (name, sum(v) / len(v)) if v else "")
            print("  TP %-5s SL %-5s  %s" % ("+%d%%" % round(100 * (tp - 1)) if tp else "none",
                  "-%d%%" % round(100 * (1 - sl)) if sl else "none", "   ".join(vals)))

    print("\nEntry buy ratio (DexScreener 5m buys/(buys+sells) at the fill):")
    for lo, hi in ((0, .45), (.45, .5), (.5, .55), (.55, .6), (.6, 1.01)):
        for name, rs in parts:
            b = [r for r in rs if r.get("entry_buy_ratio_m5") is not None
                 and lo <= r["entry_buy_ratio_m5"] < hi]
            if b:
                print("  %.2f-%.2f %-10s n=%3d win %s avg exit x%.3f" % (
                    lo, min(hi, 1), name, len(b), _pct(sum(r["exit_mult"] > 1 for r in b) / len(b)),
                    sum(r["exit_mult"] for r in b) / len(b)))

    print("\nSetup tag (only since 12-07):")
    for s in ("pullback", "breakout", None):
        b = [r for r in rows if r.get("setup") == s]
        if b:
            print("  %-9s n=%3d win %s avg exit x%.3f" % (
                s, len(b), _pct(sum(r["exit_mult"] > 1 for r in b) / len(b)),
                sum(r["exit_mult"] for r in b) / len(b)))

    cap = [r["after_exit_hold3"] for r in ok if r.get("after_exit_hold3")]
    if cap:
        cap.sort()
        print("\nAfter your last sell, best level held 3 bars in the next 10 min vs your exit price:")
        print("  p25 x%.3f  median x%.3f  p75 x%.3f  (n=%d; before ~2%% costs)" % (
            cap[len(cap) // 4], cap[len(cap) // 2], cap[3 * len(cap) // 4], len(cap)))
    print("\nSmall samples: read these as 'so far', not as rules. Check the newer half.")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=float, default=60)
    ap.add_argument("--rebuild", action="store_true")
    ap.add_argument("--summary", action="store_true")
    a = ap.parse_args()
    if a.summary:
        summary()
    else:
        run(a.days, a.rebuild)
