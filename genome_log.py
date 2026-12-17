"""genome_log.py: save what the popout's GENOME panel showed when he traded.

trade_context.jsonl already snapshots the market at each fill (DexScreener
stats + candles, then t+5m / t+30m / t+2h). What it can't see is everything
the popout computes on its own: the momentum tag, the 30s buy/sell dollar
pressure, organic %, linked-wallet %, bundle %, the risk score and flags.
Those vanish the moment he looks away, so the popout now sends them with each
buy/sell and this module writes one row per sent order to genome.jsonl.

Join to trades.jsonl / trade_context.jsonl on `sig`.

The payload comes from the browser, so it is treated as untrusted:
  * it must name the same mint as the order (else it's another coin's numbers);
  * keys must be short snake_case, values plain scalars; `flags` is a short
    list of short strings; everything else is dropped;
  * the whole row is capped in size.
Nothing here may raise: it runs after an order may already be in flight.
"""
import json
import math
import re
import time

_KEY = re.compile(r"^[a-z0-9_]{1,32}$")
MAX_KEYS = 80
MAX_FLAGS = 16
MAX_STR = 40
MAX_FLAG_STR = 60
MAX_ROW_CHARS = 8000


def clean(g, mint):
    """The usable part of a popout snapshot, or None."""
    if not isinstance(g, dict) or not mint or g.get("mint") != mint:
        return None
    out = {}
    for k, v in list(g.items())[:MAX_KEYS]:
        if not isinstance(k, str) or not _KEY.match(k):
            continue
        if k == "flags":
            if isinstance(v, list):
                out[k] = [x[:MAX_FLAG_STR] for x in v[:MAX_FLAGS] if isinstance(x, str)]
            continue
        if v is None or isinstance(v, bool):
            out[k] = v
        elif isinstance(v, (int, float)):
            out[k] = v if math.isfinite(v) else None
        elif isinstance(v, str):
            out[k] = v[:MAX_STR]
    return out


def row(side, req, res, book="live", now=None):
    """One genome.jsonl row for a SENT order, or None when nothing was sent."""
    req = req if isinstance(req, dict) else {}
    res = res if isinstance(res, dict) else {}
    sig = res.get("signature") or res.get("sig")
    if not sig and not res.get("ok"):
        return None
    mint = (req.get("mint") or "").strip() or None
    g = clean(req.get("genome"), mint)
    r = {
        "ts": round(now if now is not None else time.time(), 3),
        "book": book, "side": side, "mint": mint, "sig": sig,
        "status": res.get("status"),
        "sol": req.get("sol"), "pct": req.get("pct"),
        # why genome can be null: the panel was on another coin, or not loaded
        "genome": g,
    }
    if len(json.dumps(r)) > MAX_ROW_CHARS:
        r["genome"] = None
        r["dropped"] = "oversize"
    return r


def log(append, path, side, req, res, book="live"):
    """Write the row with the caller's locked jsonl appender. Never raises."""
    try:
        r = row(side, req, res, book)
        if r is not None:
            append(path, r)
    except Exception:
        pass
