"""Order landing benchmark: before vs after the 2026-12-08 send change
(fan-out to all Helius keys + same-tx resend every 1s).

    python _send_benchmark.py              # print before / after
    python _send_benchmark.py --save       # freeze the "before" numbers to send_benchmark_baseline.json

"Dropped" = status timeout (never on chain; checked 12-08 with getSignatureStatuses
history: every timeout sig was null). failed = landed but reverted.
"""
import json, os, sys, time, datetime as dt, statistics as st

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.join(HERE, "send_benchmark_baseline.json")
CHANGE_TS = float(os.environ.get("SEND_CHANGE_TS", "0")) or None   # set from baseline file


def load():
    return [json.loads(l) for l in open(os.path.join(HERE, "trades.jsonl"), encoding="utf-8") if l.strip()]


def stats(rows):
    n = len(rows)
    if not n:
        return {"orders": 0}
    to = [r for r in rows if r["status"] == "timeout"]
    ok = [r for r in rows if r["status"] == "confirmed"]
    land = sorted(r["land_s"] for r in ok if r.get("land_s") is not None)
    q = lambda p: round(land[int(p * (len(land) - 1))], 2) if land else None
    return {"orders": n, "confirmed": len(ok), "dropped": len(to),
            "reverted": sum(r["status"] == "failed" for r in rows),
            "drop_pct": round(100 * len(to) / n, 1),
            "dropped_sells": sum(r["side"] == "sell" for r in to),
            "dropped_buys": sum(r["side"] == "buy" for r in to),
            "land_s_p50": q(.5), "land_s_p90": q(.9), "land_s_n": len(land),
            "from": dt.datetime.fromtimestamp(rows[0]["ts"]).strftime("%m-%d %H:%M"),
            "to": dt.datetime.fromtimestamp(rows[-1]["ts"]).strftime("%m-%d %H:%M")}


def main():
    T = sorted(load(), key=lambda r: r["ts"])
    if "--save" in sys.argv:
        now = time.time()
        before = [r for r in T if now - 3 * 86400 <= r["ts"] <= now]   # last 3 days, all eco, one send
        base = {"saved_at": now, "change_ts": now, "window": "3 days before the change",
                "note": "each tx sent once via TRADE_RPC_URL; eco cap 50,000 lamports, level high",
                "before": stats(before)}
        json.dump(base, open(BASE, "w"), indent=1)
        print("saved", BASE); print(json.dumps(base["before"], indent=1)); return
    base = json.load(open(BASE))
    after = [r for r in T if r["ts"] > base["change_ts"]]
    print("BEFORE (%s):" % base["window"], json.dumps(base["before"]))
    print("AFTER  (since %s):" % dt.datetime.fromtimestamp(base["change_ts"]).strftime("%m-%d %H:%M"),
          json.dumps(stats(after)))
    if len(after) < 40:
        print("only %d orders after the change: too few to call it yet (want 40+)" % len(after))


if __name__ == "__main__":
    main()
