"""tpsl.dump_decide() sells when a position falls fast from its recent high. These tests pin its
guards tick by tick, plus one run through a real Executor to check the TP/SL and dump paths
share the double-fire protection."""
import tpsl
from tpsl import FIRE, HOLD, DumpState, dump_decide, sell_pct_for

CFG = {"dump_on": True, "dump_drop_pct": 15.0, "dump_window_s": 30.0, "dump_confirm": 2,
       "max_price_age_s": 20.0, "max_fires_per_day": 40}


def tick(ds, mult, t, *, age=0.5, armed=True, in_flight=False, amount=1000.0, cfg=CFG,
         fires_today=0, ts="same-as-t"):
    return dump_decide(ds, mult=mult, price_ts=(t if ts == "same-as-t" else ts), price_age_s=age,
                       now=t, cfg=cfg, armed=armed, in_flight=in_flight, amount=amount,
                       fires_today=fires_today)


def run_up_then(ds, drops, start=100.0):
    """1.0 -> 1.6 over six seconds, then the given multiples one second apart."""
    out = []
    t = start
    for m in (1.0, 1.2, 1.4, 1.6):
        out.append(tick(ds, m, t))
        t += 1
    for m in drops:
        out.append(tick(ds, m, t))
        t += 1
    return out, t


def test_off_never_fires():
    ds2 = DumpState()
    acts = [tick(ds2, m, 100 + i, cfg={**CFG, "dump_on": False})[0] for i, m in enumerate((1.6, 1.0, 0.9))]
    assert acts == [HOLD] * 3 and ds2.last_reason == "off"


def test_fires_on_second_print_past_the_line():
    ds = DumpState()
    out, _ = run_up_then(ds, [1.5, 1.3, 1.29])          # 1.3 is -18.75% from 1.6
    acts = [a for a, *_ in out]
    assert acts[:6] == [HOLD] * 6                         # 1.3 is print 1 of 2
    assert acts[6] == FIRE and ds.latched and ds.fired_drop > 15


def test_small_giveback_holds():
    ds = DumpState()
    out, _ = run_up_then(ds, [1.5, 1.45, 1.42, 1.41])   # -11.9% at worst
    assert all(a == HOLD for a, *_ in out)


def test_repeat_print_does_not_confirm():
    ds = DumpState()
    _, t = run_up_then(ds, [1.3])
    a, *_ = tick(ds, 1.3, t, ts=t - 1)                    # same origin stamp, re-read
    assert a == HOLD
    a, *_ = tick(ds, 1.3, t + 1)
    assert a == FIRE


def test_high_outside_window_is_forgotten():
    ds = DumpState()
    tick(ds, 1.6, 100.0)
    acts = [tick(ds, 1.3, 100.0 + 31 + i)[0] for i in range(3)]   # 1.6 is now 31s+ old
    assert acts == [HOLD] * 3


def test_own_sell_changes_amount_and_resets_history():
    ds = DumpState()
    _, t = run_up_then(ds, [])
    a1, *_ = tick(ds, 1.3, t, amount=500.0)               # amount halved: our sell
    a2, *_ = tick(ds, 1.29, t + 1, amount=500.0)
    assert (a1, a2) == (HOLD, HOLD)


def test_quiet_window_after_own_sell():
    ds = DumpState()
    _, t = run_up_then(ds, [])
    ds.quiet_until = t + 5
    assert tick(ds, 1.3, t)[0] == HOLD and "quiet" in ds.last_reason
    assert tick(ds, 1.29, t + 1)[0] == HOLD


def test_stale_price_resets_a_half_built_streak():
    ds = DumpState()
    _, t = run_up_then(ds, [1.3])                          # streak 1
    assert tick(ds, 1.3, t, age=25.0)[0] == HOLD and ds.streak == 0 and ds.hist == []
    assert tick(ds, 1.29, t + 1)[0] == HOLD               # high was wiped with the feed


def test_disarmed_and_cap_hold():
    ds = DumpState()
    run_up_then(ds, [1.3])
    assert tick(ds, 1.29, 106.0, armed=False)[0] == HOLD and "DISARMED" in ds.last_reason
    ds = DumpState()
    run_up_then(ds, [1.3])
    assert tick(ds, 1.29, 106.0, fires_today=40)[0] == HOLD


def test_latched_until_new_high():
    ds = DumpState()
    out, t = run_up_then(ds, [1.3, 1.29])
    assert out[-1][0] == FIRE
    assert [tick(ds, m, t + i)[0] for i, m in enumerate((1.28, 1.27, 1.26))] == [HOLD] * 3
    tick(ds, 1.7, t + 3)                                   # new high above the fired 1.6
    assert not ds.latched


def test_dump_sell_pct():
    assert sell_pct_for({"dump_sell_pct": 50}, "dump") == 50.0
    assert sell_pct_for({"dump_sell_pct": 500}, "dump") == 100.0
    assert sell_pct_for({}, "dump") == 100.0


class FakeDeps:
    def __init__(self):
        self.t = 1000.0
        self.px = 1.0
        self.sells = []
        self.amount = 1000.0

    def holdings(self):
        return {"holdings": [{"mint": "M", "symbol": "T", "amount": self.amount, "raw": 1,
                              "basis": "ok", "cost_sol": 1.0, "usdPrice": self.px}],
                "sol_price": 1.0}

    def prices(self, mints):
        return {"M": self.px}, 1.0

    def sell(self, mint, pct, slip, fee, **kw):
        self.sells.append((mint, pct))
        return {"signature": "sig", "status": "submitted"}

    def lock(self, mint):
        import threading
        return threading.Lock()

    def now(self):
        return self.t

    def log(self, s):
        pass


def test_executor_fires_dump_once_and_journals_kind(tmp_path):
    d = FakeDeps()
    ex = tpsl.Executor(d, str(tmp_path / "cfg.json"))
    ex.cfg.update({"armed": True, "dump_on": True, "tp_pct": 500.0, "sl_pct": 90.0,
                   "quote_trigger": False, "chain_trigger": False})
    ex.refresh_holdings()
    for px in (1.0, 1.3, 1.6, 1.6, 1.3, 1.29, 1.28, 1.27):
        d.px = px
        d.t += 1
        # value = amount * usd / sol_px; usd = px/1000 makes value/cost exactly px
        ex._px["M"] = (px / 1000.0, d.t)
        ex._sol_px, ex._sol_px_ts = 1.0, d.t
        ex.tick()
    assert d.sells == [("M", 100.0)]
    rows = (tmp_path / "tpsl_fires.jsonl").read_text(encoding="utf-8")
    assert '"kind": "dump"' in rows and '"dump_drop_pct"' in rows


def test_executor_own_sell_does_not_trip_guard(tmp_path):
    d = FakeDeps()
    ex = tpsl.Executor(d, str(tmp_path / "cfg.json"))
    ex.cfg.update({"armed": True, "dump_on": True, "tp_pct": 500.0, "sl_pct": 90.0,
                   "quote_trigger": False, "chain_trigger": False})
    ex.refresh_holdings()
    for i, px in enumerate((1.0, 1.6, 1.6, 1.2, 1.2, 1.2)):
        if i == 3:
            ex.note_sell("M")                              # his manual sell starts
        if i == 5:
            ex.note_sell_done("M")
        d.px = px
        d.t += 1
        ex._px["M"] = (px / 1000.0, d.t)
        ex._sol_px, ex._sol_px_ts = 1.0, d.t
        ex.tick()
    assert d.sells == []
