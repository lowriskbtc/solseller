"""genome.jsonl rows: the popout's GENOME snapshot saved with each SENT order.
The payload comes from the browser, so only clean, same-mint data is kept."""
import json

import genome_log as g

MINT = "So1aNaMintAAAAAAAAAAAAAAAAAAAAAAAAAAAApump"


def snap(**kw):
    d = {"v": 1, "mint": MINT, "mom_tag": "ACCEL", "mom_10s": 4.2, "risk": 22,
         "flags": ["LINKED WALLETS 9% (18)"], "graduated": False, "mcap": 36900}
    d.update(kw)
    return d


def test_sent_order_writes_row_with_genome():
    r = g.row("buy", {"mint": MINT, "sol": 0.1, "genome": snap()},
              {"signature": "SIG1", "status": "submitted"}, now=1.0)
    assert r["sig"] == "SIG1" and r["side"] == "buy" and r["book"] == "live"
    assert r["genome"]["mom_tag"] == "ACCEL" and r["genome"]["risk"] == 22
    assert r["genome"]["flags"] == ["LINKED WALLETS 9% (18)"]


def test_unsent_order_writes_nothing():
    assert g.row("sell", {"mint": MINT, "genome": snap()}, {}) is None
    assert g.row("sell", {"mint": MINT, "genome": snap()}, {"ok": False, "error": "x"}) is None


def test_other_coins_snapshot_is_dropped_but_row_kept():
    r = g.row("sell", {"mint": MINT, "pct": 100, "genome": snap(mint="OTHER")},
              {"signature": "SIG2"})
    assert r is not None and r["genome"] is None


def test_missing_genome_still_records_the_order():
    r = g.row("buy", {"mint": MINT, "sol": 0.05}, {"signature": "SIG3"})
    assert r["genome"] is None and r["sig"] == "SIG3"


def test_junk_keys_and_values_are_dropped():
    bad = snap(**{"Bad-Key": 1, "nested": {"a": 1}, "lst": [1, 2], "nan": float("nan"),
                  "long": "x" * 500, "flags": ["ok", 5, "y" * 200] + ["z"] * 30})
    out = g.clean(bad, MINT)
    assert "Bad-Key" not in out and "nested" not in out and "lst" not in out
    assert out["nan"] is None
    assert len(out["long"]) == g.MAX_STR
    assert len(out["flags"]) <= g.MAX_FLAGS and all(isinstance(x, str) for x in out["flags"])
    assert len(out["flags"][1]) == g.MAX_FLAG_STR


def test_worst_case_payload_stays_bounded():
    big = {"mint": MINT, "flags": ["f" * 500] * 100}
    big.update({("k%030d" % i): "v" * 500 for i in range(500)})
    r = g.row("buy", {"mint": MINT, "genome": big}, {"signature": "S"})
    assert len(json.dumps(r)) <= g.MAX_ROW_CHARS
    assert len(r["genome"]) <= g.MAX_KEYS


def test_paper_fill_without_signature_is_logged():
    r = g.row("buy", {"mint": MINT, "genome": snap()}, {"ok": True}, book="paper")
    assert r["book"] == "paper" and r["genome"]["mom_tag"] == "ACCEL"


def test_log_never_raises():
    def boom(path, rec):
        raise OSError("disk full")
    g.log(boom, "x.jsonl", "buy", {"mint": MINT, "genome": snap()}, {"signature": "S"})
    g.log(lambda p, r: None, "x.jsonl", "buy", None, None)
