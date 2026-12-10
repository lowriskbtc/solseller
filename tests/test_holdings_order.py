"""Two holdings refreshes can overlap: an early one at confirm and the one after the journal
write. The one that STARTED later must win, even if the older read finishes second."""
import threading

import tpsl


class SlowFirstDeps:
    def __init__(self):
        self.calls = 0
        self.release_first = threading.Event()
        self.first_started = threading.Event()

    def holdings(self):
        self.calls += 1
        n = self.calls
        if n == 1:
            self.first_started.set()
            self.release_first.wait(5)
            return {"holdings": [{"mint": "OLD", "amount": 1.0}], "sol_price": 1.0}
        return {"holdings": [{"mint": "NEW", "amount": 2.0}], "sol_price": 1.0}

    def now(self):
        return 1000.0

    def log(self, s):
        pass


def test_older_refresh_finishing_last_is_dropped(tmp_path):
    d = SlowFirstDeps()
    ex = tpsl.Executor(d, str(tmp_path / "cfg.json"))
    t = threading.Thread(target=ex.refresh_holdings, args=("early",))
    t.start()
    d.first_started.wait(5)
    ex.refresh_holdings("post-fill")          # starts second, finishes first
    d.release_first.set()
    t.join(5)
    assert [r["mint"] for r in ex._rows] == ["NEW"]
    assert ex.status()["holdings_ts"] == 1000.0
