# solseller

[![CI](https://github.com/lowriskbtc/solseller/actions/workflows/ci.yml/badge.svg)](https://github.com/lowriskbtc/solseller/actions/workflows/ci.yml) ![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-3776AB?logo=python&logoColor=white) [![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

A self-hosted Solana trading terminal built around Jupiter swaps: paste a token address, buy with SOL, sell a percentage of holdings, and let a server-side take-profit / stop-loss executor manage exits. It includes a paper-trading book, an exact pump.fun bonding-curve simulator, and a pop-out "sell box" window.

> Personal trading software shared as source. It can sign and send real transactions from your wallet. Read the code, start in paper mode, and use a wallet funded with an amount you can afford to lose. Nothing here is financial advice.

## Run it

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                                   # wallet key and RPC settings
python jup_trader.py                                   # http://127.0.0.1:5010
```

On Windows, `sellbox.bat` opens the compact always-on-top trade box (`pin_topmost.ps1` keeps it above the browser).

## What is in the repo

| File | Role |
|---|---|
| `jup_trader.py` | Flask server and web UI (`JUP Terminator LIVE.html`, `popout.html`): wallet vault, quotes, buys and sells via Jupiter |
| `tpsl.py` | Take-profit / stop-loss executor. `decide()` is a pure function: confirmation counts distinct price prints (not polls), stale prices reset the streak, unverified cost basis never sells, fires latch until the price re-enters the band |
| `paper.py` | Simulated book with its own journal, for the pop-out box |
| `curve_sim.py` | Exact pump.fun constant-product fill math, including your own price impact |
| `pnl_attrib.py` | Per-lot on-chain PnL attribution |
| `smart_exit.py`, `pyramid.py`, `flow_source.py`, `trade_context.py` | Flow-based exits (paper-enforced), scale-in policy (shadow only), pump.fun trade flow from RPC logs, decision context journaling |
| `kol_source.py` | Ranks wallets from a public leaderboard with a Wilson lower bound so thin lucky records cannot outrank real ones |
| `meme_agent.py`, `llm_router.py` | Optional LLM judge for new tokens (logged in shadow, does not place trades) |
| `_trade_outcomes.py` | One row per closed position: 1-second price path from Jupiter's chart API, peaks and dips by 30s to 10m, first-touch times for TP/SL levels, entry and exit buy/sell ratios. `--summary` replays fixed TP/SL rules on the older and newer half separately |
| `_candles_backfill.py`, `_send_benchmark.py` | Candle backfill around past fills; order landing rate before vs after a send change |
| `evm_*.py`, `wallets_db.py` | EVM copy-trading module and cross-chain wallet registry (loaded at startup, so the `web3` packages are required) |

## Pop-out trade box

- **GENOME panel:** a live double helix of the selected coin's trades (buys on one strand, sells on the other, bead size = trade size) with buy share, dollar flow, organic-volume share, linked-wallet share (top holders funded by the same wallet), launch-bundle share, top-10 concentration, dev launch history and a heuristic risk score. Many sells from different wallets in the same second flash the helix red. Data comes from Jupiter's public datapi, fetched by the browser directly. Minimizable.
- **Opacity:** a slider in settings makes the trade box window see-through (Windows only, via the layered-window alpha), with an option to go solid while the mouse is over it.
- **Dump guard (off by default):** sells when a position falls a set percentage below its highest price of the last N seconds, the fast give-back a stop-loss measured from entry misses. Runs in the TP/SL executor on the live on-chain curve price, needs ARM, and stands down around your own sells so their price impact never trips it. `_dump_replay.py` replays the rule over past positions on 1-second candles to pick the numbers.
- **Momentum meter:** price change over the last 10 s, 30 s and 1 min from the live trade tape (MEV legs skipped), plus one tag (ACCEL, FADING, ROLLING, DUMPING, BASING and so on) that compares the 10-second pace with the 30-second pace and checks the dollar flow agrees.
- **GENOME snapshot per order:** every buy and sell from the box sends what the panel showed at that moment (momentum, 30 s buy/sell dollars, organic, linked and bundle shares, risk score, flags; about 47 fields). `genome_log.py` validates it (same mint only, plain scalars, size-capped) and the trader writes one row per sent order to `genome.jsonl`, joinable to the trade journal on the signature.
- **Guardrails (off by default):** one buy per coin and a size cap that each turn the buy button into a confirm click, and a session stop that locks buys for a while after a set drawdown from the session's start. They never block a sell. A session strip shows session P&L, peak and time trading and warns after giving back half the peak gain or an hour in; a NOT ARMED line shows whenever TP/SL is disarmed.
- **Landing:** each signed transaction is fanned out to every configured RPC key at once and re-sent every second until it lands or 40 s pass. The fee is paid once and a signature can only execute once, so extra copies cost no SOL.

## Security

- Wallet keys are stored encrypted (`wallets.enc.json`, PBKDF2 + Fernet) and unlocked per session; `.env` and the vault are git-ignored.
- The server binds to `127.0.0.1` and rejects any request whose `Host` is not a local name, which blocks DNS-rebinding attacks from web pages. Set `JUP_ALLOWED_HOSTS` only if you deliberately serve it under another name.
- Trading routes accept JSON bodies only, so ordinary cross-site form posts cannot trigger them.

## Tests

```bash
pip install -r requirements-test.txt
pytest tests
```

85 tests cover the TP/SL trigger logic and the dump guard tick by tick, the GENOME snapshot cleaning, the bonding-curve math (invariants, fees, chunked exits), wallet ranking, pump.fun event decoding, model-output parsing and the host guard. Every protection was verified by a deliberate mutation that the suite catches (11/11). The tests never import `jup_trader.py` (it loads keys and opens RPC sessions on import) and block the network.
