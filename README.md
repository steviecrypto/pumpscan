# pumpscan

A new-token screener and paper-trading harness for pump.fun. It streams token launches from PumpPortal,
filters them, follows each candidate's bonding-curve price, and simulates entries and exits with fees and
price impact, so you can measure whether a filter has positive expectancy before risking money.

It never signs or sends a transaction and has no wallet or key handling.

```
pip install websockets aiohttp solders
python pumpscan.py run        # stream, filter, paper trade
python pumpscan.py report     # expectancy stats on closed paper trades
python pumpscan.py creators   # serial-launcher leaderboard from your own data
```

`pnl.py` summarizes results from the local `pumpscan.db`. Use your own RPC (Helius, QuickNode, Triton)
for real runs; the public one is rate-limited.
