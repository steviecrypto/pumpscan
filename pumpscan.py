#!/usr/bin/env python3
"""
pumpscan.py - new-token screener + paper-trading harness for pump.fun

Streams token-creation events from PumpPortal, applies configurable filters,
then tracks each surviving candidate's bonding-curve price and simulates an
entry/exit strategy with realistic fees and price impact.

This tool NEVER signs or broadcasts a transaction. It has no key handling and
no wallet integration by design. It is a measurement instrument: run it for a
few hundred candidates and find out whether your filter actually has positive
expectancy before you risk anything.

    pip install websockets aiohttp solders
    python pumpscan.py run        # stream, filter, paper trade
    python pumpscan.py report     # expectancy stats on closed paper trades
    python pumpscan.py creators   # serial-launcher leaderboard built from your own data

Data source: wss://pumpportal.fun/api/data (subscribeNewToken is free).
Price source: the pump.fun bonding curve account, read straight from an RPC.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import re
import sqlite3
import statistics
import struct
import sys
import time
import unicodedata
from dataclasses import dataclass, field, asdict
from typing import Any

import aiohttp
import websockets
from solders.pubkey import Pubkey

# --------------------------------------------------------------------------
# config
# --------------------------------------------------------------------------

PUMP_PROGRAM = Pubkey.from_string("6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P")
WS_URL = "wss://pumpportal.fun/api/data"

# A public RPC will rate-limit you hard. Set SOLANA_RPC to a paid endpoint
# (Helius, QuickNode, Triton) before running this for real.
RPC_URL = os.environ.get("SOLANA_RPC", "https://api.mainnet-beta.solana.com")

DB_PATH = os.environ.get("PUMPSCAN_DB", "pumpscan.db")


@dataclass
class Config:
    # ---- entry filters, applied at token creation ----
    min_dev_buy_sol: float = 0.20      # no skin in the game -> skip
    max_dev_buy_sol: float = 5.00      # dev holds most of supply -> skip
    require_metadata_uri: bool = True
    block_creator_after_n_dead: int = 2  # serial launcher, from YOUR observed history
    max_name_len: int = 32
    block_confusable_names: bool = True  # non-ASCII lookalikes, zero-width chars

    # ---- confirmation window: the whole point of the strategy ----
    # Do not buy at t=0. Wait, then require organic SOL inflow into the curve.
    entry_delay_s: int = 25
    # Calibrated against a live sample, not guessed. Of 58 launches measured:
    # 45% were DRAINING within 25s, 24% flat/dead, ~22% showed real inflow.
    min_inflow_sol: float = 2.0        # SOL added to the curve during the window
    max_dev_sell_sol: float = 0.05     # curve SOL going DOWN = someone dumping
    max_entry_mcap_sol: float = 90.0   # already run too far -> skip
    # Inflow alone is a trap: sampled tokens showed +26 to +42 SOL of inflow
    # while ending with 0.00 SOL of remaining depth. Money went in and straight
    # back out. Without depth you cannot exit at any price, so require both.
    min_exit_depth_sol: float = 3.0

    # ---- position sizing (simulated) ----
    position_sol: float = 0.10

    # ---- exits ----
    take_profit_pct: float = 45.0
    stop_loss_pct: float = -22.0
    trailing_arm_pct: float = 25.0     # arm trailing stop once up this much
    trailing_give_back_pct: float = 12.0
    max_hold_s: int = 480              # dead position -> free the capital
    poll_interval_s: float = 4.0

    # ---- cost model. Understating this is how paper results lie to you. ----
    fee_pct_per_side: float = 1.0      # pump.fun trade fee
    extra_fee_pct_per_side: float = 0.5  # router/portal fee if you use one
    priority_fee_sol_per_side: float = 0.0008
    # Slippage from your own size against thin reserves is modeled directly
    # from the curve, not assumed.

    max_concurrent_positions: int = 12


CFG = Config()

ZERO_WIDTH = re.compile(r"[\u200b-\u200f\u2028-\u202f\ufeff]")


# --------------------------------------------------------------------------
# storage
# --------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS tokens (
    mint TEXT PRIMARY KEY,
    name TEXT, symbol TEXT, creator TEXT, uri TEXT,
    dev_buy_sol REAL, mcap_sol_at_launch REAL,
    seen_ts REAL, verdict TEXT, reject_reason TEXT
);
CREATE TABLE IF NOT EXISTS trades (
    mint TEXT PRIMARY KEY,
    entry_ts REAL, entry_price REAL, size_sol REAL,
    exit_ts REAL, exit_price REAL, exit_reason TEXT,
    gross_pct REAL, net_sol REAL, peak_pct REAL,
    inflow_sol REAL
);
CREATE TABLE IF NOT EXISTS creators (
    creator TEXT PRIMARY KEY,
    launches INTEGER DEFAULT 0,
    dead INTEGER DEFAULT 0,
    last_ts REAL
);
"""


def db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    return conn


# --------------------------------------------------------------------------
# bonding curve
# --------------------------------------------------------------------------

@dataclass
class Curve:
    virtual_token_reserves: int
    virtual_sol_reserves: int
    real_token_reserves: int
    real_sol_reserves: int
    token_total_supply: int
    complete: bool

    @property
    def price_sol(self) -> float:
        """SOL per token. SOL has 9 decimals, pump.fun tokens have 6."""
        if self.virtual_token_reserves == 0:
            return 0.0
        return (self.virtual_sol_reserves / 1e9) / (self.virtual_token_reserves / 1e6)

    @property
    def real_sol(self) -> float:
        return self.real_sol_reserves / 1e9

    @property
    def virtual_sol(self) -> float:
        """Matches `vSolInBondingCurve` in the creation event, so the event
        itself can serve as the t=0 baseline with no RPC round trip."""
        return self.virtual_sol_reserves / 1e9

    def buy_impact_price(self, sol_in: float) -> float:
        """Average fill price for spending `sol_in`, via constant product."""
        x = self.virtual_sol_reserves
        y = self.virtual_token_reserves
        dx = int(sol_in * 1e9)
        tokens_out = y - (x * y) // (x + dx)
        if tokens_out <= 0:
            return 0.0
        return sol_in / (tokens_out / 1e6)

    def sell_impact_price(self, tokens: float) -> float:
        """Average price received for selling `tokens` (whole units)."""
        x = self.virtual_sol_reserves
        y = self.virtual_token_reserves
        dy = int(tokens * 1e6)
        sol_out = x - (x * y) // (y + dy)
        if sol_out <= 0 or tokens <= 0:
            return 0.0
        return (sol_out / 1e9) / tokens


def curve_pda(mint: str) -> str:
    addr, _ = Pubkey.find_program_address(
        [b"bonding-curve", bytes(Pubkey.from_string(mint))], PUMP_PROGRAM
    )
    return str(addr)


async def fetch_curve(session: aiohttp.ClientSession, mint: str,
                      curve_key: str | None = None, retries: int = 0) -> Curve | None:
    """Read the curve. Pass `curve_key` from the creation event to skip PDA
    derivation. `retries` matters right after launch: the websocket event beats
    the account into `confirmed` state, so a cold read returns null for the
    first few seconds. That race silently drops ~90% of tokens if unhandled.
    """
    addr = curve_key or curve_pda(mint)
    payload = {
        "jsonrpc": "2.0", "id": 1, "method": "getAccountInfo",
        "params": [addr, {"encoding": "base64", "commitment": "confirmed"}],
    }
    value = None
    for attempt in range(retries + 1):
        try:
            async with session.post(RPC_URL, json=payload,
                                    timeout=aiohttp.ClientTimeout(total=8)) as r:
                data = await r.json()
            value = (data.get("result") or {}).get("value")
        except Exception:
            value = None
        if value:
            break
        if attempt < retries:
            await asyncio.sleep(1.5 * (attempt + 1))
    if not value:
        return None

    import base64
    raw = base64.b64decode(value["data"][0])
    if len(raw) < 49:
        return None
    # 8-byte anchor discriminator, then 5 x u64, then bool
    vt, vs, rt, rs, sup = struct.unpack_from("<QQQQQ", raw, 8)
    complete = bool(raw[48])
    return Curve(vt, vs, rt, rs, sup, complete)


# --------------------------------------------------------------------------
# filters
# --------------------------------------------------------------------------

def looks_confusable(text: str) -> bool:
    if ZERO_WIDTH.search(text):
        return True
    for ch in text:
        if ord(ch) < 128:
            continue
        # Cyrillic/Greek lookalikes smuggled into a ticker are a deliberate
        # impersonation of an existing token. Always a skip.
        name = unicodedata.name(ch, "")
        if any(k in name for k in ("CYRILLIC", "GREEK", "FULLWIDTH", "MATHEMATICAL")):
            return True
    return False


def screen_launch(ev: dict[str, Any], conn: sqlite3.Connection) -> tuple[bool, str]:
    name = str(ev.get("name") or "")
    symbol = str(ev.get("symbol") or "")
    creator = str(ev.get("traderPublicKey") or "")
    dev_buy = float(ev.get("solAmount") or 0.0)

    if CFG.require_metadata_uri and not ev.get("uri"):
        return False, "no_metadata"
    if dev_buy < CFG.min_dev_buy_sol:
        return False, f"dev_buy_too_small({dev_buy:.3f})"
    if dev_buy > CFG.max_dev_buy_sol:
        return False, f"dev_buy_too_large({dev_buy:.3f})"
    if len(name) > CFG.max_name_len:
        return False, "name_too_long"
    if CFG.block_confusable_names and (looks_confusable(name) or looks_confusable(symbol)):
        return False, "confusable_chars"

    row = conn.execute(
        "SELECT launches, dead FROM creators WHERE creator = ?", (creator,)
    ).fetchone()
    if row and row["dead"] >= CFG.block_creator_after_n_dead:
        return False, f"serial_launcher({row['dead']}/{row['launches']} dead)"

    return True, "pass"


# --------------------------------------------------------------------------
# paper trading
# --------------------------------------------------------------------------

@dataclass
class Position:
    mint: str
    symbol: str
    entry_price: float
    entry_ts: float
    tokens: float
    size_sol: float
    inflow_sol: float
    curve_key: str | None = None
    peak_pct: float = 0.0
    trailing_armed: bool = False


def round_trip_cost_sol(size_sol: float) -> float:
    pct = (CFG.fee_pct_per_side + CFG.extra_fee_pct_per_side) / 100.0
    return size_sol * pct * 2 + CFG.priority_fee_sol_per_side * 2


async def watch_candidate(ev: dict[str, Any], session: aiohttp.ClientSession,
                          conn: sqlite3.Connection, sem: asyncio.Semaphore) -> None:
    """Confirmation window, simulated entry, then exit management."""
    mint = ev["mint"]
    symbol = str(ev.get("symbol") or "?")[:12]

    curve_key = ev.get("bondingCurveKey")

    async with sem:
        # Baseline comes free with the event. No RPC read, no race, no drop.
        baseline_sol = float(ev.get("vSolInBondingCurve") or 0.0)
        if baseline_sol <= 0:
            return

        await asyncio.sleep(CFG.entry_delay_s)

        c1 = await fetch_curve(session, mint, curve_key, retries=3)
        if not c1 or c1.complete:
            return

        inflow = c1.virtual_sol - baseline_sol
        if inflow < CFG.min_inflow_sol:
            log(f"  skip {symbol:<12} inflow {inflow:+.2f} SOL < {CFG.min_inflow_sol}")
            mark_dead(conn, ev.get("traderPublicKey"))
            return
        if inflow < -CFG.max_dev_sell_sol:
            log(f"  skip {symbol:<12} curve draining {inflow:+.2f} SOL")
            mark_dead(conn, ev.get("traderPublicKey"))
            return

        if c1.real_sol < CFG.min_exit_depth_sol:
            log(f"  skip {symbol:<12} depth {c1.real_sol:.2f} SOL - cannot exit")
            mark_dead(conn, ev.get("traderPublicKey"))
            return

        mcap_sol = c1.price_sol * (c1.token_total_supply / 1e6)
        if mcap_sol > CFG.max_entry_mcap_sol:
            log(f"  skip {symbol:<12} mcap {mcap_sol:.1f} SOL already extended")
            return

        entry_price = c1.buy_impact_price(CFG.position_sol)
        if entry_price <= 0:
            return
        tokens = CFG.position_sol / entry_price

        pos = Position(mint, symbol, entry_price, time.time(), tokens,
                       CFG.position_sol, inflow, curve_key)
        log(f"ENTER {symbol:<12} {CFG.position_sol} SOL  inflow {inflow:+.2f}  mcap {mcap_sol:.0f}")

        await manage(pos, session, conn)


async def manage(pos: Position, session: aiohttp.ClientSession,
                 conn: sqlite3.Connection) -> None:
    deadline = pos.entry_ts + CFG.max_hold_s

    while True:
        await asyncio.sleep(CFG.poll_interval_s)
        c = await fetch_curve(session, pos.mint, pos.curve_key, retries=1)
        if not c:
            continue

        exit_price = c.sell_impact_price(pos.tokens)
        if exit_price <= 0:
            close(conn, pos, 0.0, "no_liquidity")
            return

        pct = (exit_price / pos.entry_price - 1.0) * 100.0
        pos.peak_pct = max(pos.peak_pct, pct)

        if pct >= CFG.take_profit_pct:
            close(conn, pos, exit_price, "take_profit")
            return
        if pct <= CFG.stop_loss_pct:
            close(conn, pos, exit_price, "stop_loss")
            return
        if not pos.trailing_armed and pct >= CFG.trailing_arm_pct:
            pos.trailing_armed = True
        if pos.trailing_armed and pct <= pos.peak_pct - CFG.trailing_give_back_pct:
            close(conn, pos, exit_price, "trailing_stop")
            return
        if c.complete:
            close(conn, pos, exit_price, "graduated")
            return
        if time.time() > deadline:
            close(conn, pos, exit_price, "time_exit")
            return


def close(conn: sqlite3.Connection, pos: Position, exit_price: float, reason: str) -> None:
    gross_pct = (exit_price / pos.entry_price - 1.0) * 100.0 if pos.entry_price else -100.0
    gross_sol = pos.size_sol * (1 + gross_pct / 100.0)
    net_sol = gross_sol - pos.size_sol - round_trip_cost_sol(pos.size_sol)

    conn.execute(
        """INSERT OR REPLACE INTO trades
           (mint, entry_ts, entry_price, size_sol, exit_ts, exit_price,
            exit_reason, gross_pct, net_sol, peak_pct, inflow_sol)
           VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
        (pos.mint, pos.entry_ts, pos.entry_price, pos.size_sol, time.time(),
         exit_price, reason, gross_pct, net_sol, pos.peak_pct, pos.inflow_sol),
    )
    conn.commit()
    tag = "+" if net_sol >= 0 else ""
    log(f"EXIT  {pos.symbol:<12} {gross_pct:+7.1f}% gross  {tag}{net_sol:+.4f} SOL net  [{reason}]")


def mark_dead(conn: sqlite3.Connection, creator: str | None) -> None:
    if not creator:
        return
    conn.execute("UPDATE creators SET dead = dead + 1 WHERE creator = ?", (creator,))
    conn.commit()


# --------------------------------------------------------------------------
# stream
# --------------------------------------------------------------------------

def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


async def run() -> None:
    conn = db()
    sem = asyncio.Semaphore(CFG.max_concurrent_positions)
    seen = 0
    passed = 0

    async with aiohttp.ClientSession() as session:
        while True:
            try:
                async with websockets.connect(WS_URL, ping_interval=20) as ws:
                    await ws.send(json.dumps({"method": "subscribeNewToken"}))
                    log(f"connected. rpc={RPC_URL.split('//')[-1][:40]}  db={DB_PATH}")

                    async for raw in ws:
                        try:
                            ev = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        if not ev.get("mint"):
                            continue

                        seen += 1
                        creator = str(ev.get("traderPublicKey") or "")
                        conn.execute(
                            """INSERT INTO creators (creator, launches, last_ts)
                               VALUES (?, 1, ?)
                               ON CONFLICT(creator) DO UPDATE SET
                                 launches = launches + 1, last_ts = excluded.last_ts""",
                            (creator, time.time()),
                        )

                        ok, reason = screen_launch(ev, conn)
                        conn.execute(
                            """INSERT OR REPLACE INTO tokens
                               (mint, name, symbol, creator, uri, dev_buy_sol,
                                mcap_sol_at_launch, seen_ts, verdict, reject_reason)
                               VALUES (?,?,?,?,?,?,?,?,?,?)""",
                            (ev["mint"], ev.get("name"), ev.get("symbol"), creator,
                             ev.get("uri"), ev.get("solAmount"), ev.get("marketCapSol"),
                             time.time(), "pass" if ok else "reject", reason),
                        )
                        conn.commit()

                        if seen % 50 == 0:
                            log(f"  seen {seen} launches, {passed} passed filter "
                                f"({100*passed/max(seen,1):.1f}%)")
                        if not ok:
                            continue

                        passed += 1
                        asyncio.create_task(watch_candidate(ev, session, conn, sem))

            except (websockets.ConnectionClosed, OSError) as e:
                log(f"stream dropped ({e}); reconnecting in 5s")
                await asyncio.sleep(5)


# --------------------------------------------------------------------------
# reporting
# --------------------------------------------------------------------------

def report() -> None:
    conn = db()
    rows = conn.execute("SELECT * FROM trades WHERE exit_ts IS NOT NULL").fetchall()
    if not rows:
        print("No closed paper trades yet.")
        return

    nets = [r["net_sol"] for r in rows]
    wins = [n for n in nets if n > 0]
    losses = [n for n in nets if n <= 0]
    total = sum(nets)

    print(f"\n{'='*58}")
    print(f"  closed trades      {len(rows)}")
    print(f"  win rate           {100*len(wins)/len(rows):.1f}%")
    print(f"  total net          {total:+.4f} SOL")
    print(f"  expectancy/trade   {total/len(rows):+.5f} SOL")
    print(f"  avg win            {statistics.mean(wins) if wins else 0:+.4f} SOL")
    print(f"  avg loss           {statistics.mean(losses) if losses else 0:+.4f} SOL")
    print(f"  best / worst       {max(nets):+.4f} / {min(nets):+.4f} SOL")
    print(f"  median gross       {statistics.median(r['gross_pct'] for r in rows):+.1f}%")

    # fee drag, stated plainly
    fees = sum(round_trip_cost_sol(r["size_sol"]) for r in rows)
    print(f"  fees paid          {fees:.4f} SOL  ({abs(fees/total)*100:.0f}% of |net|)"
          if total else f"  fees paid          {fees:.4f} SOL")

    print(f"\n  by exit reason:")
    by_reason: dict[str, list[float]] = {}
    for r in rows:
        by_reason.setdefault(r["exit_reason"], []).append(r["net_sol"])
    for reason, vals in sorted(by_reason.items(), key=lambda kv: -sum(kv[1])):
        print(f"    {reason:<16} n={len(vals):<4} net={sum(vals):+.4f} SOL")

    tk = conn.execute("SELECT verdict, COUNT(*) c FROM tokens GROUP BY verdict").fetchall()
    print(f"\n  launches screened: " + ", ".join(f"{r['verdict']}={r['c']}" for r in tk))
    rej = conn.execute(
        """SELECT reject_reason, COUNT(*) c FROM tokens WHERE verdict='reject'
           GROUP BY reject_reason ORDER BY c DESC LIMIT 8"""
    ).fetchall()
    print("  top reject reasons:")
    for r in rej:
        print(f"    {r['reject_reason']:<28} {r['c']}")
    print(f"{'='*58}\n")

    if total <= 0:
        print("  Negative expectancy. The filter has no edge as configured.")
        print("  Do not run this with real money until this number is positive")
        print("  across at least a few hundred trades AND several market days.\n")


def creators_report() -> None:
    conn = db()
    rows = conn.execute(
        """SELECT creator, launches, dead FROM creators
           WHERE launches > 1 ORDER BY launches DESC LIMIT 25"""
    ).fetchall()
    print(f"\n  {'creator':<46} {'launches':>8} {'dead':>6}")
    for r in rows:
        print(f"  {r['creator']:<46} {r['launches']:>8} {r['dead']:>6}")
    print()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("command", choices=["run", "report", "creators"])
    args = ap.parse_args()

    if args.command == "run":
        try:
            asyncio.run(run())
        except KeyboardInterrupt:
            print("\nstopped. run `python pumpscan.py report` for stats.")
    elif args.command == "report":
        report()
    else:
        creators_report()


if __name__ == "__main__":
    main()
