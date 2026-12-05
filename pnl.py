#!/usr/bin/env python3
"""
pnl.py - plain-English summary of what pumpscan.py collected.

Reads pumpscan.db read-only, so it is safe to run while the scanner is going.

    py pnl.py                  # summary using a 1 SOL hypothetical bankroll
    py pnl.py --bankroll 5     # same, assuming you had started with 5 SOL
    py pnl.py --no-usd         # skip the live SOL price lookup

Everything here describes SIMULATED trades. No money was ever at risk, and the
simulation cannot model other bots competing with your order. Treat these
numbers as the optimistic ceiling, not an expectation.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sqlite3
import statistics
import sys
import urllib.request

DB_PATH = os.environ.get("PUMPSCAN_DB", "pumpscan.db")
BAR = "=" * 62


def sol_price_usd() -> float | None:
    try:
        url = ("https://api.coingecko.com/api/v3/simple/price"
               "?ids=solana&vs_currencies=usd")
        with urllib.request.urlopen(url, timeout=8) as r:
            return float(json.load(r)["solana"]["usd"])
    except Exception:
        return None


def usd(sol: float, price: float | None) -> str:
    return f"  (~${sol * price:,.2f})" if price else ""


def max_drawdown(equity: list[float]) -> tuple[float, float]:
    """Largest peak-to-trough fall, in SOL and as a percentage."""
    peak, worst, worst_pct = equity[0], 0.0, 0.0
    for v in equity:
        peak = max(peak, v)
        fall = peak - v
        if fall > worst:
            worst, worst_pct = fall, (fall / peak * 100 if peak else 0)
    return worst, worst_pct


def bootstrap_ci(nets: list[float], n_trades: int, runs: int = 4000) -> tuple[float, float]:
    """Resample the trades with replacement to see how much of the result is
    luck. If this range straddles zero, the edge is not established."""
    totals = []
    for _ in range(runs):
        totals.append(sum(random.choice(nets) for _ in range(n_trades)))
    totals.sort()
    return totals[int(runs * 0.05)], totals[int(runs * 0.95)]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bankroll", type=float, default=1.0,
                    help="hypothetical starting SOL (default 1.0)")
    ap.add_argument("--no-usd", action="store_true")
    ap.add_argument("--db", default=DB_PATH)
    args = ap.parse_args()

    if not os.path.exists(args.db):
        print(f"No database at {args.db}. Has the scanner run yet?")
        return

    conn = sqlite3.connect(f"file:{args.db}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row

    closed = conn.execute(
        "SELECT * FROM trades WHERE exit_ts IS NOT NULL ORDER BY entry_ts"
    ).fetchall()
    open_n = conn.execute(
        "SELECT COUNT(*) c FROM trades WHERE exit_ts IS NULL"
    ).fetchone()["c"]
    seen = conn.execute("SELECT COUNT(*) c FROM tokens").fetchone()["c"]
    passed = conn.execute(
        "SELECT COUNT(*) c FROM tokens WHERE verdict='pass'").fetchone()["c"]
    span = conn.execute(
        "SELECT MIN(seen_ts) a, MAX(seen_ts) b FROM tokens").fetchone()
    hours = ((span["b"] - span["a"]) / 3600) if span["a"] else 0

    price = None if args.no_usd else sol_price_usd()

    print(f"\n{BAR}")
    print("  PUMPSCAN SUMMARY  (simulated trades - no real money)")
    print(BAR)

    print("\nWHAT IT LOOKED AT")
    print(f"  Time running .............. {hours:.1f} hours ({hours/24:.1f} days)")
    print(f"  Launches seen ............. {seen:,}")
    if seen:
        print(f"  Passed the launch filter .. {passed:,}  ({100*passed/seen:.0f}%)")
    taken = len(closed) + open_n
    rate = f"  ({100*taken/seen:.1f}% of all launches)" if seen and taken <= seen else ""
    print(f"  Trades actually taken ..... {taken:,}{rate}")
    print(f"  Still open right now ...... {open_n}")

    if not closed:
        print("\n  No trades have closed yet. Check back later.\n" + BAR + "\n")
        return

    nets = [r["net_sol"] for r in closed]
    wins = [n for n in nets if n > 0]
    losses = [n for n in nets if n <= 0]
    total = sum(nets)

    print("\nHOW THE TRADES WENT")
    print(f"  Closed trades ............. {len(closed):,}")
    print(f"  Winners ................... {len(wins):,}  ({100*len(wins)/len(closed):.0f}%)")
    print(f"  Losers .................... {len(losses):,}  ({100*len(losses)/len(closed):.0f}%)")
    if wins:
        print(f"  Average winner ............ {statistics.mean(wins):+.4f} SOL")
    if losses:
        print(f"  Average loser ............. {statistics.mean(losses):+.4f} SOL")
    print(f"  Best single trade ......... {max(nets):+.4f} SOL")
    print(f"  Worst single trade ........ {min(nets):+.4f} SOL")

    # ---- hypothetical bankroll ----
    equity = [args.bankroll]
    for n in nets:
        equity.append(equity[-1] + n)
    end = equity[-1]
    dd_sol, dd_pct = max_drawdown(equity)
    pct = (end / args.bankroll - 1) * 100 if args.bankroll else 0
    fees = sum(r["size_sol"] * 0.03 + 0.0016 for r in closed)

    print("\nIF YOU HAD ACTUALLY INVESTED")
    print(f"  Starting bankroll ......... {args.bankroll:.3f} SOL{usd(args.bankroll, price)}")
    print(f"  Ending bankroll ........... {end:.3f} SOL{usd(end, price)}")
    print(f"  Profit / loss ............. {total:+.4f} SOL ({pct:+.1f}%){usd(total, price)}")
    print(f"  Fees paid along the way ... {fees:.4f} SOL{usd(fees, price)}")
    print(f"  Worst dip along the way ... -{dd_sol:.4f} SOL ({dd_pct:.0f}% below peak)")

    # You cannot keep betting a balance you no longer have. Find the point
    # where the bankroll could no longer fund the next position.
    pos_size = closed[0]["size_sol"]
    bust_at = next((i for i, v in enumerate(equity) if v < pos_size), None)
    if bust_at is not None:
        print(f"  ! YOU WOULD HAVE GONE BUST on trade {bust_at} of {len(closed)}.")
        print(f"    Balance fell below one position ({pos_size} SOL) and could")
        print(f"    not fund the next entry. Every number after that point is")
        print(f"    fictional - real trading would have stopped there.")
    if hours > 1:
        per_day = total / (hours / 24)
        print(f"  Rate ...................... {per_day:+.4f} SOL/day{usd(per_day, price)}")

    # ---- reality checks ----
    print("\nREALITY CHECKS")
    ranked = sorted(nets, reverse=True)
    for k in (1, 3):
        if len(ranked) > k:
            without = sum(ranked[k:])
            flag = "  <-- result depends on luck" if (without < 0 <= total) else ""
            print(f"  Without the best {k} trade{'s' if k>1 else ' '} ..... {without:+.4f} SOL{flag}")

    lo, hi = bootstrap_ci(nets, len(nets))
    print(f"  Likely range for this many")
    print(f"    trades (90% confidence) . {lo:+.3f} to {hi:+.3f} SOL")

    print("\nWHAT THIS MEANS")
    if len(closed) < 100:
        print(f"  ! Only {len(closed)} trades. Far too few to conclude anything.")
        print("    Aim for several hundred across multiple days.")
    if lo < 0 < hi:
        print("  ! The confidence range crosses zero, so this result is")
        print("    consistent with having no edge at all.")
    elif hi < 0:
        print("  X Consistently negative. The filter loses money as configured.")
    elif lo > 0 and len(closed) >= 100:
        print("  ~ Positive across the range. Promising, but remember this")
        print("    simulation ignores bots competing for the same entries,")
        print("    so live results would be worse than shown.")
    print(f"\n{BAR}\n")


if __name__ == "__main__":
    main()
