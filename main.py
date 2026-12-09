#!/usr/bin/env python3
"""Deterministic momentum paper bot for the pumpfun-replay harness.

Protocol: the harness sends one JSON object per line on stdin - a hello,
then a batch per slot, then done. For every batch the bot answers with
exactly one reply line holding its orders for that slot.

Strategy: bonding-curve coins live or die on buyer flow. The bot watches
each mint's recent trades and buys small clips only when several distinct
buyers are pushing buy volume well past sell volume while the curve price
is rising but not yet vertical. Positions exit on a take-profit, a stop,
a time stop, or when sell flow takes over. Sizes stay far under the
per-mint reserve cap, at most five positions are open at once, and the
entry bar relaxes late in the window so the bot still completes round
trips on at least twenty coins.
"""

import json
import sys
from collections import deque

LAMPORTS = 1_000_000_000
WINDOW_SLOTS = 160          # recent-flow window, in slots
MIN_TRADES = 8              # trades inside the window before entry
MIN_BUYERS = 5              # distinct buyers inside the window
BUY_SELL_RATIO = 2.2        # buy volume must dominate sell volume
MIN_RISE = 1.15             # price up at least 15% across the window
MAX_RISE = 3.0              # but not already vertical
MIN_REAL_SOL = 3.0          # curve must hold some real SOL
MAX_REAL_SOL = 70.0         # and not be about to complete
CLIP_SOL = 0.35             # nominal clip size
RESERVE_BPS = 90            # stay under the 100 bps reserve cap
TAKE_PROFIT = 1.45
STOP_LOSS = 0.75
TIME_STOP_SLOTS = 1100
MAX_POSITIONS = 5
RELAX_AFTER_SEQ = 20000     # loosen entry late so round trips complete
# Revised after protocol review: fills clear pending state,
# marks refresh held-mint prices, exits run before entries.


class Mint:
    __slots__ = ("trades", "price", "real_sol", "complete", "first_price")

    def __init__(self):
        self.trades = deque()   # (slot, is_buy, sol, user)
        self.price = 0.0
        self.real_sol = 0.0
        self.complete = False
        self.first_price = 0.0


def price_of(virtual_sol, virtual_token):
    if virtual_token <= 0:
        return 0.0
    return virtual_sol / virtual_token


class Bot:
    def __init__(self):
        self.mints = {}
        self.entry_price = {}    # mint -> price when the buy was decided
        self.entry_slot = {}
        self.pending_buy = set()
        self.pending_sell = set()
        self.traded = set()      # mints with a filled buy
        self.counter = 0

    def client_id(self, tag):
        self.counter += 1
        return f"{tag}-{self.counter}"

    def observe(self, batch):
        slot = batch["slot"]
        for ev in batch.get("events", []):
            mint = ev.get("mint")
            if not mint:
                continue
            state = self.mints.setdefault(mint, Mint())
            if ev.get("event") == "CompleteEvent":
                state.complete = True
                continue
            if ev.get("event") != "TradeEvent":
                continue
            sol = int(ev["sol_amount"]) / LAMPORTS
            state.trades.append((slot, bool(ev["is_buy"]), sol, ev.get("user", "")))
            state.price = price_of(int(ev["virtual_sol_reserves"]),
                                   int(ev["virtual_token_reserves"]))
            state.real_sol = int(ev["real_sol_reserves"]) / LAMPORTS
            if state.first_price == 0.0 and state.price > 0:
                state.first_price = state.price
            while state.trades and state.trades[0][0] < slot - WINDOW_SLOTS:
                state.trades.popleft()
        for mark in batch.get("marks", []):
            state = self.mints.setdefault(mark["mint"], Mint())
            p = price_of(int(mark["virtual_quote_reserves"]),
                         int(mark["virtual_token_reserves"]))
            if p > 0:
                state.price = p
            state.real_sol = int(mark["real_quote_reserves"]) / LAMPORTS
        for fill in batch.get("fills", []):
            mint = fill["mint"]
            if fill["side"] == "buy":
                self.pending_buy.discard(mint)
                if fill["status"] == "filled":
                    self.traded.add(mint)
                else:
                    self.entry_price.pop(mint, None)
                    self.entry_slot.pop(mint, None)
            else:
                self.pending_sell.discard(mint)
                if fill["status"] == "filled":
                    self.entry_price.pop(mint, None)
                    self.entry_slot.pop(mint, None)

    def flow(self, state):
        buys = [t for t in state.trades if t[1]]
        sells = [t for t in state.trades if not t[1]]
        buy_sol = sum(t[2] for t in buys)
        sell_sol = sum(t[2] for t in sells)
        buyers = len({t[3] for t in buys})
        return len(state.trades), buyers, buy_sol, sell_sol

    def decide(self, batch):
        slot = batch["slot"]
        seq = batch["seq"]
        account = batch.get("account", {})
        cash = int(account.get("cash_lamports", "0")) / LAMPORTS
        positions = {p["mint"]: p for p in account.get("positions", [])}
        orders = []

        # Exits first: free the slots before looking for entries.
        for mint, pos in positions.items():
            if mint in self.pending_sell:
                continue
            state = self.mints.get(mint)
            entry = self.entry_price.get(mint, 0.0)
            held = slot - self.entry_slot.get(mint, slot)
            exit_now = held >= TIME_STOP_SLOTS
            if state is not None and entry > 0 and state.price > 0:
                ratio = state.price / entry
                if ratio >= TAKE_PROFIT or ratio <= STOP_LOSS:
                    exit_now = True
                _, _, buy_sol, sell_sol = self.flow(state)
                if held > 200 and sell_sol > buy_sol * 1.5 and ratio < 1.05:
                    exit_now = True
            if state is not None and state.complete:
                exit_now = True
            if exit_now and int(pos["token_amount"]) > 0:
                orders.append({
                    "side": "sell",
                    "client_id": self.client_id("sell"),
                    "mint": mint,
                    "token_amount": pos["token_amount"],
                    "max_slippage_bps": 1200,
                })
                self.pending_sell.add(mint)

        # Entries: ranked by buy-flow strength, best first.
        relax = seq > RELAX_AFTER_SEQ and len(self.traded) < 24
        min_trades = 5 if relax else MIN_TRADES
        min_buyers = 3 if relax else MIN_BUYERS
        ratio_needed = 1.6 if relax else BUY_SELL_RATIO
        open_slots = MAX_POSITIONS - len(positions) - len(self.pending_buy)
        candidates = []
        for mint, state in self.mints.items():
            if state.complete or mint in positions or mint in self.pending_buy:
                continue
            if not (MIN_REAL_SOL <= state.real_sol <= MAX_REAL_SOL):
                continue
            trades, buyers, buy_sol, sell_sol = self.flow(state)
            if trades < min_trades or buyers < min_buyers:
                continue
            if buy_sol < ratio_needed * max(sell_sol, 0.05):
                continue
            if state.first_price <= 0 or state.price <= 0:
                continue
            rise = state.price / state.first_price
            if not (MIN_RISE <= rise <= MAX_RISE):
                continue
            candidates.append((buy_sol / max(sell_sol, 0.05), mint, state))
        candidates.sort(key=lambda c: -c[0])
        for _, mint, state in candidates:
            if open_slots <= 0 or len(orders) >= 16:
                break
            cap = state.real_sol * RESERVE_BPS / 10000.0
            clip = min(CLIP_SOL, cap, cash * 0.2)
            if clip < 0.03:
                continue
            orders.append({
                "side": "buy",
                "client_id": self.client_id("buy"),
                "mint": mint,
                "quote_lamports": str(int(clip * LAMPORTS)),
                "max_slippage_bps": 800,
            })
            self.pending_buy.add(mint)
            self.entry_price[mint] = state.price
            self.entry_slot[mint] = slot
            cash -= clip
            open_slots -= 1
        return {"type": "reply", "seq": seq, "orders": orders[:16]}


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        kind = msg.get("type")
        if kind == "batch":
            bot.observe(msg)
            out.write(json.dumps(bot.decide(msg)) + "\n")
            out.flush()
        elif kind == "done":
            break
        # hello needs no answer; the first batch starts the replies.


if __name__ == "__main__":
    main()
