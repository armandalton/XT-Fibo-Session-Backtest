
import csv
import json
import time
from datetime import datetime, timedelta, timezone, date
from zoneinfo import ZoneInfo
from pathlib import Path

import requests


# =========================================================
# CONFIG
# =========================================================

BASE_URL = "https://fapi.xt.com"
KLINE_ENDPOINT = "/future/market/v1/public/q/kline"

SYMBOLS = ["btc_usdt", "sol_usdt"]
INTERVAL = "15m"
INTERVAL_MS = 15 * 60 * 1000
LIMIT = 1500

START_DATE = date(2026, 12, 1)
END_TIME = datetime.now(timezone.utc)

# Orders expire at midnight UTC of their entry date.
EXPIRY_TIMEZONE = timezone.utc

OUTPUT_DIR = Path("results")
OUTPUT_DIR.mkdir(exist_ok=True)

TIMEZONES = {
    "Tokyo": ZoneInfo("Asia/Tokyo"),
    "London": ZoneInfo("Europe/London"),
    "New York": ZoneInfo("America/New_York"),
}

SESSION_STARTS = {
    "Tokyo": (9, 0),
    "London": (8, 0),
    "New York": (9, 30),
}

SESSION_ORDER = ["Tokyo", "London", "New York"]


# =========================================================
# TIME HELPERS
# =========================================================

def to_ms(dt):
    return int(dt.timestamp() * 1000)


def from_ms(value):
    if value < 10**12:
        value *= 1000
    return datetime.fromtimestamp(value / 1000, timezone.utc)


def make_session_events(start_dt, end_dt):
    events = []

    first_day = start_dt.date() - timedelta(days=3)
    last_day = end_dt.date() + timedelta(days=3)

    current_day = first_day

    while current_day <= last_day:
        for session_name in SESSION_ORDER:
            hour, minute = SESSION_STARTS[session_name]
            local_dt = datetime(
                current_day.year,
                current_day.month,
                current_day.day,
                hour,
                minute,
                tzinfo=TIMEZONES[session_name],
            )

            events.append({
                "name": session_name,
                "start": local_dt.astimezone(timezone.utc),
            })

        current_day += timedelta(days=1)

    events.sort(key=lambda x: x["start"])

    # Remove duplicate timestamps if timezone transitions create any.
    unique = []
    seen = set()

    for event in events:
        key = event["start"]

        if key not in seen:
            unique.append(event)
            seen.add(key)

    return unique


# =========================================================
# XT API
# =========================================================

def fetch_klines(symbol, start_dt, end_dt):

    start_ms = to_ms(start_dt)
    end_ms = to_ms(end_dt)

    candles = {}
    cursor = start_ms

    print(f"\nDownloading {symbol.upper()}...")

    while cursor < end_ms:

        params = {
            "symbol": symbol,
            "interval": INTERVAL,
            "startTime": cursor,
            "endTime": end_ms,
            "limit": LIMIT,
        }

        response = None

        for attempt in range(5):
            try:
                response = requests.get(
                    BASE_URL + KLINE_ENDPOINT,
                    params=params,
                    timeout=30,
                )

                if response.status_code == 429:
                    time.sleep(2 ** attempt)
                    continue

                response.raise_for_status()
                break

            except requests.RequestException:
                if attempt == 4:
                    raise

                time.sleep(2 ** attempt)

        data = response.json()

        if data.get("returnCode") not in (0, "0", None):
            raise RuntimeError(
                f"XT API error for {symbol}: {data}"
            )

        rows = data.get("result", [])

        if not isinstance(rows, list):
            raise RuntimeError(
                f"Unexpected XT response: {data}"
            )

        if not rows:
            break

        for row in rows:
            timestamp = int(row["t"])

            if timestamp < 10**12:
                timestamp *= 1000

            if start_ms <= timestamp < end_ms:
                candles[timestamp] = {
                    "time": timestamp,
                    "open": float(row["o"]),
                    "high": float(row["h"]),
                    "low": float(row["l"]),
                    "close": float(row["c"]),
                    "volume": float(row.get("a", 0)),
                }

        last_timestamp = max(
            int(row["t"]) * (1000 if int(row["t"]) < 10**12 else 1)
            for row in rows
        )

        next_cursor = last_timestamp + INTERVAL_MS

        if next_cursor <= cursor:
            break

        cursor = next_cursor

        if len(rows) < LIMIT:
            break

        time.sleep(0.15)

    result = sorted(candles.values(), key=lambda x: x["time"])

    print(f"{symbol.upper()}: {len(result)} candles downloaded")

    return result


# =========================================================
# SESSION CALCULATION
# =========================================================

def calculate_sessions(candles, events, requested_start):

    sessions = []

    candle_times = [c["time"] for c in candles]

    for i in range(1, len(events)):

        previous_event = events[i - 1]
        current_event = events[i]

        session_start = previous_event["start"]
        session_end = current_event["start"]

        # Only create trades at session starts inside test period.
        if current_event["start"] < requested_start:
            continue

        if current_event["start"] > END_TIME:
            continue

        start_ms = to_ms(session_start)
        end_ms = to_ms(session_end)

        session_candles = [
            c for c in candles
            if start_ms <= c["time"] < end_ms
        ]

        if not session_candles:
            continue

        # Require complete session data.
        expected = (end_ms - start_ms) // INTERVAL_MS

        if len(session_candles) != expected:
            print(
                f"WARNING: Incomplete {previous_event['name']} "
                f"session: {len(session_candles)}/{expected}"
            )
            continue

        session_open = session_candles[0]["open"]
        session_close = session_candles[-1]["close"]

        session_high = max(c["high"] for c in session_candles)
        session_low = min(c["low"] for c in session_candles)

        if session_high <= session_low:
            continue

        if session_close > session_open:
            direction = "LONG"

            fib_0 = session_high
            fib_1 = session_low

        elif session_close < session_open:
            direction = "SHORT"

            fib_0 = session_low
            fib_1 = session_high

        else:
            direction = "NO_TRADE"

            fib_0 = None
            fib_1 = None

        if direction == "NO_TRADE":
            entry = None
            stop = None
            target = None

        else:
            distance = abs(fib_0 - fib_1)

            entry = fib_0 + (fib_1 - fib_0) * 0.786
            stop = fib_1
            target = fib_0

        sessions.append({
            "source_session": previous_event["name"],
            "next_session": current_event["name"],
            "session_start": session_start,
            "session_end": session_end,
            "entry_time": current_event["start"],
            "open": session_open,
            "close": session_close,
            "high": session_high,
            "low": session_low,
            "direction": direction,
            "fib_0": fib_0,
            "fib_0786": entry,
            "fib_1": fib_1,
            "entry": entry,
            "stop": stop,
            "target": target,
            "candles": len(session_candles),
        })

    return sessions


# =========================================================
# ORDER SIMULATION
# =========================================================

def simulate_order(session, candles):

    if session["direction"] == "NO_TRADE":
        return {
            "status": "NO_TRADE",
            "reason": "Doji session",
        }

    entry_time = to_ms(session["entry_time"])

    entry_date = session["entry_time"].astimezone(
        EXPIRY_TIMEZONE
    ).date()

    expiry_local = datetime.combine(
        entry_date + timedelta(days=1),
        datetime.min.time(),
        tzinfo=EXPIRY_TIMEZONE,
    )

    expiry_time = to_ms(
        expiry_local.astimezone(timezone.utc)
    )

    entry_price = session["entry"]
    stop_price = session["stop"]
    target_price = session["target"]

    direction = session["direction"]

    filled = False
    actual_entry = None
    actual_entry_time = None

    for candle in candles:

        t = candle["time"]

        if t < entry_time:
            continue

        # Unfilled order expires at midnight.
        if not filled and t >= expiry_time:
            break

        if not filled:

            if direction == "LONG":

                if candle["open"] <= entry_price:
                    actual_entry = candle["open"]
                    filled = True

                elif candle["low"] <= entry_price:
                    actual_entry = entry_price
                    filled = True

            else:

                if candle["open"] >= entry_price:
                    actual_entry = candle["open"]
                    filled = True

                elif candle["high"] >= entry_price:
                    actual_entry = entry_price
                    filled = True

            if not filled:
                continue

            actual_entry_time = from_ms(t)

        # After filling, check SL/TP.
        if direction == "LONG":

            stop_hit = candle["low"] <= stop_price
            target_hit = candle["high"] >= target_price

        else:

            stop_hit = candle["high"] >= stop_price
            target_hit = candle["low"] <= target_price

        # Conservative assumption when both levels are hit.
        if stop_hit:
            exit_price = stop_price
            exit_reason = "SL"

        elif target_hit:
            exit_price = target_price
            exit_reason = "TP"

        else:
            continue

        if direction == "LONG":
            pnl_pct = (
                (exit_price - actual_entry) / actual_entry
            ) * 100

        else:
            pnl_pct = (
                (actual_entry - exit_price) / actual_entry
            ) * 100

        return {
            "status": exit_reason,
            "reason": exit_reason,
            "entry_price": actual_entry,
            "entry_time": actual_entry_time,
            "exit_price": exit_price,
            "exit_time": from_ms(t),
            "pnl_pct": pnl_pct,
        }

    if not filled:
        return {
            "status": "EXPIRED",
            "reason": "Limit not filled before midnight UTC",
        }

    return {
        "status": "OPEN",
        "reason": "No SL/TP hit before end of available data",
        "entry_price": actual_entry,
        "entry_time": actual_entry_time,
        "exit_price": None,
        "exit_time": None,
        "pnl_pct": None,
    }


# =========================================================
# BACKTEST
# =========================================================

def run_backtest(symbol):

    # Download extra history to calculate the first session.
    requested_start = datetime(
        START_DATE.year,
        START_DATE.month,
        START_DATE.day,
        tzinfo=timezone.utc,
    )

    download_start = requested_start - timedelta(days=3)

    candles = fetch_klines(
        symbol,
        download_start,
        END_TIME,
    )

    if not candles:
        raise RuntimeError(f"No candles for {symbol}")

    events = make_session_events(
        download_start,
        END_TIME,
    )

    sessions = calculate_sessions(
        candles,
        events,
        requested_start,
    )

    trades = []

    for session in sessions:

        result = simulate_order(session, candles)

        trade = {
            "symbol": symbol.upper(),
            "source_session": session["source_session"],
            "next_session": session["next_session"],
            "session_start": session["session_start"].isoformat(),
            "session_end": session["session_end"].isoformat(),
            "entry_time_signal": session["entry_time"].isoformat(),
            "direction": session["direction"],
            "session_open": session["open"],
            "session_close": session["close"],
            "session_high": session["high"],
            "session_low": session["low"],
            "fib_0": session["fib_0"],
            "fib_0786": session["fib_0786"],
            "fib_1": session["fib_1"],
            "limit_price": session["entry"],
            "stop_price": session["stop"],
            "target_price": session["target"],
            "status": result["status"],
            "reason": result["reason"],
            "actual_entry": result.get("entry_price"),
            "actual_entry_time": (
                result["entry_time"].isoformat()
                if result.get("entry_time") else None
            ),
            "exit_price": result.get("exit_price"),
            "exit_time": (
                result["exit_time"].isoformat()
                if result.get("exit_time") else None
            ),
            "pnl_pct": result.get("pnl_pct"),
        }

        trades.append(trade)

    return candles, sessions, trades


# =========================================================
# CSV OUTPUT
# =========================================================

def save_csv(filename, rows):

    path = OUTPUT_DIR / filename

    if not rows:
        print(f"No data for {filename}")
        return

    with open(path, "w", newline="", encoding="utf-8-sig") as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0].keys()),
        )

        writer.writeheader()
        writer.writerows(rows)

    print(f"Saved: {path}")


# =========================================================
# SUMMARY
# =========================================================

def make_summary(symbol, trades):

    closed = [
        t for t in trades
        if t["status"] in ("TP", "SL")
    ]

    wins = [t for t in closed if t["status"] == "TP"]
    losses = [t for t in closed if t["status"] == "SL"]

    total_pnl = sum(
        float(t["pnl_pct"])
        for t in closed
        if t["pnl_pct"] is not None
    )

    win_rate = (
        len(wins) / len(closed) * 100
        if closed else 0
    )

    return {
        "symbol": symbol.upper(),
        "total_signals": len(trades),
        "filled_closed": len(closed),
        "wins": len(wins),
        "losses": len(losses),
        "expired": sum(t["status"] == "EXPIRED" for t in trades),
        "open_positions": sum(t["status"] == "OPEN" for t in trades),
        "no_trade_sessions": sum(t["status"] == "NO_TRADE" for t in trades),
        "win_rate_pct": round(win_rate, 2),
        "sum_trade_pnl_pct": round(total_pnl, 4),
    }


# =========================================================
# MAIN
# =========================================================

def main():

    print("=" * 60)
    print("XT FIBONACCI SESSION BACKTEST")
    print("=" * 60)

    print("Symbols:", SYMBOLS)
    print("Interval:", INTERVAL)
    print("Start:", START_DATE)
    print("End:", END_TIME.isoformat())

    all_summaries = []

    for symbol in SYMBOLS:

        candles, sessions, trades = run_backtest(symbol)

        save_csv(
            f"{symbol}_trades.csv",
            trades,
        )

        save_csv(
            f"{symbol}_sessions.csv",
            [
                {
                    "source_session": s["source_session"],
                    "next_session": s["next_session"],
                    "start": s["session_start"].isoformat(),
                    "end": s["session_end"].isoformat(),
                    "open": s["open"],
                    "close": s["close"],
                    "high": s["high"],
                    "low": s["low"],
                    "direction": s["direction"],
                    "fib_0": s["fib_0"],
                    "fib_0786": s["fib_0786"],
                    "fib_1": s["fib_1"],
                }
                for s in sessions
            ],
        )

        summary = make_summary(symbol, trades)

        all_summaries.append(summary)

        print("\nSUMMARY:", symbol.upper())
        print(json.dumps(summary, indent=2))

    save_csv(
        "summary.csv",
        all_summaries,
    )

    print("\nBACKTEST FINISHED")
    print("Results folder:", OUTPUT_DIR.resolve())


if __name__ == "__main__":
    main()
