
import csv
import json
import time
import logging
from pathlib import Path
from datetime import datetime, timedelta, timezone, date
from zoneinfo import ZoneInfo

import requests


# ============================================================
# CONFIG
# ============================================================

BASE_URL = "https://fapi.xt.com"
KLINE_ENDPOINT = "/future/market/v1/public/q/kline"

SYMBOLS = ["btc_usdt", "sol_usdt"]
INTERVAL = "15m"
INTERVAL_MS = 15 * 60 * 1000

LOOKBACK_DAYS = 90
API_LIMIT = 1500

# داده تا یک روز قبل از زمان اجرای بک‌تست
# این کار احتمال دریافت کندل ناقص انتهایی را کاهش می‌دهد.
END_DELAY_DAYS = 1

FIB_ENTRY = 0.786

INITIAL_EQUITY = 200.0

# Session definitions use each market's LOCAL time.
SESSIONS = {
    "TOKYO": {
        "timezone": "Asia/Tokyo",
        "start": "09:00",
        "end": "18:00",
    },
    "LONDON": {
        "timezone": "Europe/London",
        "start": "08:00",
        "end": "17:00",
    },
    "NEW_YORK": {
        "timezone": "America/New_York",
        "start": "08:00",
        "end": "17:00",
    },
}

OUTPUT_DIR = Path("results")
DATA_DIR = Path("data")

OUTPUT_DIR.mkdir(exist_ok=True)
DATA_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)


# ============================================================
# TIME HELPERS
# ============================================================

UTC = timezone.utc


def now_utc():
    return datetime.now(UTC)


def to_ms(dt):
    return int(dt.timestamp() * 1000)


def from_ms(timestamp):
    return datetime.fromtimestamp(timestamp / 1000, UTC)


def floor_interval(dt):
    timestamp = to_ms(dt)
    timestamp = (timestamp // INTERVAL_MS) * INTERVAL_MS
    return from_ms(timestamp)


def parse_local_time(value):
    hour, minute = map(int, value.split(":"))
    return hour, minute


def session_datetimes(session_name, session_date):
    """
    Return session start/end in UTC.

    Session hours are interpreted in their own local timezone.
    ZoneInfo handles DST transitions automatically.
    """
    config = SESSIONS[session_name]
    tz = ZoneInfo(config["timezone"])

    sh, sm = parse_local_time(config["start"])
    eh, em = parse_local_time(config["end"])

    start_local = datetime(
        session_date.year,
        session_date.month,
        session_date.day,
        sh,
        sm,
        tzinfo=tz,
    )

    end_local = datetime(
        session_date.year,
        session_date.month,
        session_date.day,
        eh,
        em,
        tzinfo=tz,
    )

    return (
        start_local.astimezone(UTC),
        end_local.astimezone(UTC),
    )


def utc_dates_between(start_dt, end_dt):
    first = start_dt.date() - timedelta(days=2)
    last = end_dt.date() + timedelta(days=2)

    current = first
    while current <= last:
        yield current
        current += timedelta(days=1)


# ============================================================
# XT API
# ============================================================

def parse_candle_timestamp(value):
    value = int(value)

    # XT normally returns milliseconds.
    # This also tolerates seconds if the format changes.
    if value < 10_000_000_000:
        value *= 1000

    return value


def parse_api_response(payload):
    if not isinstance(payload, dict):
        raise RuntimeError("Unexpected XT API response.")

    result = payload.get("result")

    if result is None:
        error = payload.get("error", {})
        raise RuntimeError(
            f"XT API returned no result: {error} | {payload}"
        )

    if isinstance(result, dict):
        for key in ("items", "list", "data"):
            if isinstance(result.get(key), list):
                result = result[key]
                break

    if not isinstance(result, list):
        raise RuntimeError(
            f"Unexpected candle result format: {type(result)}"
        )

    candles = []

    for item in result:
        try:
            timestamp = parse_candle_timestamp(item["t"])

            candle = {
                "timestamp": timestamp,
                "time": from_ms(timestamp).isoformat(),
                "open": float(item["o"]),
                "high": float(item["h"]),
                "low": float(item["l"]),
                "close": float(item["c"]),
                "volume": float(item.get("a", 0) or 0),
                "turnover": float(item.get("v", 0) or 0),
            }

            candles.append(candle)

        except (KeyError, TypeError, ValueError):
            continue

    return candles


def fetch_candles(symbol, start_dt, end_dt):
    """
    Download candles using XT startTime/endTime pagination.
    """
    session = requests.Session()
    session.headers.update({
        "Content-Type": "application/x-www-form-urlencoded",
        "User-Agent": "XT-Session-Fibonacci-Backtester/1.0",
    })

    start_ms = to_ms(start_dt)
    end_ms = to_ms(end_dt)

    cursor = start_ms
    all_candles = {}
    page_number = 0

    while cursor < end_ms:
        page_number += 1

        params = {
            "symbol": symbol,
            "interval": INTERVAL,
            "startTime": cursor,
            "endTime": end_ms,
            "limit": API_LIMIT,
        }

        response = None

        for attempt in range(5):
            try:
                response = session.get(
                    BASE_URL + KLINE_ENDPOINT,
                    params=params,
                    timeout=30,
                )

                if response.status_code == 429:
                    wait = min(2 ** attempt, 30)
                    logging.warning(
                        "%s rate limited. Waiting %s seconds.",
                        symbol,
                        wait,
                    )
                    time.sleep(wait)
                    continue

                response.raise_for_status()
                break

            except requests.RequestException as exc:
                if attempt == 4:
                    raise RuntimeError(
                        f"XT request failed for {symbol}: {exc}"
                    )

                time.sleep(2 ** attempt)

        if response is None or response.status_code != 200:
            raise RuntimeError(
                f"XT request failed. Status: "
                f"{response.status_code if response else 'No response'}"
            )

        payload = response.json()
        candles = parse_api_response(payload)

        if not candles:
            logging.info(
                "%s: no more candles at %s",
                symbol,
                from_ms(cursor),
            )
            break

        candles.sort(key=lambda x: x["timestamp"])

        for candle in candles:
            ts = candle["timestamp"]

            if start_ms <= ts < end_ms:
                all_candles[ts] = candle

        latest_timestamp = candles[-1]["timestamp"]

        next_cursor = latest_timestamp + INTERVAL_MS

        if next_cursor <= cursor:
            logging.warning(
                "%s: pagination stopped because cursor did not advance.",
                symbol,
            )
            break

        cursor = next_cursor

        logging.info(
            "%s | Page %s | Received %s | Total %s",
            symbol,
            page_number,
            len(candles),
            len(all_candles),
        )

        if len(candles) < API_LIMIT:
            break

        time.sleep(0.15)

    session.close()

    output = sorted(
        all_candles.values(),
        key=lambda x: x["timestamp"],
    )

    return output


# ============================================================
# DATA VALIDATION
# ============================================================

def validate_candles(candles):
    if not candles:
        return [], []

    candles = sorted(
        candles,
        key=lambda x: x["timestamp"],
    )

    clean = []
    seen = set()

    for candle in candles:
        ts = candle["timestamp"]

        if ts in seen:
            continue

        seen.add(ts)

        if (
            candle["high"] < candle["low"]
            or candle["open"] <= 0
            or candle["close"] <= 0
        ):
            continue

        clean.append(candle)

    gaps = []

    for i in range(1, len(clean)):
        difference = (
            clean[i]["timestamp"] -
            clean[i - 1]["timestamp"]
        )

        if difference != INTERVAL_MS:
            gaps.append({
                "from": from_ms(clean[i - 1]["timestamp"]).isoformat(),
                "to": from_ms(clean[i]["timestamp"]).isoformat(),
                "missing_intervals": max(
                    0,
                    difference // INTERVAL_MS - 1,
                ),
            })

    return clean, gaps


def save_candles(symbol, candles):
    path = DATA_DIR / f"{symbol}_{INTERVAL}.csv"

    if not candles:
        return

    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(candles[0].keys()),
        )

        writer.writeheader()
        writer.writerows(candles)

    logging.info("Saved candles: %s", path)


# ============================================================
# SESSION CALCULATION
# ============================================================

def get_session_candles(
    candles,
    start_dt,
    end_dt,
    candle_index,
):
    """
    Session includes candles with:
        candle open time >= session start
        candle open time < session end

    A complete session must have every expected 15m candle.
    """
    start_ms = to_ms(start_dt)
    end_ms = to_ms(end_dt)

    expected_count = (
        end_ms - start_ms
    ) // INTERVAL_MS

    selected = []

    for timestamp in range(
        start_ms,
        end_ms,
        INTERVAL_MS,
    ):
        index = candle_index.get(timestamp)

        if index is None:
            return None, expected_count

        selected.append(candles[index])

    if len(selected) != expected_count:
        return None, expected_count

    return selected, expected_count


def calculate_session_range(session_candles):
    first = session_candles[0]
    last = session_candles[-1]

    high = max(c["high"] for c in session_candles)
    low = min(c["low"] for c in session_candles)

    session_open = first["open"]
    session_close = last["close"]

    if session_close > session_open:
        direction = "LONG"

        # Bullish:
        # Fib 0 = High
        # Fib 1 = Low
        fib_zero = high
        fib_one = low

        entry = fib_zero - (
            (fib_zero - fib_one) * FIB_ENTRY
        )

        stop_loss = fib_one
        take_profit = fib_zero

    elif session_close < session_open:
        direction = "SHORT"

        # Bearish:
        # Fib 0 = Low
        # Fib 1 = High
        fib_zero = low
        fib_one = high

        entry = fib_zero + (
            (fib_one - fib_zero) * FIB_ENTRY
        )

        stop_loss = fib_one
        take_profit = fib_zero

    else:
        direction = "DOJI"
        fib_zero = None
        fib_one = None
        entry = None
        stop_loss = None
        take_profit = None

    return {
        "direction": direction,
        "open": session_open,
        "close": session_close,
        "high": high,
        "low": low,
        "range": high - low,
        "fib_zero": fib_zero,
        "fib_one": fib_one,
        "entry": entry,
        "stop_loss": stop_loss,
        "take_profit": take_profit,
    }


# ============================================================
# ORDER SIMULATION
# ============================================================

def candle_touches_entry(candle, direction, entry):
    return (
        candle["low"] <= entry <= candle["high"]
    )


def simulate_order(
    candles,
    session_end,
    expiry,
    direction,
    entry,
    stop_loss,
    take_profit,
):
    """
    Order becomes active at session_end.
    It expires at 00:00 UTC of the activation date's next day.

    Entry and exit are simulated on 15m OHLC candles.

    Conservative rule:
    If SL and TP are both touched in one candle,
    SL is assumed to have happened first.
    """

    activation_ms = to_ms(session_end)
    expiry_ms = to_ms(expiry)

    entered = False
    entry_time = None
    exit_time = None
    exit_price = None
    exit_reason = None

    for candle in candles:
        ts = candle["timestamp"]

        if ts < activation_ms:
            continue

        if ts >= expiry_ms:
            break

        # Waiting for the limit entry
        if not entered:
            if not candle_touches_entry(
                candle,
                direction,
                entry,
            ):
                continue

            entered = True
            entry_time = from_ms(ts).isoformat()

            # Conservative same-candle handling:
            # if both SL and TP are touched, SL wins.
            if direction == "LONG":
                sl_hit = candle["low"] <= stop_loss
                tp_hit = candle["high"] >= take_profit
            else:
                sl_hit = candle["high"] >= stop_loss
                tp_hit = candle["low"] <= take_profit

            if sl_hit:
                exit_price = stop_loss
                exit_reason = "SL"
                exit_time = from_ms(ts).isoformat()
                break

            if tp_hit:
                exit_price = take_profit
                exit_reason = "TP"
                exit_time = from_ms(ts).isoformat()
                break

            continue

        # Position is already open
        if direction == "LONG":
            sl_hit = candle["low"] <= stop_loss
            tp_hit = candle["high"] >= take_profit
        else:
            sl_hit = candle["high"] >= stop_loss
            tp_hit = candle["low"] <= take_profit

        if sl_hit:
            exit_price = stop_loss
            exit_reason = "SL"
            exit_time = from_ms(ts).isoformat()
            break

        if tp_hit:
            exit_price = take_profit
            exit_reason = "TP"
            exit_time = from_ms(ts).isoformat()
            break

    if not entered:
        return {
            "status": "NOT_FILLED",
            "entry_time": "",
            "exit_time": "",
            "exit_price": None,
            "exit_reason": "NOT_FILLED",
            "pnl_percent": 0.0,
        }

    if exit_reason is None:
        return {
            "status": "OPEN_AT_EXPIRY",
            "entry_time": entry_time,
            "exit_time": "",
            "exit_price": None,
            "exit_reason": "EXPIRED",
            "pnl_percent": 0.0,
        }

    if direction == "LONG":
        pnl_percent = (
            (exit_price - entry) / entry
        ) * 100
    else:
        pnl_percent = (
            (entry - exit_price) / entry
        ) * 100

    return {
        "status": "CLOSED",
        "entry_time": entry_time,
        "exit_time": exit_time,
        "exit_price": exit_price,
        "exit_reason": exit_reason,
        "pnl_percent": pnl_percent,
    }


# ============================================================
# BACKTEST ENGINE
# ============================================================

def run_backtest(symbol, candles, data_start, data_end):
    candle_index = {
        candle["timestamp"]: index
        for index, candle in enumerate(candles)
    }

    session_results = []
    trades = []
    skipped_sessions = []

    for session_name in SESSIONS:
        logging.info(
            "%s | Processing %s",
            symbol,
            session_name,
        )

        for session_date in utc_dates_between(
            data_start,
            data_end,
        ):
            session_start, session_end = session_datetimes(
                session_name,
                session_date,
            )

            # Ignore sessions outside the downloaded period.
            if session_start < data_start:
                continue

            if session_end > data_end:
                continue

            session_candles, expected_count = get_session_candles(
                candles,
                session_start,
                session_end,
                candle_index,
            )

            if session_candles is None:
                skipped_sessions.append({
                    "symbol": symbol,
                    "session": session_name,
                    "session_date": session_date.isoformat(),
                    "start_utc": session_start.isoformat(),
                    "end_utc": session_end.isoformat(),
                    "expected_candles": expected_count,
                    "reason": "INCOMPLETE_SESSION_DATA",
                })
                continue

            calculation = calculate_session_range(
                session_candles
            )

            session_row = {
                "symbol": symbol,
                "session": session_name,
                "session_date": session_date.isoformat(),
                "start_utc": session_start.isoformat(),
                "end_utc": session_end.isoformat(),
                "timezone": SESSIONS[session_name]["timezone"],
                "candles": len(session_candles),
                **calculation,
            }

            session_results.append(session_row)

            if calculation["direction"] == "DOJI":
                skipped_sessions.append({
                    "symbol": symbol,
                    "session": session_name,
                    "session_date": session_date.isoformat(),
                    "start_utc": session_start.isoformat(),
                    "end_utc": session_end.isoformat(),
                    "expected_candles": expected_count,
                    "reason": "DOJI_SESSION",
                })
                continue

            # Order expiry:
            # Midnight UTC after the UTC date of activation.
            activation_date = session_end.date()

            expiry = datetime.combine(
                activation_date + timedelta(days=1),
                datetime.min.time(),
                tzinfo=UTC,
            )

            simulation = simulate_order(
                candles=candles,
                session_end=session_end,
                expiry=expiry,
                direction=calculation["direction"],
                entry=calculation["entry"],
                stop_loss=calculation["stop_loss"],
                take_profit=calculation["take_profit"],
            )

            trade = {
                "symbol": symbol,
                "session": session_name,
                "session_date": session_date.isoformat(),
                "session_start_utc": session_start.isoformat(),
                "session_end_utc": session_end.isoformat(),
                "order_expiry_utc": expiry.isoformat(),
                "direction": calculation["direction"],
                "session_open": calculation["open"],
                "session_close": calculation["close"],
                "session_high": calculation["high"],
                "session_low": calculation["low"],
                "fib_entry_level": FIB_ENTRY,
                "entry": calculation["entry"],
                "stop_loss": calculation["stop_loss"],
                "take_profit": calculation["take_profit"],
                **simulation,
            }

            trades.append(trade)

    return session_results, trades, skipped_sessions


# ============================================================
# REPORTS
# ============================================================

def write_csv(path, rows):
    if not rows:
        logging.warning("No data to write: %s", path)
        return

    fieldnames = []

    for row in rows:
        for key in row.keys():
            if key not in fieldnames:
                fieldnames.append(key)

    with path.open("w", newline="", encoding="utf-8-sig") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames,
            extrasaction="ignore",
        )
        writer.writeheader()
        writer.writerows(rows)

    logging.info("Created: %s", path)


def calculate_summary(trades):
    summaries = []

    grouped = {}

    for trade in trades:
        key = (trade["symbol"], trade["session"])
        grouped.setdefault(key, []).append(trade)

    for (symbol, session_name), items in grouped.items():
        filled = [
            t for t in items
            if t["status"] in ("CLOSED", "OPEN_AT_EXPIRY")
        ]

        closed = [
            t for t in items
            if t["status"] == "CLOSED"
        ]

        wins = [
            t for t in closed
            if t["exit_reason"] == "TP"
        ]

        losses = [
            t for t in closed
            if t["exit_reason"] == "SL"
        ]

        not_filled = [
            t for t in items
            if t["status"] == "NOT_FILLED"
        ]

        total_pnl = sum(
            t["pnl_percent"] for t in closed
        )

        summaries.append({
            "symbol": symbol,
            "session": session_name,
            "total_orders": len(items),
            "filled_orders": len(filled),
            "closed_trades": len(closed),
            "wins": len(wins),
            "losses": len(losses),
            "not_filled": len(not_filled),
            "win_rate_percent": (
                len(wins) / len(closed) * 100
                if closed else 0
            ),
            "sum_trade_pnl_percent": total_pnl,
            "average_trade_pnl_percent": (
                total_pnl / len(closed)
                if closed else 0
            ),
        })

    return summaries


def save_summary_json(
    trades,
    sessions,
    skipped,
    data_start,
    data_end,
):
    closed = [
        t for t in trades
        if t["status"] == "CLOSED"
    ]

    wins = [
        t for t in closed
        if t["exit_reason"] == "TP"
    ]

    losses = [
        t for t in closed
        if t["exit_reason"] == "SL"
    ]

    report = {
        "strategy": "Independent Session Fibonacci 0.786",
        "symbols": SYMBOLS,
        "interval": INTERVAL,
        "lookback_days": LOOKBACK_DAYS,
        "data_start_utc": data_start.isoformat(),
        "data_end_utc_exclusive": data_end.isoformat(),
        "sessions": SESSIONS,
        "fib_entry": FIB_ENTRY,
        "initial_equity": INITIAL_EQUITY,
        "total_sessions": len(sessions),
        "skipped_sessions": len(skipped),
        "total_orders": len(trades),
        "closed_trades": len(closed),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate_percent": (
            len(wins) / len(closed) * 100
            if closed else 0
        ),
        "total_trade_pnl_percent": sum(
            t["pnl_percent"] for t in closed
        ),
    }

    path = OUTPUT_DIR / "summary.json"

    with path.open("w", encoding="utf-8") as file:
        json.dump(
            report,
            file,
            indent=2,
            ensure_ascii=False,
        )

    logging.info("Created: %s", path)


# ============================================================
# MAIN
# ============================================================

def main():
    end_dt = floor_interval(
        now_utc() - timedelta(days=END_DELAY_DAYS)
    )

    start_dt = end_dt - timedelta(days=LOOKBACK_DAYS)

    logging.info("=" * 60)
    logging.info("XT INDEPENDENT SESSION FIBONACCI BACKTEST")
    logging.info("Symbols: %s", SYMBOLS)
    logging.info("Interval: %s", INTERVAL)
    logging.info("Start UTC: %s", start_dt.isoformat())
    logging.info("End UTC exclusive: %s", end_dt.isoformat())
    logging.info("Fib entry: %s", FIB_ENTRY)
    logging.info("=" * 60)

    all_sessions = []
    all_trades = []
    all_skipped = []

    for symbol in SYMBOLS:
        logging.info("Downloading %s", symbol)

        candles = fetch_candles(
            symbol,
            start_dt,
            end_dt,
        )

        candles, gaps = validate_candles(candles)

        logging.info(
            "%s: downloaded %s candles, found %s gaps",
            symbol,
            len(candles),
            len(gaps),
        )

        save_candles(symbol, candles)

        write_csv(
            OUTPUT_DIR / f"{symbol}_data_gaps.csv",
            gaps,
        )

        if not candles:
            logging.error("No candles downloaded for %s", symbol)
            continue

        sessions, trades, skipped = run_backtest(
            symbol,
            candles,
            start_dt,
            end_dt,
        )

        all_sessions.extend(sessions)
        all_trades.extend(trades)
        all_skipped.extend(skipped)

        write_csv(
            OUTPUT_DIR / f"{symbol}_sessions.csv",
            sessions,
        )

        write_csv(
            OUTPUT_DIR / f"{symbol}_trades.csv",
            trades,
        )

        write_csv(
            OUTPUT_DIR / f"{symbol}_skipped_sessions.csv",
            skipped,
        )

    write_csv(
        OUTPUT_DIR / "all_sessions.csv",
        all_sessions,
    )

    write_csv(
        OUTPUT_DIR / "all_trades.csv",
        all_trades,
    )

    write_csv(
        OUTPUT_DIR / "all_skipped_sessions.csv",
        all_skipped,
    )

    summary = calculate_summary(all_trades)

    write_csv(
        OUTPUT_DIR / "session_summary.csv",
        summary,
    )

    save_summary_json(
        all_trades,
        all_sessions,
        all_skipped,
        start_dt,
        end_dt,
    )

    logging.info("=" * 60)
    logging.info("BACKTEST COMPLETED")
    logging.info("Sessions: %s", len(all_sessions))
    logging.info("Orders: %s", len(all_trades))
    logging.info("Skipped: %s", len(all_skipped))
    logging.info("Output directory: %s", OUTPUT_DIR.resolve())
    logging.info("=" * 60)


if __name__ == "__main__":
    main()
