
import csv
import json
import time
import logging
from pathlib import Path
from datetime import datetime, timedelta, timezone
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
END_DELAY_DAYS = 1

# هر درخواست 1000 کندل؛ کمتر از سقف 1500 کندلی XT
CHUNK_CANDLES = 1000
API_LIMIT = 1000

FIB_ENTRY = 0.786

INITIAL_EQUITY = 200.0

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

UTC = timezone.utc

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)


# ============================================================
# TIME FUNCTIONS
# ============================================================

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


def parse_hhmm(value):
    hour, minute = map(int, value.split(":"))
    return hour, minute


def session_datetimes(session_name, session_date):
    """
    Convert each session's local start/end to UTC.
    DST is handled by ZoneInfo.
    """
    config = SESSIONS[session_name]
    tz = ZoneInfo(config["timezone"])

    sh, sm = parse_hhmm(config["start"])
    eh, em = parse_hhmm(config["end"])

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
    current = start_dt.date() - timedelta(days=2)
    last = end_dt.date() + timedelta(days=2)

    while current <= last:
        yield current
        current += timedelta(days=1)


# ============================================================
# XT API RESPONSE PARSER
# ============================================================

def normalize_timestamp(value):
    timestamp = int(value)

    # Seconds -> milliseconds if needed
    if timestamp < 10_000_000_000:
        timestamp *= 1000

    return timestamp


def parse_api_response(payload):
    if not isinstance(payload, dict):
        raise RuntimeError("XT returned an invalid response.")

    error = payload.get("error")

    if isinstance(error, dict):
        error_code = error.get("code")
        error_message = error.get("msg")

        if error_code or error_message:
            if str(error_code).strip() or str(error_message).strip():
                raise RuntimeError(
                    f"XT API error: {error_code} | {error_message}"
                )

    result = payload.get("result")

    if isinstance(result, dict):
        for key in ("items", "list", "data"):
            if isinstance(result.get(key), list):
                result = result[key]
                break

    if not isinstance(result, list):
        raise RuntimeError(
            f"Unexpected XT result format: {type(result)}"
        )

    candles = []

    for item in result:
        try:
            timestamp = normalize_timestamp(item["t"])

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


# ============================================================
# CHUNKED DOWNLOAD
# ============================================================

def request_one_chunk(session, symbol, start_ms, end_ms):
    """
    Fetch one fixed time window.

    end_ms is exclusive in our local filtering.
    """

    params = {
        "symbol": symbol,
        "interval": INTERVAL,
        "startTime": start_ms,
        "endTime": end_ms - 1,
        "limit": API_LIMIT,
    }

    last_error = None

    for attempt in range(5):
        try:
            response = session.get(
                BASE_URL + KLINE_ENDPOINT,
                params=params,
                timeout=40,
            )

            if response.status_code == 429:
                wait = min(2 ** (attempt + 1), 30)
                logging.warning(
                    "%s rate limited; waiting %s seconds",
                    symbol,
                    wait,
                )
                time.sleep(wait)
                continue

            response.raise_for_status()

            payload = response.json()
            candles = parse_api_response(payload)

            # Keep only candles belonging to this exact chunk.
            candles = [
                candle for candle in candles
                if start_ms <= candle["timestamp"] < end_ms
            ]

            return candles

        except Exception as exc:
            last_error = exc

            if attempt < 4:
                wait = min(2 ** attempt, 20)

                logging.warning(
                    "%s request failed, attempt %s/5: %s",
                    symbol,
                    attempt + 1,
                    exc,
                )

                time.sleep(wait)

    raise RuntimeError(
        f"Failed to download chunk for {symbol}: {last_error}"
    )


def fetch_candles(symbol, start_dt, end_dt):
    """
    Download the entire requested period in fixed-size windows.

    Does NOT stop just because a response contains fewer than
    1500 candles.

    Every time window is requested independently.
    """

    start_ms = to_ms(start_dt)
    end_ms = to_ms(end_dt)

    chunk_size_ms = CHUNK_CANDLES * INTERVAL_MS

    session = requests.Session()

    session.headers.update({
        "Content-Type": "application/x-www-form-urlencoded",
        "User-Agent": "XT-Session-Fibonacci-Backtester/2.0",
    })

    all_candles = {}
    cursor = start_ms
    chunk_number = 0

    total_expected = (
        end_ms - start_ms
    ) // INTERVAL_MS

    logging.info(
        "%s: expected candles = %s",
        symbol,
        total_expected,
    )

    try:
        while cursor < end_ms:
            chunk_number += 1

            chunk_end = min(
                cursor + chunk_size_ms,
                end_ms,
            )

            expected_in_chunk = (
                chunk_end - cursor
            ) // INTERVAL_MS

            logging.info(
                "%s | Chunk %s | %s -> %s | Expected %s",
                symbol,
                chunk_number,
                from_ms(cursor).isoformat(),
                from_ms(chunk_end).isoformat(),
                expected_in_chunk,
            )

            candles = request_one_chunk(
                session,
                symbol,
                cursor,
                chunk_end,
            )

            if not candles:
                raise RuntimeError(
                    f"{symbol}: XT returned ZERO candles for "
                    f"chunk {chunk_number} "
                    f"({from_ms(cursor)} -> {from_ms(chunk_end)}). "
                    "Download stopped to prevent an incomplete backtest."
                )

            for candle in candles:
                all_candles[candle["timestamp"]] = candle

            logging.info(
                "%s | Chunk %s received %s | Total %s / %s",
                symbol,
                chunk_number,
                len(candles),
                len(all_candles),
                total_expected,
            )

            # Move by the fixed requested window,
            # not by the number of candles returned.
            cursor = chunk_end

            time.sleep(0.25)

    finally:
        session.close()

    output = sorted(
        all_candles.values(),
        key=lambda x: x["timestamp"],
    )

    return output


# ============================================================
# DATA QUALITY CHECK
# ============================================================

def validate_candles(candles, start_dt, end_dt):
    start_ms = to_ms(start_dt)
    end_ms = to_ms(end_dt)

    unique = {}

    for candle in candles:
        ts = candle["timestamp"]

        if not (start_ms <= ts < end_ms):
            continue

        if (
            candle["open"] <= 0
            or candle["close"] <= 0
            or candle["high"] < candle["low"]
        ):
            continue

        unique[ts] = candle

    clean = sorted(
        unique.values(),
        key=lambda x: x["timestamp"],
    )

    expected_timestamps = set(
        range(
            start_ms,
            end_ms,
            INTERVAL_MS,
        )
    )

    actual_timestamps = {
        candle["timestamp"] for candle in clean
    }

    missing = sorted(
        expected_timestamps - actual_timestamps
    )

    unexpected = sorted(
        actual_timestamps - expected_timestamps
    )

    gaps = []

    for timestamp in missing:
        gaps.append({
            "missing_time_utc": from_ms(timestamp).isoformat(),
        })

    report = {
        "expected_candles": len(expected_timestamps),
        "received_candles": len(clean),
        "missing_candles": len(missing),
        "unexpected_candles": len(unexpected),
        "first_candle": (
            from_ms(clean[0]["timestamp"]).isoformat()
            if clean else None
        ),
        "last_candle": (
            from_ms(clean[-1]["timestamp"]).isoformat()
            if clean else None
        ),
        "complete": (
            len(missing) == 0
            and len(unexpected) == 0
            and len(clean) == len(expected_timestamps)
        ),
    }

    return clean, gaps, report


def save_candles(symbol, candles):
    path = DATA_DIR / f"{symbol}_{INTERVAL}.csv"

    if not candles:
        return

    with path.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(candles[0].keys()),
        )

        writer.writeheader()
        writer.writerows(candles)

    logging.info("Saved candles: %s", path)


def save_json(path, data):
    with path.open("w", encoding="utf-8") as file:
        json.dump(
            data,
            file,
            indent=2,
            ensure_ascii=False,
        )


# ============================================================
# SESSION CALCULATION
# ============================================================

def get_session_candles(
    candles,
    start_dt,
    end_dt,
    candle_index,
):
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

    session_high = max(
        candle["high"] for candle in session_candles
    )

    session_low = min(
        candle["low"] for candle in session_candles
    )

    session_open = first["open"]
    session_close = last["close"]

    if session_close > session_open:
        direction = "LONG"

        # Bullish:
        # Fib 0 = High
        # Fib 1 = Low
        fib_zero = session_high
        fib_one = session_low

        entry = (
            fib_zero
            - (fib_zero - fib_one) * FIB_ENTRY
        )

        stop_loss = fib_one
        take_profit = fib_zero

    elif session_close < session_open:
        direction = "SHORT"

        # Bearish:
        # Fib 0 = Low
        # Fib 1 = High
        fib_zero = session_low
        fib_one = session_high

        entry = (
            fib_zero
            + (fib_one - fib_zero) * FIB_ENTRY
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
        "high": session_high,
        "low": session_low,
        "range": session_high - session_low,
        "fib_zero": fib_zero,
        "fib_one": fib_one,
        "entry": entry,
        "stop_loss": stop_loss,
        "take_profit": take_profit,
    }


# ============================================================
# ORDER SIMULATION
# ============================================================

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
    The order activates immediately after session_end.

    It remains active until midnight UTC following the
    activation date.

    If entry, SL and TP are all touched in one candle,
    SL is assumed first (conservative assumption).
    """

    activation_ms = to_ms(session_end)
    expiry_ms = to_ms(expiry)

    entered = False

    entry_time = ""
    exit_time = ""
    exit_price = None
    exit_reason = None

    for candle in candles:
        ts = candle["timestamp"]

        if ts < activation_ms:
            continue

        if ts >= expiry_ms:
            break

        if not entered:
            entry_touched = (
                candle["low"] <= entry <= candle["high"]
            )

            if not entry_touched:
                continue

            entered = True
            entry_time = from_ms(ts).isoformat()

        # Whether this is the entry candle or a later candle,
        # evaluate stop/target after the entry condition.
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

            # Exclude sessions outside the downloaded period.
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

            session_results.append({
                "symbol": symbol,
                "session": session_name,
                "session_date": session_date.isoformat(),
                "start_utc": session_start.isoformat(),
                "end_utc": session_end.isoformat(),
                "timezone": SESSIONS[session_name]["timezone"],
                "candles": len(session_candles),
                **calculation,
            })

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

            # Expiry = midnight UTC after activation date.
            expiry = datetime.combine(
                session_end.date() + timedelta(days=1),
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

            trades.append({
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
            })

    return session_results, trades, skipped_sessions


# ============================================================
# REPORTS
# ============================================================

def write_csv(path, rows):
    if not rows:
        logging.warning("No rows to write: %s", path)
        return

    fieldnames = []

    for row in rows:
        for key in row:
            if key not in fieldnames:
                fieldnames.append(key)

    with path.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames,
            extrasaction="ignore",
        )

        writer.writeheader()
        writer.writerows(rows)

    logging.info("Created: %s", path)


def calculate_summary(trades):
    grouped = {}

    for trade in trades:
        key = (
            trade["symbol"],
            trade["session"],
        )

        grouped.setdefault(key, []).append(trade)

    summaries = []

    for (symbol, session_name), items in grouped.items():
        closed = [
            t for t in items
            if t["status"] == "CLOSED"
        ]

        filled = [
            t for t in items
            if t["status"] in (
                "CLOSED",
                "OPEN_AT_EXPIRY",
            )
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


# ============================================================
# MAIN
# ============================================================

def main():
    # Keep a one-day buffer to avoid the latest incomplete candle.
    end_dt = floor_interval(
        now_utc() - timedelta(days=END_DELAY_DAYS)
    )

    start_dt = end_dt - timedelta(days=LOOKBACK_DAYS)

    expected_candles = (
        LOOKBACK_DAYS * 24 * 60
    ) // 15

    logging.info("=" * 65)
    logging.info("XT INDEPENDENT SESSION FIBONACCI BACKTEST")
    logging.info("Symbols: %s", SYMBOLS)
    logging.info("Interval: %s", INTERVAL)
    logging.info("Expected candles per symbol: %s", expected_candles)
    logging.info("Start UTC: %s", start_dt.isoformat())
    logging.info("End UTC exclusive: %s", end_dt.isoformat())
    logging.info("Fib entry: %s", FIB_ENTRY)
    logging.info("=" * 65)

    all_sessions = []
    all_trades = []
    all_skipped = []

    quality_reports = {}

    # --------------------------------------------------------
    # Download and validate ALL symbols before backtesting.
    # If any symbol has incomplete history, stop the run.
    # --------------------------------------------------------

    validated_data = {}

    for symbol in SYMBOLS:
        logging.info("=" * 60)
        logging.info("Downloading %s", symbol)

        raw_candles = fetch_candles(
            symbol,
            start_dt,
            end_dt,
        )

        candles, gaps, quality = validate_candles(
            raw_candles,
            start_dt,
            end_dt,
        )

        quality_reports[symbol] = quality

        save_candles(symbol, candles)

        write_csv(
            OUTPUT_DIR / f"{symbol}_missing_candles.csv",
            gaps,
        )

        save_json(
            OUTPUT_DIR / f"{symbol}_data_quality.json",
            quality,
        )

        logging.info(
            "%s DATA QUALITY: %s",
            symbol,
            json.dumps(quality, ensure_ascii=False),
        )

        if not quality["complete"]:
            raise RuntimeError(
                f"\nDATA INCOMPLETE FOR {symbol}\n"
                f"Expected: {quality['expected_candles']}\n"
                f"Received: {quality['received_candles']}\n"
                f"Missing: {quality['missing_candles']}\n"
                "Backtest was stopped. No incomplete performance "
                "report will be generated."
            )

        validated_data[symbol] = candles

    # --------------------------------------------------------
    # Run backtest only after all data passes validation.
    # --------------------------------------------------------

    for symbol in SYMBOLS:
        candles = validated_data[symbol]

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

    # --------------------------------------------------------
    # Combined reports
    # --------------------------------------------------------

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

    closed = [
        t for t in all_trades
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
        "data_start_utc": start_dt.isoformat(),
        "data_end_utc_exclusive": end_dt.isoformat(),
        "expected_candles_per_symbol": expected_candles,
        "data_quality": quality_reports,
        "sessions": SESSIONS,
        "fib_entry": FIB_ENTRY,
        "initial_equity": INITIAL_EQUITY,
        "total_sessions": len(all_sessions),
        "skipped_sessions": len(all_skipped),
        "total_orders": len(all_trades),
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

    save_json(
        OUTPUT_DIR / "summary.json",
        report,
    )

    logging.info("=" * 65)
    logging.info("BACKTEST COMPLETED SUCCESSFULLY")
    logging.info("Sessions: %s", len(all_sessions))
    logging.info("Orders: %s", len(all_trades))
    logging.info("Closed trades: %s", len(closed))
    logging.info("Wins: %s", len(wins))
    logging.info("Losses: %s", len(losses))
    logging.info("Output: %s", OUTPUT_DIR.resolve())
    logging.info("=" * 65)


if __name__ == "__main__":
    main()
