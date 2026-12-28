#!/usr/bin/env python3
"""Angel One SmartAPI historical candles, downloaded through history_common.

Only the Angel-specific parts live here: login, the instrument master, one getCandleData request and
how its errors map onto the common ones. The login reuses angel_recorder (SmartConnect plus TOTP, SDK
logs kept away from files) and recorder_common.login (two attempts at most, a refused PIN or TOTP
stops the run, secrets are redacted from errors).

Credentials come from .env: ANGEL_API_KEY, ANGEL_CLIENT_CODE, ANGEL_PIN and ANGEL_TOTP_SECRET. Another
account can use another prefix, given before the command: `angelone_history.py --env-prefix SQ4 run ...`
reads SQ4_API_KEY, SQ4_CLIENT_CODE, SQ4_PIN and SQ4_TOTP_SECRET.

getCandleData has no open-interest column, so Angel One futures and options are stored with OI 0; use
the Upstox module where OI matters.

Data: history/angelone/angelone_history.db (and history/angelone/parquet after `export`).

Examples:
  python3 angelone_history.py run --groups equity --index "NIFTY 200"     # Nifty 200 + index, 1-minute
  python3 angelone_history.py run --symbols RELIANCE TCS --timeframe 1d
  python3 angelone_history.py search "nifty 2"
  python3 angelone_history.py stats
  python3 angelone_history.py export --timeframe 1m
Stopping (Ctrl+C, SIGTERM, a crash) is safe: the same command resumes where it stopped.
"""

from __future__ import annotations

import datetime as dt
import math
import os
import sys

from SmartApi import smartExceptions

import history_common as hc
from angel_recorder import _fetch_scrips, _login_once
from recorder_common import LoginRejected, login, read_credentials

# --- API Settings ---

# Canonical timeframe -> SmartAPI interval name.
INTERVALS = {
    "1m": "ONE_MINUTE",
    "3m": "THREE_MINUTE",
    "5m": "FIVE_MINUTE",
    "10m": "TEN_MINUTE",
    "15m": "FIFTEEN_MINUTE",
    "30m": "THIRTY_MINUTE",
    "1h": "ONE_HOUR",
    "1d": "ONE_DAY",
}
# Days one getCandleData request may cover, per interval (SmartAPI limits).
CHUNKS = {
    "1m": ("days", 30),
    "3m": ("days", 90),
    "5m": ("days", 90),
    "10m": ("days", 90),
    "15m": ("days", 180),
    "30m": ("days", 180),
    "1h": ("days", 365),
    "1d": ("days", 2000),
}
# getCandleData allows 3/s, 180/min and 5000/h; the defaults stay below that, because Angel also
# answers "Access denied because of exceeding access rate" at times well under the published caps.
# Change them in .env: ANGELONE_HISTORY_RATE_LIMIT=1:2,60:150,3600:4500 (and _MIN_GAP_SEC).
RATE_LIMIT = hc.RateLimit(windows=((1.0, 2), (60.0, 150), (3600.0, 4500)))
# The `index` group: Angel symbols of the indices the Upstox downloader also fetches.
DEFAULT_INDICES = (
    "NIFTY 50",
    "NIFTY BANK",
    "NIFTY FIN SERVICE",
    "NIFTY MID SELECT",
    "NIFTY NEXT 50",
    "NIFTY 100",
    "NIFTY 200",
    "NIFTY 500",
    "INDIA VIX",
    "SENSEX",
)

# The scrip master lists exchange test instruments (11NSETEST, 011NSETEST FUT ...); they are left out.
TEST_TAGS = ("NSETEST", "BSETEST")
# Error codes in a status=false answer.
# Invalid or expired login.
SESSION_CODES = {"AG8001", "AG8002", "AG8003", "AB8050", "AB8051", "AB1010", "AB1011"}
TEMPORARY_CODES = {"AB1004", "AB2000", "AB2001"}  # "something went wrong", unspecified or internal error
# Session wording without a code. Whole phrases only: "Invalid symboltoken" is a bad request, not a login.
SESSION_WORDS = (
    "invalid token",
    "token expired",
    "token is expired",
    "session expired",
    "not logged in",
    "login again",
)


def classify(message: str, code: str = "") -> Exception:
    """The common error for an Angel answer or SDK exception text."""
    text = f"{code} {message}".strip()
    low = text.lower()
    # Only the rate-limit wording: "Access denied: Invalid IP" is permanent and must not be retried.
    if "exceeding access rate" in low or "too many requests" in low:
        return hc.RateLimited(text)
    if code in SESSION_CODES or any(words in low for words in SESSION_WORDS):
        return hc.SessionExpired(text)
    if code in TEMPORARY_CODES or "try after" in low or "try again" in low:
        return hc.TemporaryError(text)
    # Anything else is a rejection of this request. The chunk is skipped and asked again next run.
    return hc.PermanentError(text)


def candle_seconds(text) -> int | None:
    """Unix seconds of an Angel candle time such as 2024-01-01T09:15:00+05:30; None if unreadable."""
    try:
        moment = dt.datetime.fromisoformat(str(text))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=hc.IST)
    return int(moment.timestamp())


def scrip_expiry(text) -> str:
    """ISO date of a scrip-master expiry such as 30SEP2025; "" when absent or unreadable."""
    try:
        return dt.datetime.strptime(str(text), "%d%b%Y").date().isoformat()
    except ValueError:
        return ""


def number(text, cast=float):
    """A finite number from scrip-master text, as `cast`; None for blanks, NaN or infinity."""
    try:
        value = float(text)
        return cast(value) if math.isfinite(value) else None
    except (TypeError, ValueError, OverflowError):
        return None


# --- Broker ---


class AngelOneHistory(hc.HistoryBroker):
    name = "angelone"
    label = "Angel One"
    rate_limit = RATE_LIMIT
    chunks = CHUNKS
    earliest = {"*": dt.date(2000, 1, 1)}
    default_indices = DEFAULT_INDICES
    derivative_exchanges = ("NFO",)

    def __init__(self, options=None) -> None:
        super().__init__(options)
        self.client = None
        self.prefix = (getattr(self.options, "env_prefix", None) or "").strip().upper().rstrip("_") or "ANGEL"

    @classmethod
    def add_arguments(cls, parser) -> None:
        parser.add_argument(
            "--env-prefix",
            default=os.getenv("ANGELONE_HISTORY_ENV_PREFIX", "ANGEL"),
            help="prefix of the four .env keys (default ANGEL: ANGEL_API_KEY ...)",
        )

    def service_arguments(self) -> list[str]:
        return ["--env-prefix", self.prefix]

    def login(self) -> None:
        keys = [f"{self.prefix}_{k}" for k in ("API_KEY", "CLIENT_CODE", "PIN", "TOTP_SECRET")]
        try:
            env = read_credentials(keys)
        except ValueError as exc:
            raise hc.LoginRefused(str(exc)) from exc
        # angel_recorder._login_once reads the ANGEL_* names; the values come from the chosen prefix.
        names = ("ANGEL_API_KEY", "ANGEL_CLIENT_CODE", "ANGEL_PIN", "ANGEL_TOTP_SECRET")
        creds = dict(zip(names, env.values()))
        try:
            self.client = login("Angel One", creds, lambda: _login_once(creds))
        except LoginRejected as exc:
            raise hc.LoginRefused(str(exc)) from exc
        hc.log(f"[login] Angel One logged in ({self.prefix}_* credentials)")

    def instrument_master(self) -> list[hc.Instrument]:
        """NSE and BSE equities and indices, and NFO futures and options, from the public scrip master."""
        items = []
        for r in _fetch_scrips():
            exchange, token, symbol = r.get("exch_seg"), str(r.get("token") or ""), r.get("symbol") or ""
            name, kind = r.get("name") or "", r.get("instrumenttype") or ""
            if not token or any(tag in f"{symbol} {name}".upper() for tag in TEST_TAGS):
                continue  # exchange test contracts such as 011NSETEST (expiry 2036): never traded
            if kind == "AMXIDX" and exchange in ("NSE", "BSE"):
                items.append(hc.Instrument(exchange, symbol.upper(), "INDEX", token, name))
            elif exchange == "NSE" and name and symbol == f"{name}-EQ":  # the EQ series, as the recorder uses
                items.append(hc.Instrument("NSE", name.upper(), "EQ", token, symbol))
            elif exchange == "BSE" and not kind and symbol:
                items.append(hc.Instrument("BSE", symbol.upper(), "EQ", token, name))
            elif exchange == "NFO" and kind in ("FUTSTK", "FUTIDX", "OPTSTK", "OPTIDX"):
                expiry = scrip_expiry(r.get("expiry"))
                option = symbol[-2:] if kind.startswith("OPT") else ""
                if not expiry or (kind.startswith("OPT") and option not in ("CE", "PE")):
                    continue
                strike = number(r.get("strike"))
                items.append(
                    hc.Instrument(
                        "NFO",
                        symbol.upper(),
                        option or "FUT",
                        token,
                        name,
                        expiry=expiry,
                        underlying=name.upper(),
                        strike=strike / 100 if option and strike is not None else None,  # paise
                        lot_size=number(r.get("lotsize"), int),
                    )
                )
        return items

    def fetch(self, instrument, timeframe, start, end):
        params = {
            "exchange": instrument.exchange,
            "symboltoken": instrument.token,
            "interval": INTERVALS[timeframe],
            "fromdate": f"{start:%Y-%m-%d} 00:00",
            "todate": f"{end:%Y-%m-%d} 23:59",
        }
        try:
            answer = self.client.getCandleData(params)
        except smartExceptions.TokenException as exc:
            raise hc.SessionExpired(str(exc)) from exc
        except smartExceptions.SmartAPIException as exc:
            # An SDK exception is a transport problem (HTML error page, unreadable JSON), so the
            # request is never treated as rejected for good.
            error = classify(str(exc))
            if isinstance(error, hc.PermanentError):
                error = hc.TemporaryError(str(exc))
            raise error from exc
        if not isinstance(answer, dict):
            raise hc.TemporaryError(f"unexpected answer type {type(answer).__name__}")
        if not answer.get("status"):
            message = str(answer.get("message") or "")
            if "no data" in message.lower():
                return []
            raise classify(message, str(answer.get("errorcode") or ""))
        rows = answer.get("data") or []
        if not isinstance(rows, list):
            raise hc.TemporaryError("candle data is not a list")
        candles = []
        for row in rows:
            if isinstance(row, (list, tuple)) and len(row) >= 6:
                candles.append((candle_seconds(row[0]), *row[1:6]))
            else:
                candles.append((None,) * 6)  # counted as rejected by the store
        return candles


BROKER = AngelOneHistory


def main(argv: list[str] | None = None) -> int:
    return hc.main(BROKER, argv)


if __name__ == "__main__":
    sys.exit(main())
