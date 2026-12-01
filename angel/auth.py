import logging
import os
import time

import logzero
import pyotp
from dotenv import load_dotenv
from SmartApi import SmartConnect

logzero.loglevel(logging.WARNING)  # SDK prints INFO noise (pings, pool) to the console

KEYS = ("ANGEL_API_KEY", "ANGEL_CLIENT_CODE", "ANGEL_PIN", "ANGEL_TOTP_SECRET")
MAX_ATTEMPTS = 2  # repeated bad PINs can lock the Angel One account


def _load_env():
    load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
    env = {k: (os.getenv(k) or "").strip() for k in KEYS}
    missing = [k for k, v in env.items() if not v]
    if missing:
        raise ValueError(f"Missing/empty in angel/.env: {', '.join(missing)}")
    return env


def generate_safe_totp(secret):
    rem = 30 - (int(time.time()) % 30)
    if rem < 4:  # wait for fresh 30s slot so code never expires in transit
        time.sleep(rem + 1)
    return pyotp.TOTP(secret).now()


def get_authenticated_client():
    env = _load_env()
    last_err = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            client = SmartConnect(api_key=env["ANGEL_API_KEY"])
            resp = client.generateSession(env["ANGEL_CLIENT_CODE"], env["ANGEL_PIN"],
                                          generate_safe_totp(env["ANGEL_TOTP_SECRET"]))
            data = resp.get("data") if isinstance(resp, dict) else None
            if not (isinstance(resp, dict) and resp.get("status") and isinstance(data, dict) and data.get("jwtToken")):
                err = (resp.get("message"), resp.get("errorcode")) if isinstance(resp, dict) else resp
                raise RuntimeError(f"generateSession failed: {err}")  # never print the token payload
            if not client.getfeedToken():
                raise RuntimeError("generateSession returned no feed token")
            return client
        except Exception as e:
            last_err = e
            print(f"[AUTH] Attempt {attempt}/{MAX_ATTEMPTS} failed: {e}")
            if attempt < MAX_ATTEMPTS:
                time.sleep(2)
    raise RuntimeError(f"Angel One login failed after {MAX_ATTEMPTS} attempts: {last_err}")


if __name__ == "__main__":
    get_authenticated_client()
    print("Angel One login successful")
