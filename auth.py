import os
import time

import pyotp
from dotenv import load_dotenv
from neo_api_client import NeoAPI

KEYS = ("KOTAK_CONSUMER_KEY", "KOTAK_MOBILE_NUMBER", "KOTAK_UCC", "KOTAK_MPIN", "KOTAK_TOTP_SECRET")
MAX_ATTEMPTS = 2  # kept low: repeated bad MPINs can lock the account


def _load_env():
    load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
    env = {k: (os.getenv(k) or "").strip() for k in KEYS}
    missing = [k for k, v in env.items() if not v]
    if missing:
        raise ValueError(f"Missing/empty in .env: {', '.join(missing)}")
    if not env["KOTAK_MOBILE_NUMBER"].startswith("+91"):
        raise ValueError("KOTAK_MOBILE_NUMBER must start with +91")
    return env


def generate_safe_totp(secret):
    rem = 30 - (int(time.time()) % 30)
    if rem < 4:  # avoid a code that expires in transit
        time.sleep(rem + 1)
    return pyotp.TOTP(secret).now()


def _ok(resp):
    return isinstance(resp, dict) and isinstance(resp.get("data"), dict) and bool(resp["data"].get("token"))


def _err(resp):
    return (resp.get("error") or resp.get("Error") or resp.get("message")) if isinstance(resp, dict) else resp


def get_authenticated_client():
    env = _load_env()
    last_err = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            client = NeoAPI(consumer_key=env["KOTAK_CONSUMER_KEY"], environment="prod")
            resp = client.totp_login(mobile_number=env["KOTAK_MOBILE_NUMBER"], ucc=env["KOTAK_UCC"],
                                     totp=generate_safe_totp(env["KOTAK_TOTP_SECRET"]))
            if not _ok(resp):
                raise RuntimeError(f"totp_login failed: {_err(resp)}")
            resp = client.totp_validate(mpin=env["KOTAK_MPIN"])
            if not _ok(resp):
                raise RuntimeError(f"totp_validate failed: {_err(resp)}")
            return client
        except Exception as e:
            last_err = e
            print(f"[AUTH] Attempt {attempt}/{MAX_ATTEMPTS} failed: {e}")
            if attempt < MAX_ATTEMPTS:
                time.sleep(2)
    raise RuntimeError(f"Kotak Neo login failed after {MAX_ATTEMPTS} attempts: {last_err}")


if __name__ == "__main__":
    get_authenticated_client()
    print("Kotak Neo login successful")
