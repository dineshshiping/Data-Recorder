import datetime as dt
import os
import queue
import threading
import time

import requests
from dotenv import load_dotenv

import config
import db

TG_TIMEOUT_SEC = 5
TG_MAX_RETRIES = 3


def _load_tg_creds():
    load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
    token = (os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()
    chat_id = (os.getenv("TELEGRAM_CHAT_ID") or "").strip()
    return token, chat_id


def format_alert(a):
    icon = "🟢" if a["direction"] == "BUY" else "🔴"
    t_str = dt.datetime.fromtimestamp(a["ts"], config.IST).strftime("%H:%M:%S")
    oi_txt = (
        f"{a['oi_change_15m_pct']:+.2f}% ({a['oi_regime']})"
        if a.get("oi_change_15m_pct") is not None
        else f"N/A ({a.get('data_mode', 'CASH_ONLY')})"
    )
    basis_txt = f"{a['basis_change_15m_pct']:+.3f}%" if a.get("basis_change_15m_pct") is not None else "N/A"
    clv_label = "Buy" if a["direction"] == "BUY" else "Sell"
    clv_val = a["clv_pct"]  # sniper_filter already sends this as pressure in the trade direction
    lines = [
        f"{icon} A+ {a['direction']} SIGNAL | {a['symbol']} (NSE Cash)",
        "━━━━━━━━━━━━━━━━━━━━",
        f"📊 Score: {a['score']:.0f}/100 | Setup: {a['pattern_type']}",
        f"⏰ Time: {t_str} IST | Quota: {a['quota_used']}/{a['quota_max']}",
        "",
        f"💰 Trade Plan (ATR: ₹{a['atr']:.2f}):",
        f"• Entry Zone: ₹{a['entry_low']:.2f} – ₹{a['entry_high']:.2f}",
        f"• Stop-Loss:  ₹{a['stop_loss']:.2f} (Risk: {a['risk_pct']:.2f}%)",
        f"• Target 1:   ₹{a['target_1']:.2f} (1:2 RR)",
        f"• Target 2:   ₹{a['target_2']:.2f} (1:3 RR)",
        "",
        "🔍 Pressure & Confirmation:",
        f"• CLV (5m): {clv_val:.1f}% {clv_label} | RVOL: {a['rvol_5m']:.2f}x",
        f"• Exchange ATP: {a['atp_gap_atr']:+.2f} ATR ({a['atp_dir']})",
        f"• Futures 15m OI: {oi_txt}",
        f"• Intraday Basis: {basis_txt} | Proxy-CVD: {a['cvd_dir']}",
        f"• Pre-Market EOD: {a['eod_tag']} ({a['eod_deliv_ratio']:.2f}x Deliv)",
    ]
    if a.get("obstacle_note"):
        lines.append(f"\n⚠️ Note: {a['obstacle_note']}")
    return "\n".join(lines)


class Notifier:
    def __init__(self, alert_queue, core_db_path=None, enable_telegram=True):
        self.alert_queue = alert_queue
        self.core_db_path = core_db_path  # None in REPLAY mode so live journal stays clean
        self.token, self.chat_id = _load_tg_creds()
        self.enable_telegram = bool(enable_telegram and self.token and self.chat_id)
        if enable_telegram and not self.enable_telegram:
            print("[NOTIFY] TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID missing in .env — console only")
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._worker, name="notifier", daemon=True)

    def _post_telegram(self, text):
        if not self.enable_telegram:
            return False
        url = f"https://api.telegram.org/bot{self.token}/sendMessage"
        payload = {"chat_id": self.chat_id, "text": text, "disable_web_page_preview": True}
        for attempt in range(1, TG_MAX_RETRIES + 1):
            try:
                r = requests.post(url, json=payload, timeout=TG_TIMEOUT_SEC)
                if r.ok:
                    return True
                print(f"[NOTIFY] Telegram HTTP {r.status_code}: {r.text[:120]}")
            except Exception as e:
                print(f"[NOTIFY] Telegram attempt {attempt}/{TG_MAX_RETRIES} failed: {e}")
            if attempt < TG_MAX_RETRIES:
                time.sleep(attempt)
        return False

    def _handle_item(self, item, conn):
        if item.get("_kind") == "SYSTEM":
            text = item["text"]
            print(f"[SYSTEM] {text}")
            self._post_telegram(text)
            return
        msg = format_alert(item)
        print(f"\n{msg}\n")
        if conn is not None:
            try:
                db.log_alert(conn, item)
            except Exception as e:
                print(f"[NOTIFY] Journal DB write failed: {e}")
        self._post_telegram(msg)

    def _worker(self):
        conn = db.init_core_db(self.core_db_path) if self.core_db_path else None
        try:
            while not self._stop.is_set() or not self.alert_queue.empty():
                try:
                    item = self.alert_queue.get(timeout=0.5)
                except queue.Empty:
                    continue
                try:
                    self._handle_item(item, conn)
                except Exception as e:
                    print(f"[NOTIFY] Error processing item: {e!r}")
        finally:
            if conn is not None:
                conn.close()

    def send_system_msg(self, text):
        self.alert_queue.put({"_kind": "SYSTEM", "text": text})

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout=15)


if __name__ == "__main__":
    q = queue.Queue()
    n = Notifier(q, core_db_path=None, enable_telegram=True)
    n.start()
    n.send_system_msg("✅ Nifty 200 Sniper Notifier smoke test successful.")
    n.stop()
