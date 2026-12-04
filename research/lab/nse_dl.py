# Download NSE sec_bhavdata_full (price + delivery) for Nifty 200 EQ, ~2 years -> bhav/*.csv (one per day)
import csv, datetime as dt, io, os, time, urllib.request

syms = {r["Symbol"] for r in csv.DictReader(open("n200.csv", encoding="utf-8-sig"))}
os.makedirs("bhav", exist_ok=True)
URL = "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{:%d%m%Y}.csv"
import sys
day, end = dt.date.fromisoformat(sys.argv[1]), dt.date.fromisoformat(sys.argv[2])
ok = miss = 0
while day <= end:
    out = f"bhav/{day}.csv"
    if day.weekday() < 5 and not os.path.exists(out) and not os.path.exists(out + ".none"):
        for attempt in range(3):
            try:
                req = urllib.request.Request(URL.format(day), headers={"User-Agent": "Mozilla/5.0"})
                txt = urllib.request.urlopen(req, timeout=20).read().decode("utf-8-sig", "replace")
                rows = [{k.strip(): (v or "").strip() for k, v in r.items()} for r in csv.DictReader(io.StringIO(txt))]
                keep = [r for r in rows if r.get("SERIES") == "EQ" and r.get("SYMBOL") in syms]
                with open(out, "w", newline="") as f:
                    w = csv.DictWriter(f, fieldnames=list(keep[0].keys())); w.writeheader(); w.writerows(keep)
                ok += 1
                break
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    open(out + ".none", "w").close(); miss += 1; break
                time.sleep(2)
            except Exception:
                time.sleep(2)
        time.sleep(0.15)
    day += dt.timedelta(days=1)
print("downloaded", ok, "holidays/missing", miss)
