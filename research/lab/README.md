# research/lab — research scripts

सब scripts इसी folder से चलाएँ (`cd research/lab`)। ज़रूरत: `pip install yfinance pandas numpy`।
Data files (`*.pkl`, `n200.csv`, `rec/`) git में नहीं हैं, नीचे के step 1–2 से दोबारा बनती हैं।
Yahoo सिर्फ़ ~60 दिन का 5-मिनट data देता है, इसलिए अलग दिन चलाने पर नंबर थोड़े बदलेंगे।

| Step | Command | क्या करता है |
|---|---|---|
| 1 | `python download.py` | NSE से Nifty 200 सूची + Yahoo 5-मिनट bars → `bars5m.pkl` (~3 मिनट) |
| 2 | `python feat.py` | VWAP, ATR, RVOL (उसी समय के पिछले 10 दिन), CLV, Nifty 15m → `feat.pkl` (~5 मिनट) |
| 3 | `python lab.py` | 5 signal × 6 filter × 4 exit × fade, BUY+SELL (240 नियम) → `grid.pkl` |
| 4 | `python sell.py` | सिर्फ़ SELL: 5 signal × 8 filter × 5 exit (200 नियम) → `sell_grid.pkl` |
| 5 | `python sell_check.py` | ORB SELL की गहरी जाँच: random control, खर्चा, stop, समय, महीने, Nifty दिन |
| 6 | `python angles1.py` | settings grid, 2-हफ़्ते walk-forward, देर से entry/slippage, अलग exits |
| 7 | `python angles2.py` | शेयर समूह (भाव, liquidity, volatility, sector), हफ़्ते का दिन → `base_trades.pkl` |
| 8 | `python angles3.py` | bootstrap, 5 trades/दिन वाला खाता (drawdown), उल्टा BUY नियम |
| 9 | `python methods.py` | 10 अलग SELL तरीकों की तुलना |
| — | `python make_test_recording.py 2026-12-01` | Yahoo 1-मिनट से Kotak जैसी recording `rec/ticks_<date>.db` (orb_sell replay/live जाँचने के लिए) |

Files: `sim.py` = trade simulator (अगली candle के open पर entry; एक candle में stop और target दोनों छुएँ तो stop;
15:15 exit; खर्चा 0.05%)। `multi.py` = ORB SELL के लिए साझा helper। Train = पहले 40 दिन, Test = बाकी।

सीमाएँ: Yahoo का VWAP exchange ATP जैसा पूरा नहीं; OI, CVD, EOD delivery नहीं; सिर्फ़ 54 दिन, बाज़ार का एक दौर।

## दूसरा दौर (लंबा data)

| Command | क्या करता है |
|---|---|
| `python part1.py` | ORB SELL पर Gemini के सुझाव: time-stop, बड़ा stop, Nifty regime |
| `python part2.py` | Stocks in Play (gap 1.5–4% + भारी opening volume) |
| `python nse_dl.py 2024-11-01 2026-12-01` | NSE bhavcopy + delivery → `bhav/*.csv` |
| `python swing_feat.py` → `swing.py`, `swing2.py` | Delivery swing / BTST / dip-buy (split-bonus adjusted) |
| `python eodtag.py` | Engine का EOD tag अगले दिन को predict करता है या नहीं |
| `python dl_long.py daily hourly` | Yahoo 10 साल daily + 3 साल 1-घंटे वाला data |
| `python dlab.py` → `dsearch.py` | 1,500 daily नियम, A (2017–21) / B (2022–24H1) / C (2024H2–26), आम शेयर से तुलना |
| `python mom.py` | Momentum portfolio + random control |
| `python hlab.py` → `hsearch.py` | 3 साल hourly पर intraday नियम (ORB, आख़िरी घंटा, gap) |
| `python night.py`, `night_h.py` | Gainers का overnight उछाल (10 साल; 15:29 के असली भाव पर) |
| `python perstock.py` → `perstock_eval.py` | हर शेयर का अलग नियम आगे टिकता है या नहीं |
| `python volgroup.py` | Volatility समूह (कम/मध्यम/ज़्यादा) के हिसाब से नियम |
