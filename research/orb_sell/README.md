# research/orb_sell — ORB SELL research / paper-trading tool

यह sniper engine से अलग है और उसकी कोई file नहीं बदलता। **यह order नहीं डालता**, सिर्फ़ backtest, replay और paper alerts देता है।

## नियम

1. 09:30, 09:35, 09:40 वाली तीन 5-मिनट candles का सबसे नीचा भाव = **range low** (09:15–09:30 के शोर वाले 15 मिनट छोड़ दिए जाते हैं)
2. 09:45–11:00 के बीच कोई 5-मिनट candle **range low के नीचे बंद** हो
3. शेयर पिछले close से **नीचे** हो
4. उस candle का volume पिछले 10 दिनों के उसी समय के median का **≥ 1.5 गुना** हो
5. Candle नीचे की ओर बंद हो: CLV = (close − low) / (high − low) **≤ 0.4**
6. हर शेयर का दिन में सिर्फ़ पहला signal
7. अगली candle के open पर SELL, stop = entry + 1.2 × ATR (0.35%–1.25% के बीच), **कोई fixed target नहीं, 15:15 पर बाहर**

`--focus`: सिर्फ़ 09:45–10:00 के signals, और 0.5% से ज़्यादा gap-down खुले शेयर छोड़ें।

## Backtest नतीजा (Yahoo 5-मिनट, Nifty 200, 54 दिन: 3 Sep – 1 Dec 2026, खर्चा 0.05%)

| | trades | जीत | औसत | PF | best 3 दिन हटाकर | सबसे बुरा दिन | पहले 5 signals/दिन (₹1,000 जोखिम) |
|---|---|---|---|---|---|---|---|
| सामान्य | 2,670 | 35% | +0.32R | 1.45 | +10.6R | −68.9R | +₹1,03,705, max गिरावट −₹17,513 |
| **--focus** | 728 | 38% | **+0.62R** | **1.91** | **+33.5R** | **−16.0R** | +₹65,979, max गिरावट −₹22,144 |
| पुराना 09:15–09:30 range (`--range 915`) | 2,757 | 32% | +0.23R | 1.30 | **−196R** | −102.8R | कमज़ोर, इस्तेमाल न करें |

सीमाएँ: सिर्फ़ 54 दिन और बाज़ार का एक दौर; 70% trades हारते हैं; 2-हफ़्ते के कुछ दौर घाटे में गए; कुल खर्चा 0.15% पहुँचा तो फ़ायदा लगभग ख़त्म। **असली पैसा लगाने से पहले कम से कम 2–4 हफ़्ते paper trading करें।**

## चलाना (`~/Data-Recorder` से, venv चालू)

```
pip install yfinance pandas                               # एक बार
python research/orb_sell/orb_sell.py backtest [--focus]           # Yahoo के ~60 दिन पर
python research/orb_sell/orb_sell.py replay --db recordings/ticks_2026-12-03.db [--focus]
python research/orb_sell/orb_sell.py live [--focus] [--telegram] [--max 5]
```

- `live` को `record_today.py` या `main.py --mode LIVE` के साथ चलाएँ (यह सिर्फ़ उनकी recording file पढ़ता है, Kotak से दूसरा connection नहीं खोलता)। 09:44 से पहले शुरू करें।
- पिछले दिनों का volume और ATR Yahoo से आता है। शुरुआत में "volume check" Kotak और Yahoo के volume की तुलना करता है; `WARNING` आए तो RVOL भरोसे लायक नहीं।
- 15:20 के बाद दिन के paper trades का नतीजा छपता है और `research/orb_sell/paper_log.csv` में जुड़ता है।
- Recording 09:30 के बाद शुरू हुई हो तो range नहीं बनती, उस दिन यह नियम काम नहीं करेगा।
