# research/momentum — Momentum portfolio (paper tracker)

Sniper engine से अलग है और **कोई order नहीं डालता**। हमारी 10 साल की research में सिर्फ़ यही तरीका random से साफ़ बेहतर और लगातार टिका।

## नियम

1. Nifty 200, जिनका औसत दैनिक turnover ≥ ₹5 करोड़
2. Score = 12 महीने पहले से 1 महीने पहले तक की बढ़त (आखिरी महीना छोड़कर)
3. सिर्फ़ वे शेयर जो अपने 200-दिन औसत से ऊपर हों; Nifty 50 अपने 200-दिन औसत के नीचे हो तो **पूरा cash**
4. Top 10 बराबर पैसे से, हर 21 trading दिन (~महीना) बदलें

## Backtest (Yahoo, खर्चा 0.30%)

| | CAGR | सबसे बड़ी गिरावट |
|---|---|---|
| इस tool का backtest (2018–2026) | +33.2% | −20.0% |
| Research version (2017–2026) | +25.7% | −29.5% |
| Random 10 शेयर, वही नियम | +12% से +17% | −17% से −26% |
| Nifty 50 | +10% से +12% | −38% |

**सावधानी:** आज की Nifty 200 सूची इस्तेमाल हुई है (जो शेयर गिरकर बाहर हुए वे इसमें नहीं), इसलिए असली नतीजा कम होगा।
पिछले ढाई साल में यह कमज़ोर रहा (+3% से +5% सालाना)। NSE का official "Nifty200 Momentum 30" index इसका साफ़ पैमाना है।

## चलाना

```
pip install yfinance pandas
python research/momentum/momentum.py picks              आज के top 10
python research/momentum/momentum.py track --telegram   rebalance के दिन सूची दर्ज + Telegram, पुरानी सूचियों का नतीजा
python research/momentum/momentum.py backtest
bash deploy/install.sh --with-momentum                  हर शाम 19:00 अपने-आप track (सूची सिर्फ़ ~21 trading दिन में एक बार)
```
Paper सूचियाँ `research/momentum/paper_picks.csv` में (git में नहीं)।
