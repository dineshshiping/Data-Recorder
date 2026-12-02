# research — SELL नियमों की खोज (sniper engine से अलग)

यह folder sniper engine (`candle_engine` … `main.py`) और recorder की **कोई file नहीं बदलता** और उनसे जुड़ा नहीं है।
यहाँ का कोई भी नियम Gemini की मंज़ूरी के बिना engine में नहीं जाएगा। **कोई order नहीं डालता।**

| Folder | काम |
|---|---|
| `orb_sell/` | सबसे भरोसेमंद निकला नियम (ORB SELL): backtest, Kotak recording पर replay, बाज़ार में paper alerts |
| `lab/` | पूरी research के scripts (Yahoo 5-मिनट data पर 200+ नियम, 10 SELL तरीके, 10 तरह की robustness जाँच) |

## मुख्य नतीजे (Yahoo 5-मिनट, Nifty 200, 54 दिन: 3 Sep – 1 Dec 2026, खर्चा 0.05%)

- हमारे engine जैसे patterns की 5-मिनट नकल घाटे में: EXPLOSIVE test −0.09R, ABSORPTION −0.14R; VWAP से बहुत ऊपर SELL −0.12R।
- **ORB SELL** (09:30–09:45 का low टूटे, शेयर दिन में नीचे, RVOL ≥ 1.5, CLV ≤ 0.4, stop 1.2 ATR, 15:15 exit):
  train +0.31R / test +0.34R; 09:45–10:00 + gap-down छोड़कर (`--focus`) +0.62R।
- उल्टा BUY नियम घाटे में (−0.04R) → असर सिर्फ़ SELL में।
- कमज़ोरियाँ: 6 में से 2 दो-हफ़्ते के दौर घाटे में; खर्चा 0.15% पर फ़ायदा लगभग ख़त्म; जीत सिर्फ़ ~35–38%।

**सुधार:** `lab/` के scripts में features बनाते समय दिन की पहली 3 candles (09:15–09:25) छूट जाती हैं, इसलिए वहाँ
"ORB_15M" असल में **09:30–09:45 का range** है। असली 09:15–09:30 range कमज़ोर निकला (+0.23R, best 3 दिन हटाकर −196R)।
`orb_sell/orb_sell.py` में default 09:30–09:45 है, `--range 915` से पुराना रूप देख सकते हैं।
