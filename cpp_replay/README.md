# cpp_replay — C++ में तेज़ REPLAY (~50× तेज़)

यह folder किसी पुरानी file को नहीं बदलता। 4 engines (`candle_engine`, `pressure_engine`, `pattern_detector`,
`sniper_filter`) और `main.py` का REPLAY हिस्सा C++ में लिखा गया है, वही नियम, वही क्रम।

- सिर्फ **REPLAY** के लिए। LIVE हमेशा `python main.py --mode LIVE` से।
- EOD data और settings (`config.py`) Python से ही आते हैं (`plan.py`), इसलिए 7 Dec को `SIGNAL_END` बदलेंगे तो C++ में भी अपने-आप लगेगा।
- Speed हमेशा max है (`--speed` नहीं चलता)।

## Sandbox test (synthetic data, 200 stocks)

| दिन | ticks | Python | C++ | नतीजा |
|---|---|---|---|---|
| 11:18 से 40 मिनट, 22s feed gap | 14.4 लाख | 400 s | 7.3 s | IDENTICAL (41,725 patterns, 41,714 rejects) |
| 09:14 से 35 मिनट | 11.5 लाख | 310 s | 6.2 s | IDENTICAL (3 alerts, हर field) |
| 09:14 से 70 मिनट, तीनों pattern | 22.6 लाख | 866 s | 15.8 s | IDENTICAL (20,888 patterns, 3 alerts) |

Market Pulse, alert का text और आखिरी summary भी अक्षरशः वही। RAM ~40 MB।
जाँच ने उल्टा भी पकड़ा: Python में एक line बदली तो `DIFFERENT ❌` आया।

## एक बार setup (VPS पर)

```
apt install -y g++ libsqlite3-dev
```

## चलाना (venv चालू करके, `~/Data-Recorder` से)

```
bash cpp_replay/replay.sh --db recordings/ticks_2026-12-01.db --watch 2>&1 | tee replay_cpp.log
```
Options: `--db`, `--start HH:MM`, `--end HH:MM`, `--symbols A,B`, `--watch`। पहली बार अपने-आप compile होता है।

## हर नई recording पर पहले एक बार जाँच (ज़रूरी)

```
bash cpp_replay/compare.sh --db recordings/ticks_2026-12-01.db
```
यह उसी DB को Python (`main.py` के असली engines) और C++ दोनों से चलाकर हर pattern, हर reject और हर alert मिलाता है।
आखिर में `RESULT: IDENTICAL ✅` आना चाहिए। Python वाला हिस्सा धीमा है (`fast_replay` का PyPy हो तो वही लेता है)।
छोटी जाँच: `--start 11:30 --end 12:30` जोड़ दें।

## जब Gemini Python code बदले

`PORTED_FROM.txt` में 4 Python files का fingerprint है। कोई file बदली तो replay शुरू में **WARNING** देगा।
तब C++ को भी उसी तरह बदलना होगा और `compare.sh` से `IDENTICAL` आने तक C++ के नतीजों पर भरोसा न करें।

## Files

| File | काम |
|---|---|
| `common.hpp` | Python जैसा rounding, समय (IST), formatting |
| `candle.hpp` | `candle_engine.py` |
| `pressure.hpp` | `pressure_engine.py` |
| `pattern.hpp` | `pattern_detector.py` |
| `sniper.hpp` | `sniper_filter.py` |
| `replay.cpp` | `main.py` REPLAY loop, Market Pulse, alert text, `--watch` |
| `plan.py` | EOD + settings Python से लेकर C++ के लिए plan file |
| `compare.py`, `compare.sh` | Python बनाम C++ जाँच |
| `build.sh`, `replay.sh` | compile और चलाना |
| `PORTED_FROM.txt` | किस Python version से port किया गया |
