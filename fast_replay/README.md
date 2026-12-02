# fast_replay — PyPy से तेज़ REPLAY

यह folder किसी पुरानी file को नहीं बदलता। यह `main.py` को बिना बदले PyPy (Python का तेज़ version) में चलाता है।

- सिर्फ **REPLAY** के लिए है। LIVE के लिए पहले की तरह `python main.py --mode LIVE` ही चलाएँ।
- Sandbox test (7 लाख ticks): normal Python 203 सेकंड, PyPy 60 सेकंड (~3.4× तेज़), नतीजे बिल्कुल एक जैसे।
- Kotak SDK replay में काम नहीं आता और PyPy में crash होता है, इसलिए `run_replay.py` उसकी जगह खाली stand-in रखता है।

## एक बार setup (VPS पर)

```
cd ~/Data-Recorder
bash fast_replay/setup_pypy.sh
```

## Replay चलाना

```
cd ~/Data-Recorder
bash fast_replay/replay.sh --db recordings/ticks_2026-12-01.db --speed 0 --watch 2>&1 | tee replay_01dec.log
```

`main.py` के सारे options वैसे ही चलते हैं: `--db`, `--speed`, `--start`, `--end`, `--symbols`, `--watch`।

## Files

| File | काम |
|---|---|
| `setup_pypy.sh` | PyPy 3.11 download (sha256 जाँच के साथ) + `python-dotenv`, `requests`, `pyotp` को `lib/` में install |
| `replay.sh` | PyPy से `run_replay.py` चलाता है |
| `run_replay.py` | Kotak SDK को stand-in से बदलकर `../main.py` को REPLAY mode में चलाता है |

`pypy/` और `lib/` git में नहीं जाते (`.gitignore`)।
