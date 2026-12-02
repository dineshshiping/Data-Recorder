"""Fast REPLAY launcher for PyPy. Changes no existing file.

Runs ../main.py exactly as-is, in REPLAY mode only. The Kotak Neo SDK (neo_api_client) is
not needed for replay and crashes under PyPy, so it is replaced here by an empty stand-in.

    pypy3 fast_replay/run_replay.py --db recordings/ticks_2026-12-01.db --speed 0 --watch

All main.py options (--db, --speed, --start, --end, --symbols, --watch) work the same.
"""
import os
import runpy
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)


def _stub_kotak_sdk():
    # REPLAY never logs in or opens a WebSocket; these names only have to exist for imports
    pkg = types.ModuleType("neo_api_client")
    ws = types.ModuleType("neo_api_client.websocket")
    feed = types.ModuleType("neo_api_client.websocket.feed")

    class _ReplayOnly:
        def __init__(self, *a, **k):
            raise RuntimeError("Kotak SDK is disabled in fast_replay (REPLAY only). Use main.py for LIVE.")

    pkg.NeoAPI = _ReplayOnly
    feed.WsToken = _ReplayOnly
    pkg.websocket, ws.feed = ws, feed
    sys.modules.update({"neo_api_client": pkg, "neo_api_client.websocket": ws, "neo_api_client.websocket.feed": feed})


def main():
    args = sys.argv[1:]
    for i, a in enumerate(args):
        mode = a.split("=", 1)[1] if a.startswith("--mode=") else (args[i + 1] if a == "--mode" and i + 1 < len(args) else None)
        if mode and mode.upper() != "REPLAY":
            sys.exit("fast_replay supports REPLAY only. For LIVE run: python main.py --mode LIVE")
    if "--mode" not in args and not any(a.startswith("--mode=") for a in args):
        args = ["--mode", "REPLAY"] + args

    os.chdir(REPO)  # config.py uses relative paths: data/, recordings/
    sys.path.insert(0, REPO)
    _stub_kotak_sdk()
    impl = getattr(sys, "implementation", None)
    print(f"[FAST_REPLAY] {impl.name if impl else 'python'} {sys.version.split()[0]} | {' '.join(args)}", flush=True)
    sys.argv = [os.path.join(REPO, "main.py")] + args
    runpy.run_path(sys.argv[0], run_name="__main__")


if __name__ == "__main__":
    main()
