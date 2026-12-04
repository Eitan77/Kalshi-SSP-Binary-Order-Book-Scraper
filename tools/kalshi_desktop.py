"""Run both Kalshi recorders and the two-tab monitor in one process."""
import logging
import sys
import threading
from argparse import Namespace
from pathlib import Path

from kalshi_live_monitor import main
from kalshi_orderbook_recorder import run_recorder


def configure(parser):
    if getattr(sys, "frozen", False):
        app = Path(sys.executable).resolve().parent
        parser.set_defaults(root=app / "live" / "kalshi_ssp",
                            updown_root=app / "live" / "kalshi_updown_15m",
                            env_file=str(app / ".env.kalshi.readonly"))


def start(args):
    logging.basicConfig(filename=args.root / "desktop.log", level=logging.INFO,
                        format="%(asctime)s %(threadName)s %(message)s")
    stop = threading.Event()

    def collect(output, updown):
        settings = Namespace(output=output.resolve(), env_file=args.env_file,
                             tickers=None, asset_classes=["Equities"], seconds=0,
                             refresh_seconds=30 if updown else 600,
                             checkpoint_seconds=60, trades=True,
                             updown_15m=updown, demo=False)
        retry_delay = 2
        while not stop.is_set():
            try:
                run_recorder(settings, stop)
            except Exception:
                logging.exception("Recorder stopped unexpectedly")
            if stop.wait(retry_delay):
                break
            retry_delay = min(retry_delay * 2, 60)

    workers = [
        threading.Thread(target=collect, name=name, args=(folder, updown))
        for name, folder, updown in (
            ("Stock Perps", args.root, False),
            ("15m Up/Down", args.updown_root, True),
        )
    ]
    for worker in workers:
        worker.start()

    def shutdown():
        stop.set()
        for worker in workers:
            worker.join()

    return shutdown


if __name__ == "__main__":
    main(configure=configure, start=start)
