# Kalshi SSP/Binary Order Book Scraper

Two read-only Kalshi recorders and a desktop monitor. **SSP perps** records single-stock perpetuals. **15m Up/Down** discovers directional binary markets and subscribes as new windows are listed. Both use Kalshi’s JSON WebSocket for full-depth books, trades, and ticker updates.

## Monitor screenshots

### Stock Perps

![Stock Perps tab showing trades, best bids and asks, spreads, sizes, and quote age](docs/screenshots/stock-perps.png)

### 15m Up/Down

![15m Up/Down tab showing market odds, targets, underlying prices, and YES quotes](docs/screenshots/updown-15m.png)

## Run

Use Python 3.12 with Tk support for the monitor. From this repository, install the dependencies and copy `.env.example` to `.env.kalshi.readonly`. Fill in your own read-only Kalshi key ID and the path to its private key.

```powershell
python -m pip install -r requirements.txt
Copy-Item .env.example .env.kalshi.readonly
```

Start both recorders and the monitor in one process.

```powershell
python tools/kalshi_desktop.py
```

To build the Windows desktop app:

```powershell
python -m pip install pyinstaller
python -m PyInstaller --onedir --windowed --name KalshiDesktop tools/kalshi_desktop.py
```

Launch `dist/KalshiDesktop/KalshiDesktop.exe`. Keep its `_internal` runtime folder beside it. Put your local configuration alongside the executable or pass `--env-file`. Closing the desktop app stops both recorders and flushes their journals.

The monitor has **Stock Perps** and **15m Up/Down** tabs. The latter shows midpoint-implied odds, target, and the underlying reference price where available through your Kalshi access.

Each recorder writes its own folder under `live/`. Hourly gzip JSONL files contain the original messages, reconstructed best quotes, and coverage events. Book checkpoints help replay resume. Check the coverage events for gaps and start replay from a snapshot. Change the folder with `--output` on the supervisor and use `--root` or `--updown-root` on the monitor to match it.

For unattended recording without the desktop, each standalone supervisor can still run separately. Stop it with the matching `--output` and `--stop` options. Keep your private key outside the repo.

## Check

```powershell
python -m pip install pytest
python -m pytest -q
```
