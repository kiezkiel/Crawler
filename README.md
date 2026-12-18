# MILO Social Listening Crawler (Dual Flow Console)

Local Facebook Social Listening Crawler with a FastAPI + WebSocket dark-slate dashboard, built on **Camoufox** (`AsyncCamoufox` persistent context) and **GraphQL interception**.

## 1. Overview

This tool supports a **Dual Flow** social listening workflow for monitoring MILO parenting communities on Facebook:

- **Discovery Flow (Daily Keyword Crawler):** Scans 8 Vietnamese keywords per day (`"milo"` always first + 7 rotating keywords from SQLite) to uncover new discussions and candidate communities. Topics spotted in Focus can be injected into the dynamic keyword queue without editing code.
- **Focus Flow (Target URL Crawler):** Crawls public Facebook Groups, Pages, and Personal Profiles in two modes:
  - *Discovery Test-Crawl Mode:* Pulls the last 7 days of posts and comments on up to 5 posts per target, enforces a 1-hour cooldown warning after a keyword run, and automatically rejects/logs private groups.
  - *Focus Daily Crawl Mode:* Runs targeted daily crawls against approved Focus sources saved in SQLite, with a built-in **4-Criteria Quick Scorer** for handoff exports.

All runtime data (`session_profile/`, `ket-qua/`, `logs/`, `state.db`) is stored strictly inside `D:\milo-crawler`.

## 2. Key Features

- **Auth Gate (`Sign in to Facebook`):** Checks `D:\milo-crawler\session_profile` on startup, locks crawler controls until authenticated, and launches a headed Camoufox window for manual login. Includes **Verify Session** and **Logout / Clear** controls.
- **Sequential Browser, Async Worker Pipeline:** Uses 1 single sequential Camoufox browser/tab for all Facebook I/O with randomized human-like scroll/navigation delays. Intercepted payloads are offloaded to an async background worker queue for JSON parsing, SQLite deduplication, and ZIP packaging.
- **Low-Resource Mode:** Headless crawls set `block_images=True`, `block_webgl=True`, and abort video/font requests via `page.route()`.
- **GraphQL Interception:** Hooks `page.on("response")` on `/api/graphql/` to extract post ID, text, timestamp, author, source name/type, URL, and reaction/comment counts directly from JSON.
- **Hard Rate Limiter:** Tracks every GraphQL hit in SQLite and hard-stops immediately when `DAILY_CAP` is reached (default `150`, editable to `200` / `250` in the top status bar).
- **Safety Circuit Breaker:** Monitors navigations and responses for `/checkpoint/`, `/login/`, or account warnings. On trigger, immediately aborts the crawl, saves a screenshot to `D:\milo-crawler\logs\checkpoint_<timestamp>.png`, and locks the UI until manually cleared.
- **Timestamped ZIP Exports:** Packages `posts.json`, `posts.csv`, `comments.json`, `comments.csv`, `handoff_candidates.json`, `handoff_candidates.csv`, and `summary.json` into `D:\milo-crawler\ket-qua\`.

## 3. Requirements & Setup

- **OS:** Windows 10/11
- **Python:** 3.10+
- **Playwright:** Pinned `< 1.63` in `requirements.txt` for `camoufox[geoip]` compatibility.

Run the following commands in PowerShell inside `D:\milo-crawler`:

```powershell
cd D:\milo-crawler
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python -m camoufox fetch
```

Launch the local web console:

```powershell
cd D:\milo-crawler
.\.venv\Scripts\uvicorn.exe app.main:app --host 127.0.0.1 --port 8765
```

Open `http://127.0.0.1:8765` in your browser.

## 4. How to Use

### Signing In (Auth Gate)
1. On first launch, the dashboard locks crawler controls and displays **Sign in to Facebook**.
2. Click **Sign in to Facebook** to open a headed Camoufox browser window at `facebook.com`.
3. Log in normally. Once authenticated cookies are detected, the window closes automatically, the session is saved to `D:\milo-crawler\session_profile`, and the dashboard unlocks.
4. Use **Verify Session** to re-check cookie validity or **Logout / Clear** to wipe the local profile.

### Tab 1 — Discovery Flow (Daily Keyword Crawler)
1. Review **Today's 8 Queued Keywords** (`"milo"` + next 7 rotating keywords). The rotation cursor persists in `state.db` across restarts and weekends.
2. Use the **Dynamic Keyword Queue** input to add new keywords (optionally checking **Prioritize Next**), prioritize existing keywords, or remove stale ones.
3. Leave **Collect Comments** OFF (recommended default) or toggle it ON, then click **Run Today's Batch**.

### Tab 2 — Target URL Crawler (Groups, Pages & Personal Profiles)
1. Paste one or multiple public Facebook URLs into the input box. The UI automatically classifies each URL as `GROUP`, `PAGE`, or `PROFILE`.
2. Choose **Discovery Test-Crawl** (7-day lookback, comments on up to 5 posts, 1-hour cooldown warning after keyword runs, private groups rejected and logged) or **Ad-hoc Focus Crawl**.
3. Save approved URLs under **Focus Daily Crawl Mode**, select the sources to run, and click **Run Selected Focus**.
4. Rate crawled candidates in the **4-Criteria Quick Scorer** (`Right Audience`, `Relevant Topics`, `Active`, `Limited Sales`), set a decision, and click **Export Handoff ZIP** to generate a handoff package in `ket-qua/`.

### Tab 3 — Live Terminal & Exports
- Watch real-time WebSocket logs and progress bars during active runs.
- Download generated `.zip` archives from `D:\milo-crawler\ket-qua\` with one click.
- Use the red **Emergency Stop** button in the top bar at any time to abort an active run.

## 5. Safety & Operating Rules

- **Respect Daily Caps:** Keep `DAILY_CAP` at `150` (or `200`/`250` only when needed). Never run concurrent crawls on the same account.
- **Public Sources Only:** Private groups are automatically skipped and logged to `private_candidates`.
- **Circuit Breaker Lock:** If a checkpoint or account warning triggers, inspect the saved screenshot in `D:\milo-crawler\logs\`, verify account health manually, and only then click **Acknowledge & Clear Lock**.
- **Never Share Runtime Data:** Never commit or share `session_profile/`, `state.db`, or `logs/` — they contain active Facebook session cookies and local telemetry.

## 6. Project Structure

```text
D:\milo-crawler\
├── app\
│   ├── __init__.py
│   ├── browser.py          # Sequential Camoufox controller & Auth Gate
│   ├── circuit_breaker.py  # Checkpoint detector & screenshotter
│   ├── config.py           # D-drive paths, keywords, caps, delays
│   ├── db.py               # Async SQLite state, rotation, dedupe & scorer
│   ├── interceptor.py      # /api/graphql/ JSON & NDJSON parser
│   ├── main.py             # FastAPI server, REST API & WebSockets
│   ├── url_utils.py        # Facebook URL normalizer & classifier
│   └── worker.py           # Async background queue & ZIP exporter
├── static\
│   ├── app.js              # Dashboard interactivity & WebSocket client
│   ├── index.html          # Dark-slate Web UI (Tailwind CSS + inline SVGs)
│   └── styles.css          # Console theme & scrollbar styling
├── tests\
│   └── test_crawler.py     # Unit & FastAPI integration tests
├── .gitignore
├── pytest.ini
├── README.md
└── requirements.txt
```
