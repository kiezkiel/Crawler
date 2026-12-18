"""Configuration, paths, keywords, and safety limits for MILO Social Listening Crawler."""

from __future__ import annotations

import os
from pathlib import Path

BASE_DIR: Path = Path(os.environ.get("MILO_CRAWLER_BASE_DIR", r"D:\milo-crawler")).resolve()
SESSION_PROFILE_DIR: Path = BASE_DIR / "session_profile"
OUTPUT_DIR: Path = BASE_DIR / "ket-qua"
LOGS_DIR: Path = BASE_DIR / "logs"
DB_PATH: Path = BASE_DIR / "state.db"
STATIC_DIR: Path = BASE_DIR / "static"

ANCHOR_KEYWORD: str = "milo"
ROTATING_KEYWORDS: tuple[str, ...] = (
    "hội mẹ bỉm sữa",
    "nuôi con nhỏ",
    "kinh nghiệm nuôi con",
    "mẹ và bé",
    "ăn dặm cho bé",
    "dinh dưỡng trẻ em",
    "sữa cho bé",
    "sữa tăng chiều cao cho bé",
    "review sữa công thức",
    "sữa lúa mạch",
    "trẻ dậy thì sớm",
    "bé bị nóng trong",
    "bé nên uống sữa gì",
    "tăng chiều cao cho trẻ",
    "ovaltine",
)
ALL_KEYWORDS: tuple[str, ...] = (ANCHOR_KEYWORD, *ROTATING_KEYWORDS)

DAILY_ROTATING_COUNT: int = 7  # "milo" + 7 rotating = 8 keywords/day
DEFAULT_DAILY_CAP: int = 150
DAILY_CAP_PRESETS: tuple[int, ...] = (150, 200, 250)
MIN_DAILY_CAP: int = 10
MAX_DAILY_CAP: int = 1000

GROUP_COOLDOWN_SECONDS: int = 3600  # 1 hour cooldown warning after keyword run
GROUP_LOOKBACK_DAYS: int = 7
GROUP_MAX_COMMENT_POSTS: int = 5

# Human-like jitter bounds (seconds)
SCROLL_DELAY_MIN: float = 2.4
SCROLL_DELAY_MAX: float = 5.4
NAVIGATION_DELAY_MIN: float = 4.0
NAVIGATION_DELAY_MAX: float = 8.5
COMMENT_EXPAND_DELAY_MIN: float = 1.8
COMMENT_EXPAND_DELAY_MAX: float = 3.8

# Crawl depth caps per target
KEYWORD_MAX_SCROLLS: int = 6
KEYWORD_MAX_COMMENT_POSTS: int = 3
GROUP_MAX_SCROLLS: int = 15
TARGET_MAX_SCROLLS: int = 12
TARGET_MAX_COMMENT_POSTS: int = 5
FOCUS_MAX_SCROLLS: int = 10
FOCUS_MAX_COMMENT_POSTS: int = 5

# Auth & browser timeouts
LOGIN_POLL_INTERVAL_SECONDS: float = 1.5
LOGIN_TIMEOUT_SECONDS: int = 300
PAGE_GOTO_TIMEOUT_MS: int = 45_000

# Server settings
HOST: str = "127.0.0.1"
PORT: int = 8765


def ensure_directories() -> None:
    """Create all runtime directories strictly inside BASE_DIR."""
    for directory in (BASE_DIR, SESSION_PROFILE_DIR, OUTPUT_DIR, LOGS_DIR, STATIC_DIR):
        directory.mkdir(parents=True, exist_ok=True)
