"""
DeepX Stock News — Institutional-Grade Indian Stock Market AI Bot
=================================================================
Features:
1. 17 Live Feeds (NSE, BSE, PIB, RBI, Moneycontrol, Zee Business, CNBC-TV18,
   CNBC Awaaz, Business Standard, ET, Livemint, Global Fed/Tariff/Crude).
2. 30+ Pro Institutional Tools & Scanners inside Settings -> Pro Tools (30+):
   Forensic Red Flags, Promoter Buying, FII/DII Deals, Lock-in Risks, Rating Cuts,
   Turnarounds, Live Fundamentals (PE/EPS/52W/Target/SL), F&O Top 10, Bullish Top 10,
   Bearish Avoid List, Crude/Copper/Policy Maps, USFDA, India VIX Gauge, Index
   Rebalance, Sensex/Nifty Exact Closing Estimator, & Watchlist Stress-Test.
3. Exact 8-Year Veteran Market Persona (deep institutional reasoning, 8-year voice).
4. Smart Watchlist with Official Name Resolution, Partial Matching & Ha/Na Confirm.
5. Exact IST Date & Time + Strict Zero-Duplicate Guarantee.
6. 8:30 AM Pre-Market | 4:30 PM FII/DII | 8:30 PM Market Express Newspaper.

Requirements:
    pip install google-genai feedparser requests pydantic
"""

from __future__ import annotations

import argparse
import calendar
import difflib
import hashlib
import html
import io
import json
import logging
import math
import os
import re
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Literal
from urllib.parse import quote_plus

import feedparser
import requests
from google import genai
from google.genai import types
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
ADMIN_CHAT_IDS = [
    cid.strip()
    for cid in os.getenv("TELEGRAM_CHAT_ID", "").split(",")
    if cid.strip()
]

GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
FALLBACK_MODEL = os.getenv("FALLBACK_MODEL", "gemini-3.8-flash")

POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "300"))
DEFAULT_FLASH_SCORE = int(os.getenv("FLASH_ALERT_ABS_SCORE", "65"))
INSTANT_MAX_AGE_SECONDS = 300  # Strict 5-minute window for instant flash alerts
FAST_EXCHANGE_POLL_SECONDS = int(os.getenv('FAST_EXCHANGE_POLL_SECONDS', '15'))
DIGEST_MIN_ABS_SCORE = int(os.getenv("DIGEST_MIN_ABS_SCORE", "25"))
COMMODITY_SHOCK_PCT = float(os.getenv("COMMODITY_SHOCK_PCT", "3.0"))
FILTER_ROUTINE_NOISE = os.getenv("FILTER_ROUTINE_NOISE", "true").lower() == "true"
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "8"))
COMPANY_COOLDOWN_HOURS = int(os.getenv("COMPANY_COOLDOWN_HOURS", "48"))
SECTOR_COOLDOWN_HOURS = int(os.getenv("SECTOR_COOLDOWN_HOURS", "6"))
DB_PATH = os.getenv("BOT_DB_PATH", "seen_news.db")

IST = timezone(timedelta(hours=5, minutes=30))

# Major NSE/BSE Market Holidays (YYYY-MM-DD)
MARKET_HOLIDAYS = {
    "2026-01-26", "2026-03-03", "2026-03-26", "2026-03-31", "2026-04-03",
    "2026-04-14", "2026-05-01", "2026-05-27", "2026-06-26", "2026-09-14",
    "2026-10-02", "2026-10-20", "2026-11-10", "2026-11-24", "2026-12-25",
    "2027-01-26", "2027-03-22", "2027-03-29", "2027-04-14", "2027-05-01",
    "2027-08-15", "2027-10-02", "2027-12-25",
}


def is_market_open_day(dt_ist: datetime) -> bool:
    if dt_ist.weekday() >= 5:  # Saturday=5, Sunday=6
        return False
    return dt_ist.strftime("%Y-%m-%d") not in MARKET_HOLIDAYS

FEEDS: list[dict[str, str]] = [
    {"name": "NSE Announcements", "url": "https://nsearchives.nseindia.com/content/RSS/Online_announcements.xml", "kind": "news"},
    {"name": "NSE Financial Results", "url": "https://nsearchives.nseindia.com/content/RSS/Financial_Results.xml", "kind": "news"},
    {"name": "BSE Corporate Announcements", "url": "https://www.bseindia.com/data/xml/announcements.xml", "kind": "news"},
    {"name": "BSE Corporate Actions", "url": "https://www.bseindia.com/data/XML/CorpActionFeed.aspx", "kind": "event"},
    {"name": "BSE Financial Results", "url": "https://www.bseindia.com/Data/XML/FinancialResultsFeed.aspx", "kind": "news"},
    {"name": "BSE Upcoming Board Meetings", "url": "https://beta.bseindia.com/Data/XML/BoardMeetingsFeed.xml", "kind": "event"},
    {"name": "BSE Insider & Promoter Deals", "url": "https://www.bseindia.com/data/XML/InsiderTradingFeed.aspx", "kind": "insider"},
    {"name": "Govt of India (PIB) Policy", "url": "https://pib.gov.in/RssMain.aspx?ModId=6&Lang=1&Regid=1", "kind": "policy"},
    {"name": "RBI Press Releases", "url": "https://rbi.org.in/pressreleases_rss.xml", "kind": "policy"},
    {"name": "Moneycontrol Stocks (Live)", "url": "https://news.google.com/rss/search?q=site:moneycontrol.com+stocks+OR+markets+when:1d&hl=en-IN&gl=IN&ceid=IN:en", "kind": "news"},
    {"name": "Zee Business (Live)", "url": "https://news.google.com/rss/search?q=site:zeebiz.com+stock+OR+market+OR+company+when:1d&hl=en-IN&gl=IN&ceid=IN:en", "kind": "news"},
    {"name": "CNBC-TV18 Markets (Live)", "url": "https://news.google.com/rss/search?q=site:cnbctv18.com+market+OR+stock+when:1d&hl=en-IN&gl=IN&ceid=IN:en", "kind": "news"},
    {"name": "Business Standard Markets", "url": "https://news.google.com/rss/search?q=site:business-standard.com+stocks+OR+markets+when:1d&hl=en-IN&gl=IN&ceid=IN:en", "kind": "news"},
    {"name": "Economic Times Stocks", "url": "https://economictimes.indiatimes.com/markets/stocks/rssfeeds/2146842.cms", "kind": "news"},
    {"name": "Livemint Markets", "url": "https://www.livemint.com/rss/markets", "kind": "news"},
    {"name": "Global Markets & Fed", "url": "https://news.google.com/rss/search?q=(Fed+OR+tariff+OR+OPEC+OR+crude+OR+USFDA+OR+MSCI)+stock+market+when:1d&hl=en-IN&gl=IN&ceid=IN:en", "kind": "policy"},
    {"name": "CNBC Awaaz / Hindi Market", "url": "https://news.google.com/rss/search?q=site:hindi.moneycontrol.com+OR+site:zeebiz.com/hindi+share+market+when:1d&hl=hi&gl=IN&ceid=IN:hi", "kind": "news"},
]

ROUTINE_NOISE_KEYWORDS = (
    "loss of share certificate", "duplicate share certificate", "newspaper publication",
    "newspaper advertisement", "closure of trading window", "trading window",
    "certificate under regulation 74(5)", "reconciliation of share capital",
    "statement of investor complaints", "corporate governance report",
    "intimation of schedule of analyst", "transcript of earnings call",
    "audio recording", "postal ballot notice", "scrutinizer",
)

HIGH_IMPACT_KEYWORDS = (
    "order", "contract", "award", "acquisition", "merger", "demerger",
    "buyback", "bonus", "split", "dividend", "financial results",
    "quarterly results", "fund raising", "qip", "rights issue", "preferential",
    "joint venture", "mou", "capex", "commercial production", "commissioning",
    "expansion", "usfda", "form 483", "eir", "import alert", "sebi", "rbi",
    "penalty", "raid", "default", "insolvency", "nclt", "rating", "crisil",
    "icra", "care", "upgrade", "downgrade", "resignation", "auditor", "cfo",
    "pledge", "promoter", "fii", "dii", "bulk deal", "block deal", "stake",
    "lock-in", "msci", "ftse", "nifty", "asm", "esm", "f&o ban",
    "board meeting", "guidance", "patent", "launch", "turnaround", "debt free",
    "debt-free", "tariff", "anti-dumping", "duty", "pli", "subsidy", "export",
    "import", "gst",
)

POLICY_RELEVANCE_KEYWORDS = (
    "pli", "tariff", "customs", "anti-dumping", "import", "export", "duty",
    "tax", "gst", "rbi", "sebi", "repo", "bank", "nbfc", "defence", "railway",
    "power", "renewable", "solar", "ev", "semiconductor", "telecom", "pharma",
    "steel", "sugar", "fertilizer", "infra", "highway", "oil", "gas", "fdi",
    "cabinet", "policy", "regulation", "guidelines", "fed", "rate cut",
    "rate hike", "inflation", "opec", "crude", "china", "trump", "usfda",
    "recession", "yield",
)

COMMODITY_WATCH = [
    {"symbol": "BZ=F", "name": "Brent Crude Oil", "up_companies": "ONGC, Oil India (Positive) | Asian Paints, Berger, IndiGo, MRF, BPCL, HPCL (Negative)", "down_companies": "Asian Paints, Berger, Pidilite, IndiGo, Apollo Tyres, MRF (Positive) | ONGC, Oil India (Negative)"},
    {"symbol": "HG=F", "name": "Copper", "up_companies": "Hindalco, Vedanta, Hindustan Copper (Positive) | Polycab, KEI Industries, Havells (Negative)", "down_companies": "Polycab, KEI Industries, Havells, Bajaj Electricals (Positive) | Hindalco, Hindustan Copper (Negative)"},
    {"symbol": "NG=F", "name": "Natural Gas", "up_companies": "ONGC, GAIL (Positive) | IGL, MGL, Gujarat Gas, Kajaria Ceramics, Chambal Fert (Negative)", "down_companies": "IGL, MGL, Gujarat Gas, Kajaria Ceramics, Deepak Fertilisers (Positive)"},
    {"symbol": "SB=F", "name": "Global Sugar", "up_companies": "Balrampur Chini, Triveni Engg, Shree Renuka, Praj Ind (Positive)", "down_companies": "Varun Beverages, Dabur, Britannia (Positive) | Balrampur Chini, Triveni Engg (Negative)"},
    {"symbol": "CT=F", "name": "Cotton", "up_companies": "Page Industries, KPR Mill, Arvind, Vardhman Textiles (Margin Pressure)", "down_companies": "Vardhman Textiles, KPR Mill, Page Industries, Trident (Margin Boost)"},
]

GLOBAL_TICKERS = [
    ("Nifty 50", "^NSEI"), ("Sensex", "^BSESN"), ("India VIX", "^INDIAVIX"),
    ("S&P 500 (US)", "^GSPC"), ("Nasdaq (US)", "^IXIC"), ("Dow Jones (US)", "^DJI"),
    ("Nikkei 225", "^N225"), ("US 10Y Yield", "^TNX"), ("Dollar Index", "DX-Y.NYB"),
    ("Brent Crude ($)", "BZ=F"), ("Gold ($)", "GC=F"), ("USD/INR", "INR=X"),
]

COMMON_GROUP_PREFIXES = {
    "tata", "adani", "reliance", "bajaj", "birla", "aditya", "mahindra",
    "hdfc", "icici", "sbi", "kotak", "axis", "hero", "larsen", "jsw",
    "jindal", "godrej", "hinduja", "sun", "india", "indian", "bharat",
    "national", "state", "bank", "new", "shri", "sri",
}

HTTP_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
    ),
    "Accept": "application/rss+xml, application/xml, text/xml, */*",
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("indian_stock_news_bot")
DB_LOCK = threading.Lock()


# ---------------------------------------------------------------------------
# Structured AI Output Schemas
# ---------------------------------------------------------------------------

class NewsAnalysis(BaseModel):
    item_index: int
    headline_title: str
    company_name: str
    ticker_or_code: str
    market_cap: Literal["Large Cap", "Mid Cap", "Small Cap", "Micro / SME", "Macro / Sector"]
    category: Literal[
        "Promoter / FII-DII", "Order / Contract", "Results / Turnaround",
        "Govt / Global Policy", "Governance Red Flag", "Rating / USFDA / Index",
        "Upcoming Event", "Corporate Action / Other",
    ]
    impact_score: int = Field(ge=-100, le=100)
    sentiment: Literal["Positive", "Negative", "Neutral"]
    is_red_flag: bool
    is_upcoming_event: bool
    is_sector_wide: bool
    impacted_companies: str
    affected_sectors: str
    is_sme_or_circuit_risk: bool
    event_date: str
    event_type: str
    summary_hinglish: str


class BatchAnalysisResponse(BaseModel):
    results: list[NewsAnalysis]


class MarketOutlookResponse(BaseModel):
    market_bias: Literal["Bullish", "Cautiously Bullish", "Sideways / Volatile", "Cautiously Bearish", "Bearish"]
    nifty_estimate_hinglish: str
    sectors_in_focus: str


class StockEntry(BaseModel):
    official_name: str
    symbol: str


class UserQueryIntent(BaseModel):
    intent_type: Literal[
        "add_watchlist", "set_watchlist_only", "remove_from_watchlist",
        "show_watchlist", "clear_watchlist", "update_settings",
        "reset_to_normal", "price_lookup", "market_prediction",
        "top_stock_picks", "ask_news_query", "buy_sell_query", "unrelated_chat",
    ] = Field(
        description=(
            "'top_stock_picks': user asks for top 5/10 stock picks, F&O picks, or stocks that can go up/down tomorrow (e.g. 'top 10 stock picks for fno', 'top 10 stocks jo kal upar ja sakte he'). "
            "'market_prediction': user asks how Nifty/Sensex will perform tomorrow or asks for closing number/level (e.g. 'kal sensex kitne pe close hoga', 'kal market kaisa rahega'). "
            "'buy_sell_query': user asks buy/sell/target/SL/prediction on a specific stock. "
            "'price_lookup': user asks CMP/PE/EPS/fundamentals of a stock. "
            "'ask_news_query': user asks about today's news/deals/events. "
            "'add_watchlist', 'set_watchlist_only', 'remove_from_watchlist', 'show_watchlist', 'clear_watchlist', 'update_settings', 'reset_to_normal', 'unrelated_chat'."
        )
    )
    stocks: list[StockEntry]
    picks_mode: Literal["bullish", "bearish", "fno", "mixed"] = Field(
        description="For top_stock_picks: 'fno' if F&O requested, 'bearish' if negative/short, else 'bullish'."
    )
    set_digest_enabled: int
    set_cap_filter: Literal["unchanged", "all", "large", "mid", "small"]
    set_min_score: int
    set_instant_mode: Literal["unchanged", "smart", "all"]
    matching_row_ids: list[int]
    answer_hinglish: str


def score_to_horizon_label(score: int) -> str:
    if score >= 75:
        return "1–2 Days me Tezi (Immediate Bullish)"
    if score >= 50:
        return "1 Month ke andar Tezi (Short-Term Bullish)"
    if score >= 25:
        return "1–2 Months me Tezi (Medium-Term Bullish)"
    if score >= 1:
        return "Long Term me Gain (Long-Term Bullish)"
    if score <= -75:
        return "1–2 Days me Giravat (Immediate Bearish)"
    if score <= -50:
        return "1 Month ke andar Giravat (Short-Term Bearish)"
    if score <= -25:
        return "1–2 Months me Giravat (Medium-Term Bearish)"
    if score <= -1:
        return "Long Term me Giravat (Long-Term Bearish)"
    return "Neutral / No Major Impact"


# ---------------------------------------------------------------------------
# SQLite Store (Thread-Safe with Safe Migrations)
# ---------------------------------------------------------------------------

def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.execute("CREATE TABLE IF NOT EXISTS seen_items (item_hash TEXT PRIMARY KEY, source TEXT, title TEXT, score INTEGER, created_at INTEGER)")
    conn.execute("CREATE TABLE IF NOT EXISTS company_cooldown (company_key TEXT PRIMARY KEY, last_alert_at INTEGER)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS digest_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            company_name TEXT, ticker TEXT, market_cap TEXT, category TEXT,
            score INTEGER, event_type TEXT, summary_hinglish TEXT,
            link TEXT, headline_title TEXT, published_ist TEXT, created_at INTEGER
        )
        """
    )
    existing_digest_cols = {row[1] for row in conn.execute("PRAGMA table_info(digest_queue)").fetchall()}
    for cname, cdef in (
        ("market_cap", "TEXT DEFAULT 'Mid Cap'"),
        ("category", "TEXT DEFAULT 'Corporate Action / Other'"),
        ("headline_title", "TEXT DEFAULT ''"),
        ("published_ist", "TEXT DEFAULT ''"),
    ):
        if cname not in existing_digest_cols:
            conn.execute(f"ALTER TABLE digest_queue ADD COLUMN {cname} {cdef}")

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS upcoming_events (
            event_key TEXT PRIMARY KEY, company_name TEXT, event_type TEXT,
            event_date TEXT, score INTEGER, summary_hinglish TEXT, created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS subscribers (
            chat_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, subscribed_at INTEGER,
            instant_mode TEXT DEFAULT 'smart', min_instant_score INTEGER DEFAULT 65,
            instant_cap TEXT DEFAULT 'all', watchlist TEXT DEFAULT '',
            watchlist_only INTEGER DEFAULT 0, digest_enabled INTEGER DEFAULT 1
        )
        """
    )
    existing_sub_cols = {row[1] for row in conn.execute("PRAGMA table_info(subscribers)").fetchall()}
    for cname, cdef in (
        ("instant_mode", "TEXT DEFAULT 'smart'"),
        ("min_instant_score", "INTEGER DEFAULT 65"),
        ("instant_cap", "TEXT DEFAULT 'all'"),
        ("watchlist", "TEXT DEFAULT ''"),
        ("watchlist_only", "INTEGER DEFAULT 0"),
        ("digest_enabled", "INTEGER DEFAULT 1"),
        ("morning_picks_optin", "INTEGER DEFAULT 0"),
        ("only_top_picks", "INTEGER DEFAULT 0"),
        ("capital_inr", "REAL DEFAULT 100000"),
        ("lang", "TEXT DEFAULT 'hinglish'"),
        ("referred_by", "TEXT DEFAULT ''"),
    ):
        if cname not in existing_sub_cols:
            conn.execute(f"ALTER TABLE subscribers ADD COLUMN {cname} {cdef}")

    conn.execute("CREATE TABLE IF NOT EXISTS blocked_users (chat_id TEXT PRIMARY KEY, blocked_at INTEGER)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS stock_picks_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pick_date TEXT,
            horizon_type TEXT,
            company_name TEXT,
            symbol TEXT,
            market_cap TEXT,
            entry_price REAL,
            target_price REAL,
            sl_price REAL,
            timeframe_label TEXT,
            impact_score INTEGER,
            reason TEXT,
            status TEXT DEFAULT 'OPEN',
            last_price REAL DEFAULT 0,
            pct_change REAL DEFAULT 0,
            day_high_pct REAL DEFAULT 0,
            created_at INTEGER
        )
        """
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS user_pick_receipts (chat_id TEXT, pick_date TEXT, PRIMARY KEY (chat_id, pick_date))"
    )
    conn.execute("CREATE TABLE IF NOT EXISTS bot_state (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS user_portfolio (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat_id TEXT,
            symbol TEXT,
            company_name TEXT,
            buy_price REAL,
            qty INTEGER,
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS price_alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat_id TEXT,
            symbol TEXT,
            target_price REAL,
            direction TEXT,
            triggered INTEGER DEFAULT 0,
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS paper_trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat_id TEXT,
            symbol TEXT,
            entry_price REAL,
            qty INTEGER,
            status TEXT DEFAULT 'OPEN',
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS feature_usage (
            feature TEXT PRIMARY KEY,
            hits INTEGER DEFAULT 0
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sent_event_fingerprints (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            stock_key TEXT,
            category TEXT,
            headline_norm TEXT,
            created_at INTEGER
        )
        """
    )

    now = int(time.time())
    for admin_id in ADMIN_CHAT_IDS:
        conn.execute(
            """
            INSERT OR IGNORE INTO subscribers
            (chat_id, username, first_name, subscribed_at, instant_mode, min_instant_score, instant_cap, watchlist, watchlist_only, digest_enabled)
            VALUES (?, 'admin', 'Owner', ?, 'smart', ?, 'all', '', 0, 1)
            """,
            (admin_id, now, DEFAULT_FLASH_SCORE),
        )
    try:
        ph_cols = {r[1] for r in conn.execute("PRAGMA table_info(stock_picks_history)").fetchall()}
        if "day_high_pct" not in ph_cols:
            conn.execute("ALTER TABLE stock_picks_history ADD COLUMN day_high_pct REAL DEFAULT 0")
    except Exception:
        pass
    conn.commit()
    return conn


def get_state(conn: sqlite3.Connection, key: str) -> str | None:
    with DB_LOCK:
        row = conn.execute("SELECT value FROM bot_state WHERE key = ?", (key,)).fetchone()
    return row[0] if row else None


def set_state(conn: sqlite3.Connection, key: str, value: str) -> None:
    with DB_LOCK:
        conn.execute("INSERT OR REPLACE INTO bot_state (key, value) VALUES (?, ?)", (key, value))
        conn.commit()


def is_blocked_user(conn: sqlite3.Connection, chat_id: str) -> bool:
    with DB_LOCK:
        return conn.execute("SELECT 1 FROM blocked_users WHERE chat_id = ?", (chat_id,)).fetchone() is not None


def block_and_remove_user(conn: sqlite3.Connection, target: str) -> str | None:
    t = target.strip().lstrip("@").lower()
    with DB_LOCK:
        matched_id = None
        for cid, uname, fname in conn.execute("SELECT chat_id, username, first_name FROM subscribers").fetchall():
            if cid == target.strip() or (uname and uname.lower() == t) or (fname and fname.lower() == t):
                matched_id = cid
                break
        if not matched_id and target.strip().lstrip("-").isdigit():
            matched_id = target.strip()
        if not matched_id:
            return None
        conn.execute("DELETE FROM subscribers WHERE chat_id = ?", (matched_id,))
        conn.execute("INSERT OR REPLACE INTO blocked_users (chat_id, blocked_at) VALUES (?, ?)", (matched_id, int(time.time())))
        conn.commit()
    return matched_id


def add_subscriber(conn: sqlite3.Connection, chat_id: str, username: str, first_name: str) -> bool:
    if is_blocked_user(conn, chat_id):
        return False
    with DB_LOCK:
        is_new = conn.execute("SELECT 1 FROM subscribers WHERE chat_id = ?", (chat_id,)).fetchone() is None
        if is_new:
            conn.execute(
                """
                INSERT INTO subscribers
                (chat_id, username, first_name, subscribed_at, instant_mode, min_instant_score, instant_cap, watchlist, watchlist_only, digest_enabled)
                VALUES (?, ?, ?, ?, 'smart', ?, 'all', '', 0, 1)
                """,
                (chat_id, username, first_name, int(time.time()), DEFAULT_FLASH_SCORE),
            )
            conn.commit()
    return is_new


def update_subscriber_prefs(
    conn: sqlite3.Connection, chat_id: str,
    instant_mode: str | None = None, min_instant_score: int | None = None,
    instant_cap: str | None = None, watchlist: str | None = None,
    watchlist_only: int | None = None,
    only_top_picks: int | None = None, digest_enabled: int | None = None,
) -> None:
    with DB_LOCK:
        if instant_mode is not None:
            conn.execute("UPDATE subscribers SET instant_mode = ? WHERE chat_id = ?", (instant_mode, chat_id))
        if min_instant_score is not None:
            conn.execute("UPDATE subscribers SET min_instant_score = ? WHERE chat_id = ?", (min_instant_score, chat_id))
        if instant_cap is not None:
            conn.execute("UPDATE subscribers SET instant_cap = ? WHERE chat_id = ?", (instant_cap, chat_id))
        if watchlist is not None:
            conn.execute("UPDATE subscribers SET watchlist = ? WHERE chat_id = ?", (watchlist, chat_id))
        if watchlist_only is not None:
            conn.execute("UPDATE subscribers SET watchlist_only = ? WHERE chat_id = ?", (watchlist_only, chat_id))
        if digest_enabled is not None:
            conn.execute("UPDATE subscribers SET digest_enabled = ? WHERE chat_id = ?", (digest_enabled, chat_id))
        conn.commit()


def remove_subscriber(conn: sqlite3.Connection, chat_id: str) -> None:
    with DB_LOCK:
        conn.execute("DELETE FROM subscribers WHERE chat_id = ?", (chat_id,))
        conn.commit()


def get_all_subscriber_prefs(conn: sqlite3.Connection) -> list[dict]:
    with DB_LOCK:
        rows = conn.execute("SELECT chat_id, instant_mode, min_instant_score, instant_cap, watchlist, watchlist_only, digest_enabled FROM subscribers").fetchall()
    return [
        {
            "chat_id": r[0], "instant_mode": r[1] or "smart",
            "min_instant_score": r[2] if r[2] is not None else DEFAULT_FLASH_SCORE,
            "instant_cap": r[3] or "all", "watchlist": r[4] or "",
            "watchlist_only": int(r[5] or 0), "digest_enabled": int(r[6] if r[6] is not None else 1),
        }
        for r in rows
    ]


def get_subscriber_pref(conn: sqlite3.Connection, chat_id: str) -> dict:
    with DB_LOCK:
        row = conn.execute("SELECT instant_mode, min_instant_score, instant_cap, watchlist, watchlist_only, digest_enabled FROM subscribers WHERE chat_id = ?", (chat_id,)).fetchone()
    if not row:
        return {"instant_mode": "smart", "min_instant_score": DEFAULT_FLASH_SCORE, "instant_cap": "all", "watchlist": "", "watchlist_only": 0, "digest_enabled": 1}
    return {
        "instant_mode": row[0] or "smart", "min_instant_score": row[1] if row[1] is not None else DEFAULT_FLASH_SCORE,
        "instant_cap": row[2] or "all", "watchlist": row[3] or "",
        "watchlist_only": int(row[4] or 0), "digest_enabled": int(row[5] if row[5] is not None else 1),
    }


def make_item_hash(source: str, title: str, link: str) -> str:
    return hashlib.sha256(f"{source}|{title.strip()}|{link.strip()}".encode("utf-8")).hexdigest()


def is_seen(conn: sqlite3.Connection, item_hash: str) -> bool:
    with DB_LOCK:
        return conn.execute("SELECT 1 FROM seen_items WHERE item_hash = ?", (item_hash,)).fetchone() is not None


def mark_seen(conn: sqlite3.Connection, item_hash: str, source: str, title: str, score: int) -> None:
    with DB_LOCK:
        conn.execute("INSERT OR IGNORE INTO seen_items (item_hash, source, title, score, created_at) VALUES (?, ?, ?, ?, ?)", (item_hash, source, title, score, int(time.time())))
        conn.commit()


def normalize_stock_key(company_name: str, ticker: str = "") -> str:
    t = (ticker or "").strip().lower()
    if t and t not in ("n/a", "na", "sector", "macro", "none"):
        return re.sub(r"[^a-z0-9]", "", t)
    name = re.sub(r"\b(ltd|limited|india|private|pvt|corp|corporation|industries|ind)\b", "", (company_name or "").lower())
    return re.sub(r"[^a-z0-9]", "", name)


def is_in_cooldown(conn: sqlite3.Connection, key_name: str, hours: int = COMPANY_COOLDOWN_HOURS) -> bool:
    key = key_name.strip().lower()
    if not key or key in ("n/a", "sector", "macro"):
        return False
    with DB_LOCK:
        row = conn.execute("SELECT last_alert_at FROM company_cooldown WHERE company_key = ?", (key,)).fetchone()
    if not row:
        return False
    return (int(time.time()) - row[0]) < (hours * 3600)


def update_cooldown(conn: sqlite3.Connection, key_name: str) -> None:
    key = key_name.strip().lower()
    if not key or key in ("n/a", "sector", "macro"):
        return
    with DB_LOCK:
        conn.execute("INSERT OR REPLACE INTO company_cooldown (company_key, last_alert_at) VALUES (?, ?)", (key, int(time.time())))
        conn.commit()


# ---------------------------------------------------------------------------
# Live Market Data, Fundamentals (PE/EPS/Target/SL) & Yahoo Stock Resolver
# ---------------------------------------------------------------------------

def fetch_yahoo_quote_details(symbol: str) -> dict | None:
    hit, val = _cache_get(_QUOTE_CACHE, symbol, ttl=60.0)
    if hit:
        return val
    try:
        resp = requests.get(
            f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}",
            params={"range": "5d", "interval": "1d"},
            headers={"User-Agent": HTTP_HEADERS["User-Agent"]},
            timeout=10,
        )
        resp.raise_for_status()
        res = resp.json()["chart"]["result"][0]
        meta = res["meta"]
        price = meta.get("regularMarketPrice")
        prev = meta.get("chartPreviousClose") or meta.get("previousClose")
        if price is None or not prev:
            return None
        pct = (price - prev) / prev * 100.0
        vol = meta.get("regularMarketVolume")
        out_q = {
            "price": float(price), "pct": float(pct),
            "high52": meta.get("fiftyTwoWeekHigh"), "low52": meta.get("fiftyTwoWeekLow"),
            "day_high": meta.get("regularMarketDayHigh"), "day_low": meta.get("regularMarketDayLow"),
            "volume": vol,
        }
        _cache_set(_QUOTE_CACHE, symbol, out_q)
        return out_q
    except Exception:
        return None


def fetch_stock_fundamentals(symbol: str) -> dict:
    """Fetches PE, EPS, Market Cap, Promoter/Insider % from Yahoo quoteSummary when available."""
    out: dict = {}
    for suffix in (".NS", ".BO"):
        try:
            r = requests.get(
                f"https://query2.finance.yahoo.com/v10/finance/quoteSummary/{symbol}{suffix}",
                params={"modules": "summaryDetail,defaultKeyStatistics,majorHoldersBreakdown,financialData"},
                headers={"User-Agent": HTTP_HEADERS["User-Agent"]},
                timeout=8,
            )
            if r.status_code != 200:
                continue
            res = r.json().get("quoteSummary", {}).get("result", [])
            if not res:
                continue
            d = res[0]
            sd = d.get("summaryDetail", {})
            ks = d.get("defaultKeyStatistics", {})
            mh = d.get("majorHoldersBreakdown", {})
            fd = d.get("financialData", {})
            out["pe"] = sd.get("trailingPE", {}).get("fmt")
            out["eps"] = ks.get("trailingEps", {}).get("fmt")
            out["mcap"] = sd.get("marketCap", {}).get("fmt")
            out["promoter_pct"] = mh.get("insidersPercentHeld", {}).get("fmt")
            out["inst_pct"] = mh.get("institutionsPercentHeld", {}).get("fmt")
            out["target_mean"] = fd.get("targetMeanPrice", {}).get("fmt")
            out["roe"] = fd.get("returnOnEquity", {}).get("fmt")
            out["de_ratio"] = fd.get("debtToEquity", {}).get("fmt")
            out["rev_growth"] = fd.get("revenueGrowth", {}).get("fmt")
            out["margins"] = fd.get("profitMargins", {}).get("fmt")
            if any(out.values()):
                return out
        except Exception:
            continue
    return out



def is_duplicate_stock_event(conn: sqlite3.Connection, stock_key: str, category: str, headline: str) -> bool:
    """Blocks identical news across multiple platforms while allowing genuinely different news on same stock."""
    if not stock_key:
        return False
    h_norm = re.sub(r"[^a-z0-9 ]", " ", headline.lower())
    h_norm = re.sub(r"\s+", " ", h_norm).strip()
    cutoff = int(time.time()) - (48 * 3600)
    with DB_LOCK:
        rows = conn.execute(
            "SELECT category, headline_norm FROM sent_event_fingerprints WHERE stock_key = ? AND created_at >= ?",
            (stock_key, cutoff),
        ).fetchall()
    h_tokens = {w for w in h_norm.split() if len(w) >= 3}
    for old_cat, old_h in rows:
        ratio = difflib.SequenceMatcher(None, h_norm, old_h).ratio()
        if ratio >= 0.52:
            return True
        old_tokens = {w for w in old_h.split() if len(w) >= 3}
        if h_tokens and old_tokens:
            overlap = len(h_tokens & old_tokens) / max(1, min(len(h_tokens), len(old_tokens)))
            if overlap >= 0.55 and old_cat == category:
                return True
    return False


def record_sent_stock_event(conn: sqlite3.Connection, stock_key: str, category: str, headline: str) -> None:
    if not stock_key:
        return
    h_norm = re.sub(r"[^a-z0-9 ]", " ", headline.lower())
    h_norm = re.sub(r"\s+", " ", h_norm).strip()
    with DB_LOCK:
        conn.execute(
            "INSERT INTO sent_event_fingerprints (stock_key, category, headline_norm, created_at) VALUES (?, ?, ?, ?)",
            (stock_key, category, h_norm, int(time.time())),
        )
        conn.commit()


def fetch_filing_excerpt(url: str) -> str:
    """Fetches a short text excerpt from a short/ambiguous BSE/NSE/news link to prevent directional guessing."""
    if not url:
        return ""
    if url.lower().endswith(".pdf"):
        return extract_pdf_first_pages(url)
    try:
        r = requests.get(url, headers={"User-Agent": HTTP_HEADERS["User-Agent"]}, timeout=6)
        if r.status_code != 200 or "html" not in r.headers.get("Content-Type", "").lower():
            return ""
        txt = re.sub(r"<script.*?</script>|<style.*?</style>", " ", r.text, flags=re.S | re.I)
        txt = re.sub(r"<[^>]+>", " ", txt)
        txt = html.unescape(re.sub(r"\s+", " ", txt)).strip()
        return txt[:900]
    except Exception:
        return ""


def _calc_ema(values: list[float], period: int) -> float:
    if not values:
        return 0.0
    if len(values) < period:
        return sum(values) / len(values)
    k = 2.0 / (period + 1)
    ema = sum(values[:period]) / period
    for v in values[period:]:
        ema = v * k + ema * (1.0 - k)
    return ema


def _calc_rsi(closes: list[float], period: int = 14) -> float:
    if len(closes) <= period:
        return 50.0
    gains, losses = [], []
    for i in range(1, len(closes)):
        diff = closes[i] - closes[i - 1]
        gains.append(max(diff, 0.0))
        losses.append(max(-diff, 0.0))
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def _calc_atr(highs: list[float], lows: list[float], closes: list[float], period: int = 14) -> float:
    if len(closes) < 2:
        return 0.0
    trs = []
    for i in range(1, len(closes)):
        tr = max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        trs.append(tr)
    if len(trs) < period:
        return sum(trs) / max(1, len(trs))
    atr = sum(trs[:period]) / period
    for tr in trs[period:]:
        atr = (atr * (period - 1) + tr) / period
    return atr


def _parse_float_metric(val) -> float | None:
    if val is None:
        return None
    s = str(val).replace("%", "").replace("₹", "").replace(",", "").strip()
    try:
        return float(s)
    except Exception:
        return None


def score_fundamental_quality(fund: dict) -> tuple[int, list[str]]:
    """Scores core fundamental strength (0-100) from ROE, EPS, D/E, Promoter %, Margins, and PE."""
    score = 50
    notes: list[str] = []
    eps = _parse_float_metric(fund.get("eps"))
    roe = _parse_float_metric(fund.get("roe"))
    de = _parse_float_metric(fund.get("de_ratio"))
    prom = _parse_float_metric(fund.get("promoter_pct"))
    pe = _parse_float_metric(fund.get("pe"))
    margin = _parse_float_metric(fund.get("margins"))

    if eps is not None:
        if eps > 0:
            score += 10
        else:
            score -= 30
            notes.append("Loss-making EPS")
    if roe is not None:
        if roe >= 18:
            score += 15
            notes.append(f"High ROE {roe:.0f}%")
        elif roe >= 12:
            score += 8
            notes.append(f"ROE {roe:.0f}%")
        elif roe < 6:
            score -= 12
    if de is not None:
        de_x = de / 100.0 if de > 10 else de
        if de_x <= 0.5:
            score += 10
            notes.append("Low Debt")
        elif de_x > 1.8:
            score -= 15
            notes.append("High Debt")
    if prom is not None:
        if prom >= 50:
            score += 10
            notes.append(f"Promoter {prom:.0f}%")
        elif prom < 25:
            score -= 8
    if margin is not None and margin >= 10:
        score += 5
    if pe is not None:
        if 8 <= pe <= 35:
            score += 8
        elif pe > 85:
            score -= 10
    return max(0, min(100, score)), notes


def compute_technical_profile(symbol: str) -> dict | None:
    """Computes 1Y OHLCV institutional technicals: EMA20/50/200, RSI14, MACD, Bollinger, ATR14, VCP Dormant Base, 52W Drawdown & Contrarian Setup."""
    for suffix in (".NS", ".BO"):
        try:
            r = requests.get(
                f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}{suffix}",
                params={"range": "1y", "interval": "1d"},
                headers={"User-Agent": HTTP_HEADERS["User-Agent"]},
                timeout=10,
            )
            if r.status_code != 200:
                continue
            res = r.json()["chart"]["result"][0]
            q = res["indicators"]["quote"][0]
            opens = q.get("open") or []
            highs = q.get("high") or []
            lows = q.get("low") or []
            closes = q.get("close") or []
            vols = q.get("volume") or []
            candles = [
                (float(o), float(h), float(l), float(c), float(v or 0))
                for o, h, l, c, v in zip(opens, highs, lows, closes, vols)
                if o is not None and h is not None and l is not None and c is not None
            ]
            if len(candles) < 35:
                continue
            cs = [x[3] for x in candles]
            hs = [x[1] for x in candles]
            ls = [x[2] for x in candles]
            vs = [x[4] for x in candles]
            cmp_p = cs[-1]
            ema20 = _calc_ema(cs, 20)
            ema50 = _calc_ema(cs, 50)
            ema200 = _calc_ema(cs, min(len(cs), 200))
            rsi14 = _calc_rsi(cs, 14)
            atr14 = _calc_atr(hs, ls, cs, 14)
            avg_vol20 = sum(vs[-21:-1]) / 20.0 if len(vs) >= 21 else (sum(vs) / max(1, len(vs)))
            vol_ratio = (vs[-1] / avg_vol20) if avg_vol20 > 0 else 1.0

            ret_5d = ((cmp_p - cs[-6]) / cs[-6] * 100.0) if len(cs) >= 6 and cs[-6] > 0 else 0.0
            ret_30d = ((cmp_p - cs[-22]) / cs[-22] * 100.0) if len(cs) >= 22 and cs[-22] > 0 else 0.0
            high_52w = max(hs)
            drawdown_52w = ((cmp_p - high_52w) / high_52w * 100.0) if high_52w > 0 else 0.0

            s1 = min(ls[-20:])
            s2 = min(ls[-60:]) if len(ls) >= 60 else min(ls)
            r1 = max(hs[-20:])
            r2 = max(hs[-60:]) if len(hs) >= 60 else max(hs)

            range_20d_pct = ((r1 - s1) / cmp_p * 100.0) if cmp_p > 0 else 20.0
            is_dormant_base = (-6.0 <= ret_30d <= 9.0) and (range_20d_pct <= 13.0)
            is_overextended = (ret_5d >= 13.0) or (rsi14 >= 75.0)
            is_contrarian_fear = (drawdown_52w <= -14.0) and (26.0 <= rsi14 <= 49.0) and (cmp_p <= s1 * 1.06 or cmp_p <= ema200 * 1.05)

            if cmp_p > ema20 > ema50:
                trend = "Strong Uptrend"
            elif cmp_p > ema50:
                trend = "Bullish Pullback"
            elif cmp_p > ema20:
                trend = "Early Reversal"
            else:
                trend = "Downtrend / Fear Zone"

            ema12_e, ema26_e = cs[0], cs[0]
            k12, k26 = 2.0 / 13.0, 2.0 / 27.0
            macd_series = []
            for c_val in cs:
                ema12_e = c_val * k12 + ema12_e * (1.0 - k12)
                ema26_e = c_val * k26 + ema26_e * (1.0 - k26)
                macd_series.append(ema12_e - ema26_e)
            macd_state = "Bullish" if macd_series[-1] > _calc_ema(macd_series, 9) else "Bearish"

            sma20 = sum(cs[-20:]) / 20.0
            std20 = math.sqrt(sum((x - sma20) ** 2 for x in cs[-20:]) / 20.0)
            bb_up, bb_lo = sma20 + 2.0 * std20, sma20 - 2.0 * std20
            bb_pos = "Upper Breakout" if cmp_p >= bb_up * 0.99 else ("Lower Support" if cmp_p <= bb_lo * 1.02 else "Mid-Band")

            if is_overextended:
                setup_type = "Overextended FOMO"
                pattern = "Chasing Risk (Skip)"
            elif is_contrarian_fear:
                setup_type = "Contrarian Fear-Reversal"
                pattern = f"Fear Zone Support ({drawdown_52w:.0f}% off 52W High)"
            elif is_dormant_base and cmp_p >= r1 * 0.96:
                setup_type = "Dormant Base Breakout"
                pattern = f"VCP Tight Base ({range_20d_pct:.1f}% band) Breakout"
            elif is_dormant_base:
                setup_type = "Dormant Base Accumulation"
                pattern = f"Quiet 30D Base ({ret_30d:+.1f}%)"
            elif cmp_p >= r2 * 0.985 and vol_ratio >= 1.2:
                setup_type = "Volume Breakout"
                pattern = "60D Volume Breakout"
            else:
                setup_type = "Momentum Pullback"
                pattern = "EMA Support Pullback" if cmp_p > ema50 else "Early Base Turn"

            return {
                "cmp": cmp_p, "ema20": ema20, "ema50": ema50, "ema200": ema200,
                "rsi": rsi14, "atr": atr14, "vol_ratio": vol_ratio,
                "s1": s1, "s2": s2, "r1": r1, "r2": r2,
                "ret_5d": ret_5d, "ret_30d": ret_30d, "drawdown_52w": drawdown_52w,
                "is_dormant_base": is_dormant_base, "is_overextended": is_overextended,
                "is_contrarian_fear": is_contrarian_fear,
                "trend": trend, "pattern": pattern, "setup_type": setup_type,
                "macd": macd_state, "bb_pos": bb_pos,
            }
        except Exception:
            continue
    return None



# ===========================================================================
# 🚀 DEEPX PRO 29-FEATURE INSTITUTIONAL ENGINE
# ===========================================================================

_QUOTE_CACHE: dict[str, tuple[float, dict | None]] = {}
_FUND_CACHE: dict[str, tuple[float, dict]] = {}
_TECH_CACHE: dict[str, tuple[float, dict | None]] = {}
_CACHE_LOCK = threading.Lock()
_UI_WORKERS = ThreadPoolExecutor(max_workers=6)


def _cache_get(store: dict, key: str, ttl: float = 60.0):
    now = time.time()
    with _CACHE_LOCK:
        entry = store.get(key)
        if entry and (now - entry[0]) <= ttl:
            return True, entry[1]
    return False, None


def _cache_set(store: dict, key: str, val) -> None:
    with _CACHE_LOCK:
        if len(store) > 300:
            store.clear()
        store[key] = (time.time(), val)


def track_feature_hit(conn: sqlite3.Connection, feature: str) -> None:
    try:
        with DB_LOCK:
            conn.execute(
                "INSERT INTO feature_usage (feature, hits) VALUES (?, 1) ON CONFLICT(feature) DO UPDATE SET hits = hits + 1",
                (feature[:40],),
            )
            conn.commit()
    except Exception:
        pass


def send_telegram_photo_url(chat_id: str, photo_url: str, caption: str = "") -> int:
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendPhoto",
            json={"chat_id": chat_id, "photo": photo_url, "caption": caption[:950], "parse_mode": "HTML"},
            timeout=15,
        )
        return resp.status_code
    except Exception:
        return 0


def send_telegram_audio_bytes(chat_id: str, audio_bytes: bytes, caption: str = "") -> int:
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendAudio",
            data={"chat_id": chat_id, "caption": caption[:950], "parse_mode": "HTML", "title": "DeepX Market Brief"},
            files={"audio": ("deepx_brief.mp3", io.BytesIO(audio_bytes), "audio/mpeg")},
            timeout=20,
        )
        return resp.status_code
    except Exception:
        return 0


def extract_pdf_first_pages(url: str) -> str:
    """#2 Instant PDF First-Page AI Reader (uses pypdf with graceful fallback)."""
    try:
        from pypdf import PdfReader
    except Exception:
        return ""
    try:
        r = FAST_SESSION.get(url, timeout=8)
        if r.status_code != 200 or len(r.content) > 4_000_000:
            return ""
        reader = PdfReader(io.BytesIO(r.content))
        chunks = []
        for pg in reader.pages[:2]:
            t = pg.extract_text() or ""
            if t.strip():
                chunks.append(t.strip())
        out = re.sub(r"\s+", " ", " ".join(chunks)).strip()
        return out[:1100]
    except Exception:
        return ""


def fetch_bse_direct_json_announcements() -> list[dict[str, str]]:
    """#1 Direct BSE Corporate Filing JSON API (faster than RSS, graceful fallback)."""
    try:
        today_ymd = datetime.now(IST).strftime("%Y%m%d")
        url = (
            "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
            f"?pageno=1&strCat=-1&strPrevDate={today_ymd}&strScrip=&strSearch=P&strToDate={today_ymd}&strType=C"
        )
        r = FAST_SESSION.get(
            url,
            headers={"Referer": "https://www.bseindia.com/", "Origin": "https://www.bseindia.com"},
            timeout=6,
        )
        if r.status_code != 200:
            return []
        table = r.json().get("Table", [])[:15]
        out = []
        for row in table:
            title = f"{row.get('SLONGNAME', '')}: {row.get('NEWSSUB', '')}".strip(": ")
            att = row.get("ATTACHMENTNAME") or ""
            link = f"https://www.bseindia.com/xml-data/corpfiling/AttachLive/{att}" if att else "https://www.bseindia.com/corporates/ann.html"
            out.append({
                "source": "BSE Direct Live Filing",
                "kind": "exchange",
                "title": title,
                "summary": (row.get("HEADLINE") or row.get("MORE") or title)[:400],
                "link": link,
                "published": row.get("NEWS_DT") or datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST"),
                "pub_ts": int(time.time()),
            })
        return out
    except Exception:
        return []


def detect_operator_trap(tech: dict | None, fund: dict) -> str:
    """#9 Operator / Pump-and-Dump Trap Detector."""
    if not tech:
        return ""
    prom = _parse_float_metric(fund.get("promoter_pct"))
    eps = _parse_float_metric(fund.get("eps"))
    if tech.get("ret_5d", 0) >= 14.0 and ((eps is not None and eps <= 0) or (prom is not None and prom < 30)):
        return "🚨 Operator / Pump-Trap Risk (Parabolic move + weak fundamentals)"
    return ""


def compute_order_mcap_badge(text_blob: str, fund: dict) -> str:
    """#11 Order-Book-to-Market-Cap Ratio Materiality Badge."""
    m = re.search(r"(?:rs\.?|₹|inr)\s*([0-9,]+(?:\.[0-9]+)?)\s*(?:cr|crore)", text_blob.lower())
    if not m or not fund.get("mcap"):
        return ""
    try:
        order_cr = float(m.group(1).replace(",", ""))
        mcap_str = str(fund["mcap"]).upper().strip()
        mcap_cr = 0.0
        if mcap_str.endswith("T"):
            mcap_cr = float(mcap_str[:-1]) * 100000.0
        elif mcap_str.endswith("B"):
            mcap_cr = float(mcap_str[:-1]) * 100.0
        elif mcap_str.endswith("M"):
            mcap_cr = float(mcap_str[:-1]) * 0.1
        if mcap_cr > 0:
            ratio = (order_cr / mcap_cr) * 100.0
            if ratio >= 15.0:
                return f"🔥 <b>Order/MCap: {ratio:.1f}% (JACKPOT!)</b>"
            if ratio >= 4.0:
                return f"📊 <b>Order/MCap: {ratio:.1f}% (Material)</b>"
    except Exception:
        pass
    return ""


def send_stock_chart_image(chat_id: str, symbol: str, off_name: str, tech: dict | None) -> None:
    """#15 Zero-RAM QuickChart.io Candlestick/Trend Image with Support/Resistance & EMA20."""
    if not tech:
        return
    try:
        for suffix in (".NS", ".BO"):
            r = FAST_SESSION.get(
                f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}{suffix}",
                params={"range": "1mo", "interval": "1d"},
                timeout=6,
            )
            if r.status_code != 200:
                continue
            res = r.json()["chart"]["result"][0]
            ts_list = res.get("timestamp") or []
            closes = (res["indicators"]["quote"][0].get("close") or [])
            pts = [(datetime.fromtimestamp(t, tz=IST).strftime("%d %b"), round(float(c), 2)) for t, c in zip(ts_list, closes) if c is not None]
            if len(pts) < 5:
                continue
            labels = [p[0] for p in pts[-18:]]
            vals = [p[1] for p in pts[-18:]]
            cfg = {
                "type": "line",
                "data": {
                    "labels": labels,
                    "datasets": [
                        {"label": f"{symbol} Close", "data": vals, "borderColor": "#00c853", "backgroundColor": "rgba(0,200,83,0.12)", "fill": True, "tension": 0.2},
                        {"label": f"Support ₹{tech['s1']:.0f}", "data": [round(tech["s1"], 2)] * len(vals), "borderColor": "#2979ff", "borderDash": [5, 5], "pointRadius": 0},
                        {"label": f"Resistance ₹{tech['r1']:.0f}", "data": [round(tech["r1"], 2)] * len(vals), "borderColor": "#ff1744", "borderDash": [5, 5], "pointRadius": 0},
                    ],
                },
                "options": {"title": {"display": True, "text": f"{off_name} ({symbol}) — {tech['trend']} | RSI {tech['rsi']:.0f}"}},
            }
            chart_url = "https://quickchart.io/chart?w=720&h=400&bkg=white&c=" + quote_plus(json.dumps(cfg))
            send_telegram_photo_url(chat_id, chart_url, f"📈 <b>{html.escape(off_name)} ({html.escape(symbol)})</b> | {html.escape(tech['pattern'])}")
            return
    except Exception:
        pass


def send_voice_market_brief(conn: sqlite3.Connection, chat_id: str) -> None:
    """#21 30-Sec Hinglish Voice Note Market Brief using free gTTS (graceful text fallback)."""
    q_n = fetch_yahoo_quote_details("^NSEI")
    q_s = fetch_yahoo_quote_details("^BSESN")
    q_v = fetch_yahoo_quote_details("^INDIAVIX")
    n_txt = f"Nifty 50 {q_n['price']:.0f} par {q_n['pct']:+.1f} percent" if q_n else "Nifty live data abhi update ho raha hai"
    s_txt = f"Sensex {q_s['price']:.0f} par {q_s['pct']:+.1f} percent" if q_s else ""
    v_txt = f"India VIX {q_v['price']:.1f} par hai." if q_v else ""
    script = f"Namaskar! DeepX Stock News Voice Brief me aapka swagat hai. {n_txt}, {s_txt}. {v_txt} Hamesha stop loss aur strong fundamentals ke sath trade karein."
    try:
        from gtts import gTTS
        buf = io.BytesIO()
        gTTS(text=script, lang="hi", slow=False).write_to_fp(buf)
        status = send_telegram_audio_bytes(chat_id, buf.getvalue(), "🎙️ <b>DeepX 30-Sec Audio Market Brief</b>")
        if status == 200:
            return
    except Exception as exc:
        logger.warning("gTTS voice brief fallback: %s", exc)
    send_telegram_text(chat_id, f"🎙️ <b>DeepX Audio Brief (Text Fallback):</b>\n{html.escape(script)}")


def send_stock_vs_stock_battle(client: genai.Client | None, chat_id: str, sym_a: str, sym_b: str) -> None:
    """#19 Stock vs Stock Battle Mode."""
    ra = resolve_indian_stock_via_yahoo(sym_a)
    rb = resolve_indian_stock_via_yahoo(sym_b)
    na, sa = (ra[0], ra[1]) if ra else (sym_a.title(), sym_a.upper())
    nb, sb = (rb[0], rb[1]) if rb else (sym_b.title(), sym_b.upper())
    ta, tb = compute_technical_profile(sa), compute_technical_profile(sb)
    fa, fb = fetch_stock_fundamentals(sa), fetch_stock_fundamentals(sb)
    fsa, _ = score_fundamental_quality(fa)
    fsb, _ = score_fundamental_quality(fb)

    def fmt_side(name, sym, t, f, fsc):
        cmp_s = f"₹{t['cmp']:,.2f} ({t['trend']}, RSI {t['rsi']:.0f})" if t else "Price N/A"
        return (
            f"🏢 <b>{html.escape(name)} ({html.escape(sym)})</b>\n"
            f"   • CMP/Trend: {cmp_s}\n"
            f"   • PE: {f.get('pe') or 'N/A'} | ROE: {f.get('roe') or 'N/A'} | D/E: {f.get('de_ratio') or 'N/A'} | Prom: {f.get('promoter_pct') or 'N/A'}\n"
            f"   • Core Fundamental Score: <b>{fsc}/100</b>"
        )

    winner = f"{na} ({sa})" if fsa >= fsb else f"{nb} ({sb})"
    msg = (
        f"⚔️ <b>STOCK vs STOCK BATTLE</b>\n━━━━━━━━━━━━━━━━━━\n\n"
        f"{fmt_side(na, sa, ta, fa, fsa)}\n\n"
        f"{fmt_side(nb, sb, tb, fb, fsb)}\n\n"
        f"🏆 <b>Edge Winner:</b> <b>{html.escape(winner)}</b> (Higher Core Fundamental & Trend Balance)\n"
        f"⚠️ <i>Warning: Yeh sirf live fundamental & technical comparison hai, SEBI advice nahi.</i>"
    )
    send_telegram_text(chat_id, msg)


def send_user_portfolio(conn: sqlite3.Connection, chat_id: str) -> None:
    """#16 Personal Portfolio Tracker with live P&L."""
    with DB_LOCK:
        rows = conn.execute("SELECT id, symbol, company_name, buy_price, qty FROM user_portfolio WHERE chat_id = ?", (chat_id,)).fetchall()
    if not rows:
        send_telegram_text(
            chat_id,
            "💼 <b>Aapka Portfolio Khali Hai!</b>\n\nAdd karne ke liye seedhe likhein:\n<i>\"Maine TCS 3800 par 10 shares liye\"</i>",
        )
        return
    lines, tot_inv, tot_cur = [], 0.0, 0.0
    for _pid, sym, cname, bp, qty in rows:
        q = fetch_yahoo_quote_details(f"{sym}.NS") or fetch_yahoo_quote_details(f"{sym}.BO")
        cmp_p = q["price"] if q else bp
        inv = bp * qty
        cur = cmp_p * qty
        pnl = cur - inv
        pct = (pnl / inv * 100.0) if inv > 0 else 0.0
        tot_inv += inv
        tot_cur += cur
        dot = "🟢" if pnl >= 0 else "🔴"
        lines.append(f"{dot} <b>{html.escape(sym)}</b> ({qty} qty): Buy ₹{bp:,.1f} → Now ₹{cmp_p:,.1f} | <b>{pnl:+,.0f} ({pct:+.1f}%)</b>")
    tot_pnl = tot_cur - tot_inv
    tot_pct = (tot_pnl / tot_inv * 100.0) if tot_inv > 0 else 0.0
    send_telegram_text(
        chat_id,
        f"💼 <b>MY LIVE PORTFOLIO</b>\n━━━━━━━━━━━━━━━━━━\n"
        + "\n".join(lines)[:3200]
        + f"\n\n💰 <b>Invested:</b> ₹{tot_inv:,.0f} | <b>Current:</b> ₹{tot_cur:,.0f}\n"
        + f"📊 <b>Total P&L:</b> <b>₹{tot_pnl:+,.0f} ({tot_pct:+.2f}%)</b>",
    )


def send_paper_portfolio(conn: sqlite3.Connection, chat_id: str) -> None:
    """#23 Virtual ₹1,00,000 Paper-Trading Simulator."""
    with DB_LOCK:
        rows = conn.execute("SELECT symbol, entry_price, qty FROM paper_trades WHERE chat_id = ? AND status = 'OPEN'", (chat_id,)).fetchall()
    if not rows:
        send_telegram_text(chat_id, "🎮 <b>Virtual Paper Portfolio (₹1,00,000 Balance)</b>\n\nKisi bhi Top 12 Pick ke niche <b>📈 Paper Buy</b> dabayein aur bina risk ke live P&L test karein!")
        return
    lines, tot_pnl = [], 0.0
    for sym, ep, qty in rows:
        q = fetch_yahoo_quote_details(f"{sym}.NS") or fetch_yahoo_quote_details(f"{sym}.BO")
        cp = q["price"] if q else ep
        pnl = (cp - ep) * qty
        pct = ((cp - ep) / ep * 100.0) if ep > 0 else 0.0
        tot_pnl += pnl
        lines.append(f"{'🟢' if pnl >= 0 else '🔴'} <b>{html.escape(sym)}</b> ({qty} qty): ₹{ep:,.1f} → ₹{cp:,.1f} (<b>{pct:+.1f}%</b> | ₹{pnl:+,.0f})")
    send_telegram_text(
        chat_id,
        f"🎮 <b>LIVE PAPER-TRADING PORTFOLIO</b>\n━━━━━━━━━━━━━━━━━━\n"
        + "\n".join(lines)[:3300]
        + f"\n\n🏆 <b>Virtual P&L:</b> <b>₹{tot_pnl:+,.0f}</b>",
    )


def send_public_accuracy_scorecard(conn: sqlite3.Connection, chat_id: str) -> None:
    """#24 Transparent Public 30-Day Bot Accuracy Scorecard."""
    refresh_open_picks_performance(conn)
    cutoff = int(time.time()) - (30 * 86400)
    with DB_LOCK:
        rows = conn.execute("SELECT symbol, pct_change, status FROM stock_picks_history WHERE created_at >= ?", (cutoff,)).fetchall()
    if not rows:
        send_telegram_text(chat_id, "🏆 <b>DeepX 30-Day Accuracy Scorecard</b>\nAbhi tracking start hui hai — jaise hi picks complete honge, transparent Win Rate yahan dikhega!")
        return
    hits = [r for r in rows if r[2] == "TARGET_HIT"]
    sls = [r for r in rows if r[2] == "SL_HIT"]
    closed = len(hits) + len(sls)
    win_rate = (len(hits) / closed * 100.0) if closed > 0 else 0.0
    best = max(rows, key=lambda x: x[1])
    avg_ret = sum(r[1] for r in rows) / len(rows)
    send_telegram_text(
        chat_id,
        f"🏆 <b>DEEPX PUBLIC ACCURACY SCORECARD (30D)</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"• Total Tracked Picks: <b>{len(rows)}</b>\n"
        f"• 💥 <b>BOOM (Target Hit):</b> {len(hits)} | 🛑 <b>SL Hit:</b> {len(sls)}\n"
        f"• 🎯 <b>Closed Win Rate:</b> <b>{win_rate:.1f}%</b>\n"
        f"• 📈 <b>Avg Return:</b> <b>{avg_ret:+.2f}%</b>\n"
        f"• 🚀 <b>Best Pick:</b> <b>{html.escape(best[0])} ({best[1]:+.2f}%)</b>",
    )


def check_custom_price_alerts(conn: sqlite3.Connection) -> None:
    """#17 Checks all user custom price alerts and rings instantly on hit."""
    with DB_LOCK:
        rows = conn.execute("SELECT id, chat_id, symbol, target_price, direction FROM price_alerts WHERE triggered = 0").fetchall()
    for aid, cid, sym, tp, direction in rows:
        q = fetch_yahoo_quote_details(f"{sym}.NS") or fetch_yahoo_quote_details(f"{sym}.BO")
        if not q:
            continue
        p = q["price"]
        hit = (direction == "above" and p >= tp) or (direction == "below" and p <= tp)
        if hit:
            with DB_LOCK:
                conn.execute("UPDATE price_alerts SET triggered = 1 WHERE id = ?", (aid,))
                conn.commit()
            send_telegram_text(cid, f"🔔 <b>PRICE ALERT HIT: {html.escape(sym)}!</b>\nTarget: ₹{tp:,.2f} | Live Price: <b>₹{p:,.2f} ({q['pct']:+.2f}%)</b>")


def send_sector_rotation_tracker(chat_id: str) -> None:
    """#13 Live Sector Rotation & Money-Flow Tracker."""
    sectors = [
        ("Nifty Bank", "^NSEBANK"), ("Nifty IT", "^CNXIT"), ("Nifty Pharma", "^CNXPHARMA"),
        ("Nifty Auto", "^CNXAUTO"), ("Nifty Metal", "^CNXMETAL"), ("Nifty FMCG", "^CNXFMCG"),
        ("Nifty Energy", "^CNXENERGY"), ("Nifty Realty", "^CNXREALTY"),
    ]
    data = []
    for name, sym in sectors:
        q = fetch_yahoo_quote_details(sym)
        if q:
            data.append((name, q["pct"]))
    if not data:
        send_telegram_text(chat_id, "🔄 Sector Rotation data abhi temporarily unavailable hai.")
        return
    data.sort(key=lambda x: x[1], reverse=True)
    lines = [f"{'🟢' if p >= 0 else '🔴'} <b>{n}:</b> <b>{p:+.2f}%</b>" for n, p in data]
    send_telegram_text(
        chat_id,
        f"🔄 <b>LIVE SECTOR ROTATION & MONEY FLOW</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"🚀 <b>Money Flowing IN:</b> {data[0][0]}, {data[1][0]}\n"
        f"📉 <b>Money Flowing OUT:</b> {data[-1][0]}\n\n" + "\n".join(lines),
    )


def send_premarket_gap_predictor(chat_id: str) -> None:
    """#14 Pre-Market Gap-Up / Gap-Down Predictor."""
    q_n = fetch_yahoo_quote_details("^NSEI")
    q_sp = fetch_yahoo_quote_details("^GSPC")
    q_nk = fetch_yahoo_quote_details("^N225")
    q_vix = fetch_yahoo_quote_details("^INDIAVIX")
    bias_pct = 0.0
    if q_sp:
        bias_pct += 0.55 * q_sp["pct"]
    if q_nk:
        bias_pct += 0.35 * q_nk["pct"]
    est_pts = int(round((q_n["price"] * bias_pct / 100.0))) if q_n else 0
    tag = "🟢 Gap-Up Expected" if est_pts > 25 else ("🔴 Gap-Down Expected" if est_pts < -25 else "⚪ Flat Opening Expected")
    sp_txt = f"{q_sp['pct']:+.2f}%" if q_sp else "N/A"
    nk_txt = f"{q_nk['pct']:+.2f}%" if q_nk else "N/A"
    vx_txt = f"{q_vix['price']:.2f}" if q_vix else "N/A"
    send_telegram_text(
        chat_id,
        f"🌅 <b>PRE-MARKET GAP PREDICTOR</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"• <b>Opening Bias:</b> <b>{tag}</b> (~{est_pts:+d} Nifty pts)\n"
        f"• <b>US S&P 500:</b> {sp_txt} | <b>Nikkei:</b> {nk_txt}\n"
        f"• <b>India VIX:</b> {vx_txt}\n\n"
        f"⚠️ <i>Warning: Global cues par based indicative estimate hai, SEBI advice nahi.</i>",
    )


def send_macro_playbook(chat_id: str) -> None:
    """#29 Macro Event Impact Playbook (RBI / US Fed / Crude / Budget)."""
    send_telegram_text(
        chat_id,
        "🏛️ <b>MACRO EVENT IMPACT PLAYBOOK</b>\n━━━━━━━━━━━━━━━━━━\n"
        "• <b>RBI Rate Cut:</b> 🟢 Real Estate (DLF), Auto (M&M), NBFCs (Bajaj Fin) | 🔴 Short-term NIM dip in PSU Banks\n"
        "• <b>US Fed Rate Cut:</b> 🟢 Indian IT (TCS, Infy), Gold, Metals, FII Inflows\n"
        "• <b>Crude Oil Crash (-3%+):</b> 🟢 Paints (Asian Paints), Aviation (IndiGo), Tyres (MRF), OMCs\n"
        "• <b>INR Weakening (₹ Up):</b> 🟢 IT & Pharma Exporters | 🔴 Importers & Oil Refiners",
    )


def send_admin_stats(conn: sqlite3.Connection, chat_id: str) -> None:
    """#30 Admin Analytics Dashboard."""
    with DB_LOCK:
        sub_cnt = conn.execute("SELECT COUNT(*) FROM subscribers").fetchone()[0]
        port_cnt = conn.execute("SELECT COUNT(*) FROM user_portfolio").fetchone()[0]
        paper_cnt = conn.execute("SELECT COUNT(*) FROM paper_trades").fetchone()[0]
        alert_cnt = conn.execute("SELECT COUNT(*) FROM price_alerts WHERE triggered = 0").fetchone()[0]
        top_feats = conn.execute("SELECT feature, hits FROM feature_usage ORDER BY hits DESC LIMIT 6").fetchall()
    f_lines = "\n".join(f"• <code>{r[0]}</code>: {r[1]} taps" for r in top_feats) or "• Tracking started"
    send_telegram_text(
        chat_id,
        f"👑 <b>DEEPX ADMIN ANALYTICS (/stats)</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"• 👥 Active Subscribers: <b>{sub_cnt}</b>\n"
        f"• 💼 Portfolio Holdings: <b>{port_cnt}</b> | 🎮 Paper Trades: <b>{paper_cnt}</b>\n"
        f"• 🔔 Active Price Alerts: <b>{alert_cnt}</b>\n\n"
        f"<b>Top Used Features:</b>\n{f_lines}",
    )


def compute_target_sl(cmp_price: float, score: int) -> tuple[str, str]:
    """Computes realistic risk-managed Target & Stop-Loss levels from CMP and Impact Score."""
    abs_s = abs(score)
    if abs_s >= 75:
        tgt_pct, sl_pct = 0.06, 0.025
    elif abs_s >= 50:
        tgt_pct, sl_pct = 0.09, 0.035
    else:
        tgt_pct, sl_pct = 0.05, 0.025

    if score >= 0:
        target = cmp_price * (1 + tgt_pct)
        sl = cmp_price * (1 - sl_pct)
    else:
        target = cmp_price * (1 - tgt_pct)
        sl = cmp_price * (1 + sl_pct)
    return f"₹{target:,.2f} ({'+' if score >= 0 else '-'}{tgt_pct*100:.1f}%)", f"₹{sl:,.2f} ({'-' if score >= 0 else '+'}{sl_pct*100:.1f}%)"


def resolve_indian_stocks_candidates(query: str, limit: int = 3) -> list[tuple[str, str, str]]:
    results: list[tuple[str, str, str]] = []
    seen_clean: set[str] = set()
    try:
        resp = requests.get(
            "https://query1.finance.yahoo.com/v1/finance/search",
            params={"q": query, "quotesCount": 10, "newsCount": 0},
            headers={"User-Agent": HTTP_HEADERS["User-Agent"]},
            timeout=10,
        )
        resp.raise_for_status()
        quotes = resp.json().get("quotes", [])
        ns_first = sorted(
            [q for q in quotes if q.get("symbol", "").endswith((".NS", ".BO"))],
            key=lambda x: 0 if x.get("symbol", "").endswith(".NS") else 1,
        )
        for q in ns_first:
            sym = q.get("symbol", "")
            clean_sym = sym.rsplit(".", 1)[0]
            if clean_sym in seen_clean:
                continue
            seen_clean.add(clean_sym)
            name = q.get("longname") or q.get("shortname") or clean_sym
            results.append((name, clean_sym, sym))
            if len(results) >= limit:
                break
    except Exception:
        pass
    return results


def resolve_indian_stock_via_yahoo(query: str) -> tuple[str, str, str] | None:
    cands = resolve_indian_stocks_candidates(query, limit=1)
    return cands[0] if cands else None


# ---------------------------------------------------------------------------
# Telegram Messaging & Main Dashboard
# ---------------------------------------------------------------------------

def safe_join_lines(items: list[str], sep: str = "\n\n", max_len: int = 3600) -> str:
    out: list[str] = []
    cur = 0
    for item in items:
        add_len = len(item) + (len(sep) if out else 0)
        if cur + add_len > max_len:
            break
        out.append(item)
        cur += add_len
    return sep.join(out)


def send_telegram_text(chat_id: str, text: str, reply_markup: dict | None = None) -> int:
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    clean_text = text if len(text) <= 4000 else text[:3950].rsplit("\n", 1)[0]
    payload: dict = {"chat_id": chat_id, "text": clean_text, "parse_mode": "HTML", "disable_web_page_preview": True}
    if reply_markup:
        payload["reply_markup"] = reply_markup
    resp = requests.post(url, json=payload, timeout=15)
    if resp.status_code == 400:
        logger.warning("Telegram HTML 400 for %s: %s — retrying plain text", chat_id, resp.text[:200])
        plain = re.sub(r"<[^>]+>", "", text)[:4000]
        payload_plain: dict = {"chat_id": chat_id, "text": plain, "disable_web_page_preview": True}
        if reply_markup:
            payload_plain["reply_markup"] = reply_markup
        resp = requests.post(url, json=payload_plain, timeout=15)
    return resp.status_code


def answer_callback_query(callback_id: str) -> None:
    try:
        requests.post(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/answerCallbackQuery", json={"callback_query_id": callback_id}, timeout=10)
    except Exception:
        pass


def broadcast_to_subscribers(conn: sqlite3.Connection, subs: list[dict], message: str, reply_markup: dict | None = None) -> int:
    sent_count = 0
    for sub in subs:
        chat_id = sub["chat_id"]
        try:
            status = send_telegram_text(chat_id, message, reply_markup=reply_markup)
            if status == 200:
                sent_count += 1
            elif status == 403:
                remove_subscriber(conn, chat_id)
        except Exception as exc:
            logger.error("Telegram send failed for %s: %s", chat_id, exc)
    return sent_count


def parse_watchlist_entries(wl_str: str) -> list[tuple[str, str]]:
    items: list[tuple[str, str]] = []
    for part in wl_str.split(";"):
        part = part.strip()
        if not part:
            continue
        m = re.match(r"^(.*)\(([^)]+)\)$", part)
        if m:
            items.append((m.group(1).strip(), m.group(2).strip().upper()))
        else:
            items.append((part, part.upper()))
    return items


def format_watchlist_display(wl_str: str) -> str:
    entries = parse_watchlist_entries(wl_str)
    if not entries:
        return "Koi stock nahi"
    return "\n".join(f"• <b>{html.escape(name)}</b> (<code>{html.escape(sym)}</code>)" for name, sym in entries)


def send_main_dashboard(conn: sqlite3.Connection, chat_id: str) -> None:
    pref = get_subscriber_pref(conn, chat_id)
    cap_label = {"all": "All Caps", "large": "Only Large Cap", "mid": "Only Mid Cap", "small": "Only Small Cap"}.get(pref["instant_cap"], pref["instant_cap"])
    dig_label = "On (8:30 PM)" if pref["digest_enabled"] else "Off"
    wl_mode = "Sirf Watchlist Stocks" if pref["watchlist_only"] else "All Market Stocks"
    wl_count = len(parse_watchlist_entries(pref["watchlist"]))

    if pref["instant_mode"] == "all":
        default_desc = "⚡ <b>Alerts Active:</b> Sabhi Stock News (Score 25+) turant milenge."
    else:
        default_desc = (
            f"✅ <b>Live Alerts Chalu Hain!</b>\n"
            f"By default aapko <b>{pref['min_instant_score']}+ Impact Score</b> wali sabhi badi stock news & Watchlist updates turant milenge, "
            f"aur raat <b>8:30 PM</b> par <b>📰 Market Newspaper</b> card aayega (Yes dabane par hi poori summary khulegi)."
        )

    msg = (
        f"📊 <b>DeepX Stock News</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"{default_desc}\n"
        f"• <b>Filter:</b> {cap_label} • <b>8:30 PM Newspaper:</b> {dig_label}\n"
        f"• <b>Watchlist:</b> {wl_mode} ({wl_count} stocks)\n\n"
        f"💬 <b>Seedhe Chat Karke Kuch Bhi Poochhein / Set Karein:</b>\n"
        f"• <i>\"Dreamfolks\"</i> ya <i>\"TCS buy karu?\"</i> (CMP, PE, EPS, Target/SL)\n"
        f"• <i>\"Kal sensex kitne pe close hoga?\"</i> ya <i>\"Top 10 F&O picks\"</i>\n"
        f"• <i>\"HDFC ko watchlist me add karo\"</i>"
    )
    keyboard = {
        "inline_keyboard": [
            [{"text": "🔔 All Alert On (Stock with 65+ impact and watchlist)", "callback_data": "pref:mode_default65"}],
            [{"text": "🔍 Search Live Stock News & Fundamentals", "callback_data": "menu:stock_search"}],
            [
                {"text": f"⭐ My Watchlist ({wl_count})", "callback_data": "menu:watchlist"},
                {"text": "🎯 Top 12 Picks", "callback_data": "menu:top_picks"},
            ],
            [
                {"text": "🚀 Pro Tools (30+ Scanners)", "callback_data": "menu:pro_tools"},
                {"text": "📰 Market Newspaper", "callback_data": "menu:digest_card"},
            ],
            [
                {"text": "⚙️ Settings / Reset", "callback_data": "menu:settings"},
                {"text": "📈 Live Market & VIX", "callback_data": "menu:market"},
            ],
        ]
    }
    send_telegram_text(chat_id, msg, reply_markup=keyboard)


def send_settings_menu(conn: sqlite3.Connection, chat_id: str) -> None:
    pref = get_subscriber_pref(conn, chat_id)
    dig_text = "🔕 Newspaper Band Karein" if pref["digest_enabled"] else "🔔 Newspaper Chalu Karein"
    dig_cb = "pref:digest_off" if pref["digest_enabled"] else "pref:digest_on"
    wl_btn_text = "🌐 All Stocks Mode" if pref["watchlist_only"] else "⭐ Watchlist Mode"
    wl_btn_cb = "pref:wl_off" if pref["watchlist_only"] else "menu:watchlist"

    msg = (
        f"⚙️ <b>Alert Settings</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"• <b>Instant Threshold:</b> {pref['min_instant_score']}+\n"
        f"• <b>Market Cap:</b> {pref['instant_cap'].upper()}\n"
        f"• <b>8:30 PM Newspaper:</b> {'ON' if pref['digest_enabled'] else 'OFF'}\n"
        f"• <b>Watchlist Only:</b> {'YES' if pref['watchlist_only'] else 'NO'}"
    )
    keyboard = {
        "inline_keyboard": [
            [{"text": "🚀 Pro Institutional Tools (30+ Scanners)", "callback_data": "menu:pro_tools"}],
            [
                {"text": "⚡ Sabhi Instant (25+)", "callback_data": "pref:mode_all"},
                {"text": f"🛡️ Default ({DEFAULT_FLASH_SCORE}+)", "callback_data": "pref:mode_default65"},
            ],
            [
                {"text": "🏢 Only Large Cap", "callback_data": "pref:cap_large"},
                {"text": "📊 Only Mid Cap", "callback_data": "pref:cap_mid"},
            ],
            [
                {"text": "🎯 Score 55+ Instant", "callback_data": "pref:score_55"},
                {"text": dig_text, "callback_data": dig_cb},
            ],
            [
                {"text": wl_btn_text, "callback_data": wl_btn_cb},
                {"text": "📊 Score Guide (65+)", "callback_data": "menu:score_guide"},
            ],
            [
                {"text": "🌐 Language (Hinglish/Hindi/EN/GU)", "callback_data": "pref:lang_cycle"},
                {"text": "🔄 Reset Default", "callback_data": "pref:reset_ask"},
            ],
        ]
    }
    send_telegram_text(chat_id, msg, reply_markup=keyboard)


# ---------------------------------------------------------------------------
# 🚀 30+ PRO INSTITUTIONAL TOOLS HUB (5 Categories)
# ---------------------------------------------------------------------------

def send_pro_tools_hub(chat_id: str) -> None:
    msg = (
        "🚀 <b>PRO INSTITUTIONAL TOOLS (30+ Scanners)</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "Yeh institutional-grade tools aur filters aaj ke live market data par kaam karte hain — apni category chunein:"
    )
    kb = {
        "inline_keyboard": [
            [{"text": "🕵️ Smart Money & Forensic Scans (6 Tools)", "callback_data": "procat:forensic"}],
            [{"text": "📈 Momentum, F&O & Valuation Scans (6 Tools)", "callback_data": "procat:momentum"}],
            [{"text": "🛢️ Commodity, Macro & VIX Radar (6 Tools)", "callback_data": "procat:macro"}],
            [{"text": "📅 Catalysts, Orders & Events (6 Tools)", "callback_data": "procat:events"}],
            [{"text": "🤖 AI Quant & Tomorrow Predictions (6 Tools)", "callback_data": "procat:quant"}],
        ]
    }
    send_telegram_text(chat_id, msg, reply_markup=kb)


def send_pro_category_menu(chat_id: str, cat: str) -> None:
    menus = {
        "forensic": (
            "🕵️ <b>Smart Money & Forensic Scans</b>",
            [
                [{"text": "🚨 Governance Red Flags", "callback_data": "pro:red_flags"}, {"text": "💰 Promoter Buying", "callback_data": "pro:promoter_buy"}],
                [{"text": "🏦 FII/DII Block Deals", "callback_data": "pro:block_deals"}, {"text": "🔒 Dilution & Lock-in Risk", "callback_data": "pro:dilution"}],
                [{"text": "⚠️ Rating Cuts & NCLT", "callback_data": "pro:rating_cut"}, {"text": "💎 Turnaround & Debt-Free", "callback_data": "pro:turnaround"}],
            ],
        ),
        "momentum": (
            "📈 <b>Momentum, F&O & Valuation Scans</b>",
            [
                [{"text": "🎰 Top 10 F&O Picks", "callback_data": "pro:fno_top10"}, {"text": "🚀 Top 10 Bullish Picks", "callback_data": "pro:bull_top10"}],
                [{"text": "🐻 Top 10 Bearish / Avoid", "callback_data": "pro:bear_top10"}, {"text": "📊 Fundamental Check Guide", "callback_data": "pro:fund_guide"}],
                [{"text": "💎 Small-Cap Gems (45+)", "callback_data": "pro:small_gems"}, {"text": "🏢 Large-Cap Safe Picks", "callback_data": "pro:large_picks"}],
            ],
        ),
        "macro": (
            "🛢️ <b>Commodity, Macro & VIX Radar</b>",
            [
                [{"text": "🛢️ Crude Oil Stock Map", "callback_data": "pro:crude_map"}, {"text": "🔌 Copper & Metal Map", "callback_data": "pro:copper_map"}],
                [{"text": "😱 India VIX Fear Gauge", "callback_data": "pro:vix_gauge"}, {"text": "💵 US 10Y Yield & INR", "callback_data": "pro:yield_inr"}],
                [{"text": "🏛️ Govt & RBI Policy Impact", "callback_data": "pro:policy_map"}, {"text": "💊 USFDA & Pharma Radar", "callback_data": "pro:pharma_radar"}],
            ],
        ),
        "events": (
            "📅 <b>Catalysts, Orders & Events</b>",
            [
                [{"text": "📅 Results & Board Meetings", "callback_data": "menu:events"}, {"text": "🎁 Buyback, Bonus & Split", "callback_data": "pro:corp_actions"}],
                [{"text": "🏆 Big Order Wins", "callback_data": "pro:orders"}, {"text": "🏗️ Capex & New Plants", "callback_data": "pro:capex"}],
                [{"text": "🌐 Index & MSCI Flows", "callback_data": "pro:index_flows"}, {"text": "📋 Brokerage Upgrades", "callback_data": "pro:upgrades"}],
            ],
        ),
        "quant": (
            "🤖 <b>AI Quant & Tomorrow Predictions</b>",
            [
                [{"text": "🎯 Today Top 10-12 Picks", "callback_data": "picks:send_today"}, {"text": "📊 Compare Last List", "callback_data": "picks:compare_last"}],
                [{"text": "📅 Monthly Picks Report", "callback_data": "picks:monthly_report"}, {"text": "🎯 Sensex / Nifty Range", "callback_data": "pro:index_range"}],
                [{"text": "🛡️ Stress-Test My Watchlist", "callback_data": "pro:stress_test"}, {"text": "📊 All Positive News", "callback_data": "digest:positive"}],
                [{"text": "🔥 Contrarian & Base-Breakout Radar", "callback_data": "pro:alpha_radar"}, {"text": "🕵️ Stealth Accumulation", "callback_data": "pro:stealth_accum"}],
                [{"text": "💎 Panic-Dip Strong Stocks", "callback_data": "pro:panic_dip"}, {"text": "🚀 52W Blue-Sky Breakouts", "callback_data": "pro:bluesky_52w"}],
                [{"text": "🔄 Sector Rotation Flow", "callback_data": "pro:sector_rotation"}, {"text": "🌅 Pre-Market Gap Predict", "callback_data": "pro:gap_predictor"}],
                [{"text": "🎙️ 30s Audio Brief", "callback_data": "pro:voice_brief"}, {"text": "🏆 Bot 30D Accuracy", "callback_data": "pro:accuracy"}],
                [{"text": "🆕 IPO GMP & Verdict", "callback_data": "pro:ipo_tracker"}, {"text": "🐋 Ace Investor Deals", "callback_data": "pro:ace_deals"}],
                [{"text": "🔥 Insider Buy Streak", "callback_data": "pro:insider_streak"}, {"text": "🏛️ Macro Playbook", "callback_data": "pro:macro_playbook"}],
                [{"text": "📊 Earnings Surprise", "callback_data": "pro:earnings_surprise"}, {"text": "🛡️ Watchlist Shield", "callback_data": "pro:watchlist_shield"}],
                [{"text": "🔴 All Negative News", "callback_data": "digest:negative"}, {"text": "⬅️ Back to Pro Hub", "callback_data": "menu:pro_tools"}],
            ],
        ),
    }
    title, rows = menus.get(cat, menus["forensic"])
    rows_out = list(rows)
    if not any("menu:pro_tools" in str(r) for r in rows_out):
        rows_out.append([{"text": "⬅️ Back to Pro Hub", "callback_data": "menu:pro_tools"}])
    send_telegram_text(chat_id, f"{title}\nTap any scanner:", reply_markup={"inline_keyboard": rows_out})


def run_pro_tool_action(client: genai.Client, conn: sqlite3.Connection, chat_id: str, tool: str) -> None:
    """Executes every Pro Tool button cleanly using live data & digest_queue."""
    keyword_map = {
        "red_flags": ("🚨 Governance Red Flags", "red flag|insolvency|resignation|cfo|auditor|sebi|pledge|cirp|default", -1),
        "promoter_buy": ("💰 Promoter Buying", "promoter|stake|acquire|open market|trading plan", 1),
        "block_deals": ("🏦 FII/DII Block Deals", "block deal|bulk deal|fii|dii|stake", 0),
        "dilution": ("🔒 Dilution & Lock-in Risk", "qip|preferential|rights issue|lock-in|fund raising|ofss|offer for sale", 0),
        "rating_cut": ("⚠️ Rating Cuts & NCLT", "downgrade|nclt|cirp|default|crisil|icra|care", -1),
        "turnaround": ("💎 Turnaround & Debt-Free", "turnaround|debt free|debt-free|profit|margin|expansion", 1),
        "corp_actions": ("🎁 Buyback, Bonus & Split", "buyback|bonus|split|dividend", 1),
        "orders": ("🏆 Big Order Wins", "order|contract|award|kptcl|railway|defence", 1),
        "capex": ("🏗️ Capex & New Plants", "capex|plant|commissioning|commercial production|capacity", 1),
        "index_flows": ("🌐 Index & MSCI Flows", "msci|ftse|nifty|index|inclusion", 0),
        "upgrades": ("📋 Brokerage & Rating Upgrades", "upgrade|nomura|jefferies|nuvama|buy|target|crisil|icra", 1),
        "policy_map": ("🏛️ Govt & RBI Policy Impact", "rbi|sebi|govt|pli|tariff|duty|policy|gst", 0),
        "pharma_radar": ("💊 USFDA & Pharma Radar", "usfda|pharma|eir|form 483|api|drug", 0),
    }
    if tool in keyword_map:
        title, regex, sign_filter = keyword_map[tool]
        cutoff = int(time.time()) - (24 * 3600)
        with DB_LOCK:
            rows = conn.execute(
                "SELECT company_name, ticker, market_cap, score, headline_title, summary_hinglish, link, published_ist, created_at FROM digest_queue WHERE created_at >= ? ORDER BY ABS(score) DESC",
                (cutoff,),
            ).fetchall()
        matched = []
        seen = set()
        for r in rows:
            if sign_filter == 1 and r[3] <= 0:
                continue
            if sign_filter == -1 and r[3] >= 0:
                continue
            blob = f"{r[0]} {r[4]} {r[5]}".lower()
            if re.search(regex, blob):
                sk = normalize_stock_key(r[0], r[1])
                if sk and sk in seen:
                    continue
                if sk:
                    seen.add(sk)
                matched.append(r)
        if not matched:
            # Live Google News RSS fallback for this Pro Scanner so every tool always works!
            live_queries = {
                "red_flags": "SEBI penalty OR CFO resignation OR NCLT OR default India stock",
                "promoter_buy": "promoter stake increase OR promoter buying NSE BSE",
                "block_deals": "bulk deal OR block deal NSE BSE India stock",
                "dilution": "QIP OR rights issue OR anchor lock-in India stock",
                "rating_cut": "credit rating downgrade OR NCLT India stock",
                "turnaround": "turnaround profit OR debt free India stock",
                "corp_actions": "share buyback OR bonus issue OR stock split India",
                "orders": "bags order OR wins contract crore India stock",
                "capex": "commercial production OR capex expansion India stock",
                "index_flows": "MSCI inclusion OR Nifty rebalance India stock",
                "upgrades": "brokerage upgrade target price India stock",
                "policy_map": "PLI scheme OR RBI policy OR import duty India stock",
                "pharma_radar": "USFDA approval OR EIR OR Form 483 India pharma stock",
            }
            q_str = live_queries.get(tool, "India stock market breaking news")
            try:
                r = FAST_SESSION.get(
                    f"https://news.google.com/rss/search?q={quote_plus(q_str + ' when:1d')}&hl=en-IN&gl=IN&ceid=IN:en",
                    timeout=10,
                )
                r.raise_for_status()
                live_entries = filter_fresh_24h_entries(feedparser.parse(r.content).entries)[:5]
                if live_entries:
                    live_lines = []
                    for e in live_entries[:5]:
                        raw_t = (e.get("title") or "").strip()
                        if not raw_t:
                            continue
                        short_t = raw_t[:115].rstrip(" ,.;-") + ("..." if len(raw_t) > 115 else "")
                        live_lines.append(
                            f"• <a href=\"{html.escape(e.get('link', ''))}\"><b>{html.escape(short_t)}</b></a> (🕒 {html.escape(format_published_ist(e))})"
                        )
                    send_telegram_text(
                        chat_id,
                        f"{title} (Live Market Scan)\n━━━━━━━━━━━━━━━━━━\n\n" + safe_join_lines(live_lines, max_len=3600),
                    )
                    return
            except Exception as exc:
                logger.warning("Pro tool live fallback failed for %s: %s", tool, exc)
            send_telegram_text(chat_id, f"{title}\n\nAbhi is scanner me koi fresh news nahi mili — thodi der me dobara check karein.")
            return
        lines = []
        for cname, ticker, mcap, score, htitle, summ, link, pub_ist, cts in matched[:6]:
            dot = "🟢" if score >= 0 else "🔴"
            s_clean = (summ or "").strip()
            short_summ = s_clean[:105].rstrip(" ,.;") + ("..." if len(s_clean) > 105 else "")
            lines.append(
                f"{dot} <a href=\"{html.escape(link)}\"><b>{html.escape(cname)}</b></a> ({html.escape(ticker)} • {score:+d}) — <b>{html.escape(htitle)}</b>\n   <i>{html.escape(short_summ)}</i>"
            )
        send_telegram_text(chat_id, f"{title} ({len(matched)} Found)\n━━━━━━━━━━━━━━━━━━\n\n" + safe_join_lines(lines, max_len=3600))
        return

    if tool == "small_gems":
        send_filtered_digest(conn, chat_id, "small cap 45")
        return
    if tool == "large_picks":
        send_filtered_digest(conn, chat_id, "large cap 30 positive")
        return
    if tool == "fund_guide":
        send_telegram_text(chat_id, "📊 <b>Fundamental & Target/SL Check:</b>\nBas kisi bhi stock ka naam likh kar bhejein (jaise <i>\"Tata Steel\"</i> ya <i>\"Dreamfolks\"</i>) — bot live CMP, PE, EPS, 52W Range aur Target/SL nikal dega!")
        return
    if tool == "crude_map":
        q = fetch_yahoo_quote_details("BZ=F")
        p_txt = f"Brent Crude: <b>${q['price']:,.2f} ({q['pct']:+.2f}%)</b>\n\n" if q else ""
        send_telegram_text(chat_id, f"🛢️ <b>CRUDE OIL SENSITIVITY MAP</b>\n━━━━━━━━━━━━━━━━━━\n{p_txt}• <b>Crude Up = Positive:</b> ONGC, Oil India\n• <b>Crude Up = Negative:</b> Asian Paints, Berger, IndiGo, MRF, BPCL, HPCL\n• <b>Crude Down = Margin Boom:</b> Paints, Tyres, Aviation & Adhesives")
        return
    if tool == "copper_map":
        q = fetch_yahoo_quote_details("HG=F")
        p_txt = f"Copper: <b>${q['price']:,.2f} ({q['pct']:+.2f}%)</b>\n\n" if q else ""
        send_telegram_text(chat_id, f"🔌 <b>COPPER & METAL SENSITIVITY MAP</b>\n━━━━━━━━━━━━━━━━━━\n{p_txt}• <b>Copper Up = Positive:</b> Hindalco, Vedanta, Hindustan Copper\n• <b>Copper Up = Margin Pressure:</b> Polycab, KEI Industries, Havells")
        return
    if tool == "vix_gauge":
        q = fetch_yahoo_quote_details("^INDIAVIX")
        if not q:
            send_telegram_text(chat_id, "😱 India VIX live data abhi unavailable hai.")
            return
        vix = q["price"]
        regime = "Calm / Complacent (Trend Safe)" if vix < 13 else ("Normal Volatility" if vix < 18 else "High Fear / Crash Risk — Strict Stop-Loss!")
        daily_range = vix / math.sqrt(252)
        send_telegram_text(
            chat_id,
            f"😱 <b>INDIA VIX FEAR & VOLATILITY GAUGE</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"• <b>India VIX:</b> {vix:.2f} (<b>{q['pct']:+.2f}%</b>)\n"
            f"• <b>Market Regime:</b> {regime}\n"
            f"• <b>Implied Daily Nifty/Sensex Swing:</b> ±{daily_range:.2f}%",
        )
        return
    if tool == "yield_inr":
        q_y = fetch_yahoo_quote_details("^TNX")
        q_d = fetch_yahoo_quote_details("DX-Y.NYB")
        q_i = fetch_yahoo_quote_details("INR=X")
        lines = []
        if q_y:
            lines.append(f"• <b>US 10Y Yield:</b> {q_y['price']:.2f}% ({q_y['pct']:+.2f}%) — 4.5%+ FII outflow pressure")
        if q_d:
            lines.append(f"• <b>Dollar Index (DXY):</b> {q_d['price']:.2f} ({q_d['pct']:+.2f}%)")
        if q_i:
            lines.append(f"• <b>USD/INR:</b> ₹{q_i['price']:.2f} ({q_i['pct']:+.2f}%) — Weak INR helps IT & Pharma")
        body = "\n".join(lines) if lines else "Live Yield/Currency quotes abhi temporarily unavailable hain — thodi der me try karein."
        send_telegram_text(chat_id, "💵 <b>GLOBAL YIELD & CURRENCY RADAR</b>\n━━━━━━━━━━━━━━━━━━\n" + body)
        return
    if tool == "fno_top10":
        send_top_stock_picks(client, conn, chat_id, "fno", "Kal ke Top 10 F&O Stock Picks")
        return
    if tool == "bull_top10":
        send_top_stock_picks(client, conn, chat_id, "bullish", "Kal ke Top 10 Bullish Stock Picks")
        return
    if tool == "bear_top10":
        send_top_stock_picks(client, conn, chat_id, "bearish", "Kal ke Top 10 Bearish / Avoid Stocks")
        return
    if tool == "index_range" or tool == "tomorrow_mkt":
        send_deep_market_prediction(client, conn, chat_id, "Kal Sensex aur Nifty ki closing range aur deep prediction batao")
        return
    if tool == "stress_test":
        pref = get_subscriber_pref(conn, chat_id)
        entries = parse_watchlist_entries(pref["watchlist"])
        if not entries:
            send_telegram_text(chat_id, "🛡️ Stress-Test ke liye pehle apni Watchlist me 1-2 stocks add karein (jaise <i>\"HDFC add karo\"</i>).")
            return
        lines = []
        for name, sym in entries[:8]:
            q = fetch_yahoo_quote_details(f"{sym}.NS") or fetch_yahoo_quote_details(f"{sym}.BO")
            p_str = f"₹{q['price']:,.2f} ({q['pct']:+.2f}%)" if q else "Price N/A"
            lines.append(f"• <b>{html.escape(name)} ({html.escape(sym)})</b>: {p_str}")
        send_telegram_text(
            chat_id,
            "🛡️ <b>WATCHLIST PORTFOLIO STRESS-TEST</b>\n━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines) + "\n\n⚠️ <i>Hamesha stop-loss aur position sizing maintain rakhein.</i>",
        )
        return
    if tool == "alpha_radar":
        send_telegram_text(chat_id, "🧠 <i>Scanning Contrarian Fear-Zone & Dormant Base-Breakout setups...</i>")
        cutoff = int(time.time()) - (72 * 3600)
        with DB_LOCK:
            rows = conn.execute(
                "SELECT company_name, ticker, market_cap, score, headline_title FROM digest_queue WHERE created_at >= ? AND score >= 15 ORDER BY score DESC LIMIT 60",
                (cutoff,),
            ).fetchall()
        unique_cands = []
        seen_r: set[str] = set()
        for cname, ticker, mcap, score, htitle in rows:
            if mcap == "Macro / Sector" or ticker in ("SECTOR", "MACRO", "N/A", ""):
                continue
            if ticker in seen_r:
                continue
            seen_r.add(ticker)
            unique_cands.append((cname, ticker, mcap, score, htitle))
            if len(unique_cands) >= 12:
                break

        def _eval_alpha(item_t):
            cname, ticker, _mcap, _score, htitle = item_t
            tech = compute_technical_profile(ticker)
            if not tech or tech["is_overextended"]:
                return None
            if not (tech["is_contrarian_fear"] or tech["is_dormant_base"]):
                return None
            fund = fetch_stock_fundamentals(ticker)
            f_score, f_notes = score_fundamental_quality(fund)
            if f_score < 50:
                return None
            badge = "🔥 Fear-Zone Reversal" if tech["is_contrarian_fear"] else "🚀 Dormant Base Breakout"
            return (
                f"• <b>{html.escape(cname)} ({html.escape(ticker)})</b> — <b>{badge}</b>\n"
                f"   💰 CMP: ₹{tech['cmp']:,.2f} | RSI: {tech['rsi']:.0f} | 52W Off: {tech['drawdown_52w']:.0f}% | Fund: {f_score}/100\n"
                f"   📝 <i>{html.escape(htitle[:90])} ({', '.join(f_notes[:2]) or 'Solid Base'})</i>"
            )

        found_lines = []
        if unique_cands:
            with ThreadPoolExecutor(max_workers=4) as pool:
                for res_line in pool.map(_eval_alpha, unique_cands):
                    if res_line:
                        found_lines.append(res_line)
                    if len(found_lines) >= 6:
                        break
        if found_lines:
            send_telegram_text(
                chat_id,
                "🧠 <b>CONTRARIAN & DORMANT BASE-BREAKOUT RADAR</b>\n━━━━━━━━━━━━━━━━━━\n"
                "Strong Fundamentals + Fear/Quiet Base (No FOMO Chasing):\n\n"
                + safe_join_lines(found_lines, max_len=3500)
                + "\n\n⚠️ <i>Warning: Yeh institutional technical+fundamental filter hai, SEBI advice nahi.</i>",
            )
        else:
            send_telegram_text(
                chat_id,
                "🧠 <b>CONTRARIAN & DORMANT BASE-BREAKOUT RADAR</b>\n━━━━━━━━━━━━━━━━━━\n"
                "Abhi koi stock strict <b>Fear-Zone Reversal</b> ya <b>Dormant Base-Breakout</b> filter (Strong Fundamentals + No FOMO) me qualify nahi hua — naya catalyst aate hi yahan update ho jayega!",
            )
        return
    if tool == "stealth_accum":
        track_feature_hit(conn, "pro:stealth_accum")
        cutoff = int(time.time()) - (72 * 3600)
        with DB_LOCK:
            rows = conn.execute("SELECT DISTINCT company_name, ticker FROM digest_queue WHERE created_at >= ? AND ticker NOT IN ('N/A','SECTOR','MACRO','') LIMIT 12", (cutoff,)).fetchall()
        found = []
        for cname, sym in rows:
            t = compute_technical_profile(sym)
            if t and abs(t["ret_5d"]) <= 4.0 and t["vol_ratio"] >= 1.8:
                found.append(f"• <b>{html.escape(cname)} ({html.escape(sym)})</b>: 5D {t['ret_5d']:+.1f}% | Vol <b>{t['vol_ratio']:.1f}x</b> | CMP ₹{t['cmp']:,.1f}")
        send_telegram_text(chat_id, "🕵️ <b>STEALTH ACCUMULATION RADAR</b>\n━━━━━━━━━━━━━━━━━━\n" + ("\n".join(found) if found else "Abhi koi 2x+ Stealth Volume + Flat Price setup qualify nahi hua."))
        return
    if tool == "panic_dip":
        track_feature_hit(conn, "pro:panic_dip")
        cutoff = int(time.time()) - (72 * 3600)
        with DB_LOCK:
            rows = conn.execute("SELECT DISTINCT company_name, ticker FROM digest_queue WHERE created_at >= ? AND score >= 0 AND ticker NOT IN ('N/A','SECTOR','MACRO','') LIMIT 12", (cutoff,)).fetchall()
        found = []
        for cname, sym in rows:
            q = fetch_yahoo_quote_details(f"{sym}.NS") or fetch_yahoo_quote_details(f"{sym}.BO")
            if q and q["pct"] <= -3.5:
                f = fetch_stock_fundamentals(sym)
                fsc, _ = score_fundamental_quality(f)
                if fsc >= 55:
                    found.append(f"• <b>{html.escape(cname)} ({html.escape(sym)})</b>: <b>{q['pct']:+.1f}%</b> today | Fund Score: <b>{fsc}/100</b> | CMP ₹{q['price']:,.1f}")
        send_telegram_text(chat_id, "💎 <b>PANIC-CRASH STRONG FUNDAMENTAL DIPS</b>\n━━━━━━━━━━━━━━━━━━\n" + ("\n".join(found) if found else "Abhi koi strong-fundamental stock -3.5%+ panic dip me nahi hai."))
        return
    if tool == "bluesky_52w":
        track_feature_hit(conn, "pro:bluesky_52w")
        cutoff = int(time.time()) - (72 * 3600)
        with DB_LOCK:
            rows = conn.execute("SELECT DISTINCT company_name, ticker FROM digest_queue WHERE created_at >= ? AND score >= 25 AND ticker NOT IN ('N/A','SECTOR','MACRO','') LIMIT 12", (cutoff,)).fetchall()
        found = []
        for cname, sym in rows:
            t = compute_technical_profile(sym)
            if t and t["drawdown_52w"] >= -3.5:
                found.append(f"• <b>{html.escape(cname)} ({html.escape(sym)})</b>: CMP ₹{t['cmp']:,.1f} ({t['drawdown_52w']:+.1f}% from 52W High) | Vol {t['vol_ratio']:.1f}x")
        send_telegram_text(chat_id, "🚀 <b>52-WEEK HIGH BLUE-SKY BREAKOUTS</b>\n━━━━━━━━━━━━━━━━━━\n" + ("\n".join(found) if found else "Abhi koi 52W High Blue-Sky Breakout fresh catalyst ke sath nahi mila."))
        return
    if tool == "sector_rotation":
        track_feature_hit(conn, "pro:sector_rotation")
        send_sector_rotation_tracker(chat_id)
        return
    if tool == "gap_predictor":
        track_feature_hit(conn, "pro:gap_predictor")
        send_premarket_gap_predictor(chat_id)
        return
    if tool == "voice_brief":
        track_feature_hit(conn, "pro:voice_brief")
        send_voice_market_brief(conn, chat_id)
        return
    if tool == "accuracy":
        track_feature_hit(conn, "pro:accuracy")
        send_public_accuracy_scorecard(conn, chat_id)
        return
    if tool == "macro_playbook":
        track_feature_hit(conn, "pro:macro_playbook")
        send_macro_playbook(chat_id)
        return
    if tool in ("ipo_tracker", "ace_deals", "insider_streak", "earnings_surprise"):
        track_feature_hit(conn, f"pro:{tool}")
        q_map = {
            "ipo_tracker": ("🆕 IPO GMP & SUBSCRIPTION TRACKER", "India IPO GMP subscription status listing gain"),
            "ace_deals": ("🐋 ACE INVESTOR & MF BULK DEALS", "Ashish Kacholia OR Mukul Agrawal OR Quant Mutual Fund bulk deal NSE BSE"),
            "insider_streak": ("🔥 INSIDER PROMOTER BUYING STREAK", "promoter open market purchase stake increase NSE BSE"),
            "earnings_surprise": ("📊 EARNINGS SURPRISE & MARGIN EXPANSION", "net profit jumps EBITDA margin expansion Q1 OR Q2 OR Q3 OR Q4 India stock"),
        }
        ttl, qs = q_map[tool]
        try:
            r = FAST_SESSION.get(f"https://news.google.com/rss/search?q={quote_plus(qs + ' when:1d')}&hl=en-IN&gl=IN&ceid=IN:en", timeout=8)
            entries = filter_fresh_24h_entries(feedparser.parse(r.content).entries)[:5] if r.status_code == 200 else []
        except Exception:
            entries = []
        if entries:
            lines = [
                f"• <a href=\"{html.escape(e.get('link',''))}\"><b>{html.escape(e.get('title','')[:110])}</b></a>\n   🕒 {html.escape(format_published_ist(e))}"
                for e in entries if e.get("title")
            ]
            send_telegram_text(chat_id, f"{ttl} (Last 24h)\n━━━━━━━━━━━━━━━━━━\n\n" + safe_join_lines(lines, max_len=3500))
        else:
            send_telegram_text(chat_id, f"{ttl}\n\nAaj (pichle 24 ghante me) is category me koi fresh news/update nahi aaya hai.")
        return
    if tool == "watchlist_shield":
        track_feature_hit(conn, "pro:watchlist_shield")
        pref = get_subscriber_pref(conn, chat_id)
        wl = parse_watchlist_entries(pref["watchlist"])
        if not wl:
            send_telegram_text(chat_id, "🛡️ Watchlist Shield ke liye pehle 1–2 stocks watchlist me add karein.")
            return
        lines = []
        for nm, sm in wl[:8]:
            t = compute_technical_profile(sm)
            f = fetch_stock_fundamentals(sm)
            trap = detect_operator_trap(t, f)
            status_s = trap or (f"{t['trend']} | RSI {t['rsi']:.0f}" if t else "Data N/A")
            lines.append(f"• <b>{html.escape(nm)} ({html.escape(sm)})</b>: {status_s}")
        send_telegram_text(chat_id, "🛡️ <b>WATCHLIST HEALTH & RED-FLAG SHIELD</b>\n━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines))
        return
    send_telegram_text(chat_id, "ℹ️ Is category me abhi koi latest update ya news available nahi hai — jaise hi naya signal aayega, yahan update ho jayega!")


# ---------------------------------------------------------------------------
# Deep Market Prediction (Exact Sensex/Nifty Levels) & Top 10 Stock Picks
# ---------------------------------------------------------------------------

def send_deep_market_prediction(client: genai.Client, conn: sqlite3.Connection, chat_id: str, raw_text: str) -> None:
    q_nifty = fetch_yahoo_quote_details("^NSEI")
    q_sensex = fetch_yahoo_quote_details("^BSESN")
    q_vix = fetch_yahoo_quote_details("^INDIAVIX")

    vix_val = q_vix["price"] if q_vix else 15.5
    daily_sigma = vix_val / math.sqrt(252) / 100.0

    levels_block = ""
    if q_sensex:
        s_cmp = q_sensex["price"]
        s_r1, s_s1 = s_cmp * (1 + daily_sigma), s_cmp * (1 - daily_sigma)
        levels_block += (
            f"• <b>Sensex CMP:</b> {s_cmp:,.0f} ({q_sensex['pct']:+.2f}%)\n"
            f"  Expected Range: <b>{s_s1:,.0f} – {s_r1:,.0f}</b> (Mid Estimate: <b>{s_cmp * (1 + (0.002 if q_sensex['pct'] < -1.5 else -0.001)):,.0f}</b>)\n"
        )
    if q_nifty:
        n_cmp = q_nifty["price"]
        n_r1, n_s1 = n_cmp * (1 + daily_sigma), n_cmp * (1 - daily_sigma)
        levels_block += (
            f"• <b>Nifty 50 CMP:</b> {n_cmp:,.0f} ({q_nifty['pct']:+.2f}%)\n"
            f"  Expected Range: <b>{n_s1:,.0f} – {n_r1:,.0f}</b>\n"
        )

    quotes_lines = []
    for label, sym in GLOBAL_TICKERS:
        q = fetch_yahoo_quote_details(sym)
        if q:
            dot = "🟢" if q["pct"] >= 0 else "🔴"
            quotes_lines.append(f"{dot} {label}: {q['price']:,.2f} ({q['pct']:+.2f}%)")
    quotes_text = "\n".join(quotes_lines)
    fii_dii = re.sub(r"<[^>]+>", "", fetch_nse_fii_dii())

    cutoff = int(time.time()) - (36 * 3600)
    with DB_LOCK:
        top_rows = conn.execute(
            "SELECT company_name, score, headline_title FROM digest_queue WHERE created_at >= ? ORDER BY ABS(score) DESC LIMIT 12",
            (cutoff,),
        ).fetchall()
    news_txt = "\n".join(f"- {r[0]} ({r[1]:+d}): {r[2]}" for r in top_rows)

    pred_prompt = (
        f"User Question: {raw_text}\n\n"
        f"LIVE DATA:\n{quotes_text}\n\n"
        f"VIX-IMPLIED LEVELS:\n{re.sub(r'<[^>]+>', '', levels_block)}\n\n"
        f"FII/DII:\n{fii_dii}\n\n"
        f"TOP NEWS:\n{news_txt}\n\n"
        "PERSONA: Speak strictly as an experienced Indian market analyst with **8 years** of market experience "
        "(write '8 saal ke market experience' — NEVER say 50 years or 35 years!), while using deep institutional-grade reasoning.\n"
        "REQUIREMENTS:\n"
        "1. Directly answer the user's question: if they asked for a Sensex/Nifty closing number or level, give ONE clear estimated closing target level + Support (S1/S2) and Resistance (R1/R2) based on the VIX-implied range & global cues.\n"
        "2. Explain Overall Bias, Global/Crude/10Y Yield impact, FII/DII flows, and Top Sectors to Watch.\n"
        "Keep it crisp (under 14 lines), plain text/bold only, no markdown tables."
    )
    analysis_text = "Global cues aur India VIX ke hisaab se range-bound volatility rehne ki umeed hai."
    for mname in (GEMINI_MODEL, FALLBACK_MODEL):
        try:
            resp = client.models.generate_content(model=mname, contents=pred_prompt)
            if resp.text:
                analysis_text = resp.text.strip()
                break
        except Exception:
            time.sleep(2)

    send_telegram_text(
        chat_id,
        f"🧭 <b>DEEP MARKET ANALYSIS & TOMORROW ESTIMATE</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"{levels_block}\n"
        f"{html.escape(analysis_text)}\n\n"
        f"⚠️ <i>Warning: Yeh sirf live market data, VIX range aur news par based AI analysis hai, SEBI-registered financial advice nahi. Trade se pehle stop-loss aur financial advisor zaroor check karein.</i>",
    )


def send_top_stock_picks(client: genai.Client, conn: sqlite3.Connection, chat_id: str, picks_mode: str, user_question: str) -> None:
    """Delivers concrete Top 10 Stock Picks (Bullish / Bearish / F&O) with live CMP, Target & SL."""
    cutoff = int(time.time()) - (48 * 3600)
    with DB_LOCK:
        rows = conn.execute(
            "SELECT company_name, ticker, market_cap, category, score, headline_title, summary_hinglish, link, published_ist, created_at FROM digest_queue WHERE created_at >= ? ORDER BY ABS(score) DESC",
            (cutoff,),
        ).fetchall()

    filtered = []
    seen = set()
    for r in rows:
        cname, ticker, mcap, _cat, score, _ht, _sum, _lnk, _pub, _cts = r
        if mcap == "Macro / Sector" or ticker in ("SECTOR", "MACRO"):
            continue
        if picks_mode == "bearish" and score >= 0:
            continue
        if picks_mode in ("bullish", "fno") and score <= 0:
            continue
        if picks_mode == "fno" and mcap not in ("Large Cap", "Mid Cap"):
            continue
        sk = normalize_stock_key(cname, ticker)
        if sk and sk in seen:
            continue
        if sk:
            seen.add(sk)
        filtered.append(r)
        if len(filtered) >= 10:
            break

    if not filtered:
        send_telegram_text(chat_id, "🔍 Abhi is category me sufficient news-backed stocks queue nahi hain — thodi der me dobara check karein.")
        return

    entries = []
    for idx, (cname, ticker, mcap, _cat, score, htitle, summ, link, pub_ist, cts) in enumerate(filtered, start=1):
        dot = "🟢" if score >= 0 else "🔴"
        if ticker == "N/A":
            res_t = resolve_indian_stock_via_yahoo(cname)
            if res_t:
                ticker = res_t[1]
        q = (fetch_yahoo_quote_details(f"{ticker}.NS") or fetch_yahoo_quote_details(f"{ticker}.BO")) if ticker != "N/A" else None
        price_line = ""
        if q:
            tgt, sl = compute_target_sl(q["price"], score)
            price_line = f"\n   💰 <b>CMP:</b> ₹{q['price']:,.2f} ({q['pct']:+.2f}%) | 🎯 <b>Target:</b> {tgt} | 🛑 <b>SL:</b> {sl}"
        p_str = pub_ist or datetime.fromtimestamp(cts, tz=timezone.utc).astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
        entries.append(
            f"{idx}. {dot} <a href=\"{html.escape(link)}\"><b>{html.escape(cname)}</b></a> ({html.escape(ticker)} • {html.escape(mcap)} • <b>{score:+d}</b>)"
            f"{price_line}\n   📰 {html.escape(htitle)} (🕒 {html.escape(p_str)})\n   <i>{html.escape(summ)}</i>"
        )

    header = f"🎯 <b>TOP {len(filtered)} {picks_mode.upper()} STOCK PICKS (8-Yr Quant Desk)</b>\n━━━━━━━━━━━━━━━━━━\n\n"
    footer = "\n\n⚠️ <i>Warning: Yeh picks aaj ke verified news impact score aur technical risk-reward par based hain, SEBI-registered financial advice nahi. Stop-loss zaroor lagayein.</i>"

    chunk: list[str] = []
    clen = len(header)
    for ent in entries:
        if chunk and clen + len(ent) + 2 > 3600:
            send_telegram_text(chat_id, header + "\n\n".join(chunk))
            chunk = [ent]
            clen = len(ent)
        else:
            chunk.append(ent)
            clen += len(ent) + 2
    if chunk:
        send_telegram_text(chat_id, header + "\n\n".join(chunk) + footer)


# ---------------------------------------------------------------------------
# Newspaper Card, Query & Stock Price/Fundamentals Lookup
# ---------------------------------------------------------------------------

def send_digest_summary_card(conn: sqlite3.Connection, chat_id: str | None = None, subs: list[dict] | None = None) -> None:
    cutoff = int(time.time()) - (24 * 3600)
    with DB_LOCK:
        rows = conn.execute("SELECT market_cap, category, score, company_name, ticker FROM digest_queue WHERE created_at >= ?", (cutoff,)).fetchall()
    unique_rows = []
    seen_s = set()
    for r in rows:
        sk = normalize_stock_key(r[3], r[4])
        if sk and sk in seen_s:
            continue
        if sk:
            seen_s.add(sk)
        unique_rows.append(r)

    if not unique_rows:
        if chat_id:
            send_telegram_text(chat_id, "📰 Aaj ke liye abhi koi queued newspaper update nahi hai.")
        return

    now_ist = datetime.now(IST)
    total = len(unique_rows)
    mid_45 = sum(1 for r in unique_rows if r[0] == "Mid Cap" and abs(r[2]) >= 45)
    promo = sum(1 for r in unique_rows if r[1] == "Promoter / FII-DII")
    pos_cnt = sum(1 for r in unique_rows if r[2] > 0)
    neg_cnt = sum(1 for r in unique_rows if r[2] < 0)

    msg = (
        f"📰 <b>MARKET EXPRESS NEWSPAPER ({now_ist.strftime('%d %b %Y')})</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"Aaj ki sabhi big deals, promoter holding changes aur badi hil-chal ready hai (<b>{total} updates</b>):\n"
        f"• 🟢 Positive: <b>{pos_cnt}</b> | 🔴 Negative: <b>{neg_cnt}</b>\n"
        f"• 💰 Promoter / FII-DII Deals: <b>{promo}</b>\n"
        f"• 📊 Mid-Cap (45+): <b>{mid_45}</b>\n\n"
        f"Kya aap aaj ka poora Stock Newspaper padhna chahte hain?"
    )
    keyboard = {
        "inline_keyboard": [
            [{"text": f"✅ Yes, Poora Newspaper Bhejo ({total})", "callback_data": "digest:all"}],
            [
                {"text": f"📊 Mid-Cap 45+ ({mid_45})", "callback_data": "digest:midcap 45"},
                {"text": f"💰 Promoter Deals ({promo})", "callback_data": "digest:promoter"},
            ],
            [
                {"text": f"🟢 All Positive ({pos_cnt})", "callback_data": "digest:positive"},
                {"text": f"🔴 All Negative ({neg_cnt})", "callback_data": "digest:negative"},
            ],
        ]
    }
    if chat_id:
        send_telegram_text(chat_id, msg, reply_markup=keyboard)
    elif subs:
        eligible = [s for s in subs if s.get("digest_enabled", 1) == 1]
        if eligible:
            broadcast_to_subscribers(conn, eligible, msg, reply_markup=keyboard)


def query_digest_rows(conn: sqlite3.Connection, query_text: str) -> tuple[str, list[tuple]]:
    q = query_text.lower()
    cutoff = int(time.time()) - (36 * 3600)
    with DB_LOCK:
        rows = conn.execute(
            "SELECT company_name, ticker, market_cap, category, score, event_type, summary_hinglish, link, headline_title, published_ist, created_at FROM digest_queue WHERE created_at >= ? ORDER BY ABS(score) DESC",
            (cutoff,),
        ).fetchall()

    min_abs = 0
    nums = re.findall(r"\b(\d{1,3})\b", q)
    if nums and 1 <= int(nums[0]) <= 100:
        min_abs = int(nums[0])

    cap_filter = "Mid Cap" if "mid" in q else ("Large Cap" if "large" in q else ("Small" if ("small" in q or "micro" in q or "sme" in q) else None))
    cat_filter = None
    if any(w in q for w in ("promoter", "holding", "fii", "dii", "insider")):
        cat_filter = "Promoter / FII-DII"
    elif "order" in q or "contract" in q:
        cat_filter = "Order / Contract"
    elif any(w in q for w in ("policy", "gov", "rbi", "rule")):
        cat_filter = "Govt / Global Policy"
    elif "result" in q or "turnaround" in q:
        cat_filter = "Results / Turnaround"
    elif any(w in q for w in ("red", "negative", "gir")):
        cat_filter = "NEGATIVE_ONLY"
    elif any(w in q for w in ("positive", "tezi", "gain")):
        cat_filter = "POSITIVE_ONLY"

    filtered = []
    for row in rows:
        _name, _ticker, mcap, cat, score, *_rest = row
        if abs(score) < min_abs:
            continue
        if cap_filter:
            if cap_filter == "Small" and "Small" not in mcap and "Micro" not in mcap:
                continue
            elif cap_filter != "Small" and mcap != cap_filter:
                continue
        if cat_filter == "NEGATIVE_ONLY" and score >= 0:
            continue
        elif cat_filter == "POSITIVE_ONLY" and score <= 0:
            continue
        elif cat_filter and cat_filter not in ("NEGATIVE_ONLY", "POSITIVE_ONLY") and cat != cat_filter:
            continue
        filtered.append(row)

    parts = []
    if min_abs:
        parts.append(f"Score ≥ {min_abs}")
    if cap_filter:
        parts.append(cap_filter)
    if cat_filter:
        parts.append(cat_filter)
    label = " | ".join(parts) if parts else "All Queued Updates"

    deduped, seen_keys = [], set()
    for r in filtered:
        skey = normalize_stock_key(r[0], r[1])
        if skey and skey in seen_keys:
            continue
        if skey:
            seen_keys.add(skey)
        deduped.append(r)
    return label, deduped


def send_filtered_digest(conn: sqlite3.Connection, chat_id: str, query_text: str) -> None:
    label, rows = query_digest_rows(conn, query_text)
    if not rows:
        send_telegram_text(chat_id, f"🔍 <b>Filter:</b> {html.escape(label)}\n\nAbhi is filter me koi queued update nahi mila.")
        return

    entries = []
    for name, ticker, mcap, _cat, score, etype, summ, link, htitle, pub_ist, created_ts in rows:
        dot = "🟢" if score > 0 else "🔴"
        title_show = htitle or etype
        if not pub_ist or pub_ist == "Time not specified":
            pub_ist = datetime.fromtimestamp(created_ts, tz=timezone.utc).astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
        entries.append(
            f"{dot} <b>{html.escape(title_show)}</b> — "
            f"<a href=\"{html.escape(link)}\"><b>{html.escape(name)}</b></a> "
            f"({html.escape(ticker)} • {html.escape(mcap)} • <b>{score:+d}</b> • 🕒 {html.escape(pub_ist)})\n"
            f"   <i>{html.escape(summ)}</i>"
        )

    chunks, current_chunk, current_len = [], [], 0
    for entry in entries:
        if current_chunk and current_len + len(entry) + 2 > 3700:
            chunks.append("\n\n".join(current_chunk))
            current_chunk, current_len = [entry], len(entry)
        else:
            current_chunk.append(entry)
            current_len += len(entry) + 2
    if current_chunk:
        chunks.append("\n\n".join(current_chunk))

    total_parts = len(chunks)
    for idx, body in enumerate(chunks, start=1):
        part_tag = f" (Part {idx}/{total_parts})" if total_parts > 1 else ""
        header = f"📰 <b>STOCK NEWSPAPER: {html.escape(label)} ({len(rows)} Updates){part_tag}</b>\n━━━━━━━━━━━━━━━━━━\n\n"
        send_telegram_text(chat_id, header + body)


SECTOR_INDICES = [
    ("Nifty Bank", "^NSEBANK"),
    ("Nifty IT", "^CNXIT"),
    ("Nifty Pharma", "^CNXPHARMA"),
    ("Nifty Auto", "^CNXAUTO"),
    ("Nifty Metal", "^CNXMETAL"),
]


def send_live_market_snapshot(chat_id: str) -> None:
    lines = []
    for label, sym in GLOBAL_TICKERS:
        q = fetch_yahoo_quote_details(sym)
        if q:
            dot = "🟢" if q["pct"] >= 0 else "🔴"
            lines.append(f"{dot} <b>{label}:</b> {q['price']:,.2f} (<b>{q['pct']:+.2f}%</b>)")
    sec_lines = []
    for slabel, ssym in SECTOR_INDICES:
        sq = fetch_yahoo_quote_details(ssym)
        if sq:
            sdot = "🟢" if sq["pct"] >= 0 else "🔴"
            sec_lines.append(f"{sdot} <b>{slabel}:</b> {sq['pct']:+.2f}%")
    sec_block = ("\n\n🏭 <b>Sectoral Heatmap:</b>\n" + "\n".join(sec_lines)) if sec_lines else ""
    body = ("\n".join(lines) + sec_block) if lines else "Market data abhi unavailable hai."
    send_telegram_text(chat_id, "📊 <b>LIVE GLOBAL, INDIA & SECTOR SNAPSHOT</b>\n━━━━━━━━━━━━━━━━━━\n" + body)


def send_upcoming_events_list(conn: sqlite3.Connection, chat_id: str) -> None:
    with DB_LOCK:
        rows = conn.execute("SELECT company_name, event_type, event_date, score, summary_hinglish FROM upcoming_events ORDER BY created_at DESC LIMIT 12").fetchall()
    if not rows:
        send_telegram_text(chat_id, "📅 Abhi koi upcoming big corporate event queued nahi hai.")
        return
    lines = [
        f"{'🟢' if s >= 0 else '🔴'} <b>{html.escape(c)}</b> ({html.escape(d)})\n   🏷 {html.escape(t)} • Score: <b>{s:+d}</b>\n   <i>{html.escape(sm)}</i>"
        for c, t, d, s, sm in rows
    ]
    send_telegram_text(chat_id, "📅 <b>UPCOMING BIG CORPORATE EVENTS</b>\n━━━━━━━━━━━━━━━━━━\n\n" + safe_join_lines(lines, max_len=3600))


def send_stock_price_lookup(chat_id: str, official_name: str, symbol: str) -> None:
    q = fetch_yahoo_quote_details(f"{symbol}.NS") or fetch_yahoo_quote_details(f"{symbol}.BO")
    if not q:
        resolved = resolve_indian_stock_via_yahoo(official_name) or resolve_indian_stock_via_yahoo(symbol)
        if resolved:
            official_name, symbol, ysym = resolved
            q = fetch_yahoo_quote_details(ysym)
    if not q:
        send_telegram_text(chat_id, f"⚠️ <b>{html.escape(official_name)} ({html.escape(symbol)})</b> ka live price abhi fetch nahi ho paya.")
        return
    fund = fetch_stock_fundamentals(symbol)
    dot = "🟢" if q["pct"] >= 0 else "🔴"
    h52 = f"₹{q['high52']:,.2f}" if q.get("high52") else "N/A"
    l52 = f"₹{q['low52']:,.2f}" if q.get("low52") else "N/A"
    tgt, sl = compute_target_sl(q["price"], 55 if q["pct"] >= 0 else -55)
    extra = []
    if fund.get("pe"):
        extra.append(f"PE: <b>{fund['pe']}</b>")
    if fund.get("eps"):
        extra.append(f"EPS: <b>₹{fund['eps']}</b>")
    if fund.get("mcap"):
        extra.append(f"MCap: <b>{fund['mcap']}</b>")
    if fund.get("promoter_pct"):
        extra.append(f"Promoter: <b>{fund['promoter_pct']}</b>")
    fund_line = f"\n📊 {' • '.join(extra)}" if extra else ""
    send_telegram_text(
        chat_id,
        f"{dot} <b>{html.escape(official_name)} ({html.escape(symbol)})</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"💰 <b>CMP:</b> ₹{q['price']:,.2f} (<b>{q['pct']:+.2f}%</b>)\n"
        f"📈 <b>52W:</b> {l52} – {h52}"
        f"{fund_line}\n"
        f"🎯 <b>Swing Target:</b> {tgt} | 🛑 <b>SL:</b> {sl}\n\n"
        f"⚠️ <i>Educational data only, not SEBI-registered financial advice.</i>",
    )


def fetch_live_stock_news_fallback(stock_query: str) -> list[dict[str, str]]:
    short_q = re.sub(
        r"\b(ltd|limited|india|private|pvt|services|solutions|technologies|industries|corp|corporation)\b",
        "", stock_query, flags=re.IGNORECASE,
    ).strip()
    short_q = re.sub(r"\s+", " ", short_q) or stock_query
    items: list[dict[str, str]] = []
    seen_titles: set[str] = set()

    for query_str in (f"{short_q} share OR stock", f"{short_q} NSE OR BSE"):
        if len(items) >= 5:
            break
        try:
            url = f"https://news.google.com/rss/search?q={quote_plus(query_str)}&hl=en-IN&gl=IN&ceid=IN:en"
            resp = requests.get(url, headers=HTTP_HEADERS, timeout=12)
            resp.raise_for_status()
            for entry in feedparser.parse(resp.content).entries[:5]:
                t = entry.get("title", "").strip()
                if not t or t.lower() in seen_titles:
                    continue
                seen_titles.add(t.lower())
                items.append({"title": t, "summary": entry.get("summary", "").strip(), "link": entry.get("link", url).strip(), "published": format_published_ist(entry), "source": "Google News (Live)", "kind": "news"})
        except Exception:
            pass

    if len(items) < 3:
        try:
            r = requests.get(
                "https://query1.finance.yahoo.com/v1/finance/search",
                params={"q": short_q, "quotesCount": 2, "newsCount": 5},
                headers={"User-Agent": HTTP_HEADERS["User-Agent"]},
                timeout=10,
            )
            r.raise_for_status()
            for n in r.json().get("news", [])[:4]:
                t = (n.get("title") or "").strip()
                if not t or t.lower() in seen_titles:
                    continue
                seen_titles.add(t.lower())
                ts = n.get("providerPublishTime")
                pub = datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(IST).strftime("%d %b %Y, %I:%M %p IST") if ts else datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST")
                items.append({"title": t, "summary": t, "link": n.get("link", "https://finance.yahoo.com"), "published": pub, "source": n.get("publisher", "Yahoo Finance"), "kind": "news"})
        except Exception:
            pass
    return items[:5]


# ---------------------------------------------------------------------------
# Preferences, Watchlist & Natural AI Chatbot
# ---------------------------------------------------------------------------

def handle_pref_command(conn: sqlite3.Connection, chat_id: str, text: str) -> bool:
    q = text.lower().strip()

    if text.startswith("wl_add_pick|"):
        parts = text.split("|", 2)
        if len(parts) == 3:
            off_name, clean_sym = parts[1].strip(), parts[2].strip().upper()
            pref = get_subscriber_pref(conn, chat_id)
            existing = parse_watchlist_entries(pref["watchlist"])
            if clean_sym not in {s for _n, s in existing}:
                existing.append((off_name, clean_sym))
            new_wl = "; ".join(f"{n} ({s})" for n, s in existing)
            update_subscriber_prefs(conn, chat_id, watchlist=new_wl)
            kb = {"inline_keyboard": [[{"text": "✅ Haan (Sirf Watchlist)", "callback_data": "pref:wl_only_yes"}, {"text": "❌ Nahi (Sabhi Rakhein)", "callback_data": "pref:wl_only_no"}]]}
            send_telegram_text(chat_id, f"⭐ <b>Watchlist Updated!</b>\n━━━━━━━━━━━━━━━━━━\n{format_watchlist_display(new_wl)}\n\n❓ Kya aap <b>sirf in watchlist stocks</b> ke hi updates chahte hain (baaki sabhi updates band kar dein)?", reply_markup=kb)
        return True

    if q in ("reset_ask", "reset"):
        kb = {"inline_keyboard": [[{"text": "✅ Haan, Reset Karein", "callback_data": "pref:reset_confirm"}, {"text": "❌ Cancel", "callback_data": "pref:reset_cancel"}]]}
        send_telegram_text(chat_id, f"⚠️ <b>Confirm Reset?</b>\n\nKya aap sabhi customizations hata kar <b>Default (Score {DEFAULT_FLASH_SCORE}+ Instant, All Caps, Newspaper ON)</b> par reset karna chahte hain?", reply_markup=kb)
        return True

    if q == "reset_confirm":
        update_subscriber_prefs(conn, chat_id, instant_mode="smart", min_instant_score=DEFAULT_FLASH_SCORE, instant_cap="all", watchlist="", watchlist_only=0, only_top_picks=0, digest_enabled=1)
        send_telegram_text(chat_id, f"🔄 <b>Reset Complete!</b> Settings wapas <b>Default (Score {DEFAULT_FLASH_SCORE}+ Instant, All Caps, Newspaper ON)</b> par set ho gayi hain.")
        return True

    if q == "reset_cancel":
        send_telegram_text(chat_id, "✅ Reset cancel — aapki purani settings waise hi rahengi.")
        return True

    if q == "only_picks_yes":
        update_subscriber_prefs(conn, chat_id, only_top_picks=1)
        send_telegram_text(chat_id, "🎯 <b>Confirmed!</b> Ab aapko <b>sirf Daily Top 12 Picks</b> (8:50 AM & 4:00 PM Report) milenge — 65+ instant news alerts band kar diye gaye hain.")
        return True

    if q == "lang_cycle":
        langs = ["hinglish", "hindi", "english", "gujarati"]
        with DB_LOCK:
            row = conn.execute("SELECT COALESCE(lang, 'hinglish') FROM subscribers WHERE chat_id = ?", (chat_id,)).fetchone()
            cur = row[0] if row else "hinglish"
            nxt = langs[(langs.index(cur) + 1) % len(langs)] if cur in langs else "hinglish"
            conn.execute("UPDATE subscribers SET lang = ? WHERE chat_id = ?", (nxt, chat_id))
            conn.commit()
        send_telegram_text(chat_id, f"🌐 <b>Language Updated:</b> <b>{nxt.upper()}</b>")
        return True

    if q == "only_picks_no":
        update_subscriber_prefs(conn, chat_id, only_top_picks=0)
        send_telegram_text(chat_id, "🔔 <b>Confirmed!</b> Aapko Daily Top 12 Picks ke sath sabhi <b>65+ Impact</b> alerts bhi milte rahenge.")
        return True

    if q == "wl_only_yes":
        update_subscriber_prefs(conn, chat_id, watchlist_only=1)
        pref = get_subscriber_pref(conn, chat_id)
        send_telegram_text(chat_id, f"⭐ <b>Watchlist-Only Mode ON!</b>\nAb aapko <b>sirf</b> in watchlist stocks ke latest alerts milenge:\n\n{format_watchlist_display(pref['watchlist'])}\n\n🔄 Wapas all-market alerts ke liye likhein: <code>all stocks</code>")
        return True

    if q in ("wl_only_no", "wl_off"):
        update_subscriber_prefs(conn, chat_id, watchlist_only=0)
        send_telegram_text(chat_id, "🌐 <b>All Market Mode Active!</b>\nWatchlist stocks save hain aur baaki market updates bhi settings ke hisaab se milte rahenge.")
        return True

    if q == "digest_off":
        update_subscriber_prefs(conn, chat_id, digest_enabled=0)
        send_telegram_text(chat_id, "🔕 <b>8:30 PM Newspaper Band</b> kar diya gaya hai.")
        return True

    if q == "digest_on":
        update_subscriber_prefs(conn, chat_id, digest_enabled=1)
        send_telegram_text(chat_id, "🔔 <b>8:30 PM Newspaper Chalu</b> kar diya gaya hai.")
        return True

    if q == "mode_all":
        update_subscriber_prefs(conn, chat_id, instant_mode="all", min_instant_score=25)
        send_telegram_text(chat_id, "✅ Ab aapko <b>sabhi alerts (Score 25+)</b> turant instant milenge.")
        return True

    if q == "mode_default65":
        update_subscriber_prefs(conn, chat_id, instant_mode="smart", min_instant_score=DEFAULT_FLASH_SCORE, instant_cap="all")
        send_telegram_text(chat_id, f"✅ Default mode set: <b>Score {DEFAULT_FLASH_SCORE}+</b> instant aur 8:30 PM Market Newspaper.")
        return True

    if q == "cap_large":
        update_subscriber_prefs(conn, chat_id, instant_cap="large")
        send_telegram_text(chat_id, "✅ Ab instant alerts sirf <b>Large Cap</b> stocks (aur Sector/Policy) ke liye aayenge.")
        return True

    if q == "cap_mid":
        update_subscriber_prefs(conn, chat_id, instant_cap="mid")
        send_telegram_text(chat_id, "✅ Ab instant alerts sirf <b>Mid Cap</b> stocks (aur Sector/Policy) ke liye aayenge.")
        return True

    if q == "score_55":
        update_subscriber_prefs(conn, chat_id, instant_mode="smart", min_instant_score=55)
        send_telegram_text(chat_id, "✅ Ab aapko <b>Score 55+</b> wale alerts instant milenge.")
        return True

    if q in ("ha", "haan", "yes", "y", "ok", "hn"):
        pref = get_subscriber_pref(conn, chat_id)
        if pref["watchlist"]:
            return handle_pref_command(conn, chat_id, "wl_only_yes")

    if q in ("na", "nahi", "no", "n"):
        pref = get_subscriber_pref(conn, chat_id)
        if pref["watchlist"]:
            return handle_pref_command(conn, chat_id, "wl_only_no")

    return False


def process_natural_user_message(client: genai.Client, conn: sqlite3.Connection, chat_id: str, raw_text: str) -> None:
    # #19 Stock vs Stock Battle ("TCS vs Infosys")
    m_vs = re.match(r"^\s*([a-zA-Z0-9 &.-]{2,25})\s+(?:vs|versus)\s+([a-zA-Z0-9 &.-]{2,25})\s*$", raw_text, re.I)
    if m_vs:
        send_stock_vs_stock_battle(client, chat_id, m_vs.group(1).strip(), m_vs.group(2).strip())
        return
    # #20 Personal Capital Sizing ("capital 50000")
    m_cap = re.search(r"capital\s*(?:rs\.?|₹)?\s*([0-9,]{4,10})", raw_text.lower())
    if m_cap:
        cap_val = float(m_cap.group(1).replace(",", ""))
        with DB_LOCK:
            conn.execute("UPDATE subscribers SET capital_inr = ? WHERE chat_id = ?", (cap_val, chat_id))
            conn.commit()
        send_telegram_text(chat_id, f"💰 <b>Personal Capital Set: ₹{cap_val:,.0f}</b>\nAb har Top Pick me position sizing aapke capital ke hisaab se calculate hogi!")
        return
    # #17 Custom Price Alert ("HDFC 1650 aaye toh batana")
    m_pa = re.search(r"([a-zA-Z]{2,15})\s+(?:price\s+)?([0-9]+(?:\.[0-9]+)?)\s*(?:aaye|pahunch|hit|alert|batana|pe)", raw_text.lower())
    if m_pa:
        st_q, tp_val = m_pa.group(1).upper(), float(m_pa.group(2))
        res_p = resolve_indian_stock_via_yahoo(st_q)
        sym_p = res_p[1] if res_p else st_q
        q_cur = fetch_yahoo_quote_details(f"{sym_p}.NS") or fetch_yahoo_quote_details(f"{sym_p}.BO")
        direction = "above" if (not q_cur or tp_val >= q_cur["price"]) else "below"
        with DB_LOCK:
            conn.execute("INSERT INTO price_alerts (chat_id, symbol, target_price, direction, triggered, created_at) VALUES (?, ?, ?, ?, 0, ?)", (chat_id, sym_p, tp_val, direction, int(time.time())))
            conn.commit()
        send_telegram_text(chat_id, f"🔔 <b>Price Alert Set!</b>\n<b>{html.escape(sym_p)}</b> jaise hi <b>₹{tp_val:,.2f}</b> ({direction}) touch karega, aapko turant alert mil jayega!")
        return
    # #16 Portfolio Add ("Maine TCS 3800 par 10 liye")
    m_pf = re.search(r"(?:maine|bought|buy|liye|kharida).*?([a-zA-Z]{2,15})\s+([0-9]+(?:\.[0-9]+)?)\s*(?:par|pe|at|@)\s*([0-9]+)", raw_text.lower())
    if m_pf:
        st_f, bp_f, qty_f = m_pf.group(1).upper(), float(m_pf.group(2)), int(m_pf.group(3))
        res_f = resolve_indian_stock_via_yahoo(st_f)
        nm_f, sym_f = (res_f[0], res_f[1]) if res_f else (st_f, st_f)
        with DB_LOCK:
            conn.execute("INSERT INTO user_portfolio (chat_id, symbol, company_name, buy_price, qty, created_at) VALUES (?, ?, ?, ?, ?, ?)", (chat_id, sym_f, nm_f, bp_f, qty_f, int(time.time())))
            conn.commit()
        send_telegram_text(chat_id, f"💼 <b>Added to Portfolio!</b>\n<b>{html.escape(nm_f)} ({html.escape(sym_f)})</b> — {qty_f} qty @ ₹{bp_f:,.2f}\nLive P&L dekhne ke liye bhejein: /portfolio")
        return
    if re.search(r"(sirf|only).*(top\s*1[02]|picks)", raw_text.lower()):
        kb = {
            "inline_keyboard": [
                [
                    {"text": "✅ Yes (Sirf Top 12 Picks)", "callback_data": "pref:only_picks_yes"},
                    {"text": "❌ No (65+ Alerts Bhi Chahiye)", "callback_data": "pref:only_picks_no"},
                ]
            ]
        }
        send_telegram_text(
            chat_id,
            "🎯 <b>Sirf Daily Top 12 Picks Mode?</b>\n━━━━━━━━━━━━━━━━━━\n"
            "Agar aap chahte hain ki aapko <b>sirf</b> roz subah 8:50 AM ki Top 12 Picks & 4:00 PM Report mile "
            "toh <b>Yes</b> dabayein, aur agar sabhi <b>65+ Impact</b> wale updates bhi chahte hain toh <b>No</b> dabayein:",
            reply_markup=kb,
        )
        return
    if handle_pref_command(conn, chat_id, raw_text):
        return

    cutoff = int(time.time()) - (36 * 3600)
    with DB_LOCK:
        rows = conn.execute(
            "SELECT id, company_name, ticker, market_cap, category, score, event_type, summary_hinglish, link, headline_title, published_ist, created_at FROM digest_queue WHERE created_at >= ? ORDER BY created_at DESC LIMIT 60",
            (cutoff,),
        ).fetchall()

    news_lines, row_map = [], {}
    for r in rows:
        rid, cname, ticker, mcap, cat, score, etype, summ, _link, htitle, _pub, _cts = r
        row_map[rid] = r
        news_lines.append(f"ID={rid} | {cname} ({ticker}, {mcap}) | Cat={cat} | Score={score:+d} | Title={htitle or etype} | Summary={summ}")
    news_context = "\n".join(news_lines) if news_lines else "No recent news items stored."

    prompt = (
        f"User Message: {raw_text}\n\n"
        f"NEWS_LIST (Last 36h):\n{news_context}\n\n"
        "PERSONA NOTE: You have 8 years of market experience (always say 8 years if mentioned, never 50 years).\n"
        "RULES:\n"
        "- ANY mention of watchlist, add, remove, stock, share, company name, price, news, alert, newspaper, digest, settings, buy, sell, F&O, Sensex, Nifty, prediction is STOCK-RELATED — NEVER mark as 'unrelated_chat'.\n"
        "- If user asks for top 5/10 stock picks, F&O picks, or stocks that can go up/down tomorrow -> intent_type='top_stock_picks'.\n"
        "- If user asks how Nifty/Sensex will perform tomorrow or asks for closing number -> intent_type='market_prediction'.\n"
        "- TMPV = Tata Motors Passenger Vehicles Ltd (TMPV); HDFC = HDFC Bank Ltd (HDFCBANK); Turtlemint = Turtlemint Fintech Solutions Ltd (TURTLEMINT)."
    )

    intent: UserQueryIntent | None = None
    for model_name in (GEMINI_MODEL, FALLBACK_MODEL):
        try:
            resp = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(response_mime_type="application/json", response_schema=UserQueryIntent, temperature=0.1),
            )
            if resp.text:
                intent = UserQueryIntent.model_validate_json(resp.text)
                break
        except Exception as exc:
            logger.warning("AI query failed on %s: %s", model_name, exc)
            time.sleep(2)

    if intent is None:
        send_filtered_digest(conn, chat_id, raw_text)
        return

    if intent.intent_type == "unrelated_chat":
        if any(w in raw_text.lower() for w in ("fund", "amc", "ltd", "limited", "bank", "india", "finance", "capital", "tech", "pharma", "infra", "power", "ipo", "share", "stock", "management", "holdings", "corp", "motors")):
            send_universal_company_briefing(client, chat_id, raw_text)
        else:
            send_telegram_text(chat_id, "📊 Main sirf <b>Indian Stock Market</b> news, watchlist aur alerts ke liye hoon — kisi stock, company, IPO ya setting ke baare me poochhein!")
        return

    if intent.intent_type == "market_prediction":
        send_deep_market_prediction(client, conn, chat_id, raw_text)
        return

    if intent.intent_type == "top_stock_picks":
        send_top_stock_picks(client, conn, chat_id, intent.picks_mode, raw_text)
        return

    if intent.intent_type == "show_watchlist":
        pref = get_subscriber_pref(conn, chat_id)
        kb = {"inline_keyboard": [[{"text": "✅ Sirf Watchlist Alerts", "callback_data": "pref:wl_only_yes"}, {"text": "🌐 All Market Alerts", "callback_data": "pref:wl_only_no"}]]}
        send_telegram_text(chat_id, f"⭐ <b>Aapki Watchlist:</b>\n━━━━━━━━━━━━━━━━━━\n{format_watchlist_display(pref['watchlist'])}\n\n💡 <i>Add/Remove karne ke liye likhein:</i> <code>Turtlemint add karo</code> ya <code>Turtlemint remove karo</code>", reply_markup=kb)
        return

    if intent.intent_type == "add_watchlist" and intent.stocks:
        pref = get_subscriber_pref(conn, chat_id)
        existing = parse_watchlist_entries(pref["watchlist"])
        existing_syms = {sym for _n, sym in existing}
        if len(intent.stocks) == 1:
            st = intent.stocks[0]
            cands = resolve_indian_stocks_candidates(st.official_name, limit=3) or resolve_indian_stocks_candidates(st.symbol, limit=3)
            if len(cands) > 1 and st.symbol.upper() not in {c[1] for c in cands[:1]}:
                buttons = [[{"text": f"➕ {c[0]} ({c[1]})", "callback_data": f"pref:wl_add_pick|{c[0][:35]}|{c[1]}"}] for c in cands]
                send_telegram_text(chat_id, "🤔 Shyd aap inme se kisi stock ke baare me poochh rahe the — confirm karne ke liye tap karein:", reply_markup={"inline_keyboard": buttons})
                return
            off_name, clean_sym = (cands[0][0], cands[0][1]) if cands else (st.official_name, st.symbol.upper())
            if clean_sym not in existing_syms:
                existing.append((off_name, clean_sym))
                existing_syms.add(clean_sym)
        else:
            for st in intent.stocks:
                resolved = resolve_indian_stock_via_yahoo(st.official_name) or resolve_indian_stock_via_yahoo(st.symbol)
                off_name, clean_sym = (resolved[0], resolved[1]) if resolved else (st.official_name, st.symbol.upper())
                if clean_sym not in existing_syms:
                    existing.append((off_name, clean_sym))
                    existing_syms.add(clean_sym)
        new_wl = "; ".join(f"{n} ({s})" for n, s in existing)
        update_subscriber_prefs(conn, chat_id, watchlist=new_wl)
        kb = {"inline_keyboard": [[{"text": "✅ Haan (Sirf Watchlist)", "callback_data": "pref:wl_only_yes"}, {"text": "❌ Nahi (Sabhi Rakhein)", "callback_data": "pref:wl_only_no"}]]}
        send_telegram_text(chat_id, f"⭐ <b>Watchlist Updated!</b>\n━━━━━━━━━━━━━━━━━━\n{format_watchlist_display(new_wl)}\n\n❓ Kya aap <b>sirf in watchlist stocks</b> ke hi updates chahte hain (baaki sabhi updates band kar dein)?", reply_markup=kb)
        return

    if intent.intent_type == "set_watchlist_only" and intent.stocks:
        new_wl = "; ".join(f"{st.official_name} ({st.symbol.upper()})" for st in intent.stocks)
        update_subscriber_prefs(conn, chat_id, watchlist=new_wl, watchlist_only=1)
        send_telegram_text(chat_id, f"⭐ <b>Watchlist-Only Mode Activated!</b>\nDefault alerts band karke ab aapko <b>sirf</b> in stocks ke updates milenge:\n\n{format_watchlist_display(new_wl)}\n\n🔄 Wapas normal karne ke liye likhein: <code>all stocks</code>")
        return

    if intent.intent_type == "remove_from_watchlist" and intent.stocks:
        pref = get_subscriber_pref(conn, chat_id)
        remove_syms = {st.symbol.upper() for st in intent.stocks}
        remove_words = [w.lower() for st in intent.stocks for w in re.findall(r"[a-z0-9]+", st.official_name) if len(w) >= 4]
        remaining = [(n, s) for n, s in parse_watchlist_entries(pref["watchlist"]) if s not in remove_syms and not any(w in n.lower() for w in remove_words)]
        new_wl = "; ".join(f"{n} ({s})" for n, s in remaining)
        update_subscriber_prefs(conn, chat_id, watchlist=new_wl, watchlist_only=0 if not remaining else pref["watchlist_only"])
        send_telegram_text(chat_id, f"🗑️ <b>Removed!</b> Updated Watchlist:\n{format_watchlist_display(new_wl)}")
        return

    if intent.intent_type == "clear_watchlist":
        update_subscriber_prefs(conn, chat_id, watchlist="", watchlist_only=0)
        send_telegram_text(chat_id, "🗑️ Watchlist clear kar di gayi hai aur All-Market mode wapas ON hai.")
        return

    if intent.intent_type == "update_settings":
        update_subscriber_prefs(
            conn, chat_id,
            instant_mode=None if intent.set_instant_mode == "unchanged" else intent.set_instant_mode,
            min_instant_score=None if intent.set_min_score < 1 else intent.set_min_score,
            instant_cap=None if intent.set_cap_filter == "unchanged" else intent.set_cap_filter,
            digest_enabled=None if intent.set_digest_enabled == -1 else intent.set_digest_enabled,
        )
        pref = get_subscriber_pref(conn, chat_id)
        send_telegram_text(chat_id, f"✅ <b>Settings Updated!</b>\n• <b>Market Cap:</b> {pref['instant_cap'].upper()}\n• <b>Instant Score:</b> {pref['min_instant_score']}+\n• <b>8:30 PM Newspaper:</b> {'ON' if pref['digest_enabled'] else 'OFF'}\n\nAb aapko sirf isi setting ke hisaab se updates milenge.")
        return

    if intent.intent_type == "reset_to_normal":
        handle_pref_command(conn, chat_id, "reset_confirm")
        return

    if intent.intent_type == "price_lookup" and intent.stocks:
        for st in intent.stocks[:3]:
            send_stock_price_lookup(chat_id, st.official_name, st.symbol.upper())
        return

    # ask_news_query or buy_sell_query
    matched_rows = [row_map[mid] for mid in intent.matching_row_ids if mid in row_map]
    deduped, seen_s = [], set()
    for r in matched_rows:
        sk = normalize_stock_key(r[1], r[2])
        if sk and sk in seen_s:
            continue
        if sk:
            seen_s.add(sk)
        deduped.append(r)

    if not deduped and intent.stocks:
        st = intent.stocks[0]
        resolved = resolve_indian_stock_via_yahoo(st.official_name) or resolve_indian_stock_via_yahoo(st.symbol)
        off_name, clean_sym = (resolved[0], resolved[1]) if resolved else (st.official_name, st.symbol.upper())
        q_live = fetch_yahoo_quote_details(f"{clean_sym}.NS") or fetch_yahoo_quote_details(f"{clean_sym}.BO")
        fund = fetch_stock_fundamentals(clean_sym)
        price_banner = ""
        if q_live:
            pdot = "🟢" if q_live["pct"] >= 0 else "🔴"
            h52 = f"₹{q_live['high52']:,.2f}" if q_live.get("high52") else "N/A"
            l52 = f"₹{q_live['low52']:,.2f}" if q_live.get("low52") else "N/A"
            tgt, sl = compute_target_sl(q_live["price"], 55 if q_live["pct"] >= 0 else -55)
            f_parts = [f"{k.upper()}: {v}" for k, v in (("pe", fund.get("pe")), ("eps", fund.get("eps")), ("promoter", fund.get("promoter_pct"))) if v]
            f_str = f"\n📊 {' • '.join(f_parts)}" if f_parts else ""
            price_banner = f"{pdot} <b>CMP:</b> ₹{q_live['price']:,.2f} (<b>{q_live['pct']:+.2f}%</b>) | 52W: {l52} – {h52}{f_str}\n🎯 <b>Target:</b> {tgt} | 🛑 <b>SL:</b> {sl}\n\n"

        live_items = fetch_live_stock_news_fallback(off_name)
        if live_items:
            analyzed = analyze_batch(client, live_items[:4])
            live_entries = []
            for idx_l, litem in enumerate(live_items[:4]):
                an = analyzed.get(idx_l)
                if an:
                    dot = "🟢" if an.impact_score > 0 else ("🔴" if an.impact_score < 0 else "⚪")
                    live_entries.append(f"{dot} <b>{html.escape(an.headline_title)}</b>\n📊 <b>Impact Score:</b> {an.impact_score:+d}/100\n🕒 <b>News Time:</b> {html.escape(litem['published'])}\n📝 <b>AI Summary:</b> {html.escape(an.summary_hinglish)}\n🔗 <a href=\"{html.escape(litem['link'])}\">Source Link</a>")
                else:
                    live_entries.append(f"📰 <b>{html.escape(litem['title'])}</b>\n🕒 <b>News Time:</b> {html.escape(litem['published'])}\n🔗 <a href=\"{html.escape(litem['link'])}\">Source Link</a>")
            if live_entries:
                footer_l = "\n\n⚠️ <i>Warning: Yeh sirf latest news, price & fundamentals par based hai, SEBI-registered financial advice nahi.</i>"
                send_telegram_text(chat_id, f"🔍 <b>{html.escape(off_name)} ({html.escape(clean_sym)})</b>\n━━━━━━━━━━━━━━━━━━\n" + price_banner + "\n\n".join(live_entries) + footer_l)
                return

        kb = {
            "inline_keyboard": [
                [
                    {"text": "✅ Yes, Poori Jankari Do", "callback_data": f"stockinfo:yes|{clean_sym}|{off_name[:28]}"},
                    {"text": "❌ No", "callback_data": f"stockinfo:no|{clean_sym}"},
                ]
            ]
        }
        send_telegram_text(
            chat_id,
            f"🔍 <b>{html.escape(off_name)} ({html.escape(clean_sym)})</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"Is stock ki abhi koi latest news nahi mili hai.\n\n"
            f"Par agar aap chahein toh main search karke is stock ke baare me poori jankari "
            f"(Company Work, Live/Last Price, 52W High/Low, PE vs Top 5 Competitors, Right Time to Invest & Target/SL) de sakta hoon?",
            reply_markup=kb,
        )
        return

    if not deduped:
        send_universal_company_briefing(client, chat_id, raw_text)
        return

    entries = []
    for _rid, cname, ticker, mcap, _cat, score, etype, summ, link, htitle, pub_ist, cts in deduped:
        dot = "🟢" if score > 0 else "🔴"
        title_show = htitle or etype
        if not pub_ist or pub_ist == "Time not specified":
            pub_ist = datetime.fromtimestamp(cts, tz=timezone.utc).astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
        q_row = fetch_yahoo_quote_details(f"{ticker}.NS") if ticker not in ("N/A", "SECTOR", "MACRO") else None
        tsl_line = ""
        if q_row:
            tgt, sl = compute_target_sl(q_row["price"], score)
            tsl_line = f"\n💰 <b>CMP:</b> ₹{q_row['price']:,.2f} | 🎯 <b>Target:</b> {tgt} | 🛑 <b>SL:</b> {sl}"
        entries.append(
            f"{dot} <b>{html.escape(title_show)}</b>\n"
            f"🏢 <b>{html.escape(cname)}</b> ({html.escape(ticker)} • {html.escape(mcap)})\n"
            f"📊 <b>Impact Score:</b> {score:+d}/100{tsl_line}\n"
            f"🕒 <b>News Time:</b> {html.escape(pub_ist)}\n"
            f"📝 <b>AI Summary:</b> {html.escape(summ)}\n"
            f"🔗 <a href=\"{html.escape(link)}\">Source Link</a>"
        )

    footer = "\n\n⚠️ <i>Warning: Yeh sirf available news & impact score par based hai, SEBI-registered financial advice nahi.</i>"
    header = f"🔍 <b>{html.escape(intent.answer_hinglish)} ({len(deduped)} Found)</b>\n━━━━━━━━━━━━━━━━━━\n\n"
    chunk, clen = [], len(header)
    for ent in entries:
        if chunk and clen + len(ent) + 2 > 3600:
            send_telegram_text(chat_id, header + "\n\n".join(chunk))
            chunk, clen = [ent], len(ent)
        else:
            chunk.append(ent)
            clen += len(ent) + 2
    if chunk:
        send_telegram_text(chat_id, header + "\n\n".join(chunk) + footer)




# ---------------------------------------------------------------------------
# 🎯 9:30 PM Institutional Top 10-12 Picks + Accountability Tracker
# ---------------------------------------------------------------------------

def evaluate_pick_status(entry: float, target: float, sl: float, cmp_val: float) -> tuple[str, float]:
    pct = ((cmp_val - entry) / entry * 100.0) if entry > 0 else 0.0
    if cmp_val >= target:
        return "TARGET_HIT", pct
    if cmp_val <= sl:
        return "SL_HIT", pct
    if (target - cmp_val) / target <= 0.025:
        return "NEAR_TARGET", pct
    if (cmp_val - sl) / sl <= 0.02:
        return "NEAR_SL", pct
    return "OPEN", pct


def status_badge(status: str) -> str:
    return {
        "TARGET_HIT": "💥 BOOM! Target Hit",
        "NEAR_TARGET": "🎯 Near Target",
        "SL_HIT": "🛑 SL Hit",
        "NEAR_SL": "⚠️ Near SL",
        "OPEN": "⏳ Active",
    }.get(status, status)


def get_symbol_track_record(conn: sqlite3.Connection, symbol: str) -> tuple[int, int]:
    with DB_LOCK:
        rows = conn.execute(
            "SELECT status FROM stock_picks_history WHERE symbol = ?", (symbol,)
        ).fetchall()
    hits = sum(1 for r in rows if r[0] == "TARGET_HIT")
    sls = sum(1 for r in rows if r[0] == "SL_HIT")
    return hits, sls



MARKET_FACTS = [
    "🏛️ <b>BSE Asia ka sabse purana stock exchange hai!</b> Iski shuruat 1875 me Mumbai me ek banyan tree ke niche hui thi.",
    "📈 <b>Compounding ka Jadoo:</b> Agar aap sirf ₹10,000/month 15% CAGR par 20 saal invest karein, toh ₹24 lakh lagakar lagbhag <b>₹1.5 Crore+</b> ban sakte hain!",
    "🐻 <b>Bull vs Bear Naam Kaise Pada?</b> Bull (saand) apne seengh upar ki taraf maarta hai (tezi), aur Bear (bhalu) apna panja niche ki taraf maarta hai (giravat).",
    "💎 <b>MRF Share History:</b> MRF India ka sabse mehnga share hai — 1993 me iska price lagbhag ₹11 tha, jo baad me ₹1,30,000+ tak pahuncha!",
    "⏳ <b>Time in Market > Timing the Market:</b> Nifty 50 me pichle 20 saal ke sirf top 10 best days miss karne se aapke total returns aadhe ho sakte hain.",
    "🧠 <b>Warren Buffett Rule:</b> Apni 99% wealth Buffett ne 50 ki umar ke baad banayi — kyunki patience aur compounding ko waqt lagta hai.",
    "🏦 <b>Nifty 50 Rebalance:</b> Nifty 50 hamesha same nahi rehta — har 6 mahine me weak companies bahar hoti hain aur strong growth leaders andar aate hain.",
    "📊 <b>P/E Ratio Secret:</b> Sirf sasta P/E dekh kar share mat kharido; high growth aur zero-debt companies aksar higher P/E par bhi multibagger banti hain.",
    "🛡️ <b>Stop-Loss Kyun Zaroori Hai?</b> Agar share 50% gire toh wapas entry price par aane ke liye use <b>100%</b> badhna padta hai!",
    "💰 <b>Dividend Power:</b> ITC, Coal India aur ONGC jaisi companies har saal FD se zyada dividend yield de sakti hain, sath me capital growth bhi.",
    "🌍 <b>FII vs DII Shift:</b> Pehle sirf FIIs Indian market chalate the, par ab har mahine ₹20,000+ Cr ki SIPs ke dam par DIIs aur retail investors market ko strong support dete hain.",
    "🔍 <b>Promoter Buying Signal:</b> Jab company ka promoter khud open market se shares kharide, toh samjho unhe aane wale quarters par poora bharosa hai.",
    "📉 <b>India VIX Rule:</b> Jab India VIX 20 ke paar jata hai toh market me dar (fear) badhta hai — aur history me aksar wahin se smart investors buying shuru karte hain.",
    "🚀 <b>Infosys IPO Story:</b> 1993 me Infosys ka IPO ₹95 par aaya tha aur mushkil se subscribe hua tha — aaj usne hazaaron crorepati banaye hain!",
    "🏭 <b>Operating Leverage:</b> Jab kisi manufacturing company ka capex poora ho jata hai aur factory 80%+ capacity par chalti hai, toh profit revenue se 2x tezi se badhta hai.",
]


def get_next_market_fact(conn: sqlite3.Connection) -> str:
    raw_idx = get_state(conn, "last_fact_idx")
    idx = (int(raw_idx) + 1) % len(MARKET_FACTS) if (raw_idx and raw_idx.isdigit()) else 0
    set_state(conn, "last_fact_idx", str(idx))
    return MARKET_FACTS[idx]


def send_deep_stock_info_report(client: genai.Client | None, chat_id: str, sym: str, off_name: str) -> None:
    q_live = fetch_yahoo_quote_details(f"{sym}.NS") or fetch_yahoo_quote_details(f"{sym}.BO")
    fund = fetch_stock_fundamentals(sym)
    price_line = f"₹{q_live['price']:,.2f} ({q_live['pct']:+.2f}%)" if q_live else "Unavailable"
    h52 = f"₹{q_live['high52']:,.2f}" if (q_live and q_live.get("high52")) else "N/A"
    l52 = f"₹{q_live['low52']:,.2f}" if (q_live and q_live.get("low52")) else "N/A"
    pe_val = fund.get("pe") or "N/A"
    eps_val = fund.get("eps") or "N/A"
    prom_val = fund.get("promoter_pct") or "N/A"

    ai_body = ""
    if client is not None:
        prompt = (
            f"Company: {off_name} (NSE/BSE Symbol: {sym})\n"
            f"Live/Last Price: {price_line} | 52W Range: {l52} - {h52}\n"
            f"PE Ratio: {pe_val} | EPS: {eps_val} | Promoter Holding: {prom_val}\n\n"
            "Write a clean, crisp Hinglish fundamental & investment analysis covering EXACTLY these sections:\n"
            "1. **About Company:** 2-line summary of what business the company does.\n"
            "2. **PE vs Top 5 Competitors:** Compare its PE ratio with 5 listed Indian sector competitors (Name: approx PE).\n"
            "3. **Right Time to Invest? (Deep Fundamental Check):** Check valuation, debt, growth, margins & promoter strength.\n"
            "4. **Action Plan:** If right time to invest, give Entry Price Band, Target, Stop-Loss (SL), and Timeframe. If not right time, clearly state why & safer wait zone.\n"
            "Format with bold headings and bullets, HTML-safe (no markdown tables, no # headings)."
        )
        for mname in (GEMINI_MODEL, FALLBACK_MODEL):
            try:
                resp = client.models.generate_content(model=mname, contents=prompt)
                if resp.text:
                    ai_body = resp.text.strip()
                    break
            except Exception as exc:
                logger.warning("Deep stock info failed on %s: %s", mname, exc)

    if not ai_body:
        tgt, sl = compute_target_sl(q_live["price"], 45) if q_live else ("N/A", "N/A")
        ai_body = (
            f"• <b>PE:</b> {pe_val} | <b>EPS:</b> {eps_val} | <b>Promoter:</b> {prom_val}\n"
            f"• <b>Reference Levels:</b> Target {tgt} | SL {sl} (1–3 Months)"
        )
    else:
        ai_body = html.escape(ai_body)
        ai_body = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", ai_body)

    header = (
        f"🏢 <b>{html.escape(off_name)} ({html.escape(sym)}) — DEEP RESEARCH</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"💰 <b>Price:</b> {price_line}\n"
        f"📊 <b>52W Range:</b> {l52} – {h52} | <b>PE:</b> {pe_val} | <b>ROE:</b> {fund.get('roe') or 'N/A'}\n⚖️ <b>D/E:</b> {fund.get('de_ratio') or 'N/A'} | <b>Margin:</b> {fund.get('margins') or 'N/A'}\n\n"
    )
    footer = "\n\n⚠️ <i>Warning: Yeh sirf live data aur fundamental research par based hai, SEBI-registered financial advice nahi. Trade karne se pehle apne advisor se salah lein.</i>"
    send_telegram_text(chat_id, (header + ai_body)[:3800] + footer)
    send_stock_chart_image(chat_id, sym, off_name, compute_technical_profile(sym))


def register_bot_commands() -> None:
    cmds = [
        {"command": "menu", "description": "Main Menu (Watchlist, Top 12 Picks, Newspaper)"},
        {"command": "start", "description": "Bot Shuru Karein"},
        {"command": "alert", "description": "All Alerts ON (65+ & Watchlist)"},
        {"command": "news", "description": "Market Newspaper"},
        {"command": "settings", "description": "Alert Settings & Score Guide"},
        {"command": "portfolio", "description": "My Live Portfolio P&L"},
        {"command": "paper", "description": "Virtual Paper-Trading Portfolio"},
        {"command": "accuracy", "description": "30-Day Public Bot Accuracy"},
        {"command": "refer", "description": "Invite Friends Link"},
        {"command": "stop", "description": "Alerts Band Karein"},
    ]
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/setMyCommands",
            json={"commands": cmds},
            timeout=10,
        )
    except Exception as exc:
        logger.warning("setMyCommands failed: %s", exc)


def refresh_open_picks_performance(conn: sqlite3.Connection) -> None:
    """Updates live/closing price, day_high_pct, and status for recent open picks."""
    cutoff = int(time.time()) - (35 * 86400)
    with DB_LOCK:
        rows = conn.execute(
            "SELECT id, symbol, entry_price, target_price, sl_price, status, COALESCE(day_high_pct, 0) FROM stock_picks_history WHERE created_at >= ? AND status NOT IN ('TARGET_HIT', 'SL_HIT')",
            (cutoff,),
        ).fetchall()
    for pid, sym, entry, tgt, sl, _st, old_high_pct in rows:
        q = fetch_yahoo_quote_details(f"{sym}.NS") or fetch_yahoo_quote_details(f"{sym}.BO")
        if not q:
            continue
        eval_price = q.get("day_high") or q["price"]
        new_st, pct = evaluate_pick_status(entry, tgt, sl, q["price"])
        high_pct = ((float(eval_price) - entry) / entry * 100.0) if entry > 0 else pct
        if eval_price >= tgt:
            new_st = "TARGET_HIT"
        best_high_pct = max(float(old_high_pct or 0.0), high_pct, pct)
        with DB_LOCK:
            conn.execute(
                "UPDATE stock_picks_history SET status = ?, last_price = ?, pct_change = ?, day_high_pct = ? WHERE id = ?",
                (new_st, q["price"], pct, best_high_pct, pid),
            )
            conn.commit()


def refine_picks_with_ai_brain(client: genai.Client | None, picks: list[dict]) -> list[dict]:
    """Uses Gemini as a 3-member Institutional Investment Committee to sharpen each pick's thesis."""
    if client is None or not picks:
        return picks
    summary_rows = []
    for idx, p in enumerate(picks):
        summary_rows.append(
            f"[{idx}] {p['company_name']} ({p['symbol']}, {p['market_cap']}, {p['horizon_type']}) | "
            f"Setup: {p.get('setup_type', '')} | CMP ₹{p['entry_price']:.1f}, Tgt ₹{p['target_price']:.1f}, SL ₹{p['sl_price']:.1f} | "
            f"Conviction: {p.get('conviction', 70)}/100 | Catalyst & Tech: {p['reason']}"
        )
    prompt = (
        "You are a 3-member Institutional Investment Committee (Fundamental Analyst + Technical Breakout Specialist + Contrarian Crowd-Psychology Strategist).\n"
        "For each numbered stock below, write ONE sharp, high-IQ Hinglish thesis (max 18 words) explaining WHY this setup has an asymmetric edge right now "
        "(mentioning whether it's a dormant base breakout, fear-zone contrarian value reversal, or core fundamental catalyst — zero fluff!).\n"
        "Return strictly one line per item formatted as: INDEX|THESIS\n\n" + "\n".join(summary_rows)
    )
    for mname in (GEMINI_MODEL, FALLBACK_MODEL):
        try:
            resp = client.models.generate_content(model=mname, contents=prompt)
            if resp.text:
                for line in resp.text.strip().splitlines():
                    if "|" in line:
                        k_str, th = line.split("|", 1)
                        k_digits = re.sub(r"[^0-9]", "", k_str)
                        if k_digits.isdigit():
                            k_i = int(k_digits)
                            if 0 <= k_i < len(picks) and th.strip():
                                picks[k_i]["reason"] = f"[{picks[k_i].get('setup_type', 'Alpha')}] {th.strip()}"
                break
        except Exception as exc:
            logger.warning("AI committee thesis failed on %s: %s", mname, exc)
    return picks


def build_daily_top_10_picks(
    conn: sqlite3.Connection,
    lookback_hours: int = 36,
    client: genai.Client | None = None,
) -> list[dict]:
    """Institutional Hedge-Fund Alpha Engine: Dormant Base Breakouts + Contrarian Fear-Zone Reversals + Core Fundamentals + Strict Post-Target-Hit Cooldown."""
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    with DB_LOCK:
        existing = conn.execute(
            "SELECT horizon_type, company_name, symbol, market_cap, entry_price, target_price, sl_price, timeframe_label, impact_score, reason FROM stock_picks_history WHERE pick_date = ?",
            (today_str,),
        ).fetchall()
    if existing:
        return [
            {
                "horizon_type": r[0], "company_name": r[1], "symbol": r[2],
                "market_cap": r[3], "entry_price": r[4], "target_price": r[5],
                "sl_price": r[6], "timeframe_label": r[7], "impact_score": r[8], "reason": r[9],
            }
            for r in existing
        ]

    # Strict Post-Target-Hit 7-Day Block (e.g. if Shakti Pumps already hit target, DO NOT repeat!)
    hit_cut = (now_ist - timedelta(days=7)).strftime("%Y-%m-%d")
    recent_cut = (now_ist - timedelta(days=3)).strftime("%Y-%m-%d")
    with DB_LOCK:
        hit_rows = conn.execute(
            "SELECT DISTINCT symbol FROM stock_picks_history WHERE pick_date >= ? AND status = 'TARGET_HIT'",
            (hit_cut,),
        ).fetchall()
        recent_rows = conn.execute(
            "SELECT DISTINCT symbol FROM stock_picks_history WHERE pick_date >= ? AND pick_date < ?",
            (recent_cut, today_str),
        ).fetchall()
    recently_hit_syms = {r[0] for r in hit_rows if r[0]}
    recent_syms = {r[0] for r in recent_rows if r[0]}

    cutoff = int(time.time()) - (max(lookback_hours, 72) * 3600)
    with DB_LOCK:
        rows = conn.execute(
            "SELECT company_name, ticker, market_cap, score, headline_title, summary_hinglish FROM digest_queue WHERE created_at >= ? AND score >= 18 ORDER BY score DESC",
            (cutoff,),
        ).fetchall()

    candidates: list[dict] = []
    seen_syms: set[str] = set()

    for cname, ticker, mcap, score, htitle, summ in rows:
        if mcap == "Macro / Sector" or ticker in ("SECTOR", "MACRO"):
            continue
        cap_bucket = "Small Cap" if "Micro" in mcap or "Small" in mcap else mcap
        if cap_bucket not in ("Large Cap", "Mid Cap", "Small Cap"):
            continue

        if ticker == "N/A" or not ticker:
            res = resolve_indian_stock_via_yahoo(cname)
            if not res:
                continue
            cname, ticker = res[0], res[1]

        if ticker in seen_syms:
            continue
        if ticker in recently_hit_syms:
            continue
        if ticker in recent_syms and score < 78:
            continue

        tech = compute_technical_profile(ticker)
        if not tech or tech["cmp"] <= 0:
            continue
        if tech["is_overextended"]:
            continue

        fund = fetch_stock_fundamentals(ticker)
        f_score, f_notes = score_fundamental_quality(fund)

        # Contrarian Fear-Reversal allowed ONLY when fundamentals are strong (f_score >= 58)
        if tech["trend"] == "Downtrend / Fear Zone":
            if not (tech["is_contrarian_fear"] and f_score >= 58):
                continue

        seen_syms.add(ticker)

        tech_pts = 88 if tech["is_dormant_base"] else (85 if tech["is_contrarian_fear"] else (72 if tech["macd"] == "Bullish" else 55))
        if tech["vol_ratio"] >= 1.25:
            tech_pts = min(100, tech_pts + 8)
        conviction = int(round(0.35 * min(100, score + 15) + 0.35 * tech_pts + 0.30 * f_score))

        candidates.append({
            "company_name": cname, "symbol": ticker, "market_cap": cap_bucket,
            "score": score, "htitle": htitle, "tech": tech, "fund": fund,
            "f_score": f_score, "f_notes": f_notes, "conviction": conviction,
        })
        if len(candidates) >= 16:
            break

    candidates.sort(key=lambda x: x["conviction"], reverse=True)

    short_picks, long_picks = [], []
    st_caps = {"Large Cap": 0, "Mid Cap": 0, "Small Cap": 0}
    lt_caps = {"Large Cap": 0, "Mid Cap": 0, "Small Cap": 0}

    for c in candidates:
        cap_bucket = c["market_cap"]
        tech = c["tech"]
        cmp_p = tech["cmp"]
        atr = tech["atr"] if tech["atr"] > 0 else cmp_p * 0.02
        f_tag = f" ({', '.join(c['f_notes'][:2])})" if c["f_notes"] else ""

        if (c["score"] >= 35 or tech["is_dormant_base"] or tech["is_contrarian_fear"]) and len(short_picks) < 6 and st_caps[cap_bucket] < 2:
            raw_sl = max(tech["s1"] * 0.992, cmp_p - 1.5 * atr)
            sl = round(min(cmp_p * 0.972, max(cmp_p * 0.93, raw_sl)), 2)
            risk = max(cmp_p - sl, cmp_p * 0.028)
            raw_tgt = max(cmp_p + 2.3 * risk, min(tech["r2"] * 1.04, cmp_p + 2.8 * atr))
            tgt = round(min(cmp_p * 1.16, max(cmp_p * 1.05, raw_tgt)), 2)
            rr = round((tgt - cmp_p) / max(0.01, cmp_p - sl), 1)
            tf = "3–10 Days" if c["score"] >= 65 else "1–3 Weeks"
            short_picks.append({
                "horizon_type": "Short-Term", "company_name": c["company_name"], "symbol": c["symbol"],
                "market_cap": cap_bucket, "entry_price": cmp_p, "target_price": tgt,
                "sl_price": sl, "timeframe_label": tf, "impact_score": c["score"],
                "setup_type": tech["setup_type"], "conviction": c["conviction"],
                "reason": f"[{tech['setup_type']}] {c['htitle']} | {tech['pattern']} • RSI {tech['rsi']:.0f} • R:R 1:{rr}{f_tag}",
            })
            st_caps[cap_bucket] += 1
        elif c["f_score"] >= 55 and len(long_picks) < 6 and lt_caps[cap_bucket] < 2:
            raw_sl = max(tech["s2"] * 0.95, cmp_p - 2.6 * atr)
            sl = round(min(cmp_p * 0.91, max(cmp_p * 0.84, raw_sl)), 2)
            risk = max(cmp_p - sl, cmp_p * 0.08)
            tgt = round(min(cmp_p * 1.42, max(cmp_p * 1.20, cmp_p + 2.6 * risk)), 2)
            rr = round((tgt - cmp_p) / max(0.01, cmp_p - sl), 1)
            tf = "6–15 Months"
            long_picks.append({
                "horizon_type": "Long-Term", "company_name": c["company_name"], "symbol": c["symbol"],
                "market_cap": cap_bucket, "entry_price": cmp_p, "target_price": tgt,
                "sl_price": sl, "timeframe_label": tf, "impact_score": c["score"],
                "setup_type": tech["setup_type"], "conviction": c["conviction"],
                "reason": f"[{tech['setup_type']}] {c['htitle']} | {tech['pattern']} • RSI {tech['rsi']:.0f} • R:R 1:{rr}{f_tag}",
            })
            lt_caps[cap_bucket] += 1

        if len(short_picks) >= 5 and len(long_picks) >= 5:
            break

    all_picks = refine_picks_with_ai_brain(client, short_picks + long_picks)
    now_ts = int(time.time())
    with DB_LOCK:
        for p in all_picks:
            conn.execute(
                """
                INSERT INTO stock_picks_history
                (pick_date, horizon_type, company_name, symbol, market_cap, entry_price, target_price, sl_price, timeframe_label, impact_score, reason, status, last_price, pct_change, day_high_pct, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', ?, 0, 0, ?)
                """,
                (
                    today_str, p["horizon_type"], p["company_name"], p["symbol"],
                    p["market_cap"], p["entry_price"], p["target_price"], p["sl_price"],
                    p["timeframe_label"], p["impact_score"], p["reason"], p["entry_price"], now_ts,
                ),
            )
        conn.commit()
    return all_picks


def send_top_10_12_picks_to_user(conn: sqlite3.Connection, chat_id: str, lookback_hours: int = 36, client: genai.Client | None = None) -> None:
    refresh_open_picks_performance(conn)
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")



    picks = build_daily_top_10_picks(conn, lookback_hours=lookback_hours, client=client)
    if not picks:
        send_telegram_text(chat_id, "🎯 Abhi aaj ke sufficient positive-impact stocks queue me nahi hain — thodi der me dobara check karein.")
        return

    with DB_LOCK:
        conn.execute("INSERT OR IGNORE INTO user_pick_receipts (chat_id, pick_date) VALUES (?, ?)", (chat_id, today_str))
        conn.commit()

    def fmt_section(sec_title: str, items: list[dict]) -> str:
        lines = [f"<b>{sec_title}</b>"]
        for i, p in enumerate(items, start=1):
            hits, sls = get_symbol_track_record(conn, p["symbol"])
            track = f" • [Track: +{hits} / -{sls}]" if (hits or sls) else ""
            fund = fetch_stock_fundamentals(p["symbol"])
            f_txt = ""
            if fund.get("pe") or fund.get("promoter_pct"):
                parts = [f"PE: {fund['pe']}" if fund.get("pe") else "", f"Prom: {fund['promoter_pct']}" if fund.get("promoter_pct") else ""]
                f_txt = f" | {' • '.join(x for x in parts if x)}"
            risk_ps = max(0.01, p["entry_price"] - p["sl_price"])
            safe_qty = max(1, int(1500.0 / risk_ps))
            if fund.get("roe"):
                f_txt += f" • ROE: {fund['roe']}"
            lines.append(
                f"{i}. 🟢 <b>{html.escape(p['company_name'])}</b> (<code>{html.escape(p['symbol'])}</code> • {html.escape(p['market_cap'])}{track})\n"
                f"   💰 CMP: <b>₹{p['entry_price']:,.2f}</b> | 🎯 Target: <b>₹{p['target_price']:,.2f}</b> | 🛑 SL: <b>₹{p['sl_price']:,.2f}</b>\n"
                f"   ⏱ <b>Time:</b> {html.escape(p['timeframe_label'])} | 📊 Score: <b>+{p['impact_score']}</b> | ⚖️ Qty/₹1L: <b>{safe_qty}</b>{f_txt}\n"
                f"   📝 <i>{html.escape(p['reason'])}</i>"
            )
        return "\n\n".join(lines)

    st_list = [p for p in picks if p["horizon_type"] == "Short-Term"]
    lt_list = [p for p in picks if p["horizon_type"] == "Long-Term"]

    if st_list:
        send_telegram_text(chat_id, f"⚡ <b>SHORT-TERM PICKS ({today_str})</b>\n━━━━━━━━━━━━━━━━━━\n\n" + fmt_section("Short-Term (Large / Mid / Small Cap):", st_list))

    footer = (
        "\n\nℹ️ <i>Track (+N / -M): N = Target Hit, M = SL Hit in past picks.</i>\n"
        "⚠️ <i>Warning: Yeh sirf news impact & fundamentals par based AI research list hai, SEBI-registered advice nahi. Stop-Loss zaroor lagayein.</i>"
    )
    kb = {
        "inline_keyboard": [
            [{"text": "📊 Kal Ki List Performance Dekhni Hai? (Yes)", "callback_data": "picks:prev_perf_yes"}],
            [{"text": "🔍 Compare List with Today's Price", "callback_data": "picks:compare_last"}],
            [{"text": "📈 Paper Buy Top Pick (Virtual ₹1L)", "callback_data": "picks:paper_buy_top"}],
            [{"text": "📅 This Month Performance Report", "callback_data": "picks:monthly_report"}],
        ]
    }
    if lt_list:
        send_telegram_text(chat_id, f"💎 <b>LONG-TERM PICKS ({today_str})</b>\n━━━━━━━━━━━━━━━━━━\n\n" + fmt_section("Long-Term (Large / Mid / Small Cap):", lt_list) + footer, reply_markup=kb)
    else:
        send_telegram_text(chat_id, "📊 Performance Tools:" + footer, reply_markup=kb)



def send_prev_list_performance(conn: sqlite3.Connection, chat_id: str) -> None:
    refresh_open_picks_performance(conn)
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    with DB_LOCK:
        prev_date_row = conn.execute(
            "SELECT DISTINCT pick_date FROM stock_picks_history WHERE pick_date < ? ORDER BY pick_date DESC LIMIT 1",
            (today_str,),
        ).fetchone()
    if not prev_date_row:
        send_telegram_text(chat_id, "📊 Abhi pichle din ki koi saved picks list nahi hai.")
        return
    pdate = prev_date_row[0]
    with DB_LOCK:
        prev_rows = conn.execute(
            "SELECT company_name, symbol, entry_price, last_price, pct_change, status FROM stock_picks_history WHERE pick_date = ? LIMIT 12",
            (pdate,),
        ).fetchall()
    if not prev_rows:
        send_telegram_text(chat_id, "📊 Pichle din ki list me koi record nahi mila.")
        return
    plines = [
        f"• <b>{html.escape(r[1])}</b>: ₹{r[2]:,.2f} → ₹{r[3]:,.2f} (<b>{r[4]:+.2f}%</b>) • {status_badge(r[5])}"
        for r in prev_rows
    ]
    send_telegram_text(
        chat_id,
        f"📊 <b>PICHLI LIST PERFORMANCE ({html.escape(pdate)})</b>\n━━━━━━━━━━━━━━━━━━\n" + "\n".join(plines),
    )


def send_universal_company_briefing(client: genai.Client | None, chat_id: str, user_query: str) -> None:
    """Handles ANY Indian company, AMC (e.g. SBI Funds Management), unlisted/pre-IPO, or obscure stock — NEVER says 'pata nahi'."""
    news_items: list[dict[str, str]] = []
    seen_t: set[str] = set()
    for q_suffix in ("India stock OR IPO OR NSE OR BSE OR SEBI", "AMC OR mutual fund OR financials OR news"):
        try:
            r = requests.get(
                f"https://news.google.com/rss/search?q={quote_plus(f'{user_query} {q_suffix} when:1d')}&hl=en-IN&gl=IN&ceid=IN:en",
                headers=HTTP_HEADERS,
                timeout=8,
            )
            if r.status_code == 200:
                for e in feedparser.parse(r.content).entries[:4]:
                    t = (e.get("title") or "").strip()
                    if t and t.lower() not in seen_t:
                        seen_t.add(t.lower())
                        news_items.append({"title": t, "link": e.get("link", ""), "pub": format_published_ist(e)})
        except Exception:
            continue

    news_ctx = "\n".join(f"- {x['title']} ({x['pub']})" for x in news_items[:6]) or "No breaking headline in last 48h RSS."
    ai_ans = ""
    if client is not None:
        prompt = (
            f"User asked about: {user_query}\n\n"
            f"LIVE GOOGLE NEWS:\n{news_ctx}\n\n"
            "You are an elite Indian stock market analyst with 8 years of experience. NEVER say 'I don't know' or 'data nahi hai'.\n"
            "Provide a crisp, accurate Hinglish briefing covering:\n"
            "1. **Company & Listing Status:** Kya yeh NSE/BSE par listed hai, ya Unlisted / Pre-IPO / Subsidiary / AMC hai (e.g. SBI Funds Management = India's largest AMC, JV of SBI & Amundi, IPO/valuation context)?\n"
            "2. **Business & Latest News:** Company kya kaam karti hai aur live news/catalysts kya hain.\n"
            "3. **Listed Peers & Valuation Context:** Iske top 3-4 listed Indian competitors (with approx PE/sector benchmark).\n"
            "4. **Investor Takeaway:** Agar listed hai toh key levels/approach, aur agar unlisted/IPO-bound hai toh parent stock (jaise SBIN) ya listed peers par kaise play karein.\n"
            "Use clean bold headings and bullets, no markdown tables."
        )
        for mname in (GEMINI_MODEL, FALLBACK_MODEL):
            try:
                resp = client.models.generate_content(model=mname, contents=prompt)
                if resp.text:
                    ai_ans = resp.text.strip()
                    break
            except Exception as exc:
                logger.warning("Universal briefing failed on %s: %s", mname, exc)

    if not ai_ans:
        ai_ans = "Is entity/company ke liye live news search ki gayi hai — niche latest updates dekhein."
    else:
        ai_ans = html.escape(ai_ans)
        ai_ans = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", ai_ans)

    links_block = ""
    if news_items:
        links_block = "\n\n📰 <b>Latest Related News:</b>\n" + "\n".join(
            f"• <a href=\"{html.escape(x['link'])}\">{html.escape(x['title'][:105])}</a>"
            for x in news_items[:4]
        )

    footer = "\n\n⚠️ <i>Warning: Yeh sirf live search, company profile aur market research par based hai, SEBI-registered financial advice nahi.</i>"
    send_telegram_text(
        chat_id,
        f"🧠 <b>DEEPX INTELLIGENCE: {html.escape(user_query[:60])}</b>\n━━━━━━━━━━━━━━━━━━\n\n{ai_ans[:2800]}{links_block}{footer}",
    )


def send_compare_last_list(conn: sqlite3.Connection, chat_id: str) -> None:
    refresh_open_picks_performance(conn)
    with DB_LOCK:
        latest = conn.execute("SELECT pick_date FROM stock_picks_history ORDER BY created_at DESC LIMIT 1").fetchone()
    if not latest:
        send_telegram_text(chat_id, "📊 Abhi tak koi saved Top Picks list nahi hai.")
        return
    pdate = latest[0]
    with DB_LOCK:
        rows = conn.execute(
            "SELECT horizon_type, company_name, symbol, entry_price, target_price, sl_price, last_price, pct_change, status FROM stock_picks_history WHERE pick_date = ?",
            (pdate,),
        ).fetchall()
    lines = []
    for htype, cname, sym, entry, tgt, sl, last_p, pct, st in rows:
        lines.append(
            f"• <b>{html.escape(sym)}</b> ({htype}): Entry ₹{entry:,.2f} → Now <b>₹{last_p:,.2f}</b> (<b>{pct:+.2f}%</b>)\n"
            f"   🎯 ₹{tgt:,.2f} | 🛑 ₹{sl:,.2f} • <b>{status_badge(st)}</b>"
        )
    send_telegram_text(chat_id, f"📊 <b>LIVE COMPARE vs {html.escape(pdate)} LIST</b>\n━━━━━━━━━━━━━━━━━━\n\n" + "\n\n".join(lines)[:3800])



def send_daily_4pm_picks_report(conn: sqlite3.Connection, chat_id: str | None = None, subs: list[dict] | None = None) -> None:
    refresh_open_picks_performance(conn)
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    with DB_LOCK:
        rows = conn.execute(
            "SELECT symbol, horizon_type, entry_price, target_price, last_price, pct_change, COALESCE(day_high_pct, pct_change), status FROM stock_picks_history WHERE pick_date = ?",
            (today_str,),
        ).fetchall()
    if not rows:
        if chat_id:
            send_telegram_text(chat_id, f"📊 Aaj ({today_str}) ke liye koi morning picks record nahi mili.")
        return

    lines = []
    for sym, htype, entry, tgt, last_p, pct, high_pct, st in rows:
        tgt_pct = ((tgt - entry) / entry * 100.0) if entry > 0 else 0.0
        if st == "TARGET_HIT":
            extra = f" | 🎯 Target: +{tgt_pct:.1f}% • 🚀 Day High: <b>+{max(high_pct, pct):.1f}%</b>"
            if high_pct > tgt_pct:
                extra += f" (Target se +{high_pct - tgt_pct:.1f}% upar!)"
        else:
            extra = ""
        lines.append(
            f"• <b>{html.escape(sym)}</b> ({htype}): ₹{entry:,.2f} → ₹{last_p:,.2f} (<b>{pct:+.2f}%</b>) • <b>{status_badge(st)}</b>{extra}"
        )

    msg = (
        f"🌆 <b>4:00 PM MARKET CLOSE — TODAY'S PICKS REPORT ({today_str})</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines)[:3500] +
        "\n\n⚠️ <i>Warning: Yeh sirf live market performance tracking hai, SEBI advice nahi.</i>"
    )
    if chat_id:
        send_telegram_text(chat_id, msg)
    elif subs:
        broadcast_to_subscribers(conn, subs, msg)


def send_weekly_performance_report(conn: sqlite3.Connection, chat_id: str | None = None, subs: list[dict] | None = None) -> None:
    refresh_open_picks_performance(conn)
    cutoff = int(time.time()) - (7 * 86400)
    with DB_LOCK:
        rows = conn.execute(
            "SELECT symbol, horizon_type, pct_change, status FROM stock_picks_history WHERE created_at >= ?",
            (cutoff,),
        ).fetchall()
    if not rows:
        return
    t_hits = [r for r in rows if r[3] == "TARGET_HIT"]
    near_t = [r for r in rows if r[3] == "NEAR_TARGET"]
    sl_hits = [r for r in rows if r[3] == "SL_HIT"]
    top_lines = [
        f"• <b>{html.escape(r[0])}</b> ({r[1]}): {r[2]:+.2f}% — {status_badge(r[3])}"
        for r in sorted(rows, key=lambda x: x[2], reverse=True)[:10]
    ]
    msg = (
        f"📅 <b>WEEKLY PERFORMANCE REPORT (Last 7 Days)</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"• Total Picks: <b>{len(rows)}</b>\n"
        f"• 💥 <b>BOOM (Target Hit):</b> {len(t_hits)} | 🎯 <b>Near Target:</b> {len(near_t)} | 🛑 <b>SL Hit:</b> {len(sl_hits)}\n\n"
        + "\n".join(top_lines)
    )
    if chat_id:
        send_telegram_text(chat_id, msg)
    elif subs:
        broadcast_to_subscribers(conn, subs, msg)


def send_monthly_performance_report(conn: sqlite3.Connection, chat_id: str | None = None, subs: list[dict] | None = None) -> None:
    refresh_open_picks_performance(conn)
    month_prefix = datetime.now(IST).strftime("%Y-%m")
    with DB_LOCK:
        rows = conn.execute(
            "SELECT symbol, horizon_type, entry_price, last_price, pct_change, status FROM stock_picks_history WHERE pick_date LIKE ?",
            (f"{month_prefix}%",),
        ).fetchall()
    if not rows:
        if chat_id:
            send_telegram_text(chat_id, f"📅 Is mahine ({month_prefix}) me abhi tak koi picks record nahi hue hain.")
        return
    t_hits = [r for r in rows if r[5] == "TARGET_HIT"]
    near_t = [r for r in rows if r[5] == "NEAR_TARGET"]
    sl_hits = [r for r in rows if r[5] == "SL_HIT"]
    near_sl = [r for r in rows if r[5] == "NEAR_SL"]

    top_lines = [
        f"• <b>{r[0]}</b> ({r[1]}): {r[4]:+.2f}% — {status_badge(r[5])}"
        for r in sorted(rows, key=lambda x: x[4], reverse=True)[:12]
    ]
    msg = (
        f"📅 <b>MONTHLY PERFORMANCE REPORT ({month_prefix})</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"• Total Picks: <b>{len(rows)}</b>\n"
        f"• 💥 <b>BOOM (Target Hit):</b> {len(t_hits)} | 🎯 <b>Near Target:</b> {len(near_t)}\n"
        f"• 🛑 <b>SL Hit:</b> {len(sl_hits)} | ⚠️ <b>Near SL:</b> {len(near_sl)}\n\n"
        f"<b>Top Stock Performances:</b>\n" + "\n".join(top_lines)
    )
    if chat_id:
        send_telegram_text(chat_id, msg)
    elif subs:
        broadcast_to_subscribers(conn, subs, msg)


# ---------------------------------------------------------------------------
# Telegram Update Polling & Callback Router
# ---------------------------------------------------------------------------

def sync_telegram_subscribers(conn: sqlite3.Connection, client: genai.Client | None = None) -> None:
    last_offset = get_state(conn, "last_update_id")
    params: dict[str, int] = {"timeout": 2}
    if last_offset is not None:
        params["offset"] = int(last_offset) + 1

    try:
        resp = requests.get(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates", params=params, timeout=15)
        resp.raise_for_status()
        updates = resp.json().get("result", [])
    except Exception:
        return

    if not updates:
        return

    max_update_id = int(last_offset) if last_offset is not None else 0
    for upd in updates:
        upd_id = upd.get("update_id", 0)
        if upd_id > max_update_id:
            max_update_id = upd_id

        cb = upd.get("callback_query")
        if cb:
            if cb.get("id"):
                answer_callback_query(cb["id"])
            chat_id = str(cb.get("message", {}).get("chat", {}).get("id", "")).strip()
            cb_data = cb.get("data", "")
            if not chat_id or is_blocked_user(conn, chat_id):
                continue
            try:
                if cb_data.startswith("digest:"):
                    send_filtered_digest(conn, chat_id, cb_data.replace("digest:", ""))
                elif cb_data.startswith("pref:"):
                    handle_pref_command(conn, chat_id, cb_data.replace("pref:", ""))
                elif cb_data == "menu:pro_tools":
                    send_pro_tools_hub(chat_id)
                elif cb_data.startswith("procat:"):
                    send_pro_category_menu(chat_id, cb_data.replace("procat:", ""))
                elif cb_data == "picks:send_today":
                    send_top_10_12_picks_to_user(conn, chat_id, client=client)
                elif cb_data == "picks:compare_last":
                    send_compare_last_list(conn, chat_id)
                elif cb_data == "picks:prev_perf_yes":
                    send_prev_list_performance(conn, chat_id)
                elif cb_data == "picks:monthly_report":
                    send_monthly_performance_report(conn, chat_id=chat_id)
                elif cb_data == "picks:paper_buy_top":
                    with DB_LOCK:
                        top_p = conn.execute("SELECT symbol, entry_price FROM stock_picks_history ORDER BY created_at DESC LIMIT 1").fetchone()
                    if top_p:
                        qty_p = max(1, int(20000.0 / max(1.0, top_p[1])))
                        with DB_LOCK:
                            conn.execute("INSERT INTO paper_trades (chat_id, symbol, entry_price, qty, status, created_at) VALUES (?, ?, ?, ?, 'OPEN', ?)", (chat_id, top_p[0], top_p[1], qty_p, int(time.time())))
                            conn.commit()
                        send_telegram_text(chat_id, f"🎮 <b>Paper Trade Executed!</b>\nBought <b>{qty_p} qty</b> of <b>{html.escape(top_p[0])}</b> @ ₹{top_p[1]:,.2f}\nCheck live virtual P&L anytime with /paper")
                    else:
                        send_telegram_text(chat_id, "🎮 Abhi koi active Top Pick nahi hai paper-buy ke liye.")
                elif cb_data == "picks:monthly_no":
                    send_telegram_text(chat_id, "👍 Thik hai! Jab chahein <b>Top 12 Picks</b> se Monthly Report dekh sakte hain.")
                elif cb_data.startswith("pro:"):
                    run_pro_tool_action(client, conn, chat_id, cb_data.replace("pro:", ""))
                elif cb_data == "menu:stock_search":
                    send_telegram_text(chat_id, "🔍 <b>Kis Stock ki News & Fundamentals Chahiye?</b>\n\nBas us stock ka naam likh kar bhej dein (jaise: <i>Reliance</i>, <i>Dreamfolks</i>, <i>Tata Steel</i>) — CMP, PE, EPS, Target/SL aur sabhi live news aa jayengi!")
                elif cb_data == "menu:score_guide":
                    send_telegram_text(
                        chat_id,
                        f"📊 <b>DeepX Impact Score (-100 to +100) Kaise Banta Hai?</b>\n━━━━━━━━━━━━━━━━━━\n"
                        f"1. <b>Materiality:</b> Order/Deal ki keemat company ke Market Cap ke muqable kitni badi hai.\n"
                        f"2. <b>Catalyst Quality:</b> Promoter buying, Governance Red Flag, USFDA, ya Binding Order vs. MoU.\n"
                        f"3. <b>Timeframe Scale:</b>\n"
                        f"• 🟢 <b>+75 to +100:</b> 1–2 Days me Tezi\n• 🟢 <b>+50 to +74:</b> 1 Month ke andar Tezi\n• 🟢 <b>+25 to +49:</b> 1–2 Months me Tezi\n• 🟢 <b>+1 to +24:</b> Long-Term Gain (MoU capped at +25)\n• 🔴 <b>-1 to -100:</b> Negative Side (Red Flags: -75 to -100)\n\n"
                        f"🛡️ <b>Default {DEFAULT_FLASH_SCORE}+ Kyun?</b> Taaki aapka phone spam na ho aur sirf high-conviction moves turant aayein (baaki sab 8:30 PM Stock Newspaper me).",
                    )
                elif cb_data == "menu:top_picks":
                    now_ist = datetime.now(IST)
                    if is_market_open_day(now_ist):
                        send_top_10_12_picks_to_user(conn, chat_id, client=client)
                    else:
                        fact = get_next_market_fact(conn)
                        send_telegram_text(
                            chat_id,
                            f"🏖️ <b>Market Off — Happy Holiday!</b>\n━━━━━━━━━━━━━━━━━━\n"
                            f"💡 <b>Stock Market Fact:</b>\n{fact}\n\n"
                            f"⏰ <i>Market open hote hi subah 8:50 AM IST par aapko Top 12 Picks mil jayenge!</i>",
                        )
                elif cb_data.startswith("stockinfo:yes|"):
                    parts = cb_data.split("|")
                    sym = parts[1] if len(parts) > 1 else ""
                    oname = parts[2] if len(parts) > 2 else sym
                    if sym:
                        send_deep_stock_info_report(client, chat_id, sym, oname)
                elif cb_data.startswith("stockinfo:no"):
                    send_telegram_text(chat_id, "👍 Thik hai! Jab chahein kisi bhi stock ka naam likh kar poochh sakte hain.")
                elif cb_data == "menu:settings":
                    send_settings_menu(conn, chat_id)
                elif cb_data == "menu:market":
                    send_live_market_snapshot(chat_id)
                elif cb_data == "menu:events":
                    send_upcoming_events_list(conn, chat_id)
                elif cb_data == "menu:digest_card":
                    send_digest_summary_card(conn, chat_id=chat_id)
                elif cb_data == "menu:watchlist":
                    pref = get_subscriber_pref(conn, chat_id)
                    kb = {"inline_keyboard": [[{"text": "✅ Sirf Watchlist Alerts", "callback_data": "pref:wl_only_yes"}, {"text": "🌐 All Market Alerts", "callback_data": "pref:wl_only_no"}]]}
                    send_telegram_text(chat_id, f"⭐ <b>Aapki Watchlist:</b>\n{format_watchlist_display(pref['watchlist'])}\n\nNaya stock add karne ke liye likhein: <i>\"hdfc ko watchlist me add karo\"</i>", reply_markup=kb)
            except Exception as exc:
                logger.exception("Callback %s failed: %s", cb_data, exc)
                try:
                    send_telegram_text(chat_id, "⚠️ Server par abhi heavy load hai — kripya 5 second baad dobara tap karein.")
                except Exception:
                    pass
            continue

        msg = upd.get("message") or upd.get("edited_message")
        if not msg:
            continue
        chat = msg.get("chat", {})
        chat_id = str(chat.get("id", "")).strip()
        if not chat_id:
            continue

        raw_text = (msg.get("text") or "").strip()
        text = raw_text.lower()
        username = chat.get("username") or ""
        first_name = chat.get("first_name") or "User"

        if text.startswith("/stop") or text.startswith("/unsubscribe"):
            remove_subscriber(conn, chat_id)
            send_telegram_text(chat_id, "❌ <b>Unsubscribed!</b> Dobara shuru karne ke liye /start bhejein.")
        elif text.startswith("/start") or text.startswith("/subscribe") or text.startswith("/menu"):
            if not is_blocked_user(conn, chat_id):
                add_subscriber(conn, chat_id, username, first_name)
                send_main_dashboard(conn, chat_id)
        elif text.startswith("/settings") or text.startswith("/prefs"):
            if not is_blocked_user(conn, chat_id):
                add_subscriber(conn, chat_id, username, first_name)
                send_settings_menu(conn, chat_id)
        elif text in ("/digest", "/news"):
            if not is_blocked_user(conn, chat_id):
                add_subscriber(conn, chat_id, username, first_name)
                send_digest_summary_card(conn, chat_id=chat_id)
        elif text in ("/alert", "/alerts"):
            if not is_blocked_user(conn, chat_id):
                add_subscriber(conn, chat_id, username, first_name)
                handle_pref_command(conn, chat_id, "mode_default65")
                send_main_dashboard(conn, chat_id)
        elif text == "/market":
            send_live_market_snapshot(chat_id)
        elif text == "/events":
            send_upcoming_events_list(conn, chat_id)
        elif text == "/portfolio":
            send_user_portfolio(conn, chat_id)
        elif text == "/paper":
            send_paper_portfolio(conn, chat_id)
        elif text == "/accuracy":
            send_public_accuracy_scorecard(conn, chat_id)
        elif text == "/refer":
            send_telegram_text(chat_id, f"🎁 <b>Apna Referral Link Share Karein:</b>\n<code>https://t.me/DeepXstocknews_bot?start=ref_{chat_id}</code>\n\nDosto ko invite karein aur unhe bhi real-time institutional alerts dilwayein!")
        elif text == "/stats" and chat_id in ADMIN_CHAT_IDS:
            send_admin_stats(conn, chat_id)
        elif text == "/users" and chat_id in ADMIN_CHAT_IDS:
            with DB_LOCK:
                rows = conn.execute("SELECT chat_id, username, first_name FROM subscribers").fetchall()
            lines = [f"• <b>{html.escape(r[2] or 'User')}</b> (@{html.escape(r[1] or 'no_username')}) — <code>{r[0]}</code>" + (" 👑" if r[0] in ADMIN_CHAT_IDS else "") for r in rows]
            send_telegram_text(chat_id, f"👥 <b>Active Subscribers ({len(rows)}):</b>\n\n" + ("\n".join(lines) if lines else "Koi nahi.") + "\n\nHatane ke liye: <code>/remove CHAT_ID</code>")
        elif (text.startswith("/remove ") or text.startswith("/kick ")) and chat_id in ADMIN_CHAT_IDS:
            removed_id = block_and_remove_user(conn, raw_text.split(None, 1)[1])
            send_telegram_text(chat_id, f"🚫 <b>Removed & Blocked!</b> <code>{html.escape(removed_id)}</code>" if removed_id else "⚠️ User nahi mila.")
        elif text.startswith("/unblock ") and chat_id in ADMIN_CHAT_IDS:
            target = raw_text.split(None, 1)[1].strip()
            with DB_LOCK:
                conn.execute("DELETE FROM blocked_users WHERE chat_id = ?", (target,))
                conn.commit()
            send_telegram_text(chat_id, f"✅ Unblocked <code>{html.escape(target)}</code>")
        elif raw_text:
            if is_blocked_user(conn, chat_id):
                continue
            add_subscriber(conn, chat_id, username, first_name)
            if client is not None:
                process_natural_user_message(client, conn, chat_id, raw_text)
            elif not handle_pref_command(conn, chat_id, raw_text):
                send_filtered_digest(conn, chat_id, raw_text)

    set_state(conn, "last_update_id", str(max_update_id))


# ---------------------------------------------------------------------------
# Feed Fetching, Commodity Shocks, NSE FII/DII & Gemini Batch Engine
# ---------------------------------------------------------------------------

def should_analyze(title: str, summary: str, feed_kind: str) -> bool:
    if not FILTER_ROUTINE_NOISE:
        return True
    combined = f"{title} {summary}".lower()
    if any(kw in combined for kw in ROUTINE_NOISE_KEYWORDS):
        return False
    if feed_kind in ("event", "insider"):
        return True
    if feed_kind == "policy":
        return any(kw in combined for kw in POLICY_RELEVANCE_KEYWORDS)
    return any(kw in combined for kw in HIGH_IMPACT_KEYWORDS)


def format_published_ist(entry: dict) -> str:
    tm = entry.get("published_parsed") or entry.get("updated_parsed")
    if tm:
        try:
            return datetime.fromtimestamp(calendar.timegm(tm), tz=timezone.utc).astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
        except Exception:
            pass
    raw = (entry.get("published") or entry.get("updated") or entry.get("date") or "").strip()
    if raw:
        for parser_fn in (parsedate_to_datetime, lambda s: datetime.fromisoformat(s.replace("Z", "+00:00"))):
            try:
                dt = parser_fn(raw)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return dt.astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
            except Exception:
                continue
        return raw
    return datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST")


def parse_published_epoch(entry: dict) -> int:
    tm = entry.get("published_parsed") or entry.get("updated_parsed")
    if tm:
        try:
            return int(calendar.timegm(tm))
        except Exception:
            pass
    raw = (entry.get("published") or entry.get("updated") or entry.get("date") or "").strip()
    if raw:
        for parser_fn in (parsedate_to_datetime, lambda s: datetime.fromisoformat(s.replace("Z", "+00:00"))):
            try:
                dt = parser_fn(raw)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return int(dt.timestamp())
            except Exception:
                continue
    return int(time.time())


def filter_fresh_24h_entries(entries: list, max_age_sec: int = 86400) -> list:
    """Strictly keeps ONLY entries published within the last 24 hours (rejects old articles)."""
    now_ep = int(time.time())
    fresh = []
    for e in entries:
        ts = parse_published_epoch(e)
        if 0 <= (now_ep - ts) <= max_age_sec:
            fresh.append(e)
    return fresh


FAST_SESSION = requests.Session()
FAST_SESSION.headers.update(HTTP_HEADERS)


def fetch_feed_entries(feed_cfg: dict[str, str]) -> list[dict[str, str]]:
    try:
        resp = FAST_SESSION.get(feed_cfg["url"], timeout=10)
        resp.raise_for_status()
        parsed = feedparser.parse(resp.content)
        return [
            {
                "source": feed_cfg["name"], "kind": feed_cfg["kind"],
                "title": e.get("title", "").strip(), "summary": e.get("summary", "").strip(),
                "link": e.get("link", feed_cfg["url"]).strip(), "published": format_published_ist(e), "pub_ts": parse_published_epoch(e),
            }
            for e in parsed.entries[:20]
        ]
    except Exception as exc:
        logger.warning("Failed to fetch %s: %s", feed_cfg["name"], exc)
        return []


def check_commodity_shocks(conn: sqlite3.Connection, subs: list[dict]) -> None:
    now = int(time.time())
    eligible = [s for s in subs if not s.get("watchlist_only")]
    if not eligible:
        return
    for item in COMMODITY_WATCH:
        q = fetch_yahoo_quote_details(item["symbol"])
        if not q or abs(q["pct"]) < COMMODITY_SHOCK_PCT:
            continue
        state_key = f"comm_shock_{item['symbol']}"
        last_sent = get_state(conn, state_key)
        if last_sent and (now - int(last_sent)) < 86400:
            continue
        pct = q["pct"]
        dot, verb = ("🔴", "Increase") if pct > 0 else ("🟢", "Drop")
        companies = item["up_companies"] if pct > 0 else item["down_companies"]
        msg = (
            f"{dot} <b>Sector Impact: Raw Material Price {verb} by {pct:+.2f}% ({html.escape(item['name'])})</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"🕒 <b>Time:</b> {datetime.now(IST).strftime('%d %b %Y, %I:%M %p IST')}\n"
            f"💲 <b>Current Price:</b> {q['price']:,.2f} (<b>{pct:+.2f}%</b>)\n"
            f"🏢 <b>Impact on Companies:</b> {html.escape(companies)}\n\n"
            f"📝 <b>AI Summary:</b> {html.escape(item['name'])} me {abs(pct):.2f}% ki achanak move se in companies ke input cost aur operating margins par seedha asar padega."
        )
        if broadcast_to_subscribers(conn, eligible, msg) > 0:
            set_state(conn, state_key, str(now))


def fetch_nse_fii_dii() -> str:
    try:
        session = requests.Session()
        session.headers.update({"User-Agent": HTTP_HEADERS["User-Agent"], "Accept": "application/json, text/plain, */*", "Referer": "https://www.nseindia.com/reports/fii-dii"})
        session.get("https://www.nseindia.com", timeout=10)
        resp = session.get("https://www.nseindia.com/api/fiidiiTradeReact", timeout=10)
        resp.raise_for_status()
        lines = []
        for row in resp.json():
            net_val = row.get("netValue", "0")
            try:
                icon = "🟢 Net Buy" if float(str(net_val).replace(",", "")) >= 0 else "🔴 Net Sell"
            except ValueError:
                icon = "Net"
            lines.append(f"• <b>{html.escape(row.get('category', ''))}</b> ({html.escape(row.get('date', ''))}): {icon} <b>₹{html.escape(str(net_val))} Cr</b> (Buy ₹{row.get('buyValue', '0')} | Sell ₹{row.get('sellValue', '0')})")
        if lines:
            return "\n".join(lines)
    except Exception:
        pass
    return "• FII/DII data NSE server se abhi fetch nahi ho paya (check <a href='https://www.nseindia.com/reports/fii-dii'>NSE FII/DII Page</a>)."


SYSTEM_PROMPT = """
You are an institutional Indian stock market analyst with 8 years of live market desk experience (apply deep multi-cycle forensic rigor).
Analyze each numbered item in the batch and return one result per item_index.

RULES:
1. HEADLINE TITLE: Put exact category + metric in headline_title (e.g., "Promoter Holding + by 1.45%", "Order Win ₹420 Cr", "Q2 Profit +42% YoY", "Governance Red Flag: CFO Exit").
2. SECTOR-WIDE CONSOLIDATION: If news/policy/rule/tariff affects a whole sector or multiple companies, set is_sector_wide=true, market_cap='Macro / Sector', affected_sectors='<Sector Name>', and list top 4-6 impacted Indian companies in impacted_companies.
3. MATERIALITY CHECK: Compare order/contract/penalty size against company scale.
4. GOVERNANCE RED FLAGS (is_red_flag = true, score -75 to -100, category='Governance Red Flag'): Auditor/CFO/Independent Director abrupt exit, Promoter pledge spike/invocation, SEBI ban/penalty, ED/IT raid, NCLT/insolvency, loan default.
5. OPERATOR / MOU TRAP GUARDRAIL: Non-binding MoUs must NEVER exceed +25.
6. PROMOTER / FII-DII DEALS (kind='insider' or stake news, category='Promoter / FII-DII'): Promoter buying / FII-DII stake increase (+45 to +75); heavy promoter selling / lock-in unlock (-40 to -70).
7. SHARP TRIGGERS (category='Rating / USFDA / Index'): MSCI/Nifty/FTSE inclusion/exclusion, ASM/ESM/F&O ban, Credit Rating upgrade/downgrade, USFDA EIR/Form 483/Import Alert, Commercial Production start, Turnaround/Debt-Free.
8. INDIA-ONLY RELEVANCE: If an item is about a foreign company or crypto token with NO Indian listed stock or Indian sector impact, set impact_score=0.

SCORING HORIZON (-100 to +100):
- +75..+100: 1-2 days | +50..+74: within 1 month | +25..+49: 1-2 months | +1..+24: long term
- -1..-24: long term | -25..-49: 1-2 months | -50..-74: within 1 month | -75..-100: 1-2 days
9. ZERO-HALLUCINATION BUY vs SALE RULE: NEVER flip a SALE/DISPOSAL into a BUY/INCREASE! Words like 'disposal', 'sale', 'sold', 'divest', 'reduce', 'offload', 'exit', 'pledge created', 'invocation' ALWAYS mean STAKE DECREASE / BEARISH -> impact_score MUST BE NEGATIVE (-30 to -75) and sentiment='Negative'. If a Reg 29(1)/29(2)/SAST disclosure does NOT explicitly confirm acquisition vs disposal, DO NOT GUESS -> set impact_score=0 and sentiment='Neutral'.
10. INSTITUTIONAL HEDGE-FUND CONVICTION: Think like a disciplined analyst who exploits crowd emotion instead of chasing FOMO. Small routine orders (<2% of market cap) or vague PR statements get low scores (+5 to +20). Reserve 65+ ONLY for genuinely material earnings/order/regulatory/promoter inflection points.
Write summary_hinglish in 1 crisp, analytical Hinglish sentence stating the EXACT financial/fundamental impact.
""".strip()


def analyze_batch(client: genai.Client, batch: list[dict[str, str]]) -> dict[int, NewsAnalysis]:
    enriched_lines = []
    for idx, item in enumerate(batch):
        details = item.get("summary", "")[:500]
        if len(details) < 150 and any(k in item["title"].lower() for k in ("29(", "sast", "insider", "stake", "disposal", "acquisition", "order", "resign")):
            extra_txt = fetch_filing_excerpt(item.get("link", ""))
            if extra_txt:
                details = f"{details} | Filing Context: {extra_txt[:500]}"
        enriched_lines.append(
            f"[ITEM {idx}]\nSource: {item['source']} (kind={item['kind']})\nPublished: {item['published']}\nTitle: {item['title']}\nDetails: {details}\n"
        )
    prompt = "\n".join(enriched_lines)
    for attempt in range(3):
        model_name = GEMINI_MODEL if attempt < 2 else FALLBACK_MODEL
        try:
            resp = client.models.generate_content(
                model=model_name, contents=prompt,
                config=types.GenerateContentConfig(system_instruction=SYSTEM_PROMPT, response_mime_type="application/json", response_schema=BatchAnalysisResponse, temperature=0.2),
            )
            if resp.text:
                return {r.item_index: r for r in BatchAnalysisResponse.model_validate_json(resp.text).results}
        except Exception as exc:
            if any(k in str(exc) for k in ("429", "503", "RESOURCE_EXHAUSTED")):
                time.sleep(20 if "429" in str(exc) else 8)
            else:
                logger.error("Gemini batch failed: %s", exc)
                break
    return {}


def generate_market_estimate(client: genai.Client, quotes_text: str, events_text: str) -> MarketOutlookResponse | None:
    prompt = f"Global, VIX, Yield & Indian Market Snapshot:\n{quotes_text}\n\nToday's Big Indian Events:\n{events_text}\n\nEstimate today's Nifty/market direction and sectors in focus."
    for mname in (GEMINI_MODEL, FALLBACK_MODEL):
        try:
            r = client.models.generate_content(model=mname, contents=prompt, config=types.GenerateContentConfig(response_mime_type="application/json", response_schema=MarketOutlookResponse, temperature=0.3))
            if r.text:
                return MarketOutlookResponse.model_validate_json(r.text)
        except Exception:
            time.sleep(5)
    return None


def format_flash_alert(item: dict[str, str], analysis: NewsAnalysis) -> str:
    score = analysis.impact_score
    horizon = score_to_horizon_label(score)
    dot = "🟢" if score > 0 else ("🔴" if score < 0 else "⚪")
    score_text = f"+{score}/100 (Positive)" if score > 0 else (f"{score}/100 (Negative)" if score < 0 else "0/100 (Neutral)")

    if analysis.is_sector_wide or analysis.market_cap == "Macro / Sector":
        companies_list = analysis.impacted_companies if analysis.impacted_companies not in ("", "N/A") else analysis.company_name
        return (
            f"{dot} <b>Sector Impact: {html.escape(analysis.affected_sectors)} — {html.escape(analysis.headline_title)}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"🕒 <b>News Time:</b> {html.escape(item['published'])}\n"
            f"🏢 <b>Impact on Companies:</b> {html.escape(companies_list)}\n"
            f"📊 <b>Score:</b> {score_text}\n"
            f"⏱ <b>Timeframe:</b> {html.escape(horizon)}\n\n"
            f"📝 <b>AI Summary:</b> {html.escape(analysis.summary_hinglish)}\n\n"
            f"🔗 <a href=\"{html.escape(item['link'])}\">Source: {html.escape(item['source'])}</a>"
        )

    extra = f"\n🗓 <b>Event Date:</b> {html.escape(analysis.event_date)}" if analysis.is_upcoming_event else ""
    if analysis.is_sme_or_circuit_risk:
        extra += "\n⚠️ <b>Warning:</b> High Volatility / Circuit Liquidity Risk"
    if analysis.ticker_or_code and analysis.ticker_or_code not in ("N/A", "SECTOR", "MACRO"):
        ql = fetch_yahoo_quote_details(f"{analysis.ticker_or_code}.NS") or fetch_yahoo_quote_details(f"{analysis.ticker_or_code}.BO")
        if ql:
            extra += f"\n💰 <b>Live Price:</b> ₹{ql['price']:,.2f} (<b>{ql['pct']:+.2f}%</b>)"
        fl = fetch_stock_fundamentals(analysis.ticker_or_code)
        ob = compute_order_mcap_badge(f"{item.get('title', '')} {analysis.summary_hinglish}", fl)
        if ob:
            extra += f"\n{ob}"

    return (
        f"{dot} <b>{html.escape(analysis.headline_title)}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🏢 <b>{html.escape(analysis.company_name)}</b> ({html.escape(analysis.ticker_or_code)} • {html.escape(analysis.market_cap)})\n"
        f"🕒 <b>News Time:</b> {html.escape(item['published'])}\n"
        f"📊 <b>Score:</b> {score_text}\n"
        f"⏱ <b>Timeframe:</b> {html.escape(horizon)}\n"
        f"🏷 <b>Category:</b> {html.escape(analysis.category)}{extra}\n\n"
        f"📝 <b>Summary:</b> {html.escape(analysis.summary_hinglish)}\n\n"
        f"🔗 <a href=\"{html.escape(item['link'])}\">Source: {html.escape(item['source'])}</a>"
    )


def matches_watchlist(watchlist_str: str, analysis: NewsAnalysis) -> bool:
    entries = parse_watchlist_entries(watchlist_str)
    if not entries:
        return True
    haystack = f"{analysis.company_name} {analysis.ticker_or_code} {analysis.impacted_companies}".lower()
    for name, sym in entries:
        if sym and sym.lower() in haystack:
            return True
        cleaned = re.sub(r"\b(ltd|limited|india|private|pvt|solutions|fintech|technologies|technology|industries|ind|services|enterprises|corp|corporation|holdings|group|global)\b", "", name.lower())
        words = [w for w in re.findall(r"[a-z0-9]+", cleaned) if len(w) >= 3]
        if not words:
            continue
        if " ".join(words) in haystack or (len(words) >= 2 and f"{words[0]} {words[1]}" in haystack):
            return True
        if words[0] not in COMMON_GROUP_PREFIXES and len(words[0]) >= 4 and words[0] in haystack:
            return True
    return False


def should_send_instant_to_user(sub: dict, analysis: NewsAnalysis) -> bool:
    if sub.get("only_top_picks"):
        return False
    abs_score = abs(analysis.impact_score)
    if abs_score < DIGEST_MIN_ABS_SCORE and not analysis.is_red_flag:
        return False
    if sub.get("watchlist_only") and sub.get("watchlist"):
        return matches_watchlist(sub["watchlist"], analysis)
    cap_pref = sub["instant_cap"]
    if cap_pref != "all":
        if cap_pref == "large" and analysis.market_cap != "Large Cap":
            return False
        if cap_pref == "mid" and analysis.market_cap != "Mid Cap":
            return False
        if cap_pref == "small" and "Small" not in analysis.market_cap and "Micro" not in analysis.market_cap:
            return False
    if sub.get("watchlist") and matches_watchlist(sub["watchlist"], analysis):
        return True
    if sub["instant_mode"] == "all":
        return abs_score >= DIGEST_MIN_ABS_SCORE or analysis.is_red_flag
    min_score = sub["min_instant_score"]
    return (
        abs_score >= min_score
        or (analysis.is_red_flag and abs_score >= 50)
        or (analysis.is_upcoming_event and abs_score >= 50)
        or (analysis.is_sector_wide and abs_score >= min(55, min_score))
        or (analysis.category == "Promoter / FII-DII" and abs_score >= min(55, min_score))
    )


def maybe_send_scheduled_briefings(client: genai.Client, conn: sqlite3.Connection, subs: list[dict]) -> None:
    if not subs:
        return
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    hhmm = now_ist.hour * 100 + now_ist.minute

    if 825 <= hhmm <= 845 and get_state(conn, "last_premarket_date") != today_str:
        quotes_lines = []
        for label, sym in GLOBAL_TICKERS:
            q = fetch_yahoo_quote_details(sym)
            if q:
                quotes_lines.append(f"{'🟢' if q['pct'] >= 0 else '🔴'} <b>{label}:</b> {q['price']:,.2f} ({q['pct']:+.2f}%)")
        quotes_text = "\n".join(quotes_lines) if quotes_lines else "Global quotes unavailable."
        with DB_LOCK:
            ev_rows = conn.execute("SELECT company_name, event_type, event_date, score FROM upcoming_events ORDER BY created_at DESC LIMIT 8").fetchall()
        events_text = "\n".join(f"• <b>{html.escape(r[0])}</b> — {html.escape(r[1])} ({html.escape(r[2])}) [{r[3]:+d}]" for r in ev_rows) if ev_rows else "• Aaj koi major queued event nahi hai."
        outlook = generate_market_estimate(client, quotes_text, events_text)
        outlook_block = f"\n🧭 <b>Today's Market Estimate ({html.escape(outlook.market_bias)}):</b>\n{html.escape(outlook.nifty_estimate_hinglish)}\n🎯 <b>Sectors in Focus:</b> {html.escape(outlook.sectors_in_focus)}\n" if outlook else ""
        broadcast_to_subscribers(conn, subs, f"🌅 <b>PRE-MARKET OUTLOOK ({now_ist.strftime('%d %b %Y')})</b>\n━━━━━━━━━━━━━━━━━━\n🌍 <b>Global & VIX Cues:</b>\n{quotes_text}\n{outlook_block}\n📅 <b>Key Scheduled Events:</b>\n{events_text}")
        set_state(conn, "last_premarket_date", today_str)

    if 1625 <= hhmm <= 1645 and get_state(conn, "last_postmarket_date") != today_str:
        india_lines = []
        for label, sym in GLOBAL_TICKERS:
            if label in ("Nifty 50", "Sensex", "India VIX", "Brent Crude ($)", "USD/INR"):
                q = fetch_yahoo_quote_details(sym)
                if q:
                    india_lines.append(f"{'🟢' if q['pct'] >= 0 else '🔴'} <b>{label}:</b> {q['price']:,.2f} ({q['pct']:+.2f}%)")
        broadcast_to_subscribers(conn, subs, f"🌆 <b>POST-MARKET FII/DII WRAP ({now_ist.strftime('%d %b %Y')})</b>\n━━━━━━━━━━━━━━━━━━\n📉 <b>Market Closing:</b>\n{chr(10).join(india_lines)}\n\n🏦 <b>FII / DII Cash Activity:</b>\n{fetch_nse_fii_dii()}")
        set_state(conn, "last_postmarket_date", today_str)

    if 2028 <= hhmm <= 2042 and get_state(conn, "last_nightly_digest_date") != today_str:
        send_digest_summary_card(conn, subs=subs)
        set_state(conn, "last_nightly_digest_date", today_str)

    # 4. 8:50 AM IST Auto Top 12 Picks (Market Open Days) OR Holiday/Weekend Market Fact
    if 848 <= hhmm <= 859 and get_state(conn, "last_850am_picks_date") != today_str:
        if is_market_open_day(now_ist):
            lb_hours = 60 if now_ist.weekday() == 0 else 36
            for s in subs:
                send_top_10_12_picks_to_user(conn, s["chat_id"], lookback_hours=lb_hours, client=client)
        else:
            fact = get_next_market_fact(conn)
            holiday_msg = (
                f"🏖️ <b>Market Off — Happy Holiday! ({now_ist.strftime('%d %b %Y')})</b>\n"
                f"━━━━━━━━━━━━━━━━━━\n"
                f"💡 <b>Aaj ka Stock Market Fact:</b>\n{fact}\n\n"
                f"⏰ <i>Market open hote hi subah 8:50 AM IST par aapko fresh Top 12 Picks mil jayenge!</i>"
            )
            broadcast_to_subscribers(conn, subs, holiday_msg)
        set_state(conn, "last_850am_picks_date", today_str)

    # 5. 4:00 PM IST Today's Morning Picks Performance Report (Market Open Days)
    if 1600 <= hhmm <= 1615 and is_market_open_day(now_ist) and get_state(conn, "last_4pm_report_date") != today_str:
        send_daily_4pm_picks_report(conn, subs=subs)
        set_state(conn, "last_4pm_report_date", today_str)

    # 5b. Friday Weekly Performance Report (4:12 PM IST)
    if now_ist.weekday() == 4 and 1610 <= hhmm <= 1625 and is_market_open_day(now_ist) and get_state(conn, "last_weekly_report_date") != today_str:
        send_weekly_performance_report(conn, subs=subs)
        set_state(conn, "last_weekly_report_date", today_str)

    # 6. Monthly Expiry Performance Prompt (Last Thursday of Month AFTER market close, Yes/No)
    next_week = now_ist + timedelta(days=7)
    if now_ist.weekday() == 3 and next_week.month != now_ist.month and 1615 <= hhmm <= 1645:
        if get_state(conn, "last_monthly_report_month") != now_ist.strftime("%Y-%m"):
            kb_m = {
                "inline_keyboard": [
                    [
                        {"text": "✅ Yes, Monthly Report Dikhao", "callback_data": "picks:monthly_report"},
                        {"text": "❌ No", "callback_data": "picks:monthly_no"},
                    ]
                ]
            }
            broadcast_to_subscribers(
                conn,
                subs,
                f"📅 <b>MONTHLY EXPIRY PERFORMANCE REPORT ({now_ist.strftime('%b %Y')})</b>\n━━━━━━━━━━━━━━━━━━\nIs mahine ke sabhi Top Picks ka Boom / Target Hit & SL Hit summary report dekhna chahte hain?",
                reply_markup=kb_m,
            )
            set_state(conn, "last_monthly_report_month", now_ist.strftime("%Y-%m"))


# ---------------------------------------------------------------------------
# Main Polling Cycle
# ---------------------------------------------------------------------------

def run_cycle(client: genai.Client, conn: sqlite3.Connection) -> None:
    subs = get_all_subscriber_prefs(conn)
    logger.info("Active public subscribers: %d", len(subs))
    if not subs:
        return

    maybe_send_scheduled_briefings(client, conn, subs)
    check_commodity_shocks(conn, subs)
    check_custom_price_alerts(conn)

    # Daily DB auto-cleanup (keeps RAM/storage lean on 256MB hosting)
    today_clean = datetime.now(IST).strftime("%Y-%m-%d")
    if get_state(conn, "last_db_cleanup") != today_clean:
        now_ep = int(time.time())
        with DB_LOCK:
            for q_sql, cut_ts in (
                ("DELETE FROM seen_items WHERE created_at < ?", now_ep - 7 * 86400),
                ("DELETE FROM digest_queue WHERE created_at < ?", now_ep - 10 * 86400),
                ("DELETE FROM sent_event_fingerprints WHERE created_at < ?", now_ep - 7 * 86400),
                ("DELETE FROM upcoming_events WHERE created_at < ?", now_ep - 14 * 86400),
            ):
                try:
                    conn.execute(q_sql, (cut_ts,))
                except Exception:
                    pass
            conn.commit()
        set_state(conn, "last_db_cleanup", today_clean)

    logger.info("Scanning %d official feeds in parallel...", len(FEEDS))
    pending_items: list[tuple[str, dict[str, str]]] = []
    feed_results: list[tuple[str, list[dict[str, str]]]] = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        fut_map = {pool.submit(fetch_feed_entries, fc): fc["name"] for fc in FEEDS}
        for fut in as_completed(fut_map):
            fname = fut_map[fut]
            try:
                feed_results.append((fname, fut.result()))
            except Exception:
                feed_results.append((fname, []))
    for fname, entries in feed_results:
        logger.info("Fetched %d items from %s", len(entries), fname)
        for item in entries:
            if not item["title"]:
                continue
            item_hash = make_item_hash(item["source"], item["title"], item["link"])
            if is_seen(conn, item_hash):
                continue
            age_sec = int(time.time()) - int(item.get("pub_ts") or int(time.time()))
            if age_sec > 86400:
                mark_seen(conn, item_hash, item["source"], item["title"], 0)
                continue
            if not should_analyze(item["title"], item["summary"], item["kind"]):
                mark_seen(conn, item_hash, item["source"], item["title"], 0)
                continue
            pending_items.append((item_hash, item))

    logger.info("High-signal items to analyze: %d", len(pending_items))
    alerts_sent = 0

    for i in range(0, len(pending_items), BATCH_SIZE):
        chunk = pending_items[i : i + BATCH_SIZE]
        results = analyze_batch(client, [pair[1] for pair in chunk])

        for idx, (item_hash, item) in enumerate(chunk):
            analysis = results.get(idx)
            if analysis is None:
                continue
            mark_seen(conn, item_hash, item["source"], item["title"], analysis.impact_score)

            if analysis.is_upcoming_event and abs(analysis.impact_score) >= 35:
                ev_key = hashlib.sha256(f"{analysis.company_name}|{analysis.event_type}|{analysis.event_date}".encode()).hexdigest()
                with DB_LOCK:
                    conn.execute(
                        "INSERT OR REPLACE INTO upcoming_events (event_key, company_name, event_type, event_date, score, summary_hinglish, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (ev_key, analysis.company_name, analysis.event_type, analysis.event_date, analysis.impact_score, analysis.summary_hinglish, int(time.time())),
                    )
                    conn.commit()

            if abs(analysis.impact_score) >= DIGEST_MIN_ABS_SCORE:
                with DB_LOCK:
                    conn.execute(
                        "INSERT INTO digest_queue (company_name, ticker, market_cap, category, score, event_type, summary_hinglish, link, headline_title, published_ist, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (analysis.company_name, analysis.ticker_or_code, analysis.market_cap, analysis.category, analysis.impact_score, analysis.event_type, analysis.summary_hinglish, item["link"], analysis.headline_title, item["published"], int(time.time())),
                    )
                    conn.commit()

            age_sec = int(time.time()) - int(item.get("pub_ts") or int(time.time()))
            if age_sec > INSTANT_MAX_AGE_SECONDS:
                continue

            if analysis.is_sector_wide or analysis.market_cap == "Macro / Sector":
                cd_key = f"sector:{analysis.affected_sectors}"
                if is_in_cooldown(conn, cd_key, hours=SECTOR_COOLDOWN_HOURS):
                    continue
                ev_stock_key = cd_key
            else:
                ev_stock_key = normalize_stock_key(analysis.company_name, analysis.ticker_or_code)
                cd_key = ""
                if is_duplicate_stock_event(conn, ev_stock_key, analysis.category, analysis.headline_title):
                    continue

            matching_subs = [s for s in subs if should_send_instant_to_user(s, analysis)]
            if matching_subs:
                sent = broadcast_to_subscribers(conn, matching_subs, format_flash_alert(item, analysis))
                if sent > 0:
                    alerts_sent += sent
                    if cd_key:
                        update_cooldown(conn, cd_key)
                    record_sent_stock_event(conn, ev_stock_key, analysis.category, analysis.headline_title)
                    time.sleep(1.2)

        if i + BATCH_SIZE < len(pending_items):
            time.sleep(5)

    logger.info("Cycle complete. Flash alerts sent: %d", alerts_sent)



def run_fast_exchange_radar(client: genai.Client, conn: sqlite3.Connection) -> None:
    """Ultra-fast 15-second NSE & BSE official filing radar — delivers breaking exchange filings in ~2-3 seconds."""
    subs = get_all_subscriber_prefs(conn)
    if not subs:
        return
    exchange_feeds = [fc for fc in FEEDS if fc["name"].startswith(("NSE ", "BSE "))]
    direct_bse = fetch_bse_direct_json_announcements()
    pending: list[tuple[str, dict[str, str]]] = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(fetch_feed_entries, fc) for fc in exchange_feeds]
        all_ex_lists = [direct_bse]
        for fut in as_completed(futs):
            try:
                all_ex_lists.append(fut.result())
            except Exception:
                pass
        for entries in all_ex_lists:
            for item in entries:
                if not item.get("title"):
                    continue
                item_hash = make_item_hash(item["source"], item["title"], item["link"])
                if is_seen(conn, item_hash):
                    continue
                age_sec = int(time.time()) - int(item.get("pub_ts") or int(time.time()))
                if age_sec > INSTANT_MAX_AGE_SECONDS:
                    continue
                if not should_analyze(item["title"], item["summary"], item["kind"]):
                    mark_seen(conn, item_hash, item["source"], item["title"], 0)
                    continue
                pending.append((item_hash, item))

    if not pending:
        return
    logger.info("⚡ FAST EXCHANGE RADAR: %d fresh NSE/BSE filings detected!", len(pending))
    results = analyze_batch(client, [pair[1] for pair in pending[:8]])
    for idx, (item_hash, item) in enumerate(pending[:8]):
        analysis = results.get(idx)
        if analysis is None:
            continue
        mark_seen(conn, item_hash, item["source"], item["title"], analysis.impact_score)
        if abs(analysis.impact_score) >= DIGEST_MIN_ABS_SCORE:
            with DB_LOCK:
                conn.execute(
                    "INSERT INTO digest_queue (company_name, ticker, market_cap, category, score, event_type, summary_hinglish, link, headline_title, published_ist, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (analysis.company_name, analysis.ticker_or_code, analysis.market_cap, analysis.category, analysis.impact_score, analysis.event_type, analysis.summary_hinglish, item["link"], analysis.headline_title, item["published"], int(time.time())),
                )
                conn.commit()
        ev_stock_key = normalize_stock_key(analysis.company_name, analysis.ticker_or_code)
        if is_duplicate_stock_event(conn, ev_stock_key, analysis.category, analysis.headline_title):
            continue
        matching_subs = [s for s in subs if should_send_instant_to_user(s, analysis)]
        if matching_subs:
            sent = broadcast_to_subscribers(conn, matching_subs, format_flash_alert(item, analysis))
            if sent > 0:
                record_sent_stock_event(conn, ev_stock_key, analysis.category, analysis.headline_title)
                logger.info("⚡ FAST ALERT SENT in record time: %s (%+d)", analysis.company_name, analysis.impact_score)


def main() -> None:
    parser = argparse.ArgumentParser(description="DeepX Institutional Stock Market Bot")
    parser.add_argument("--once", action="store_true", help="Run once and exit.")
    args = parser.parse_args()

    missing = [n for n, v in (("GEMINI_API_KEY", GEMINI_API_KEY), ("TELEGRAM_BOT_TOKEN", TELEGRAM_BOT_TOKEN)) if not v]
    if missing:
        raise SystemExit(f"Missing required environment variables: {', '.join(missing)}")

    client = genai.Client(api_key=GEMINI_API_KEY)
    conn = init_db(DB_PATH)
    register_bot_commands()

    if args.once:
        sync_telegram_subscribers(conn, client)
        run_cycle(client, conn)
        return

    def telegram_listener_loop() -> None:
        logger.info("Instant Telegram listener started (1.5s polling).")
        while True:
            try:
                sync_telegram_subscribers(conn, client)
            except Exception as exc:
                logger.warning("Listener error: %s", exc)
            time.sleep(1.5)

    threading.Thread(target=telegram_listener_loop, daemon=True).start()

    def fast_exchange_radar_loop() -> None:
        logger.info("⚡ Ultra-Fast NSE/BSE Exchange Radar started (%ds polling).", FAST_EXCHANGE_POLL_SECONDS)
        while True:
            time.sleep(FAST_EXCHANGE_POLL_SECONDS)
            try:
                run_fast_exchange_radar(client, conn)
            except Exception as exc:
                logger.warning("Fast exchange radar error: %s", exc)

    threading.Thread(target=fast_exchange_radar_loop, daemon=True).start()
    logger.info("DeepX Stock Bot started in 24/7 instant mode.")
    while True:
        try:
            run_cycle(client, conn)
        except Exception as exc:
            logger.exception("Unexpected error in polling cycle: %s", exc)
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
