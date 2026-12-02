"""
Indian Stock Market Institutional-Grade Public News, Watchlist & Research Bot
=============================================================================
World-class 24/7 Telegram Stock Market Tracker covering NSE, BSE, Govt/RBI
Policy, Raw Material Margin Shocks, Promoter/FII-DII Deals & Live Quotes.

Key Capabilities:
1. All NSE & BSE Companies + 17 Live Feeds (Exchange, PIB, RBI, Moneycontrol,
   Zee Business, CNBC-TV18, CNBC Awaaz, Business Standard, ET, Livemint, Global).
2. Exact IST Date & Time on every alert & digest + Strict Zero-Duplicate Guarantee.
3. Smart Watchlist with Official Name Resolution + Ha/Na Confirmation:
   - e.g. "tmpv ko watchlist me add karo" -> resolves to Tata Motors Passenger
     Vehicles Ltd (TMPV), appends to watchlist, asks Ha/Na whether to stop
     other all-market updates.
4. Full Conversational AI Chatbot:
   - Customizes settings from natural text (e.g. "digest nahi chahiye sirf large cap chahiye").
   - Answers stock news & buy/sell-view queries based strictly on latest news
     with mandatory SEBI/risk disclaimer.
   - Ignores unrelated personal/non-stock chat.
5. On-Demand Institutional Buttons (/start /settings):
   - Live Stock Price & 52W High/Low check, Live Market & VIX snapshot,
     Upcoming Big Events calendar, Today's Digest Card, and 1-Tap Confirmable Reset.
6. Exact IST Scheduled Briefings:
   - 8:30 AM Pre-Market Outlook | 4:30 PM FII/DII Wrap | 8:30 PM Digest Summary Card.

Requirements:
    pip install google-genai feedparser requests pydantic
"""

from __future__ import annotations

import argparse
import calendar
import hashlib
import html
import logging
import os
import re
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Literal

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
DIGEST_MIN_ABS_SCORE = int(os.getenv("DIGEST_MIN_ABS_SCORE", "25"))
COMMODITY_SHOCK_PCT = float(os.getenv("COMMODITY_SHOCK_PCT", "3.0"))
FILTER_ROUTINE_NOISE = os.getenv("FILTER_ROUTINE_NOISE", "true").lower() == "true"
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "8"))
COMPANY_COOLDOWN_HOURS = int(os.getenv("COMPANY_COOLDOWN_HOURS", "48"))
SECTOR_COOLDOWN_HOURS = int(os.getenv("SECTOR_COOLDOWN_HOURS", "6"))
DB_PATH = os.getenv("BOT_DB_PATH", "seen_news.db")

IST = timezone(timedelta(hours=5, minutes=30))

# 17 Official Exchange, Govt, RBI & 403-Free Live Business Media Feeds
FEEDS: list[dict[str, str]] = [
    {
        "name": "NSE Announcements",
        "url": "https://nsearchives.nseindia.com/content/RSS/Online_announcements.xml",
        "kind": "news",
    },
    {
        "name": "NSE Financial Results",
        "url": "https://nsearchives.nseindia.com/content/RSS/Financial_Results.xml",
        "kind": "news",
    },
    {
        "name": "BSE Corporate Announcements",
        "url": "https://www.bseindia.com/data/xml/announcements.xml",
        "kind": "news",
    },
    {
        "name": "BSE Corporate Actions",
        "url": "https://www.bseindia.com/data/XML/CorpActionFeed.aspx",
        "kind": "event",
    },
    {
        "name": "BSE Financial Results",
        "url": "https://www.bseindia.com/Data/XML/FinancialResultsFeed.aspx",
        "kind": "news",
    },
    {
        "name": "BSE Upcoming Board Meetings",
        "url": "https://beta.bseindia.com/Data/XML/BoardMeetingsFeed.xml",
        "kind": "event",
    },
    {
        "name": "BSE Insider & Promoter Deals",
        "url": "https://www.bseindia.com/data/XML/InsiderTradingFeed.aspx",
        "kind": "insider",
    },
    {
        "name": "Govt of India (PIB) Policy",
        "url": "https://pib.gov.in/RssMain.aspx?ModId=6&Lang=1&Regid=1",
        "kind": "policy",
    },
    {
        "name": "RBI Press Releases",
        "url": "https://rbi.org.in/pressreleases_rss.xml",
        "kind": "policy",
    },
    {
        "name": "Moneycontrol Stocks (Live)",
        "url": "https://news.google.com/rss/search?q=site:moneycontrol.com+stocks+OR+markets+when:1d&hl=en-IN&gl=IN&ceid=IN:en",
        "kind": "news",
    },
    {
        "name": "Zee Business (Live)",
        "url": "https://news.google.com/rss/search?q=site:zeebiz.com+stock+OR+market+OR+company+when:1d&hl=en-IN&gl=IN&ceid=IN:en",
        "kind": "news",
    },
    {
        "name": "CNBC-TV18 Markets (Live)",
        "url": "https://news.google.com/rss/search?q=site:cnbctv18.com+market+OR+stock+when:1d&hl=en-IN&gl=IN&ceid=IN:en",
        "kind": "news",
    },
    {
        "name": "Business Standard Markets",
        "url": "https://www.business-standard.com/rss/markets-106.rss",
        "kind": "news",
    },
    {
        "name": "Economic Times Stocks",
        "url": "https://economictimes.indiatimes.com/markets/stocks/rssfeeds/2146842.cms",
        "kind": "news",
    },
    {
        "name": "Livemint Markets",
        "url": "https://www.livemint.com/rss/markets",
        "kind": "news",
    },
    {
        "name": "Global Markets & Fed",
        "url": "https://news.google.com/rss/search?q=(Fed+OR+tariff+OR+OPEC+OR+crude+OR+USFDA+OR+MSCI)+stock+market+when:1d&hl=en-IN&gl=IN&ceid=IN:en",
        "kind": "policy",
    },
    {
        "name": "CNBC Awaaz / Hindi Market",
        "url": "https://news.google.com/rss/search?q=site:hindi.moneycontrol.com+OR+site:zeebiz.com/hindi+share+market+when:1d&hl=hi&gl=IN&ceid=IN:hi",
        "kind": "news",
    },
]

ROUTINE_NOISE_KEYWORDS = (
    "loss of share certificate",
    "duplicate share certificate",
    "newspaper publication",
    "newspaper advertisement",
    "closure of trading window",
    "trading window",
    "certificate under regulation 74(5)",
    "reconciliation of share capital",
    "statement of investor complaints",
    "corporate governance report",
    "intimation of schedule of analyst",
    "transcript of earnings call",
    "audio recording",
    "postal ballot notice",
    "scrutinizer",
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
    {
        "symbol": "BZ=F",
        "name": "Brent Crude Oil",
        "up_companies": "ONGC, Oil India (Positive) | Asian Paints, Berger, IndiGo, MRF, BPCL, HPCL (Negative)",
        "down_companies": "Asian Paints, Berger, Pidilite, IndiGo, Apollo Tyres, MRF (Positive) | ONGC, Oil India (Negative)",
    },
    {
        "symbol": "HG=F",
        "name": "Copper",
        "up_companies": "Hindalco, Vedanta, Hindustan Copper (Positive) | Polycab, KEI Industries, Havells (Negative)",
        "down_companies": "Polycab, KEI Industries, Havells, Bajaj Electricals (Positive) | Hindalco, Hindustan Copper (Negative)",
    },
    {
        "symbol": "NG=F",
        "name": "Natural Gas",
        "up_companies": "ONGC, GAIL (Positive) | IGL, MGL, Gujarat Gas, Kajaria Ceramics, Chambal Fert (Negative)",
        "down_companies": "IGL, MGL, Gujarat Gas, Kajaria Ceramics, Deepak Fertilisers (Positive)",
    },
    {
        "symbol": "SB=F",
        "name": "Global Sugar",
        "up_companies": "Balrampur Chini, Triveni Engg, Shree Renuka, Praj Ind (Positive)",
        "down_companies": "Varun Beverages, Dabur, Britannia (Positive) | Balrampur Chini, Triveni Engg (Negative)",
    },
    {
        "symbol": "CT=F",
        "name": "Cotton",
        "up_companies": "Page Industries, KPR Mill, Arvind, Vardhman Textiles (Margin Pressure)",
        "down_companies": "Vardhman Textiles, KPR Mill, Page Industries, Trident (Margin Boost)",
    },
]

GLOBAL_TICKERS = [
    ("Nifty 50", "^NSEI"),
    ("Sensex", "^BSESN"),
    ("India VIX", "^INDIAVIX"),
    ("S&P 500 (US)", "^GSPC"),
    ("Nasdaq (US)", "^IXIC"),
    ("Dow Jones (US)", "^DJI"),
    ("Nikkei 225", "^N225"),
    ("US 10Y Yield", "^TNX"),
    ("Dollar Index", "DX-Y.NYB"),
    ("Brent Crude ($)", "BZ=F"),
    ("Gold ($)", "GC=F"),
    ("USD/INR", "INR=X"),
]

HTTP_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/128.0.0.0 Safari/537.36"
    ),
    "Accept": "application/rss+xml, application/xml, text/xml, */*",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("indian_stock_news_bot")
DB_LOCK = threading.Lock()


# ---------------------------------------------------------------------------
# Structured AI Output Schemas
# ---------------------------------------------------------------------------

class NewsAnalysis(BaseModel):
    item_index: int = Field(description="Exact integer index [0, 1, ...] of the input item.")
    headline_title: str = Field(
        description=(
            "Crisp category + exact metric title (4-8 words), e.g., "
            "'Promoter Holding + by 1.45%', 'Order Win ₹420 Cr', "
            "'Q2 Profit +42% YoY', 'Governance Red Flag: CFO Exit'."
        )
    )
    company_name: str = Field(
        description="Official listed Indian company name, or 'Sector Impact: <Sector>' if sector-wide."
    )
    ticker_or_code: str = Field(
        description="NSE symbol or BSE scrip code if identifiable, else 'SECTOR' or 'N/A'."
    )
    market_cap: Literal["Large Cap", "Mid Cap", "Small Cap", "Micro / SME", "Macro / Sector"]
    category: Literal[
        "Promoter / FII-DII",
        "Order / Contract",
        "Results / Turnaround",
        "Govt / Global Policy",
        "Governance Red Flag",
        "Rating / USFDA / Index",
        "Upcoming Event",
        "Corporate Action / Other",
    ]
    impact_score: int = Field(ge=-100, le=100)
    sentiment: Literal["Positive", "Negative", "Neutral"]
    is_red_flag: bool
    is_upcoming_event: bool
    is_sector_wide: bool
    impacted_companies: str = Field(
        description="If is_sector_wide is True, top 4-6 impacted listed Indian companies comma-separated; else 'N/A'."
    )
    affected_sectors: str = Field(
        description="Sector name(s) if sector-wide; else 'Company-specific'."
    )
    is_sme_or_circuit_risk: bool
    event_date: str
    event_type: str
    summary_hinglish: str = Field(
        description="1 crisp Hinglish sentence summarizing what happened and why it matters."
    )


class BatchAnalysisResponse(BaseModel):
    results: list[NewsAnalysis]


class MarketOutlookResponse(BaseModel):
    market_bias: Literal["Bullish", "Cautiously Bullish", "Sideways / Volatile", "Cautiously Bearish", "Bearish"]
    nifty_estimate_hinglish: str
    sectors_in_focus: str


class StockEntry(BaseModel):
    official_name: str = Field(description="Full official Indian listed company name (e.g. 'HDFC Bank Ltd', 'Tata Motors Passenger Vehicles Ltd').")
    symbol: str = Field(description="Official NSE/BSE ticker symbol in uppercase (e.g. 'HDFCBANK', 'TMPV').")


class UserQueryIntent(BaseModel):
    intent_type: Literal[
        "add_watchlist",
        "set_watchlist_only",
        "remove_from_watchlist",
        "show_watchlist",
        "clear_watchlist",
        "update_settings",
        "reset_to_normal",
        "price_lookup",
        "market_prediction",
        "ask_news_query",
        "buy_sell_query",
        "unrelated_chat",
    ] = Field(
        description=(
            "'add_watchlist': user wants to add stock(s) to watchlist (e.g. 'hdfc ko watchlist me add karo', 'tmpv ko watchlist me add karo'). "
            "'set_watchlist_only': user explicitly wants ONLY alerts for specific stock(s) right away (e.g. 'muje hdfc bank ke hi updates bhejna'). "
            "'remove_from_watchlist': user wants to remove a stock from watchlist. "
            "'clear_watchlist': user wants to delete/clear their watchlist. "
            "'update_settings': user wants to change digest on/off, market cap, or score threshold (e.g. 'digest nahi chahiye sirf large cap chahiye', '55 se up instant'). "
            "'reset_to_normal': user wants to restore default all-market settings ('all stocks', 'normal kar do'). "
            "'price_lookup': user asks current share price of an Indian stock (e.g. 'reliance price', 'hdfcbank cmp'). "
            "'market_prediction': user asks how market/Nifty/Sensex will perform tomorrow or next day or overall market outlook (e.g. 'kal market kaisa rahega', 'tomorrow nifty prediction'). "
            "'ask_news_query': user asks about today's news/deals/events (e.g. 'aaj kis company me promoter holding badhi he'). "
            "'buy_sell_query': user asks buy/sell view or recommendation on a stock based on news. "
            "'unrelated_chat': non-stock personal or casual chat."
        )
    )
    stocks: list[StockEntry] = Field(
        description="Resolved Indian stock(s) with official_name and NSE/BSE symbol when applicable."
    )
    set_digest_enabled: int = Field(
        description="For update_settings: 1 to enable digest, 0 to disable digest ('digest nahi chahiye'), -1 if unchanged."
    )
    set_cap_filter: Literal["unchanged", "all", "large", "mid", "small"]
    set_min_score: int = Field(
        description="For update_settings: integer 1..100 if user specified a score, else -1."
    )
    set_instant_mode: Literal["unchanged", "smart", "all"]
    matching_row_ids: list[int] = Field(
        description="For ask_news_query or buy_sell_query: matching integer IDs from NEWS_LIST."
    )
    answer_hinglish: str = Field(
        description="Helpful concise Hinglish reply for buy_sell_query or ask_news_query header."
    )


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
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS seen_items (
            item_hash TEXT PRIMARY KEY,
            source TEXT,
            title TEXT,
            score INTEGER,
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS company_cooldown (
            company_key TEXT PRIMARY KEY,
            last_alert_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS digest_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            company_name TEXT,
            ticker TEXT,
            market_cap TEXT,
            category TEXT,
            score INTEGER,
            event_type TEXT,
            summary_hinglish TEXT,
            link TEXT,
            headline_title TEXT,
            published_ist TEXT,
            created_at INTEGER
        )
        """
    )
    existing_digest_cols = {
        row[1] for row in conn.execute("PRAGMA table_info(digest_queue)").fetchall()
    }
    if "market_cap" not in existing_digest_cols:
        conn.execute("ALTER TABLE digest_queue ADD COLUMN market_cap TEXT DEFAULT 'Mid Cap'")
    if "category" not in existing_digest_cols:
        conn.execute("ALTER TABLE digest_queue ADD COLUMN category TEXT DEFAULT 'Corporate Action / Other'")
    if "headline_title" not in existing_digest_cols:
        conn.execute("ALTER TABLE digest_queue ADD COLUMN headline_title TEXT DEFAULT ''")
    if "published_ist" not in existing_digest_cols:
        conn.execute("ALTER TABLE digest_queue ADD COLUMN published_ist TEXT DEFAULT ''")

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS upcoming_events (
            event_key TEXT PRIMARY KEY,
            company_name TEXT,
            event_type TEXT,
            event_date TEXT,
            score INTEGER,
            summary_hinglish TEXT,
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS subscribers (
            chat_id TEXT PRIMARY KEY,
            username TEXT,
            first_name TEXT,
            subscribed_at INTEGER,
            instant_mode TEXT DEFAULT 'smart',
            min_instant_score INTEGER DEFAULT 65,
            instant_cap TEXT DEFAULT 'all',
            watchlist TEXT DEFAULT '',
            watchlist_only INTEGER DEFAULT 0,
            digest_enabled INTEGER DEFAULT 1
        )
        """
    )
    existing_sub_cols = {
        row[1] for row in conn.execute("PRAGMA table_info(subscribers)").fetchall()
    }
    for col_name, col_def in (
        ("instant_mode", "TEXT DEFAULT 'smart'"),
        ("min_instant_score", "INTEGER DEFAULT 65"),
        ("instant_cap", "TEXT DEFAULT 'all'"),
        ("watchlist", "TEXT DEFAULT ''"),
        ("watchlist_only", "INTEGER DEFAULT 0"),
        ("digest_enabled", "INTEGER DEFAULT 1"),
    ):
        if col_name not in existing_sub_cols:
            conn.execute(f"ALTER TABLE subscribers ADD COLUMN {col_name} {col_def}")

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS blocked_users (
            chat_id TEXT PRIMARY KEY,
            blocked_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bot_state (
            key TEXT PRIMARY KEY,
            value TEXT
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
    conn.commit()
    return conn


def get_state(conn: sqlite3.Connection, key: str) -> str | None:
    with DB_LOCK:
        cur = conn.execute("SELECT value FROM bot_state WHERE key = ?", (key,))
        row = cur.fetchone()
    return row[0] if row else None


def set_state(conn: sqlite3.Connection, key: str, value: str) -> None:
    with DB_LOCK:
        conn.execute(
            "INSERT OR REPLACE INTO bot_state (key, value) VALUES (?, ?)",
            (key, value),
        )
        conn.commit()


def is_blocked_user(conn: sqlite3.Connection, chat_id: str) -> bool:
    with DB_LOCK:
        cur = conn.execute("SELECT 1 FROM blocked_users WHERE chat_id = ?", (chat_id,))
        return cur.fetchone() is not None


def block_and_remove_user(conn: sqlite3.Connection, target: str) -> str | None:
    t = target.strip().lstrip("@").lower()
    with DB_LOCK:
        cur = conn.execute("SELECT chat_id, username, first_name FROM subscribers")
        matched_id = None
        for cid, uname, fname in cur.fetchall():
            if cid == target.strip() or (uname and uname.lower() == t) or (fname and fname.lower() == t):
                matched_id = cid
                break
        if not matched_id and target.strip().lstrip("-").isdigit():
            matched_id = target.strip()
        if not matched_id:
            return None
        conn.execute("DELETE FROM subscribers WHERE chat_id = ?", (matched_id,))
        conn.execute(
            "INSERT OR REPLACE INTO blocked_users (chat_id, blocked_at) VALUES (?, ?)",
            (matched_id, int(time.time())),
        )
        conn.commit()
    return matched_id


def add_subscriber(
    conn: sqlite3.Connection, chat_id: str, username: str, first_name: str
) -> bool:
    if is_blocked_user(conn, chat_id):
        return False
    with DB_LOCK:
        cur = conn.execute(
            "SELECT 1 FROM subscribers WHERE chat_id = ?", (chat_id,)
        )
        is_new = cur.fetchone() is None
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
    conn: sqlite3.Connection,
    chat_id: str,
    instant_mode: str | None = None,
    min_instant_score: int | None = None,
    instant_cap: str | None = None,
    watchlist: str | None = None,
    watchlist_only: int | None = None,
    digest_enabled: int | None = None,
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
        cur = conn.execute(
            "SELECT chat_id, instant_mode, min_instant_score, instant_cap, watchlist, watchlist_only, digest_enabled FROM subscribers"
        )
        rows = cur.fetchall()
    return [
        {
            "chat_id": row[0],
            "instant_mode": row[1] or "smart",
            "min_instant_score": row[2] if row[2] is not None else DEFAULT_FLASH_SCORE,
            "instant_cap": row[3] or "all",
            "watchlist": row[4] or "",
            "watchlist_only": int(row[5] or 0),
            "digest_enabled": int(row[6] if row[6] is not None else 1),
        }
        for row in rows
    ]


def get_subscriber_pref(conn: sqlite3.Connection, chat_id: str) -> dict:
    with DB_LOCK:
        cur = conn.execute(
            "SELECT instant_mode, min_instant_score, instant_cap, watchlist, watchlist_only, digest_enabled FROM subscribers WHERE chat_id = ?",
            (chat_id,),
        )
        row = cur.fetchone()
    if not row:
        return {
            "instant_mode": "smart",
            "min_instant_score": DEFAULT_FLASH_SCORE,
            "instant_cap": "all",
            "watchlist": "",
            "watchlist_only": 0,
            "digest_enabled": 1,
        }
    return {
        "instant_mode": row[0] or "smart",
        "min_instant_score": row[1] if row[1] is not None else DEFAULT_FLASH_SCORE,
        "instant_cap": row[2] or "all",
        "watchlist": row[3] or "",
        "watchlist_only": int(row[4] or 0),
        "digest_enabled": int(row[5] if row[5] is not None else 1),
    }


def make_item_hash(source: str, title: str, link: str) -> str:
    raw = f"{source}|{title.strip()}|{link.strip()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def is_seen(conn: sqlite3.Connection, item_hash: str) -> bool:
    with DB_LOCK:
        cur = conn.execute("SELECT 1 FROM seen_items WHERE item_hash = ?", (item_hash,))
        return cur.fetchone() is not None


def mark_seen(
    conn: sqlite3.Connection, item_hash: str, source: str, title: str, score: int
) -> None:
    with DB_LOCK:
        conn.execute(
            "INSERT OR IGNORE INTO seen_items (item_hash, source, title, score, created_at) VALUES (?, ?, ?, ?, ?)",
            (item_hash, source, title, score, int(time.time())),
        )
        conn.commit()


def normalize_stock_key(company_name: str, ticker: str = "") -> str:
    t = (ticker or "").strip().lower()
    if t and t not in ("n/a", "na", "sector", "macro", "none"):
        return re.sub(r"[^a-z0-9]", "", t)
    name = re.sub(
        r"\b(ltd|limited|india|private|pvt|corp|corporation|industries|ind)\b",
        "",
        (company_name or "").lower(),
    )
    return re.sub(r"[^a-z0-9]", "", name)


def is_in_cooldown(
    conn: sqlite3.Connection, key_name: str, hours: int = COMPANY_COOLDOWN_HOURS
) -> bool:
    key = key_name.strip().lower()
    if not key or key in ("n/a", "sector", "macro"):
        return False
    with DB_LOCK:
        cur = conn.execute(
            "SELECT last_alert_at FROM company_cooldown WHERE company_key = ?",
            (key,),
        )
        row = cur.fetchone()
    if not row:
        return False
    return (int(time.time()) - row[0]) < (hours * 3600)


def update_cooldown(conn: sqlite3.Connection, key_name: str) -> None:
    key = key_name.strip().lower()
    if not key or key in ("n/a", "sector", "macro"):
        return
    with DB_LOCK:
        conn.execute(
            "INSERT OR REPLACE INTO company_cooldown (company_key, last_alert_at) VALUES (?, ?)",
            (key, int(time.time())),
        )
        conn.commit()


# ---------------------------------------------------------------------------
# Telegram Messaging & Rich Interactive Dashboard
# ---------------------------------------------------------------------------

def send_telegram_text(
    chat_id: str, text: str, reply_markup: dict | None = None
) -> int:
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload: dict = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    resp = requests.post(url, json=payload, timeout=15)
    return resp.status_code


def answer_callback_query(callback_id: str) -> None:
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/answerCallbackQuery"
    try:
        requests.post(url, json={"callback_query_id": callback_id}, timeout=10)
    except Exception:
        pass


def broadcast_to_subscribers(
    conn: sqlite3.Connection,
    subs: list[dict],
    message: str,
    reply_markup: dict | None = None,
) -> int:
    sent_count = 0
    for sub in subs:
        chat_id = sub["chat_id"]
        try:
            status = send_telegram_text(chat_id, message, reply_markup=reply_markup)
            if status == 200:
                sent_count += 1
            elif status == 403:
                remove_subscriber(conn, chat_id)
                logger.info("Removed blocked subscriber %s", chat_id)
        except Exception as exc:
            logger.error("Telegram send failed for chat_id %s: %s", chat_id, exc)
    return sent_count


def parse_watchlist_entries(wl_str: str) -> list[tuple[str, str]]:
    """Parses stored watchlist 'Official Name (SYMBOL); ...' into [(name, symbol), ...]."""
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
    return "\n".join(
        f"• <b>{html.escape(name)}</b> (<code>{html.escape(sym)}</code>)"
        for name, sym in entries
    )


def send_main_dashboard(conn: sqlite3.Connection, chat_id: str) -> None:
    pref = get_subscriber_pref(conn, chat_id)
    cap_label = {
        "all": "All Caps",
        "large": "Only Large Cap",
        "mid": "Only Mid Cap",
        "small": "Only Small Cap",
    }.get(pref["instant_cap"], pref["instant_cap"])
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
        f"• <i>\"Reliance ki aaj ki news do\"</i> ya <i>\"TCS price?\"</i>\n"
        f"• <i>\"HDFC ko watchlist me add karo\"</i>\n"
        f"• <i>\"aaj kis company me promoter holding badhi he\"</i>"
    )
    keyboard = {
        "inline_keyboard": [
            [
                {"text": "🔔 All Alert On (Stock with 65+ impact and watchlist)", "callback_data": "pref:mode_default65"},
            ],
            [
                {"text": "🔍 Search Live Stock News", "callback_data": "menu:stock_search"},
            ],
            [
                {"text": f"⭐ My Watchlist ({wl_count})", "callback_data": "menu:watchlist"},
                {"text": "📰 Market Newspaper", "callback_data": "menu:digest_card"},
            ],
            [
                {"text": "📅 Big Events", "callback_data": "menu:events"},
                {"text": "📊 Score Guide (65+)", "callback_data": "menu:score_guide"},
            ],
            [
                {"text": "📈 Live Market", "callback_data": "menu:market"},
                {"text": "⚙️ Settings / Reset", "callback_data": "menu:settings"},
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
                {"text": "🔄 Reset Default", "callback_data": "pref:reset_ask"},
            ],
        ]
    }
    send_telegram_text(chat_id, msg, reply_markup=keyboard)


def send_digest_summary_card(conn: sqlite3.Connection, chat_id: str | None = None, subs: list[dict] | None = None) -> None:
    """Sends the compact 8:30 PM Digest Summary Card with tap buttons (never dumps 7 msgs unasked)."""
    cutoff = int(time.time()) - (24 * 3600)
    with DB_LOCK:
        rows = conn.execute(
            "SELECT market_cap, category, score, company_name, ticker FROM digest_queue WHERE created_at >= ?",
            (cutoff,),
        ).fetchall()

    # Deduplicate count by normalized stock key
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
            send_telegram_text(chat_id, "🌙 Aaj ke liye abhi koi queued newspaper update nahi hai.")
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
            [
                {"text": f"✅ Yes, Poora Newspaper Bhejo ({total})", "callback_data": "digest:all"},
            ],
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


# ---------------------------------------------------------------------------
# Digest Query & Live Market / Events Tools
# ---------------------------------------------------------------------------

def query_digest_rows(conn: sqlite3.Connection, query_text: str) -> tuple[str, list[tuple]]:
    q = query_text.lower()
    cutoff = int(time.time()) - (36 * 3600)
    with DB_LOCK:
        rows = conn.execute(
            """
            SELECT company_name, ticker, market_cap, category, score, event_type, summary_hinglish, link, headline_title, published_ist, created_at
            FROM digest_queue
            WHERE created_at >= ?
            ORDER BY ABS(score) DESC
            """,
            (cutoff,),
        ).fetchall()

    min_abs = 0
    nums = re.findall(r"\b(\d{1,3})\b", q)
    if nums:
        cand = int(nums[0])
        if 1 <= cand <= 100:
            min_abs = cand

    cap_filter = None
    if "mid" in q:
        cap_filter = "Mid Cap"
    elif "large" in q:
        cap_filter = "Large Cap"
    elif "small" in q or "micro" in q or "sme" in q:
        cap_filter = "Small"

    cat_filter = None
    if "promoter" in q or "holding" in q or "fii" in q or "dii" in q or "insider" in q:
        cat_filter = "Promoter / FII-DII"
    elif "order" in q or "contract" in q:
        cat_filter = "Order / Contract"
    elif "policy" in q or "gov" in q or "rbi" in q or "rule" in q:
        cat_filter = "Govt / Global Policy"
    elif "result" in q or "turnaround" in q:
        cat_filter = "Results / Turnaround"
    elif "red" in q or "negative" in q or "gir" in q:
        cat_filter = "NEGATIVE_ONLY"
    elif "positive" in q or "tezi" in q or "gain" in q:
        cat_filter = "POSITIVE_ONLY"

    filtered = []
    for row in rows:
        _name, _ticker, mcap, cat, score, _etype, _summ, _link, _ht, _pub, _cts = row
        if abs(score) < min_abs:
            continue
        if cap_filter:
            if cap_filter == "Small":
                if "Small" not in mcap and "Micro" not in mcap:
                    continue
            elif mcap != cap_filter:
                continue
        if cat_filter == "NEGATIVE_ONLY" and score >= 0:
            continue
        elif cat_filter == "POSITIVE_ONLY" and score <= 0:
            continue
        elif cat_filter and cat_filter not in ("NEGATIVE_ONLY", "POSITIVE_ONLY"):
            if cat != cat_filter:
                continue
        filtered.append(row)

    title_parts = []
    if min_abs:
        title_parts.append(f"Score ≥ {min_abs}")
    if cap_filter:
        title_parts.append(cap_filter)
    if cat_filter:
        title_parts.append(cat_filter)
    label = " | ".join(title_parts) if title_parts else "All Queued Updates"

    deduped = []
    seen_keys = set()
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
        send_telegram_text(
            chat_id,
            f"🔍 <b>Filter:</b> {html.escape(label)}\n\nAbhi is filter me koi queued update nahi mila.",
        )
        return

    entries: list[str] = []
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

    chunks: list[str] = []
    current_chunk: list[str] = []
    current_len = 0
    for entry in entries:
        if current_chunk and current_len + len(entry) + 2 > 3700:
            chunks.append("\n\n".join(current_chunk))
            current_chunk = [entry]
            current_len = len(entry)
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


def fetch_yahoo_quote_details(symbol: str) -> dict | None:
    try:
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
        resp = requests.get(
            url,
            params={"range": "5d", "interval": "1d"},
            headers={"User-Agent": HTTP_HEADERS["User-Agent"]},
            timeout=10,
        )
        resp.raise_for_status()
        meta = resp.json()["chart"]["result"][0]["meta"]
        price = meta.get("regularMarketPrice")
        prev = meta.get("chartPreviousClose") or meta.get("previousClose")
        if price is None or not prev:
            return None
        pct = (price - prev) / prev * 100.0
        return {
            "price": float(price),
            "pct": float(pct),
            "high52": meta.get("fiftyTwoWeekHigh"),
            "low52": meta.get("fiftyTwoWeekLow"),
        }
    except Exception:
        return None


def send_live_market_snapshot(chat_id: str) -> None:
    lines = []
    for label, sym in GLOBAL_TICKERS:
        q = fetch_yahoo_quote_details(sym)
        if not q:
            continue
        dot = "🟢" if q["pct"] >= 0 else "🔴"
        lines.append(f"{dot} <b>{label}:</b> {q['price']:,.2f} (<b>{q['pct']:+.2f}%</b>)")
    msg = (
        f"📊 <b>LIVE GLOBAL & INDIA SNAPSHOT</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        + ("\n".join(lines) if lines else "Market data abhi unavailable hai.")
    )
    send_telegram_text(chat_id, msg)


def send_upcoming_events_list(conn: sqlite3.Connection, chat_id: str) -> None:
    with DB_LOCK:
        rows = conn.execute(
            "SELECT company_name, event_type, event_date, score, summary_hinglish FROM upcoming_events ORDER BY created_at DESC LIMIT 12"
        ).fetchall()
    if not rows:
        send_telegram_text(chat_id, "📅 Abhi koi upcoming big corporate event queued nahi hai.")
        return
    lines = []
    for cname, etype, edate, score, summ in rows:
        dot = "🟢" if score >= 0 else "🔴"
        lines.append(
            f"{dot} <b>{html.escape(cname)}</b> ({html.escape(edate)})\n"
            f"   🏷 {html.escape(etype)} • Score: <b>{score:+d}</b>\n"
            f"   <i>{html.escape(summ)}</i>"
        )
    send_telegram_text(
        chat_id,
        "📅 <b>UPCOMING BIG CORPORATE EVENTS</b>\n━━━━━━━━━━━━━━━━━━\n\n" + "\n\n".join(lines),
    )


def resolve_indian_stocks_candidates(query: str, limit: int = 3) -> list[tuple[str, str, str]]:
    """Returns up to `limit` unique Indian NSE/BSE stock matches: [(official_name, clean_symbol, yahoo_symbol), ...]."""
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
        # Prefer .NS first, then .BO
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
    except Exception as exc:
        logger.debug("Yahoo stock search failed for '%s': %s", query, exc)
    return results


def resolve_indian_stock_via_yahoo(query: str) -> tuple[str, str, str] | None:
    cands = resolve_indian_stocks_candidates(query, limit=1)
    return cands[0] if cands else None


def fetch_live_stock_news_fallback(stock_query: str) -> list[dict[str, str]]:
    """Fetches latest headlines from Google News RSS + Yahoo Finance using short clean brand name."""
    from urllib.parse import quote_plus
    short_q = re.sub(
        r"\b(ltd|limited|india|private|pvt|services|solutions|technologies|industries|corp|corporation)\b",
        "",
        stock_query,
        flags=re.IGNORECASE,
    ).strip()
    short_q = re.sub(r"\s+", " ", short_q) or stock_query
    items: list[dict[str, str]] = []
    seen_titles: set[str] = set()

    # Source 1: Google News RSS (broad 30d Indian market query so small-caps are never missed)
    for query_str in (f"{short_q} share OR stock", f"{short_q} NSE OR BSE"):
        if len(items) >= 5:
            break
        try:
            url = f"https://news.google.com/rss/search?q={quote_plus(query_str)}&hl=en-IN&gl=IN&ceid=IN:en"
            resp = requests.get(url, headers=HTTP_HEADERS, timeout=12)
            resp.raise_for_status()
            parsed = feedparser.parse(resp.content)
            for entry in parsed.entries[:5]:
                t = entry.get("title", "").strip()
                if not t or t.lower() in seen_titles:
                    continue
                seen_titles.add(t.lower())
                items.append(
                    {
                        "title": t,
                        "summary": entry.get("summary", "").strip(),
                        "link": entry.get("link", url).strip(),
                        "published": format_published_ist(entry),
                        "source": "Google News (Live)",
                        "kind": "news",
                    }
                )
        except Exception:
            pass

    # Source 2: Yahoo Finance news search fallback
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
                pub = (
                    datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
                    if ts
                    else datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST")
                )
                items.append(
                    {
                        "title": t,
                        "summary": t,
                        "link": n.get("link", "https://finance.yahoo.com"),
                        "published": pub,
                        "source": n.get("publisher", "Yahoo Finance"),
                        "kind": "news",
                    }
                )
        except Exception:
            pass

    return items[:5]


def send_stock_price_lookup(chat_id: str, official_name: str, symbol: str) -> None:
    yahoo_sym = None
    q = fetch_yahoo_quote_details(f"{symbol}.NS") or fetch_yahoo_quote_details(f"{symbol}.BO")
    if not q:
        resolved = resolve_indian_stock_via_yahoo(official_name) or resolve_indian_stock_via_yahoo(symbol)
        if resolved:
            official_name, symbol, yahoo_sym = resolved
            q = fetch_yahoo_quote_details(yahoo_sym)
    if not q:
        send_telegram_text(
            chat_id,
            f"⚠️ <b>{html.escape(official_name)} ({html.escape(symbol)})</b> ka live price abhi fetch nahi ho paya.",
        )
        return
    dot = "🟢" if q["pct"] >= 0 else "🔴"
    h52 = f"₹{q['high52']:,.2f}" if q.get("high52") else "N/A"
    l52 = f"₹{q['low52']:,.2f}" if q.get("low52") else "N/A"
    send_telegram_text(
        chat_id,
        f"{dot} <b>{html.escape(official_name)} ({html.escape(symbol)})</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"💰 <b>CMP:</b> ₹{q['price']:,.2f} (<b>{q['pct']:+.2f}%</b>)\n"
        f"📈 <b>52W High:</b> {h52} | 📉 <b>52W Low:</b> {l52}",
    )


# ---------------------------------------------------------------------------
# Preference Callbacks, Watchlist Ha/Na Confirmation & Natural AI Chatbot
# ---------------------------------------------------------------------------

def handle_pref_command(conn: sqlite3.Connection, chat_id: str, text: str) -> bool:
    q = text.lower().strip()

    if q == "reset_ask" or q == "reset":
        keyboard = {
            "inline_keyboard": [
                [
                    {"text": "✅ Haan, Reset Karein", "callback_data": "pref:reset_confirm"},
                    {"text": "❌ Cancel", "callback_data": "pref:reset_cancel"},
                ]
            ]
        }
        send_telegram_text(
            chat_id,
            f"⚠️ <b>Confirm Reset?</b>\n\nKya aap sabhi customizations hata kar <b>Default (Score {DEFAULT_FLASH_SCORE}+ Instant, All Caps, Digest ON)</b> par reset karna chahte hain?",
            reply_markup=keyboard,
        )
        return True

    if q == "reset_confirm":
        update_subscriber_prefs(
            conn, chat_id,
            instant_mode="smart",
            min_instant_score=DEFAULT_FLASH_SCORE,
            instant_cap="all",
            watchlist="",
            watchlist_only=0,
            digest_enabled=1,
        )
        send_telegram_text(
            chat_id,
            f"🔄 <b>Reset Complete!</b> Settings wapas <b>Default (Score {DEFAULT_FLASH_SCORE}+ Instant, All Caps, Digest ON)</b> par set ho gayi hain.",
        )
        return True

    if q == "reset_cancel":
        send_telegram_text(chat_id, "✅ Reset cancel — aapki purani settings waise hi rahengi.")
        return True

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
            kb = {
                "inline_keyboard": [
                    [
                        {"text": "✅ Haan (Sirf Watchlist)", "callback_data": "pref:wl_only_yes"},
                        {"text": "❌ Nahi (Sabhi Rakhein)", "callback_data": "pref:wl_only_no"},
                    ]
                ]
            }
            send_telegram_text(
                chat_id,
                f"⭐ <b>Watchlist Updated!</b>\n━━━━━━━━━━━━━━━━━━\n{format_watchlist_display(new_wl)}\n\n"
                f"❓ Kya aap <b>sirf in watchlist stocks</b> ke hi updates chahte hain (baaki sabhi updates band kar dein)?",
                reply_markup=kb,
            )
        return True

    if q == "wl_only_yes":
        update_subscriber_prefs(conn, chat_id, watchlist_only=1)
        pref = get_subscriber_pref(conn, chat_id)
        send_telegram_text(
            chat_id,
            f"⭐ <b>Watchlist-Only Mode ON!</b>\n"
            f"Ab baaki sabhi updates band kar diye gaye hain — aapko <b>sirf</b> in watchlist stocks ke latest alerts milenge:\n\n"
            f"{format_watchlist_display(pref['watchlist'])}\n\n"
            f"🔄 Wapas all-market alerts ke liye likhein: <code>all stocks</code>",
        )
        return True

    if q == "wl_only_no" or q == "wl_off":
        update_subscriber_prefs(conn, chat_id, watchlist_only=0)
        send_telegram_text(
            chat_id,
            "🌐 <b>All Market Mode Active!</b>\nAapke watchlist stocks save hain aur baaki market updates bhi aapki settings ke hisaab se milte rahenge.",
        )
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

    # Handle plain "ha" / "yes" / "na" / "no" when answering watchlist confirmation
    if q in ("ha", "haan", "yes", "y", "ok", "hn"):
        pref = get_subscriber_pref(conn, chat_id)
        if pref["watchlist"]:
            return handle_pref_command(conn, chat_id, "wl_only_yes")

    if q in ("na", "nahi", "no", "n"):
        pref = get_subscriber_pref(conn, chat_id)
        if pref["watchlist"]:
            return handle_pref_command(conn, chat_id, "wl_only_no")

    return False


def process_natural_user_message(
    client: genai.Client, conn: sqlite3.Connection, chat_id: str, raw_text: str
) -> None:
    if handle_pref_command(conn, chat_id, raw_text):
        return

    cutoff = int(time.time()) - (36 * 3600)
    with DB_LOCK:
        rows = conn.execute(
            """
            SELECT id, company_name, ticker, market_cap, category, score, event_type, summary_hinglish, link, headline_title, published_ist, created_at
            FROM digest_queue
            WHERE created_at >= ?
            ORDER BY created_at DESC
            LIMIT 60
            """,
            (cutoff,),
        ).fetchall()

    news_lines = []
    row_map: dict[int, tuple] = {}
    for r in rows:
        rid, cname, ticker, mcap, cat, score, etype, summ, _link, htitle, _pub, _cts = r
        row_map[rid] = r
        news_lines.append(
            f"ID={rid} | {cname} ({ticker}, {mcap}) | Cat={cat} | Score={score:+d} | Title={htitle or etype} | Summary={summ}"
        )
    news_context = "\n".join(news_lines) if news_lines else "No recent news items stored."

    prompt = (
        f"User Message: {raw_text}\n\n"
        f"NEWS_LIST (Last 36h):\n{news_context}\n\n"
        "Understand the Indian stock market user's message accurately.\n"
        "IMPORTANT RULES:\n"
        "- ANY mention of watchlist, add, remove, delete, stock, share, company name, price, news, alert, digest, settings, buy, sell is STOCK-RELATED — NEVER mark it as 'unrelated_chat'.\n"
        "- If user asks to see their watchlist (e.g. 'watchlist dikhao', 'my watchlist'), set intent_type='show_watchlist'.\n"
        "- If user asks to remove a stock from watchlist (e.g. 'Turtlemint ko remove kro watchlist se'), set intent_type='remove_from_watchlist' and fill stocks.\n"
        "- TMPV = Tata Motors Passenger Vehicles Ltd (TMPV); HDFC = HDFC Bank Ltd (HDFCBANK); Turtlemint = Turtlemint Fintech Solutions Ltd (TURTLEMINT)."
    )

    intent: UserQueryIntent | None = None
    for model_name in (GEMINI_MODEL, FALLBACK_MODEL):
        try:
            resp = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=UserQueryIntent,
                    temperature=0.1,
                ),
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
        send_telegram_text(
            chat_id,
            "📊 Main sirf <b>Indian Stock Market</b> news, watchlist aur alerts ke liye hoon — kisi stock, watchlist ya setting ke baare me poochhein!",
        )
        return

    if intent.intent_type == "show_watchlist":
        pref = get_subscriber_pref(conn, chat_id)
        wl_disp = format_watchlist_display(pref["watchlist"])
        kb = {
            "inline_keyboard": [
                [
                    {"text": "✅ Sirf Watchlist Alerts", "callback_data": "pref:wl_only_yes"},
                    {"text": "🌐 All Market Alerts", "callback_data": "pref:wl_only_no"},
                ]
            ]
        }
        send_telegram_text(
            chat_id,
            f"⭐ <b>Aapki Watchlist:</b>\n━━━━━━━━━━━━━━━━━━\n{wl_disp}\n\n"
            "💡 <i>Add/Remove karne ke liye aap seedhe likh kar bhi bhej sakte hain:</i>\n"
            "• <code>Turtlemint add karo</code>\n"
            "• <code>Turtlemint remove karo</code>",
            reply_markup=kb,
        )
        return

    if intent.intent_type == "add_watchlist" and intent.stocks:
        pref = get_subscriber_pref(conn, chat_id)
        existing = parse_watchlist_entries(pref["watchlist"])
        existing_syms = {sym for _n, sym in existing}
        # If single stock query is ambiguous (multiple close matches and user didn't give exact symbol), ask confirmation
        if len(intent.stocks) == 1:
            st = intent.stocks[0]
            cands = resolve_indian_stocks_candidates(st.official_name, limit=3) or resolve_indian_stocks_candidates(st.symbol, limit=3)
            if len(cands) > 1 and st.symbol.upper() not in {c[1] for c in cands[:1]}:
                buttons = [
                    [{"text": f"➕ {c[0]} ({c[1]})", "callback_data": f"pref:wl_add_pick|{c[0][:35]}|{c[1]}"}]
                    for c in cands
                ]
                send_telegram_text(
                    chat_id,
                    f"🤔 Shyd aap inme se kisi stock ke baare me poochh rahe the — confirm karne ke liye tap karein:",
                    reply_markup={"inline_keyboard": buttons},
                )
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
        keyboard = {
            "inline_keyboard": [
                [
                    {"text": "✅ Haan (Sirf Watchlist)", "callback_data": "pref:wl_only_yes"},
                    {"text": "❌ Nahi (Sabhi Rakhein)", "callback_data": "pref:wl_only_no"},
                ]
            ]
        }
        send_telegram_text(
            chat_id,
            f"⭐ <b>Watchlist Updated!</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"{format_watchlist_display(new_wl)}\n\n"
            f"❓ Kya aap <b>sirf in watchlist stocks</b> ke hi updates chahte hain (baaki sabhi updates band kar dein)?",
            reply_markup=keyboard,
        )
        return

    if intent.intent_type == "set_watchlist_only" and intent.stocks:
        new_wl = "; ".join(f"{st.official_name} ({st.symbol.upper()})" for st in intent.stocks)
        update_subscriber_prefs(conn, chat_id, watchlist=new_wl, watchlist_only=1)
        send_telegram_text(
            chat_id,
            f"⭐ <b>Watchlist-Only Mode Activated!</b>\n"
            f"Default alerts band karke ab aapko <b>sirf</b> in stocks ke updates milenge:\n\n"
            f"{format_watchlist_display(new_wl)}\n\n"
            f"🔄 Wapas normal karne ke liye likhein: <code>all stocks</code>",
        )
        return

    if intent.intent_type == "remove_from_watchlist" and intent.stocks:
        pref = get_subscriber_pref(conn, chat_id)
        remove_syms = {st.symbol.upper() for st in intent.stocks}
        remove_words = [
            w.lower() for st in intent.stocks
            for w in re.findall(r"[a-z0-9]+", st.official_name) if len(w) >= 4
        ]
        remaining = [
            (n, s) for n, s in parse_watchlist_entries(pref["watchlist"])
            if s not in remove_syms and not any(w in n.lower() for w in remove_words)
        ]
        new_wl = "; ".join(f"{n} ({s})" for n, s in remaining)
        update_subscriber_prefs(conn, chat_id, watchlist=new_wl, watchlist_only=0 if not remaining else pref["watchlist_only"])
        send_telegram_text(
            chat_id,
            f"🗑️ <b>Removed!</b> Updated Watchlist:\n{format_watchlist_display(new_wl)}",
        )
        return

    if intent.intent_type == "clear_watchlist":
        update_subscriber_prefs(conn, chat_id, watchlist="", watchlist_only=0)
        send_telegram_text(chat_id, "🗑️ Watchlist clear kar di gayi hai aur All-Market mode wapas ON hai.")
        return

    if intent.intent_type == "update_settings":
        imode = None if intent.set_instant_mode == "unchanged" else intent.set_instant_mode
        icap = None if intent.set_cap_filter == "unchanged" else intent.set_cap_filter
        iscore = None if intent.set_min_score < 1 else intent.set_min_score
        idig = None if intent.set_digest_enabled == -1 else intent.set_digest_enabled
        update_subscriber_prefs(
            conn, chat_id,
            instant_mode=imode,
            min_instant_score=iscore,
            instant_cap=icap,
            digest_enabled=idig,
        )
        pref = get_subscriber_pref(conn, chat_id)
        send_telegram_text(
            chat_id,
            f"✅ <b>Settings Updated!</b>\n"
            f"• <b>Market Cap:</b> {pref['instant_cap'].upper()}\n"
            f"• <b>Instant Score:</b> {pref['min_instant_score']}+\n"
            f"• <b>8:30 PM Newspaper:</b> {'ON' if pref['digest_enabled'] else 'OFF'}\n\n"
            f"Ab aapko sirf isi setting ke hisaab se updates milenge.",
        )
        return

    if intent.intent_type == "reset_to_normal":
        handle_pref_command(conn, chat_id, "reset_confirm")
        return

    if intent.intent_type == "market_prediction":
        quotes_lines = []
        for label, sym in GLOBAL_TICKERS:
            q = fetch_yahoo_quote_details(sym)
            if q:
                dot = "🟢" if q["pct"] >= 0 else "🔴"
                quotes_lines.append(f"{dot} {label}: {q['price']:,.2f} ({q['pct']:+.2f}%)")
        quotes_text = "\n".join(quotes_lines) if quotes_lines else "Live quotes unavailable."
        fii_dii = fetch_nse_fii_dii()
        top_news = "\n".join(news_lines[:15]) if news_lines else "No major cached news."
        pred_prompt = (
            f"User Question: {raw_text}\n\n"
            f"LIVE GLOBAL & INDIA DATA:\n{quotes_text}\n\n"
            f"FII / DII DATA:\n{re.sub(r'<[^>]+>', '', fii_dii)}\n\n"
            f"LATEST TOP MARKET NEWS:\n{top_news}\n\n"
            "Act as a 50-year Indian stock market veteran. Give a DEEP, structured next-day / market prediction in clear Hinglish:\n"
            "1. Overall Bias (Bullish / Bearish / Sideways & Volatile)\n"
            "2. Global & VIX/Crude/Yield Cues\n"
            "3. FII/DII & Domestic Triggers\n"
            "4. Top 3 Sectors to Watch (Positive & Negative)\n"
            "Keep it concise (under 15 lines), factual to the data above, no markdown tables."
        )
        analysis_text = "Market data ke hisaab se global cues aur VIX par nazar rakhein."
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
            f"🧭 <b>DEEP MARKET ANALYSIS & PREDICTION</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"{html.escape(analysis_text)}\n\n"
            f"⚠️ <i>Warning: Yeh sirf live global/domestic data aur news par based AI analysis hai, SEBI-registered financial advice nahi.</i>",
        )
        return

    if intent.intent_type == "price_lookup" and intent.stocks:
        for st in intent.stocks[:3]:
            send_stock_price_lookup(chat_id, st.official_name, st.symbol.upper())
        return

    # ask_news_query or buy_sell_query (NEVER modifies user's normal settings!)
    matched_rows = [row_map[mid] for mid in intent.matching_row_ids if mid in row_map]
    deduped = []
    seen_s = set()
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
        price_banner = ""
        if q_live:
            pdot = "🟢" if q_live["pct"] >= 0 else "🔴"
            h52 = f"₹{q_live['high52']:,.2f}" if q_live.get("high52") else "N/A"
            l52 = f"₹{q_live['low52']:,.2f}" if q_live.get("low52") else "N/A"
            price_banner = f"{pdot} <b>CMP:</b> ₹{q_live['price']:,.2f} (<b>{q_live['pct']:+.2f}%</b>) | 52W: {l52} – {h52}\n\n"

        live_items = fetch_live_stock_news_fallback(off_name)
        if live_items:
            analyzed = analyze_batch(client, live_items[:4])
            live_entries = []
            for idx_l, litem in enumerate(live_items[:4]):
                an = analyzed.get(idx_l)
                if an:
                    dot = "🟢" if an.impact_score > 0 else ("🔴" if an.impact_score < 0 else "⚪")
                    live_entries.append(
                        f"{dot} <b>{html.escape(an.headline_title)}</b>\n"
                        f"📊 <b>Impact Score:</b> {an.impact_score:+d}/100\n"
                        f"🕒 <b>News Time:</b> {html.escape(litem['published'])}\n"
                        f"📝 <b>AI Summary:</b> {html.escape(an.summary_hinglish)}\n"
                        f"🔗 <a href=\"{html.escape(litem['link'])}\">Source Link</a>"
                    )
                else:
                    live_entries.append(
                        f"📰 <b>{html.escape(litem['title'])}</b>\n"
                        f"🕒 <b>News Time:</b> {html.escape(litem['published'])}\n"
                        f"🔗 <a href=\"{html.escape(litem['link'])}\">Source Link</a>"
                    )
            if live_entries:
                footer_l = (
                    "\n\n⚠️ <i>Warning: Yeh sirf latest news & price data par based hai, SEBI-registered financial advice nahi.</i>"
                    if intent.intent_type == "buy_sell_query"
                    else ""
                )
                send_telegram_text(
                    chat_id,
                    f"🔍 <b>{html.escape(off_name)} ({html.escape(clean_sym)})</b>\n━━━━━━━━━━━━━━━━━━\n"
                    + price_banner
                    + "\n\n".join(live_entries)
                    + footer_l,
                )
                return

    if not deduped:
        if intent.stocks:
            st = intent.stocks[0]
            resolved = resolve_indian_stock_via_yahoo(st.official_name) or resolve_indian_stock_via_yahoo(st.symbol)
            off_name, clean_sym = (resolved[0], resolved[1]) if resolved else (st.official_name, st.symbol.upper())
            pref = get_subscriber_pref(conn, chat_id)
            existing = parse_watchlist_entries(pref["watchlist"])
            if clean_sym not in {s for _n, s in existing}:
                existing.append((off_name, clean_sym))
                new_wl = "; ".join(f"{n} ({s})" for n, s in existing)
                update_subscriber_prefs(conn, chat_id, watchlist=new_wl)
                wl_msg = (
                    f"🔍 <b>{html.escape(off_name)} ({html.escape(clean_sym)})</b> ki abhi koi live news ya upcoming event nahi mili.\n\n"
                    f"⭐ Maine is stock ko aapki <b>Watchlist</b> me add kar diya hai — jaise hi is specific stock ki koi news aayegi, aapko turant message mil jayega!"
                )
            else:
                wl_msg = (
                    f"🔍 <b>{html.escape(off_name)} ({html.escape(clean_sym)})</b> ki abhi koi live news ya upcoming event nahi mili.\n\n"
                    f"⭐ Yeh stock aapki <b>Watchlist</b> me pehle se saved hai — news aate hi aapko turant alert mil jayega!"
                )
            send_telegram_text(chat_id, wl_msg)
            return

        disclaimer = (
            "\n\n⚠️ <i>Note: Yeh sirf available news par based hai, SEBI-registered financial advice nahi.</i>"
            if intent.intent_type == "buy_sell_query"
            else ""
        )
        send_telegram_text(
            chat_id,
            f"🔍 {html.escape(intent.answer_hinglish or 'Aaj (pichle 36 ghante) me is par koi matching news nahi mili.')}{disclaimer}",
        )
        return

    entries = []
    for _rid, cname, ticker, mcap, _cat, score, etype, summ, link, htitle, pub_ist, cts in deduped:
        dot = "🟢" if score > 0 else "🔴"
        title_show = htitle or etype
        if not pub_ist or pub_ist == "Time not specified":
            pub_ist = datetime.fromtimestamp(cts, tz=timezone.utc).astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
        entries.append(
            f"{dot} <b>{html.escape(title_show)}</b>\n"
            f"🏢 <b>{html.escape(cname)}</b> ({html.escape(ticker)} • {html.escape(mcap)})\n"
            f"📊 <b>Impact Score:</b> {score:+d}/100\n"
            f"🕒 <b>News Time:</b> {html.escape(pub_ist)}\n"
            f"📝 <b>AI Summary:</b> {html.escape(summ)}\n"
            f"🔗 <a href=\"{html.escape(link)}\">Source Link</a>"
        )

    footer = (
        "\n\n⚠️ <i>Warning: Yeh view sirf upar di gayi latest news aur score par based hai, SEBI-registered buy/sell recommendation nahi. Trade lene se pehle apna risk aur financial advisor zaroor check karein.</i>"
        if intent.intent_type == "buy_sell_query"
        else ""
    )
    header = f"🔍 <b>{html.escape(intent.answer_hinglish)} ({len(deduped)} Found)</b>\n━━━━━━━━━━━━━━━━━━\n\n"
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


def sync_telegram_subscribers(conn: sqlite3.Connection, client: genai.Client | None = None) -> None:
    last_offset = get_state(conn, "last_update_id")
    params: dict[str, int] = {"timeout": 2}
    if last_offset is not None:
        params["offset"] = int(last_offset) + 1

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"
    try:
        resp = requests.get(url, params=params, timeout=15)
        resp.raise_for_status()
        data = resp.json()
    except Exception as exc:
        logger.warning("Failed to sync Telegram updates: %s", exc)
        return

    updates = data.get("result", [])
    if not updates:
        return

    max_update_id = int(last_offset) if last_offset is not None else 0
    for upd in updates:
        upd_id = upd.get("update_id", 0)
        if upd_id > max_update_id:
            max_update_id = upd_id

        cb = upd.get("callback_query")
        if cb:
            cb_id = cb.get("id", "")
            if cb_id:
                answer_callback_query(cb_id)
            chat_id = str(cb.get("message", {}).get("chat", {}).get("id", "")).strip()
            cb_data = cb.get("data", "")
            if not chat_id or is_blocked_user(conn, chat_id):
                continue
            if cb_data.startswith("digest:"):
                send_filtered_digest(conn, chat_id, cb_data.replace("digest:", ""))
            elif cb_data.startswith("pref:"):
                handle_pref_command(conn, chat_id, cb_data.replace("pref:", ""))
            elif cb_data == "menu:stock_search":
                send_telegram_text(
                    chat_id,
                    "🔍 <b>Kis Stock ki News Chahiye?</b>\n\n"
                    "Bas us stock ka naam likh kar bhej dein (jaise: <i>Reliance</i>, <i>Tata Motors</i>, ya <i>Turtlemint</i>).\n"
                    "• Agar uski latest news hogi to turant poori details + Score aa jayegi.\n"
                    "• Agar abhi koi live news nahi hogi, to main use aapki <b>Watchlist</b> me add kar dunga taaki aage news aate hi turant alert mil jaye!",
                )
            elif cb_data == "menu:score_guide":
                send_telegram_text(
                    chat_id,
                    "📊 <b>DeepX Impact Score (-100 to +100) Kaise Banta Hai?</b>\n"
                    "━━━━━━━━━━━━━━━━━━\n"
                    "Hamara proprietary score sirf 2–3 din ke move par nahi, balki <b>3 Institutional Factors</b> par calculate hota hai:\n"
                    "1. <b>Materiality:</b> Order/Deal ki keemat company ke Market Cap ke muqable kitni badi hai.\n"
                    "2. <b>Catalyst Quality:</b> Promoter buying, Governance Red Flag, USFDA, ya Binding Order vs. MoU.\n"
                    "3. <b>Timeframe Scale:</b>\n"
                    "• 🟢 <b>+75 to +100:</b> 1–2 Days me Tezi (Immediate)\n"
                    "• 🟢 <b>+50 to +74:</b> 1 Month ke andar Tezi (Short-Term)\n"
                    "• 🟢 <b>+25 to +49:</b> 1–2 Months me Tezi (Medium-Term)\n"
                    "• 🟢 <b>+1 to +24:</b> Long-Term Gain (MoU capped at +25)\n"
                    "• 🔴 <b>-1 to -100:</b> Negative Side (Red Flags: -75 to -100)\n\n"
                    f"🛡️ <b>Default {DEFAULT_FLASH_SCORE}+ Kyun?</b> Taaki aapka phone spam na ho aur sirf high-conviction moves turant aayein (baaki sab 8:30 PM Stock Newspaper me).",
                )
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
                wl_disp = format_watchlist_display(pref["watchlist"])
                kb = {
                    "inline_keyboard": [
                        [
                            {"text": "✅ Sirf Watchlist Alerts", "callback_data": "pref:wl_only_yes"},
                            {"text": "🌐 All Market Alerts", "callback_data": "pref:wl_only_no"},
                        ]
                    ]
                }
                send_telegram_text(
                    chat_id,
                    f"⭐ <b>Aapki Watchlist:</b>\n{wl_disp}\n\n"
                    "Naya stock add karne ke liye bas likh kar bhejein:\n"
                    "<i>\"hdfc ko watchlist me add karo\"</i> ya <i>\"tmpv ko watchlist me add karo\"</i>",
                    reply_markup=kb,
                )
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
            try:
                send_telegram_text(
                    chat_id,
                    "❌ <b>Unsubscribed!</b> Aapko ab stock alerts nahi aayenge.\nDobara shuru karne ke liye /start bhejein.",
                )
            except Exception:
                pass
        elif text.startswith("/start") or text.startswith("/subscribe"):
            if is_blocked_user(conn, chat_id):
                continue
            add_subscriber(conn, chat_id, username, first_name)
            send_main_dashboard(conn, chat_id)
        elif text.startswith("/settings") or text.startswith("/prefs"):
            if is_blocked_user(conn, chat_id):
                continue
            add_subscriber(conn, chat_id, username, first_name)
            send_settings_menu(conn, chat_id)
        elif text in ("/digest", "/news"):
            if is_blocked_user(conn, chat_id):
                continue
            add_subscriber(conn, chat_id, username, first_name)
            send_digest_summary_card(conn, chat_id=chat_id)
        elif text == "/alert" or text == "/alerts":
            if is_blocked_user(conn, chat_id):
                continue
            add_subscriber(conn, chat_id, username, first_name)
            handle_pref_command(conn, chat_id, "mode_default65")
            send_main_dashboard(conn, chat_id)
        elif text == "/market":
            send_live_market_snapshot(chat_id)
        elif text == "/events":
            send_upcoming_events_list(conn, chat_id)
        elif text == "/users" and chat_id in ADMIN_CHAT_IDS:
            with DB_LOCK:
                rows = conn.execute("SELECT chat_id, username, first_name FROM subscribers").fetchall()
            lines = [
                f"• <b>{html.escape(r[2] or 'User')}</b> (@{html.escape(r[1] or 'no_username')}) — <code>{r[0]}</code>"
                + (" 👑" if r[0] in ADMIN_CHAT_IDS else "")
                for r in rows
            ]
            send_telegram_text(
                chat_id,
                f"👥 <b>Active Subscribers ({len(rows)}):</b>\n\n"
                + ("\n".join(lines) if lines else "Koi nahi.")
                + "\n\nHatane ke liye: <code>/remove CHAT_ID</code>",
            )
        elif (text.startswith("/remove ") or text.startswith("/kick ")) and chat_id in ADMIN_CHAT_IDS:
            target = raw_text.split(None, 1)[1]
            removed_id = block_and_remove_user(conn, target)
            if removed_id:
                send_telegram_text(chat_id, f"🚫 <b>Removed & Blocked!</b> <code>{html.escape(removed_id)}</code>")
            else:
                send_telegram_text(chat_id, "⚠️ User nahi mila. <code>/users</code> check karein.")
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
# Feed Fetching, Time Parsing & Filtering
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
            utc_ts = calendar.timegm(tm)
            dt_ist = datetime.fromtimestamp(utc_ts, tz=timezone.utc).astimezone(IST)
            return dt_ist.strftime("%d %b %Y, %I:%M %p IST")
        except Exception:
            pass
    raw = (entry.get("published") or entry.get("updated") or entry.get("date") or "").strip()
    if raw:
        try:
            dt = parsedate_to_datetime(raw)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
        except Exception:
            pass
        try:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
        except Exception:
            return raw
    return datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST")


def fetch_feed_entries(feed_cfg: dict[str, str]) -> list[dict[str, str]]:
    try:
        resp = requests.get(feed_cfg["url"], headers=HTTP_HEADERS, timeout=15)
        resp.raise_for_status()
        parsed = feedparser.parse(resp.content)
        items: list[dict[str, str]] = []
        for entry in parsed.entries[:20]:
            items.append(
                {
                    "source": feed_cfg["name"],
                    "kind": feed_cfg["kind"],
                    "title": entry.get("title", "").strip(),
                    "summary": entry.get("summary", "").strip(),
                    "link": entry.get("link", feed_cfg["url"]).strip(),
                    "published": format_published_ist(entry),
                }
            )
        return items
    except Exception as exc:
        logger.warning("Failed to fetch %s: %s", feed_cfg["name"], exc)
        return []


# ---------------------------------------------------------------------------
# Commodity Shocks & NSE FII/DII
# ---------------------------------------------------------------------------

def check_commodity_shocks(conn: sqlite3.Connection, subs: list[dict]) -> None:
    now = int(time.time())
    # Skip users in strict Watchlist-Only mode or strict Large-Cap-only unless macro applies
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
        dot = "🔴" if pct > 0 else "🟢"
        verb = "Increase" if pct > 0 else "Drop"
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
        session.headers.update(
            {
                "User-Agent": HTTP_HEADERS["User-Agent"],
                "Accept": "application/json, text/plain, */*",
                "Referer": "https://www.nseindia.com/reports/fii-dii",
            }
        )
        session.get("https://www.nseindia.com", timeout=10)
        resp = session.get("https://www.nseindia.com/api/fiidiiTradeReact", timeout=10)
        resp.raise_for_status()
        lines = []
        for row in resp.json():
            cat = row.get("category", "")
            date_str = row.get("date", "")
            buy_val = row.get("buyValue", "0")
            sell_val = row.get("sellValue", "0")
            net_val = row.get("netValue", "0")
            try:
                icon = "🟢 Net Buy" if float(str(net_val).replace(",", "")) >= 0 else "🔴 Net Sell"
            except ValueError:
                icon = "Net"
            lines.append(
                f"• <b>{html.escape(cat)}</b> ({html.escape(date_str)}): "
                f"{icon} <b>₹{html.escape(str(net_val))} Cr</b> (Buy ₹{buy_val} | Sell ₹{sell_val})"
            )
        if lines:
            return "\n".join(lines)
    except Exception as exc:
        logger.warning("NSE FII/DII API unavailable: %s", exc)
    return "• FII/DII data NSE server se abhi fetch nahi ho paya (check <a href='https://www.nseindia.com/reports/fii-dii'>NSE FII/DII Page</a>)."


# ---------------------------------------------------------------------------
# Gemini Veteran Analyst Engine
# ---------------------------------------------------------------------------

SYSTEM_PROMPT = """
You are a 50+ year Indian stock market veteran, former mutual fund manager, and forensic equity analyst.
Analyze each numbered item in the batch and return one result per item_index.

STRICT INSTITUTIONAL RULES & GUARDRAILS:
1. HEADLINE TITLE: Put exact category + metric in headline_title (e.g., "Promoter Holding + by 1.45%", "Order Win ₹420 Cr", "Q2 Profit +42% YoY", "Governance Red Flag: CFO Exit").
2. SECTOR-WIDE CONSOLIDATION: If news/policy/rule/tariff affects a whole sector or multiple companies, set is_sector_wide=true, market_cap='Macro / Sector', affected_sectors='<Sector Name>', and list top 4-6 impacted Indian companies in impacted_companies.
3. MATERIALITY CHECK: Compare order/contract/penalty size against company scale.
4. GOVERNANCE RED FLAGS (is_red_flag = true, score -75 to -100, category='Governance Red Flag'): Auditor/CFO/Independent Director abrupt exit, Promoter pledge spike/invocation, SEBI ban/penalty, ED/IT raid, NCLT/insolvency, loan default.
5. OPERATOR / MOU TRAP GUARDRAIL: Non-binding MoUs must NEVER exceed +25.
6. PROMOTER / FII-DII DEALS (kind='insider' or stake news, category='Promoter / FII-DII'): Promoter buying / FII-DII stake increase (+45 to +75); heavy promoter selling / lock-in unlock (-40 to -70).
7. SHARP TRIGGERS (category='Rating / USFDA / Index'): MSCI/Nifty/FTSE inclusion/exclusion, ASM/ESM/F&O ban, Credit Rating upgrade/downgrade, USFDA EIR/Form 483/Import Alert, Commercial Production start, Turnaround/Debt-Free.
8. MARKET CAP & SME RISK: Classify market_cap accurately ('Large Cap', 'Mid Cap', 'Small Cap', 'Micro / SME', or 'Macro / Sector').
9. INDIA-ONLY RELEVANCE: If an item is about a foreign company or crypto token with NO Indian listed stock or Indian sector impact, set impact_score=0.

SCORING HORIZON (-100 to +100):
- +75..+100: 1-2 days | +50..+74: within 1 month | +25..+49: 1-2 months | +1..+24: long term
- -1..-24: long term | -25..-49: 1-2 months | -50..-74: within 1 month | -75..-100: 1-2 days
Write summary_hinglish in 1 crisp Hinglish sentence.
""".strip()


def analyze_batch(
    client: genai.Client, batch: list[dict[str, str]]
) -> dict[int, NewsAnalysis]:
    prompt_parts = [
        f"[ITEM {idx}]\nSource: {item['source']} (kind={item['kind']})\nPublished: {item['published']}\nTitle: {item['title']}\nDetails: {item['summary'][:500]}\n"
        for idx, item in enumerate(batch)
    ]
    prompt = "\n".join(prompt_parts)
    models_to_try = [GEMINI_MODEL, FALLBACK_MODEL]
    for attempt in range(3):
        model_name = models_to_try[min(attempt, len(models_to_try) - 1)]
        try:
            response = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    system_instruction=SYSTEM_PROMPT,
                    response_mime_type="application/json",
                    response_schema=BatchAnalysisResponse,
                    temperature=0.2,
                ),
            )
            if not response.text:
                continue
            parsed = BatchAnalysisResponse.model_validate_json(response.text)
            return {res.item_index: res for res in parsed.results}
        except Exception as exc:
            err_str = str(exc)
            if "429" in err_str or "503" in err_str or "RESOURCE_EXHAUSTED" in err_str:
                time.sleep(20 if "429" in err_str else 8)
            else:
                logger.error("Gemini batch failed on %s: %s", model_name, exc)
                break
    return {}


def generate_market_estimate(
    client: genai.Client, quotes_text: str, events_text: str
) -> MarketOutlookResponse | None:
    prompt = (
        f"Global, VIX, Yield & Indian Market Snapshot:\n{quotes_text}\n\n"
        f"Today's / Upcoming Big Indian Events:\n{events_text}\n\n"
        "As a 50-year Indian market veteran, estimate today's Nifty/market direction and sectors in focus."
    )
    for model_name in (GEMINI_MODEL, FALLBACK_MODEL):
        try:
            response = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=MarketOutlookResponse,
                    temperature=0.3,
                ),
            )
            if response.text:
                return MarketOutlookResponse.model_validate_json(response.text)
        except Exception:
            time.sleep(5)
    return None


# ---------------------------------------------------------------------------
# Alert Formatting, Strict Per-User Filtering & Exact Scheduled Briefings
# ---------------------------------------------------------------------------

def format_flash_alert(item: dict[str, str], analysis: NewsAnalysis) -> str:
    score = analysis.impact_score
    horizon = score_to_horizon_label(score)
    dot = "🟢" if score > 0 else ("🔴" if score < 0 else "⚪")
    score_text = (
        f"+{score}/100 (Positive)" if score > 0 else (f"{score}/100 (Negative)" if score < 0 else "0/100 (Neutral)")
    )

    if analysis.is_sector_wide or analysis.market_cap == "Macro / Sector":
        companies_list = (
            analysis.impacted_companies
            if analysis.impacted_companies and analysis.impacted_companies != "N/A"
            else analysis.company_name
        )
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

    extra_lines = ""
    if analysis.is_upcoming_event:
        extra_lines += f"\n🗓 <b>Event Date:</b> {html.escape(analysis.event_date)}"
    if analysis.is_sme_or_circuit_risk:
        extra_lines += "\n⚠️ <b>Warning:</b> High Volatility / Circuit Liquidity Risk"

    return (
        f"{dot} <b>{html.escape(analysis.headline_title)}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🏢 <b>{html.escape(analysis.company_name)}</b> "
        f"({html.escape(analysis.ticker_or_code)} • {html.escape(analysis.market_cap)})\n"
        f"🕒 <b>News Time:</b> {html.escape(item['published'])}\n"
        f"📊 <b>Score:</b> {score_text}\n"
        f"⏱ <b>Timeframe:</b> {html.escape(horizon)}\n"
        f"🏷 <b>Category:</b> {html.escape(analysis.category)}"
        f"{extra_lines}\n\n"
        f"📝 <b>Summary:</b> {html.escape(analysis.summary_hinglish)}\n\n"
        f"🔗 <a href=\"{html.escape(item['link'])}\">Source: {html.escape(item['source'])}</a>"
    )


COMMON_GROUP_PREFIXES = {
    "tata", "adani", "reliance", "bajaj", "birla", "aditya", "mahindra",
    "hdfc", "icici", "sbi", "kotak", "axis", "hero", "larsen", "jsw",
    "jindal", "godrej", "hinduja", "sun", "india", "indian", "bharat",
    "national", "state", "bank", "new", "shri", "sri",
}


def matches_watchlist(watchlist_str: str, analysis: NewsAnalysis) -> bool:
    entries = parse_watchlist_entries(watchlist_str)
    if not entries:
        return True
    haystack = f"{analysis.company_name} {analysis.ticker_or_code} {analysis.impacted_companies}".lower()
    for name, sym in entries:
        if sym and sym.lower() in haystack:
            return True
        cleaned = re.sub(
            r"\b(ltd|limited|india|private|pvt|solutions|fintech|technologies|technology|industries|ind|services|enterprises|corp|corporation|holdings|group|global)\b",
            "",
            name.lower(),
        )
        words = [w for w in re.findall(r"[a-z0-9]+", cleaned) if len(w) >= 3]
        if not words:
            continue
        # Match full cleaned name OR 2-word prefix OR unique 1st brand word (e.g. 'turtlemint')
        if " ".join(words) in haystack:
            return True
        if len(words) >= 2 and f"{words[0]} {words[1]}" in haystack:
            return True
        if words[0] not in COMMON_GROUP_PREFIXES and len(words[0]) >= 4 and words[0] in haystack:
            return True
    return False


def should_send_instant_to_user(sub: dict, analysis: NewsAnalysis) -> bool:
    abs_score = abs(analysis.impact_score)
    if abs_score < DIGEST_MIN_ABS_SCORE and not analysis.is_red_flag:
        return False

    # Watchlist-Only users get ONLY their watchlist stocks (and nothing else!)
    if sub.get("watchlist_only") and sub.get("watchlist"):
        return matches_watchlist(sub["watchlist"], analysis)

    # Strict Market Cap filter (e.g., "sirf large cap chahiye")
    cap_pref = sub["instant_cap"]
    if cap_pref != "all":
        if cap_pref == "large" and analysis.market_cap != "Large Cap":
            return False
        if cap_pref == "mid" and analysis.market_cap != "Mid Cap":
            return False
        if cap_pref == "small" and "Small" not in analysis.market_cap and "Micro" not in analysis.market_cap:
            return False

    # If stock is in user's watchlist (even when watchlist_only=0), send >= 25 immediately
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


def maybe_send_scheduled_briefings(
    client: genai.Client, conn: sqlite3.Connection, subs: list[dict]
) -> None:
    if not subs:
        return

    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    hhmm = now_ist.hour * 100 + now_ist.minute

    # 1. Pre-Market Morning Outlook (08:25 - 08:45 IST)
    if 825 <= hhmm <= 845 and get_state(conn, "last_premarket_date") != today_str:
        quotes_lines = []
        for label, sym in GLOBAL_TICKERS:
            q = fetch_yahoo_quote_details(sym)
            if q:
                dot = "🟢" if q["pct"] >= 0 else "🔴"
                quotes_lines.append(f"{dot} <b>{label}:</b> {q['price']:,.2f} ({q['pct']:+.2f}%)")
        quotes_text = "\n".join(quotes_lines) if quotes_lines else "Global quotes unavailable."

        with DB_LOCK:
            ev_rows = conn.execute(
                "SELECT company_name, event_type, event_date, score FROM upcoming_events ORDER BY created_at DESC LIMIT 8"
            ).fetchall()
        events_text = (
            "\n".join(f"• <b>{html.escape(r[0])}</b> — {html.escape(r[1])} ({html.escape(r[2])}) [{r[3]:+d}]" for r in ev_rows)
            if ev_rows
            else "• Aaj koi major queued corporate event nahi hai."
        )
        outlook = generate_market_estimate(client, quotes_text, events_text)
        outlook_block = (
            f"\n🧭 <b>Today's Market Estimate ({html.escape(outlook.market_bias)}):</b>\n"
            f"{html.escape(outlook.nifty_estimate_hinglish)}\n"
            f"🎯 <b>Sectors in Focus:</b> {html.escape(outlook.sectors_in_focus)}\n"
            if outlook else ""
        )
        msg = (
            f"🌅 <b>PRE-MARKET OUTLOOK ({now_ist.strftime('%d %b %Y')})</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"🌍 <b>Global, VIX & Commodity Cues:</b>\n{quotes_text}\n"
            f"{outlook_block}\n"
            f"📅 <b>Key Scheduled Events:</b>\n{events_text}"
        )
        broadcast_to_subscribers(conn, subs, msg)
        set_state(conn, "last_premarket_date", today_str)

    # 2. Post-Market FII/DII Wrap (16:25 - 16:45 IST)
    if 1625 <= hhmm <= 1645 and get_state(conn, "last_postmarket_date") != today_str:
        india_lines = []
        for label, sym in GLOBAL_TICKERS:
            if label in ("Nifty 50", "Sensex", "India VIX", "Brent Crude ($)", "USD/INR"):
                q = fetch_yahoo_quote_details(sym)
                if q:
                    dot = "🟢" if q["pct"] >= 0 else "🔴"
                    india_lines.append(f"{dot} <b>{label}:</b> {q['price']:,.2f} ({q['pct']:+.2f}%)")
        india_text = "\n".join(india_lines) if india_lines else "Closing data unavailable."
        fii_dii_text = fetch_nse_fii_dii()
        msg = (
            f"🌆 <b>POST-MARKET FII/DII WRAP ({now_ist.strftime('%d %b %Y')})</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"📉 <b>Market Closing:</b>\n{india_text}\n\n"
            f"🏦 <b>FII / DII Cash Activity:</b>\n{fii_dii_text}"
        )
        broadcast_to_subscribers(conn, subs, msg)
        set_state(conn, "last_postmarket_date", today_str)

    # 3. Exact 8:30 PM IST Digest Summary Card (20:28 - 20:42 IST)
    if 2028 <= hhmm <= 2042 and get_state(conn, "last_nightly_digest_date") != today_str:
        send_digest_summary_card(conn, subs=subs)
        set_state(conn, "last_nightly_digest_date", today_str)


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

    logger.info("Scanning %d official feeds...", len(FEEDS))
    pending_items: list[tuple[str, dict[str, str]]] = []
    for feed_cfg in FEEDS:
        entries = fetch_feed_entries(feed_cfg)
        logger.info("Fetched %d items from %s", len(entries), feed_cfg["name"])
        for item in entries:
            if not item["title"]:
                continue
            item_hash = make_item_hash(item["source"], item["title"], item["link"])
            if is_seen(conn, item_hash):
                continue
            if not should_analyze(item["title"], item["summary"], item["kind"]):
                mark_seen(conn, item_hash, item["source"], item["title"], 0)
                continue
            pending_items.append((item_hash, item))

    logger.info("High-signal items to analyze: %d", len(pending_items))
    alerts_sent = 0

    for i in range(0, len(pending_items), BATCH_SIZE):
        chunk = pending_items[i : i + BATCH_SIZE]
        batch_items = [pair[1] for pair in chunk]
        results = analyze_batch(client, batch_items)

        for idx, (item_hash, item) in enumerate(chunk):
            analysis = results.get(idx)
            if analysis is None:
                continue

            mark_seen(conn, item_hash, item["source"], item["title"], analysis.impact_score)

            if analysis.is_upcoming_event and abs(analysis.impact_score) >= 35:
                ev_key = hashlib.sha256(
                    f"{analysis.company_name}|{analysis.event_type}|{analysis.event_date}".encode()
                ).hexdigest()
                with DB_LOCK:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO upcoming_events
                        (event_key, company_name, event_type, event_date, score, summary_hinglish, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            ev_key, analysis.company_name, analysis.event_type,
                            analysis.event_date, analysis.impact_score,
                            analysis.summary_hinglish, int(time.time()),
                        ),
                    )
                    conn.commit()

            abs_score = abs(analysis.impact_score)
            if abs_score >= DIGEST_MIN_ABS_SCORE:
                with DB_LOCK:
                    conn.execute(
                        """
                        INSERT INTO digest_queue
                        (company_name, ticker, market_cap, category, score, event_type, summary_hinglish, link, headline_title, published_ist, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            analysis.company_name, analysis.ticker_or_code,
                            analysis.market_cap, analysis.category,
                            analysis.impact_score, analysis.event_type,
                            analysis.summary_hinglish, item["link"],
                            analysis.headline_title, item["published"],
                            int(time.time()),
                        ),
                    )
                    conn.commit()

            if analysis.is_sector_wide or analysis.market_cap == "Macro / Sector":
                cd_key = f"sector:{analysis.affected_sectors}"
                if is_in_cooldown(conn, cd_key, hours=SECTOR_COOLDOWN_HOURS):
                    continue
            elif not analysis.is_red_flag:
                cd_key = normalize_stock_key(analysis.company_name, analysis.ticker_or_code)
                if is_in_cooldown(conn, cd_key, hours=COMPANY_COOLDOWN_HOURS):
                    continue
            else:
                cd_key = ""

            matching_subs = [s for s in subs if should_send_instant_to_user(s, analysis)]
            if matching_subs:
                msg = format_flash_alert(item, analysis)
                sent = broadcast_to_subscribers(conn, matching_subs, msg)
                if sent > 0:
                    alerts_sent += sent
                    if cd_key:
                        update_cooldown(conn, cd_key)
                    time.sleep(1.2)

        if i + BATCH_SIZE < len(pending_items):
            time.sleep(5)

    logger.info("Cycle complete. Flash alerts sent: %d", alerts_sent)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Indian Stock Market Institutional News, Watchlist & Event Bot"
    )
    parser.add_argument("--once", action="store_true", help="Run once and exit.")
    args = parser.parse_args()

    missing = [
        name for name, val in (("GEMINI_API_KEY", GEMINI_API_KEY), ("TELEGRAM_BOT_TOKEN", TELEGRAM_BOT_TOKEN))
        if not val
    ]
    if missing:
        raise SystemExit(f"Missing required environment variables: {', '.join(missing)}")

    client = genai.Client(api_key=GEMINI_API_KEY)
    conn = init_db(DB_PATH)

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
    logger.info("Institutional Stock Bot started in 24/7 instant mode.")
    while True:
        try:
            run_cycle(client, conn)
        except Exception as exc:
            logger.exception("Unexpected error in polling cycle: %s", exc)
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
