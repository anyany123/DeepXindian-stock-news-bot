```python
"""
Indian Stock Market Personalised News & Upcoming Events Alert Bot
=================================================================
Covers NSE & BSE listed companies via official exchange RSS feeds,
analyzes positive/negative impact on a -100 to +100 timeframe scale
using Google Gemini API (batched + rate-limit safe for Free Tier),
detects upcoming scheduled big events, and sends formatted
notifications to Telegram.

Requirements:
    pip install google-genai feedparser requests pydantic

Environment Variables:
    GEMINI_API_KEY      - Your Google AI Studio API key
    TELEGRAM_BOT_TOKEN  - Your Telegram Bot token from @BotFather
    TELEGRAM_CHAT_ID    - Your Telegram chat/channel ID

Run once (good for cron / GitHub Actions):
    python3 indian_stock_news_bot.py --once

Run continuously (polls every 5 minutes):
    python3 indian_stock_news_bot.py
"""

from __future__ import annotations

import argparse
import hashlib
import html
import logging
import os
import sqlite3
import time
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
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

# gemini-3.5-flash-lite has higher Free Tier throughput & fewer 503 errors;
# automatically falls back to gemini-3.8-flash if needed.
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
FALLBACK_MODEL = os.getenv("FALLBACK_MODEL", "gemini-3.8-flash")

POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "300"))  # 5 min
MIN_ALERT_ABS_SCORE = int(os.getenv("MIN_ALERT_ABS_SCORE", "25"))
FILTER_ROUTINE_NOISE = os.getenv("FILTER_ROUTINE_NOISE", "true").lower() == "true"
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "8"))
DB_PATH = os.getenv("BOT_DB_PATH", "seen_news.db")

# Official NSE & BSE RSS Feeds covering all listed Indian companies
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
]

# Routine compliance filings to skip when FILTER_ROUTINE_NOISE=True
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

# High-impact keywords that always pass pre-filtering
HIGH_IMPACT_KEYWORDS = (
    "order",
    "contract",
    "award",
    "acquisition",
    "merger",
    "demerger",
    "buyback",
    "bonus",
    "split",
    "dividend",
    "financial results",
    "quarterly results",
    "fund raising",
    "qip",
    "rights issue",
    "preferential",
    "joint venture",
    "mou",
    "capex",
    "expansion",
    "usfda",
    "sebi",
    "rbi",
    "penalty",
    "raid",
    "default",
    "insolvency",
    "nclt",
    "rating",
    "upgrade",
    "downgrade",
    "resignation",
    "promoter",
    "stake",
    "board meeting",
    "guidance",
    "patent",
    "launch",
)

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


# ---------------------------------------------------------------------------
# Structured AI Output Schema (-100 to +100 Scale)
# ---------------------------------------------------------------------------

class NewsAnalysis(BaseModel):
    item_index: int = Field(
        description="The exact integer index [0, 1, ...] of the input item."
    )
    company_name: str = Field(
        description="Listed Indian company name or 'Indian Market / Macro' if market-wide."
    )
    ticker_or_code: str = Field(
        description="NSE symbol or BSE scrip code if identifiable, else 'N/A'."
    )
    impact_score: int = Field(
        ge=-100,
        le=100,
        description=(
            "Integer score from -100 to +100 based on expected price impact and timeframe. "
            "Positive: +75..+100 (1-2 days), +50..+74 (within 1 month), "
            "+25..+49 (1-2 months), +1..+24 (long term). "
            "Negative: -1..-24 (long term), -25..-49 (1-2 months), "
            "-50..-74 (within 1 month), -75..-100 (1-2 days). 0 for neutral."
        ),
    )
    sentiment: Literal["Positive", "Negative", "Neutral"]
    is_upcoming_event: bool = Field(
        description="True if this is an upcoming scheduled big event (board meeting, results, dividend, buyback, split, bonus, fundraising, RBI/macro event)."
    )
    event_date: str = Field(
        description="Scheduled event date if mentioned (e.g., '15-Dec-2026'), else 'Not specified'."
    )
    event_type: str = Field(
        description="Short event category (e.g., 'Board Meeting / Results', 'Buyback', 'Order Win', 'Regulatory Action', 'Corporate News')."
    )
    summary_hinglish: str = Field(
        description="Concise 2-line Hinglish explanation of why this news/event matters and why it got this score."
    )


class BatchAnalysisResponse(BaseModel):
    results: list[NewsAnalysis]


def score_to_horizon_label(score: int) -> str:
    """Maps the -100 to +100 score to the exact user-defined timeframe bucket."""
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
# SQLite Deduplication Store
# ---------------------------------------------------------------------------

def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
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
    conn.commit()
    return conn


def make_item_hash(source: str, title: str, link: str) -> str:
    raw = f"{source}|{title.strip()}|{link.strip()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def is_seen(conn: sqlite3.Connection, item_hash: str) -> bool:
    cur = conn.execute(
        "SELECT 1 FROM seen_items WHERE item_hash = ?", (item_hash,)
    )
    return cur.fetchone() is not None


def mark_seen(
    conn: sqlite3.Connection,
    item_hash: str,
    source: str,
    title: str,
    score: int,
) -> None:
    conn.execute(
        """
        INSERT OR IGNORE INTO seen_items (item_hash, source, title, score, created_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (item_hash, source, title, score, int(time.time())),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# Feed Fetching & Noise Filtering
# ---------------------------------------------------------------------------

def should_analyze(title: str, summary: str, feed_kind: str) -> bool:
    """Filters out routine compliance filings while keeping all real catalysts."""
    if not FILTER_ROUTINE_NOISE:
        return True

    combined = f"{title} {summary}".lower()
    if any(kw in combined for kw in ROUTINE_NOISE_KEYWORDS):
        return False

    if feed_kind == "event":
        return True

    if any(kw in combined for kw in HIGH_IMPACT_KEYWORDS):
        return True

    return False


def fetch_feed_entries(feed_cfg: dict[str, str]) -> list[dict[str, str]]:
    """Fetches and parses an RSS/XML feed with browser-like headers."""
    try:
        resp = requests.get(
            feed_cfg["url"], headers=HTTP_HEADERS, timeout=15
        )
        resp.raise_for_status()
        parsed = feedparser.parse(resp.content)
        items: list[dict[str, str]] = []
        for entry in parsed.entries[:40]:
            items.append(
                {
                    "source": feed_cfg["name"],
                    "kind": feed_cfg["kind"],
                    "title": entry.get("title", "").strip(),
                    "summary": entry.get("summary", "").strip(),
                    "link": entry.get("link", feed_cfg["url"]).strip(),
                    "published": entry.get("published", "").strip(),
                }
            )
        return items
    except Exception as exc:
        logger.warning("Failed to fetch %s: %s", feed_cfg["name"], exc)
        return []


# ---------------------------------------------------------------------------
# Gemini AI Batched Scoring Engine (Rate-Limit Safe)
# ---------------------------------------------------------------------------

SYSTEM_PROMPT = """
You are an expert Indian Stock Market (NSE/BSE) equity analyst.
Analyze each numbered corporate announcement, financial news, or upcoming scheduled event in the batch and return one result per item_index.

Assign an impact_score strictly between -100 and +100 using this exact horizon scale:
- +75 to +100: Major immediate positive catalyst likely to move the stock in 1–2 days (e.g., blockbuster earnings beat, massive order win, buyback at big premium, USFDA approval, major M&A).
- +50 to +74: Strong positive catalyst likely to play out within 1 month (e.g., strong quarterly growth, bonus/split, dividend surprise, big contract win, rating upgrade).
- +25 to +49: Moderate positive catalyst for 1–2 months (e.g., steady order inflows, capacity expansion, strategic JV/MoU, debt reduction).
- +1 to +24: Gradual long-term positive (e.g., multi-year capex plan, new R&D/product roadmap).
- 0: Neutral, routine, or insufficient detail.
- -1 to -24: Gradual long-term negative (e.g., structural margin pressure, slow demand outlook).
- -25 to -49: Moderate negative over 1–2 months (e.g., weak guidance, equity dilution concern, credit outlook cut).
- -50 to -74: Strong negative within 1 month (e.g., weak quarterly results, rating downgrade, key executive exit, regulatory penalty).
- -75 to -100: Severe immediate negative likely to hit the stock in 1–2 days (e.g., fraud/SEBI ban, major default/NCLT, USFDA import alert, huge earnings miss).

For upcoming scheduled events (Board Meetings, Results dates, Buyback/Dividend/Split/Fundraising announcements):
- Set is_upcoming_event = true, extract event_date if present, and assign an expected positive/negative score.
- Write summary_hinglish in clear, simple Hinglish (2 short sentences max).
""".strip()


def analyze_batch(
    client: genai.Client, batch: list[dict[str, str]]
) -> dict[int, NewsAnalysis]:
    """Analyzes up to BATCH_SIZE items in a single API call with 429/503 retries."""
    prompt_parts = []
    for idx, item in enumerate(batch):
        prompt_parts.append(
            f"[ITEM {idx}]\n"
            f"Source: {item['source']} ({item['kind']})\n"
            f"Published: {item['published']}\n"
            f"Title: {item['title']}\n"
            f"Details: {item['summary'][:500]}\n"
        )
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
                wait_sec = 20 if "429" in err_str else 8
                logger.warning(
                    "Rate/capacity limit on %s (%s). Waiting %ds before retry...",
                    model_name,
                    "429" if "429" in err_str else "503",
                    wait_sec,
                )
                time.sleep(wait_sec)
            else:
                logger.error("Gemini batch analysis failed on %s: %s", model_name, exc)
                break
    return {}


# ---------------------------------------------------------------------------
# Telegram Notification Sender
# ---------------------------------------------------------------------------

def send_telegram_alert(item: dict[str, str], analysis: NewsAnalysis) -> None:
    score = analysis.impact_score
    horizon = score_to_horizon_label(score)

    if score > 0:
        badge = f"🟢 POSITIVE (+{score}/100)"
    elif score < 0:
        badge = f"🔴 NEGATIVE ({score}/100)"
    else:
        badge = "⚪ NEUTRAL (0/100)"

    header = (
        "📅 <b>UPCOMING BIG EVENT</b>"
        if analysis.is_upcoming_event
        else "📰 <b>STOCK NEWS ALERT</b>"
    )

    event_line = ""
    if analysis.is_upcoming_event:
        event_line = (
            f"\n🗓 <b>Event Date:</b> {html.escape(analysis.event_date)}"
        )

    message = (
        f"{header}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🏢 <b>{html.escape(analysis.company_name)}</b> "
        f"({html.escape(analysis.ticker_or_code)})\n"
        f"📊 <b>Score:</b> {badge}\n"
        f"⏱ <b>Timeframe:</b> {html.escape(horizon)}\n"
        f"🏷 <b>Type:</b> {html.escape(analysis.event_type)}"
        f"{event_line}\n\n"
        f"📝 <b>Analysis:</b> {html.escape(analysis.summary_hinglish)}\n\n"
        f"🔗 <a href=\"{html.escape(item['link'])}\">Source: {html.escape(item['source'])}</a>"
    )

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    resp = requests.post(url, json=payload, timeout=15)
    resp.raise_for_status()


# ---------------------------------------------------------------------------
# Main Polling Cycle
# ---------------------------------------------------------------------------

def run_cycle(client: genai.Client, conn: sqlite3.Connection) -> None:
    logger.info("Starting feed scan across %d official sources...", len(FEEDS))
    pending_items: list[tuple[str, dict[str, str]]] = []

    for feed_cfg in FEEDS:
        entries = fetch_feed_entries(feed_cfg)
        logger.info("Fetched %d items from %s", len(entries), feed_cfg["name"])

        for item in entries:
            if not item["title"]:
                continue

            item_hash = make_item_hash(
                item["source"], item["title"], item["link"]
            )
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

            mark_seen(
                conn,
                item_hash,
                item["source"],
                item["title"],
                analysis.impact_score,
            )

            if (
                abs(analysis.impact_score) >= MIN_ALERT_ABS_SCORE
                or analysis.is_upcoming_event
            ):
                try:
                    send_telegram_alert(item, analysis)
                    alerts_sent += 1
                    logger.info(
                        "Alert sent: %s | Score: %+d | Event: %s",
                        analysis.company_name,
                        analysis.impact_score,
                        analysis.is_upcoming_event,
                    )
                    time.sleep(1.2)
                except Exception as exc:
                    logger.error("Telegram send failed: %s", exc)

        # Gentle pause between batches to respect Free Tier RPM limits
        if i + BATCH_SIZE < len(pending_items):
            time.sleep(5)

    logger.info("Cycle complete. Alerts sent: %d", alerts_sent)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Indian Stock Market Personalised News & Event Bot"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single scan cycle and exit (ideal for cron or GitHub Actions).",
    )
    args = parser.parse_args()

    missing = [
        name
        for name, val in (
            ("GEMINI_API_KEY", GEMINI_API_KEY),
            ("TELEGRAM_BOT_TOKEN", TELEGRAM_BOT_TOKEN),
            ("TELEGRAM_CHAT_ID", TELEGRAM_CHAT_ID),
        )
        if not val
    ]
    if missing:
        raise SystemExit(
            f"Missing required environment variables: {', '.join(missing)}"
        )

    client = genai.Client(api_key=GEMINI_API_KEY)
    conn = init_db(DB_PATH)

    if args.once:
        run_cycle(client, conn)
        return

    logger.info(
        "Bot started. Polling every %d seconds (min score: +/-%d).",
        POLL_INTERVAL_SECONDS,
        MIN_ALERT_ABS_SCORE,
    )
    while True:
        try:
            run_cycle(client, conn)
        except Exception as exc:
            logger.exception("Unexpected error in polling cycle: %s", exc)
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
```
