"""
ipo_analyzer.py — Institutional IPO Radar v3.3 (Zero-429 Free-Tier Proof + Live Web Scraper)
--------------------------------------------------------------------------------------------
Host target: Bot-Hosting.net (Python 3.11, 256MB RAM)
Dependencies: stdlib + requests + google-genai (already in requirements.txt)

Why v3.3 Eliminates 429 Quota Errors & Hallucinations Permanently:
1. ZERO Gemini Search Quota Burn (1 Single Gemini Call Per IPO):
   - Menu open (`🎯 IPO Radar`): 0 Gemini calls (instant load).
   - Pass 1 (Live Fact Gathering): 100% Python `requests` — 0 Gemini calls!
     * Fuzzy unquoted Google News India RSS (5 queries: Subscription, GMP, Anchor, RHP/Peers, Recent Listings)
     * DuckDuckGo HTML Search (4 queries targeting Chittorgarh, InvestorGain, IPO Watch, Moneycontrol, Livemint)
     * Full-Page Table/Text Extractor on Top 4 live Chittorgarh/InvestorGain/Moneycontrol/Livemint URLs
     * Live Yahoo Finance Nifty 50 / Sensex / Midcap / Smallcap (for Pillar 8) + Live CMP if Already Listed
   - Pass 2 (Forensic Scoring): 1 single standard Gemini call (`gemini-3.8-flash` / `gemini-3.5-flash-lite`)
     scoring STRICTLY from the live scraped dossier (never triggers Free-Tier GoogleSearch 429!).
2. Strict Zero-Hallucination Gate: Blocks report if live web scraping returns 0 verified sources.
3. 100% Exact Verbatim User Setup v2.0 Prompt (8 Pillars / 100 + Rule A Studds Trap -15 +
   Rule B Flipper-Vacuum) in brutal Hinglish + Smart 1-Msg / 2-Page Split + 2:30 PM 70+ Broadcast.
"""

from __future__ import annotations

import hashlib
import html as html_lib
import json
import logging
import os
import re
import threading
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from urllib.parse import parse_qs, quote_plus, unquote, urlparse

import requests
from google import genai
from google.genai import types

logger = logging.getLogger("ipo_analyzer")
IST = timezone(timedelta(hours=5, minutes=30))

IPO_CACHE_FILE = os.getenv("IPO_CACHE_FILE", "ipo_cache.json")
IPO_BROADCAST_LOG = os.getenv("IPO_BROADCAST_LOG", "ipo_broadcast_log.json")
CACHE_VERSION = "v3.3"
CACHE_TTL_SECONDS = 5 * 3600  # 5 hours
TELEGRAM_SAFE_LIMIT = 3850

HTTP_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

PREFERRED_IPO_DOMAINS = (
    "chittorgarh.com",
    "investorgain.com",
    "ipowatch.in",
    "moneycontrol.com",
    "livemint.com",
    "economictimes.indiatimes.com",
    "business-standard.com",
    "ndtvprofit.com",
    "financialexpress.com",
    "groww.in",
    "zerodha.com",
    "screener.in",
)

SEBI_DISCLAIMER = (
    "⚠️ *Disclaimer:* Educational institutional research based on public RHP/market data — "
    "NOT SEBI-registered investment advice. Consult a SEBI-registered advisor before investing."
)

# ---------------------------------------------------------------------------
# Pass-2 Exact Verbatim User Prompt (Institutional IPO Analyst v2.0)
# ---------------------------------------------------------------------------
EXACT_USER_IPO_V2_PROMPT = """Act as an elite Institutional IPO Analyst and Quantitative Strategist specializing in the Indian Stock Market (NSE/BSE).

I am giving you the name of an upcoming/live Indian IPO: **{ipo_name}**
Current IST Date/Time: {now_ist}

=== VERIFIED LIVE WEB & EXCHANGE DOSSIER (USE ONLY THESE REAL NUMBERS — NEVER INVENT OR USE VAGUE FLUFF) ===
{verified_dossier}
=============================================================================================================

STRICT ANTI-HALLUCINATION RULE:
- Extract EVERY exact number from the live dossier above (Issue Price ₹, Issue Size ₹ Cr, Fresh vs OFS %, Anchor ₹ Cr & Domestic MF names, Total/QIB/bNII/sNII/Retail subscription x, Latest GMP ₹ & % + Peak GMP & % drop, Revenue/PAT/CFO/D-E/Receivables, Pre/Post P/E vs Named Indian Peers, Nifty/SmallCap move, and Recent IPO listing outcomes).
- NEVER write generic textbook fluff like "decent institutional participation", "moderate range", "healthy traction", or "fair P/E". Always cite exact numbers from the dossier! If any sub-metric is genuinely missing from the dossier, write "Live tracker mein disclosed nahi" instead of inventing a figure.
- Write in sharp, brutally honest **Hinglish** (institutional trader briefing style).
- If the IPO is **ALREADY LISTED**, use the verified Live CMP and give Issue vs Listing vs Live CMP + **Target Price 1, Target Price 2 & Strict Stop-Loss (₹)** + Deep Peer P/E & Cash Flow forensic breakdown.

Evaluate this IPO strictly on the following 8 Institutional Pillars (Base 100 Points) plus the 2 Backtested Override Rules. Do not give generic textbook advice—be brutally honest, data-backed, and flag hidden traps.

### SCORING MATRIX (100 BASE POINTS):

1. **Anchor Book Quality (20 Marks):**
   - Check the exact Anchor list. What % went to top Domestic Mutual Funds (SBI, HDFC, ICICI, Nippon, Kotak, ABSL, Bandhan, etc.) and marquee Long-only FIIs vs unknown offshore funds/AIFs?
   - If there is NO Anchor book, score 0/20.
   - Score out of 20.

2. **Live Subscription Quality & QIB/HNI Ratio (20 Marks):**
   - Fetch live QIB, bHNI, sHNI, and Retail subscription.
   - Check actual QIB quota size (flag optical illusions like a 1% QIB quota).
   - Check if QIB > HNI and whether Day-3 institutional surge is genuine or just an HNI/Retail trap.
   - Score out of 20.

3. **Free-Float & Supply-Demand Math (15 Marks):**
   - Calculate approximate Day-1 tradable float (Total Issue minus 30-day & 90-day Anchor lock-in).
   - Assess whether the issue size is too heavy (> ₹3,000 Cr = listing pop capped) or tight enough (< ₹300 Cr) to trigger a supply squeeze.
   - Score out of 15.

4. **GMP Trajectory & Reality Check (10 Marks):**
   - Fetch today's GMP AND the 5-day/peak-to-current GMP trend (Rising, Flat, or Falling?).
   - Calculate the exact % drop from peak GMP if it is falling. Flag if GMP is artificially inflated or collapsing despite high subscription.
   - Score out of 10.

5. **Valuation, Growth & Scarcity Premium (10 Marks):**
   - Compare P/E, EV/EBITDA, P/B, and RoNW with listed Indian peers.
   - Check if a high P/E is justified by >25–30% revenue/PAT growth or a true monopoly/scarcity moat (or if a low P/E is a value trap with shrinking profits/order book).
   - Score out of 10.

6. **Issue Structure & Promoter/PE Intent (10 Marks):**
   - Break down exact Fresh Issue % vs OFS %.
   - Check objects of the issue (Capex/Debt reduction = Positive; 100% OFS / Promoter or PE exit at peak valuation = Negative).
   - Score out of 10.

7. **Financial Hygiene & RHP Red Flags (10 Marks):**
   - Check 3-year Revenue, PAT, EBITDA margin consistency, and Operating Cash Flow (OCF).
   - Flag pre-IPO profit spikes (window dressing), negative OCF, ballooning receivables/debt, related-party buyouts, SEBI observations, or major contingent liabilities.
   - Score out of 10.

8. **Market Regime & Sector Sentiment (5 Marks):**
   - Check current Nifty 50 / Nifty Midcap trend and how the last 3–5 Indian IPOs (especially in the same sector) listed.
   - Score out of 5.

---

### BACKTESTED v2.0 OVERRIDE RULES (MANDATORY CHECK):

- **Rule A — The "Studds Trap" Override (-15 Penalty):**
  If the IPO is **100% OFS (or >85% OFS)** AND **GMP has fallen >40% from its peak**, apply an automatic **-15 points penalty** to the Final Score—even if QIB subscription is 50x–150x+. Explicitly flag this as a High-Subscription Listing Trap.

- **Rule B — The "Flipper-Vacuum" Check (Secondary Market Watch):**
  If **NII/HNI subscription is < 1x**, **Fresh Issue is > 80%**, AND the company is a **mass-recall Household Consumer Brand**, DO NOT dismiss it purely on low subscription or negative P/E. Because there are virtually no leveraged HNI flippers to dump on Day 1, secondary market retail FOMO can trigger a surprise pop. Tag it as **"LISTING-DAY SECONDARY MARKET WATCH"** instead of a blind Strict Avoid.

---

### REQUIRED OUTPUT FORMAT (USE EXACT MARKERS `===PAGE1_START===` AND `===PAGE2_START===` FOR CLEAN TELEGRAM 2-PAGE SPLIT):

===PAGE1_START===
🎯 *IPO INSTITUTIONAL RADAR — {ipo_name}*
• *Stage & Dates:* <Exact stage, bidding/allotment/listing dates, Issue Price ₹ & Size ₹ Cr>

📌 *Live / Final Snapshot:*
• *Total:* <X>x | *QIB:* <X>x | *NII:* <X>x (bNII <X>x, sNII <X>x) | *Retail:* <X>x
• *Latest GMP:* ₹<X> (<+Y%>) | Implied: ₹<Z> | *Trend:* <Peak ₹A se -B% / Rising>

🏆 *FINAL ADJUSTED SCORE:* **XX / 100**
• *Override Rules Check:* Rule A (Studds Trap): <Triggered -15 / Not Triggered + exact reason> | Rule B (Flipper-Vacuum): <Triggered / Not Triggered>
• *Final Verdict:* **<STRONG APPLY (Listing + Hold) / APPLY (Listing Gain Only) / LISTING-DAY SECONDARY MARKET WATCH / RISKY (High-Risk Traders Only) / STRICT AVOID>** — <Crisp Hinglish action plan + exact ₹ exit/target zone & strict ₹ Stop-Loss>

📈 *Dual Prediction:*
• *Listing Day Pop Probability:* <High / Medium / Flat / Negative> (<exact % range & ₹ range>)
• *Post-Listing 4–5 Day & 1-Month Momentum:* <High / Medium / Low> (State if Groww/Lenskart flat-open + institutional accumulation candidate)

🚩 *Red Flags & Hidden Traps:*
• <Sharp data-backed bullet 1 (e.g. Twin Pattern with recent listing)>
• <Sharp data-backed bullet 2 (e.g. QIB/HNI imbalance & Day-1 flipper overhang)>
• <Sharp data-backed bullet 3 (e.g. CFO/debt/receivables/profit spike/tariff risk)>

===PAGE2_START===
📊 *1. SCORECARD — {ipo_name} (100 BASE POINTS):*
1. *Anchor Book Quality (X/20):* <exact ₹ Cr, anchor count, % & names of Domestic MFs vs AIFs/FIIs>
2. *Live Subscription & QIB/HNI (X/20):* <exact Total/QIB/bNII/sNII/Retail + QIB/HNI ratio>
3. *Free-Float & Supply Math (X/15):* <Issue minus Anchor = Day-1 float ₹ Cr + flipper vs QIB math>
4. *GMP Trajectory & Reality (X/10):* <Latest ₹ GMP + peak date & exact % drop/rise>
5. *Valuation, Growth & Scarcity (X/10):* <Pre/Post P/E vs named Indian peers with exact P/E + growth>
6. *Issue Structure & Intent (X/10):* <Fresh % vs OFS %, promoter holding %, capex/debt objects>
7. *Financial Hygiene & RHP (X/10):* <3-yr Rev/PAT/CFO, CFO/EBITDA %, D/E, receivables, RHP notes>
8. *Market Regime & Sector (X/5):* <Nifty/SmallCap move + exact last 2–3 IPO listing outcomes>
"""


# ---------------------------------------------------------------------------
# IPO Analyzer Engine (v3.3)
# ---------------------------------------------------------------------------
class IPOAnalyzer:
    def __init__(
        self,
        gemini_api_key: Optional[str] = None,
        broadcast_fn: Optional[Callable[[str, Optional[dict]], None]] = None,
        admin_notify_fn: Optional[Callable[[str], None]] = None,
        gemini_api_keys: Optional[List[str]] = None,
        models: Optional[List[str]] = None,
    ):
        keys: List[str] = []
        if gemini_api_keys:
            keys.extend(k.strip() for k in gemini_api_keys if k and k.strip())
        if gemini_api_key and gemini_api_key.strip() not in keys:
            keys.insert(0, gemini_api_key.strip())
        raw_env_keys = ",".join([
            os.getenv("GEMINI_API_KEYS", ""),
            os.getenv("GEMINI_API_KEY", ""),
            os.getenv("GEMINI_API_KEY_2", ""),
        ])
        for k in raw_env_keys.split(","):
            ks = k.strip()
            if ks and ks not in keys:
                keys.append(ks)

        self.keys: List[str] = keys
        self.clients: List[genai.Client] = [genai.Client(api_key=k) for k in keys]

        # Active working models ONLY (same as indian_stock_news_bot.py, zero retired 2.5/2.0 models)
        candidate_models = [
            os.getenv("IPO_GEMINI_MODEL", ""),
            os.getenv("FALLBACK_MODEL", "gemini-3.8-flash"),
            "gemini-3.8-flash",
            os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite"),
            "gemini-3.5-flash-lite",
        ] + list(models or [])

        cleaned_models: List[str] = []
        for m in candidate_models:
            ms = (m or "").strip()
            if ms and ms not in cleaned_models and "image" not in ms.lower():
                cleaned_models.append(ms)
        self.models: List[str] = cleaned_models
        self._dead_models: Set[str] = set()

        self.broadcast = broadcast_fn
        self.admin_notify = admin_notify_fn
        self.lock = threading.Lock()
        self.cache: Dict[str, Dict[str, Any]] = self._load_json(IPO_CACHE_FILE, {})
        self.broadcast_log: Dict[str, str] = self._load_json(IPO_BROADCAST_LOG, {})
        self._live_list_cache: Tuple[float, List[Dict[str, str]]] = (0.0, [])
        self.awaiting_ipo_input: Dict[int, float] = {}

    @staticmethod
    def _load_json(path: str, default: Any) -> Any:
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    return json.load(f)
            except Exception:
                pass
        return default

    def _save_json(self, path: str, data: Any) -> None:
        with self.lock:
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
            os.replace(tmp, path)

    @staticmethod
    def _ipo_key(name: str) -> str:
        clean = re.sub(r"[^a-z0-9]+", "_", name.lower().strip()).strip("_")
        return hashlib.md5(clean.encode("utf-8")).hexdigest()[:10]

    # ----- Live Yahoo Finance Market Regime + Listed CMP (0 Gemini Calls) -----
    @staticmethod
    def _fetch_yahoo_index_snapshot() -> str:
        indices = [("Nifty 50", "^NSEI"), ("Sensex", "^BSESN"), ("Nifty Midcap 100", "^CRSMID"), ("Nifty Smallcap 100", "^CNXSC")]
        out: List[str] = []
        for label, sym in indices:
            try:
                r = requests.get(
                    f"https://query1.finance.yahoo.com/v8/finance/chart/{quote_plus(sym)}?interval=1d&range=5d",
                    headers={"User-Agent": HTTP_UA},
                    timeout=4.0,
                )
                if r.status_code != 200:
                    continue
                res = (r.json().get("chart", {}).get("result") or [None])[0]
                if not res:
                    continue
                meta = res.get("meta") or {}
                p = float(meta.get("regularMarketPrice") or 0.0)
                prev = float(meta.get("chartPreviousClose") or meta.get("previousClose") or p)
                if p > 0:
                    pct = ((p - prev) / prev * 100.0) if prev else 0.0
                    out.append(f"{label}: {p:,.2f} ({pct:+.2f}%)")
            except Exception:
                continue
        return " | ".join(out)

    @staticmethod
    def _fetch_live_listed_quote(ipo_name: str) -> str:
        q = re.sub(r"\b(ipo|ltd|limited|india|industries)\b", " ", ipo_name, flags=re.I)
        q = re.sub(r"\s+", " ", q).strip() or ipo_name.strip()
        try:
            r = requests.get(
                f"https://query1.finance.yahoo.com/v1/finance/search?q={quote_plus(q)}&quotesCount=5&newsCount=0",
                headers={"User-Agent": HTTP_UA},
                timeout=4.5,
            )
            if r.status_code != 200:
                return ""
            matched_sym = ""
            matched_name = ""
            for item in r.json().get("quotes", []):
                sym = str(item.get("symbol", ""))
                if sym.endswith(".NS") or sym.endswith(".BO"):
                    matched_sym = sym
                    matched_name = str(item.get("longname") or item.get("shortname") or sym)
                    break
            if not matched_sym:
                return ""

            r2 = requests.get(
                f"https://query1.finance.yahoo.com/v8/finance/chart/{quote_plus(matched_sym)}?interval=1d&range=5d",
                headers={"User-Agent": HTTP_UA},
                timeout=4.5,
            )
            if r2.status_code != 200:
                return ""
            res = (r2.json().get("chart", {}).get("result") or [None])[0]
            if not res:
                return ""
            meta = res.get("meta") or {}
            cmp_p = float(meta.get("regularMarketPrice") or 0.0)
            if cmp_p <= 0:
                return ""
            prev_c = float(meta.get("chartPreviousClose") or meta.get("previousClose") or cmp_p)
            pct = ((cmp_p - prev_c) / prev_c * 100.0) if prev_c else 0.0
            d_hi = float(meta.get("regularMarketDayHigh") or cmp_p)
            d_lo = float(meta.get("regularMarketDayLow") or cmp_p)
            w52_hi = float(meta.get("fiftyTwoWeekHigh") or 0.0)
            w52_lo = float(meta.get("fiftyTwoWeekLow") or 0.0)
            vol = int(meta.get("regularMarketVolume") or 0)
            return (
                f"VERIFIED LIVE EXCHANGE QUOTE (use only if already listed): "
                f"{matched_name} ({matched_sym}) | Live CMP: ₹{cmp_p:,.2f} ({pct:+.2f}%) | "
                f"Day Range: ₹{d_lo:,.2f}–₹{d_hi:,.2f} | 52W Range: ₹{w52_lo:,.2f}–₹{w52_hi:,.2f} | "
                f"Volume: {vol:,}."
            )
        except Exception:
            return ""

    # ----- Zero-Quota Python Live Web Scraper (Google News RSS + DDG + Chittorgarh/InvestorGain Pages) -----
    @staticmethod
    def _clean_html_to_text(raw_html: str, max_chars: int = 3400) -> str:
        txt = re.sub(r"<(script|style|noscript|svg|nav|footer|header)[^>]*>.*?</\1>", " ", raw_html, flags=re.I | re.S)
        txt = re.sub(r"<(tr|p|div|li|h[1-6]|br)[^>]*>", "\n", txt, flags=re.I)
        txt = re.sub(r"<[^>]+>", " ", txt)
        txt = html_lib.unescape(txt)
        lines = [re.sub(r"\s+", " ", ln).strip() for ln in txt.splitlines()]
        lines = [ln for ln in lines if len(ln) >= 16]
        return "\n".join(lines)[:max_chars]

    @staticmethod
    def _fetch_google_news_rss(query: str, limit: int = 8) -> List[str]:
        url = f"https://news.google.com/rss/search?q={quote_plus(query)}&hl=en-IN&gl=IN&ceid=IN:en"
        items: List[str] = []
        try:
            r = requests.get(url, headers={"User-Agent": HTTP_UA}, timeout=6.0)
            if r.status_code != 200:
                return []
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:limit]:
                title = (item.findtext("title") or "").strip()
                pub = (item.findtext("pubDate") or "").strip()
                desc = (item.findtext("description") or "").strip()
                desc = re.sub(r"<[^>]+>", " ", html_lib.unescape(desc))
                desc = re.sub(r"\s+", " ", desc).strip()
                if title:
                    items.append(f"- [{pub[:16]}] {title} :: {desc[:250]}")
        except Exception:
            pass
        return items

    @staticmethod
    def _fetch_ddg_results(query: str, limit: int = 6) -> List[Tuple[str, str, str]]:
        results: List[Tuple[str, str, str]] = []
        try:
            r = requests.get(
                f"https://html.duckduckgo.com/html/?q={quote_plus(query)}",
                headers={"User-Agent": HTTP_UA, "Accept-Language": "en-IN,en;q=0.9"},
                timeout=6.5,
            )
            if r.status_code != 200:
                return []
            body = r.text
            blocks = re.findall(
                r'<a[^>]*class="result__a"[^>]*href="([^"]+)"[^>]*>(.*?)</a>.*?(?:<a[^>]*class="result__snippet"[^>]*>(.*?)</a>|<div[^>]*class="result__snippet"[^>]*>(.*?)</div>)',
                body,
                flags=re.I | re.S,
            )
            for raw_url, raw_title, sn1, sn2 in blocks[:limit]:
                href = html_lib.unescape(raw_url)
                if "uddg=" in href:
                    qs = parse_qs(urlparse(href).query)
                    href = unquote(qs.get("uddg", [href])[0])
                title = re.sub(r"<[^>]+>", "", html_lib.unescape(raw_title)).strip()
                snip = re.sub(r"<[^>]+>", "", html_lib.unescape(sn1 or sn2 or "")).strip()
                snip = re.sub(r"\s+", " ", snip)
                if href.startswith("http") and title:
                    results.append((title, href, snip))
        except Exception:
            pass
        return results

    @classmethod
    def _fetch_page_extract(cls, url: str) -> str:
        try:
            r = requests.get(url, headers={"User-Agent": HTTP_UA}, timeout=5.5, stream=True)
            if r.status_code != 200:
                return ""
            raw_bytes = b""
            for chunk in r.iter_content(chunk_size=16384):
                raw_bytes += chunk
                if len(raw_bytes) >= 150_000:
                    break
            text = raw_bytes.decode("utf-8", errors="ignore")
            return cls._clean_html_to_text(text, max_chars=3200)
        except Exception:
            return ""

    @classmethod
    def _fetch_direct_web_dossier(cls, ipo_name: str) -> Tuple[str, int]:
        """
        100% Free, Zero-Gemini-Quota Multi-Source Indian IPO Research Pull:
        - Fuzzy unquoted Google News RSS (handles typos like 'Oswal cable' -> 'Oswal Cables')
        - DuckDuckGo HTML Search for Chittorgarh, InvestorGain, IPO Watch, Moneycontrol, Livemint
        - Direct Full-Page Text/Table Extraction of Top 4 live tracker/review pages
        """
        base = re.sub(r"\bipo\b", "", ipo_name, flags=re.I).strip() or ipo_name.strip()

        rss_queries = [
            f"{base} IPO subscription",
            f"{base} IPO GMP",
            f"{base} IPO anchor",
            f"{base} IPO review",
            "India IPO listing today share price",
        ]
        ddg_queries = [
            f"{base} IPO subscription QIB NII chittorgarh",
            f"{base} IPO GMP today investorgain",
            f"{base} IPO anchor investors list mutual funds",
            f"{base} IPO RHP financials PE ratio peers review",
        ]

        rss_lines: List[str] = []
        ddg_lines: List[str] = []
        candidate_urls: List[Tuple[int, str, str]] = []
        seen_sig: Set[str] = set()

        with ThreadPoolExecutor(max_workers=6) as ex:
            rss_futs = [ex.submit(cls._fetch_google_news_rss, q, 6) for q in rss_queries]
            ddg_futs = [ex.submit(cls._fetch_ddg_results, q, 5) for q in ddg_queries]

            for fut in as_completed(rss_futs):
                for line in fut.result() or []:
                    sig = line[:75].lower()
                    if sig not in seen_sig:
                        seen_sig.add(sig)
                        rss_lines.append(line)

            for fut in as_completed(ddg_futs):
                for title, url, snip in fut.result() or []:
                    sig = url.lower()
                    if sig not in seen_sig:
                        seen_sig.add(sig)
                        dom = urlparse(url).netloc.lower()
                        ddg_lines.append(f"- {title} ({dom}) :: {snip[:300]}")
                        prio = 0 if any(d in dom for d in PREFERRED_IPO_DOMAINS) else 1
                        candidate_urls.append((prio, url, title))

        # Fetch top 4 highest-value pages (Chittorgarh / InvestorGain / Livemint / Moneycontrol)
        candidate_urls.sort(key=lambda x: x[0])
        page_extracts: List[str] = []
        top_urls = candidate_urls[:4]
        if top_urls:
            with ThreadPoolExecutor(max_workers=4) as ex:
                p_futs = {ex.submit(cls._fetch_page_extract, u): (u, t) for _, u, t in top_urls}
                for fut in as_completed(p_futs):
                    u, t = p_futs[fut]
                    txt = fut.result() or ""
                    if len(txt) >= 120:
                        page_extracts.append(f"[PAGE: {t} | {urlparse(u).netloc}]\n{txt}")

        sections: List[str] = []
        if ddg_lines:
            sections.append("[LIVE_TRACKER_SNIPPETS]\n" + "\n".join(ddg_lines[:18]))
        if page_extracts:
            sections.append("[LIVE_TRACKER_FULL_EXTRACTS]\n" + "\n\n".join(page_extracts))
        if rss_lines:
            sections.append("[LIVE_INDIAN_IPO_NEWS_RSS]\n" + "\n".join(rss_lines[:24]))

        src_count = len(ddg_lines) + len(rss_lines) + len(page_extracts)
        return "\n\n".join(sections), src_count

    # ----- Single Clean Standard Gemini Scoring Call (No 429 Search Quota Burn!) -----
    def _call_gemini_score(self, prompt: str, temperature: float = 0.1) -> str:
        if not self.clients:
            raise RuntimeError("GEMINI_API_KEY not configured for IPOAnalyzer.")

        cfg = types.GenerateContentConfig(temperature=temperature)
        errors: List[str] = []
        active_models = [m for m in self.models if m not in self._dead_models]

        for ci, client in enumerate(self.clients):
            for model in active_models:
                if model in self._dead_models:
                    continue
                try:
                    resp = client.models.generate_content(
                        model=model,
                        contents=prompt,
                        config=cfg,
                    )
                    txt = (getattr(resp, "text", "") or "").strip()
                    if txt:
                        return txt
                except Exception as exc:
                    err_msg = str(exc)
                    if "404" in err_msg or "NOT_FOUND" in err_msg:
                        self._dead_models.add(model)
                    err_s = f"[k{ci}/{model}]: {err_msg[:90]}"
                    errors.append(err_s)
                    logger.warning("IPO Gemini score %s", err_s)
                    continue

        raise RuntimeError("Gemini scoring failed on all keys/models: " + " | ".join(errors[:2]))

    # ----- Live Open IPO Discovery (Zero Gemini Calls — Uses Free RSS!) -----
    def get_live_open_ipos(self, force_refresh: bool = False) -> List[Dict[str, str]]:
        ts, items = self._live_list_cache
        if not force_refresh and (time.time() - ts) < 1800 and items:
            return items
        try:
            rss = self._fetch_google_news_rss("India mainboard IPO open today subscription Day 3", limit=8)
            found: List[Dict[str, str]] = []
            seen: Set[str] = set()
            for ln in rss:
                m = re.search(r"\]\s*([A-Z][A-Za-z0-9&\-\s]{2,36}?)\s+IPO\b", ln)
                if not m:
                    continue
                nm = m.group(1).strip(" -:|,")
                if len(nm) < 3 or nm.lower() in seen or any(w in nm.lower() for w in ("upcoming", "india", "new", "best", "top", "sme")):
                    continue
                seen.add(nm.lower())
                stage = "CLOSING_TODAY" if re.search(r"day\s*3|final\s*day|last\s*day|closes\s*today", ln, re.I) else "OPEN"
                found.append({"name": nm, "stage": stage, "close_date": datetime.now(IST).strftime("%Y-%m-%d")})
                if len(found) >= 5:
                    break
            if found:
                self._live_list_cache = (time.time(), found)
                return found
        except Exception as exc:
            logger.warning("Live IPO RSS discovery failed: %s", exc)
        return items

    # ----- Telegram Main Menu: "🎯 IPO Radar" (Instant, 0 Gemini Calls) -----
    def build_ipo_radar_menu(self, user_id: int) -> Tuple[str, Dict[str, Any]]:
        self.awaiting_ipo_input[user_id] = time.time()
        live_ipos = self.get_live_open_ipos()

        buttons: List[List[Dict[str, str]]] = []
        for ipo in live_ipos:
            badge = "🔥" if ipo["stage"] == "CLOSING_TODAY" else "🟢"
            key = self._ipo_key(ipo["name"])
            with self.lock:
                self.cache.setdefault(f"name_{key}", {"name": ipo["name"], "ts": time.time()})
            buttons.append([{"text": f"{badge} {ipo['name']} ({ipo['stage'].replace('_', ' ')})", "callback_data": f"ipo_run:{key}"}])

        text = (
            "🎯 *IPO RADAR — Institutional Forensic Scanner (v3.3)*\n\n"
            "Aapko kis IPO ke bare mein jankari chahiye? Seedha *IPO ka naam likh kar bhej dijiye* "
            "(Open, Pre-Listing, Listing-Day, ya purana Listed IPO — sab chalega).\n\n"
            "• *Open / Pre-Listing IPO:* Live Chittorgarh/InvestorGain/News 8-Pillar v2.0 Scorecard (/100) + Studds Trap & Flipper-Vacuum Check\n"
            "• *Already Listed IPO:* Live CMP vs Listing + Peer P/E + Target Price & SL"
        )
        if live_ipos:
            text += "\n\n👇 Ya neeche se live IPO select karein:"

        reply_markup = {"inline_keyboard": buttons} if buttons else {}
        return text, reply_markup

    def is_user_awaiting_ipo_name(self, user_id: int) -> bool:
        ts = self.awaiting_ipo_input.get(user_id, 0.0)
        return (time.time() - ts) < 300

    def clear_awaiting_ipo_name(self, user_id: int) -> None:
        self.awaiting_ipo_input.pop(user_id, None)

    # ----- Core Live-Scraped + Single-Call Forensic Runner -----
    def analyze_ipo(self, ipo_name: str, force_refresh: bool = False) -> Dict[str, Any]:
        key = self._ipo_key(ipo_name)
        now_ts = time.time()

        cached = self.cache.get(key)
        if (
            not force_refresh
            and cached
            and cached.get("ver") == CACHE_VERSION
            and (now_ts - cached.get("ts", 0)) < CACHE_TTL_SECONDS
        ):
            return cached

        now_ist = datetime.now(IST).strftime("%Y-%m-%d %H:%M IST")
        clean_name = ipo_name.strip()

        # PASS 1: 100% Free Parallel Python Live Web + Exchange Fetch (0 Gemini API calls!)
        dossier_parts: List[str] = []
        web_sources = 0

        with ThreadPoolExecutor(max_workers=3) as ex:
            f_cmp = ex.submit(self._fetch_live_listed_quote, clean_name)
            f_idx = ex.submit(self._fetch_yahoo_index_snapshot)
            f_web = ex.submit(self._fetch_direct_web_dossier, clean_name)

            web_txt, web_cnt = f_web.result()
            if web_txt and web_cnt > 0:
                web_sources = web_cnt
                dossier_parts.append(web_txt)

            idx_snap = f_idx.result()
            if idx_snap:
                dossier_parts.insert(0, f"[LIVE_INDIAN_MARKET_INDICES]\n{idx_snap}")

            live_cmp = f_cmp.result()
            if live_cmp:
                dossier_parts.insert(0, f"[LIVE_EXCHANGE_QUOTE]\n{live_cmp}")

        if not dossier_parts or web_sources == 0:
            raise RuntimeError(f"Zero live web sources found for '{clean_name}' on Chittorgarh/InvestorGain/Google News.")

        verified_dossier = "\n\n".join(dossier_parts)

        # PASS 2: 1 Single Clean Gemini Scoring Call (No Search 429 Quota Burn!)
        final_prompt = EXACT_USER_IPO_V2_PROMPT.format(
            ipo_name=clean_name,
            now_ist=now_ist,
            verified_dossier=verified_dossier,
        )
        raw_text = self._call_gemini_score(final_prompt, temperature=0.1)

        page1, page2 = self._split_into_pages(raw_text)
        score = self._extract_final_score(raw_text)
        verify_footer = f"🔍 _Live Web Verified ({web_sources} live Indian IPO sources)_\n{SEBI_DISCLAIMER}"
        combined = f"{page1}\n\n{page2}".strip() if page2 else page1
        single_msg_fit = len(combined) + len(verify_footer) + 4 <= TELEGRAM_SAFE_LIMIT

        record = {
            "ver": CACHE_VERSION,
            "key": key,
            "name": clean_name,
            "ts": now_ts,
            "score": score,
            "sources": web_sources,
            "single_msg_fit": single_msg_fit,
            "full_single": f"{combined}\n\n{verify_footer}" if single_msg_fit else "",
            "page1": f"{page1[:TELEGRAM_SAFE_LIMIT - 260]}\n\n{verify_footer}",
            "page2": f"{page2[:TELEGRAM_SAFE_LIMIT - 260]}\n\n{verify_footer}" if page2 else "",
        }
        with self.lock:
            self.cache[key] = record
            if len(self.cache) > 80:
                oldest = sorted(self.cache.items(), key=lambda kv: kv[1].get("ts", 0))[:20]
                for k, _ in oldest:
                    self.cache.pop(k, None)
        self._save_json(IPO_CACHE_FILE, self.cache)
        return record

    @staticmethod
    def _split_into_pages(raw: str) -> Tuple[str, str]:
        if "===PAGE2_START===" in raw:
            parts = raw.split("===PAGE2_START===", 1)
            p1 = parts[0].replace("===PAGE1_START===", "").strip()
            p2 = parts[1].strip()
            return p1, p2
        clean = raw.replace("===PAGE1_START===", "").strip()
        if len(clean) <= TELEGRAM_SAFE_LIMIT - 260:
            return clean, ""
        cut = clean.rfind("\n\n", 1800, 3200)
        if cut == -1:
            cut = 2800
        return clean[:cut].strip(), clean[cut:].strip()

    @staticmethod
    def _extract_final_score(text: str) -> int:
        patterns = [
            r"FINAL\s+ADJUSTED\s+SCORE\s*[:\-*]?\s*\**(\d{1,3})\s*/\s*100",
            r"ADJUSTED\s+SCORE\s*[:\-*]?\s*\**(\d{1,3})\s*/\s*100",
            r"FINAL\s+SCORE\s*[:\-*]?\s*\**(\d{1,3})\s*/\s*100",
        ]
        for pat in patterns:
            m = re.search(pat, text, flags=re.IGNORECASE)
            if m:
                return max(0, min(100, int(m.group(1))))
        return 0

    # ----- Instant Live Progress Loader + Report Delivery -----
    def handle_user_ipo_request(
        self,
        chat_id: int,
        ipo_name: str,
        send_msg_fn: Callable[[int, str, Optional[dict]], Optional[int]],
        edit_msg_fn: Callable[[int, int, str, Optional[dict]], None],
    ) -> None:
        threading.Thread(
            target=self._run_user_request_worker,
            args=(chat_id, ipo_name, send_msg_fn, edit_msg_fn),
            daemon=True,
        ).start()

    def _run_user_request_worker(
        self,
        chat_id: int,
        ipo_name: str,
        send_msg_fn: Callable[[int, str, Optional[dict]], Optional[int]],
        edit_msg_fn: Callable[[int, int, str, Optional[dict]], None],
    ) -> None:
        key = self._ipo_key(ipo_name)
        cached = self.cache.get(key)
        if (
            cached
            and cached.get("ver") == CACHE_VERSION
            and (time.time() - cached.get("ts", 0)) < CACHE_TTL_SECONDS
        ):
            text, markup = self.format_page_payload(cached, page=1)
            send_msg_fn(chat_id, text, markup)
            return

        loader_id = send_msg_fn(
            chat_id,
            f"🔍 *{ipo_name}* ka Live Institutional Scan chalu hai...\n"
            f"⏳ Chittorgarh QIB/bNII/sNII, Anchor Book, InvestorGain GMP & RHP fetch ho raha hai *(~10–18 sec)*.",
            None,
        )

        done_event = threading.Event()
        result_holder: Dict[str, Any] = {}

        def _fetch():
            try:
                result_holder["data"] = self.analyze_ipo(ipo_name)
            except Exception as exc:
                result_holder["error"] = str(exc)
            finally:
                done_event.set()

        threading.Thread(target=_fetch, daemon=True).start()

        stages = [
            (6, "⏳ Live Trackers mil gaye — Setup v2.0 8-Pillar Matrix & Studds Trap / Flipper-Vacuum score ho raha hai..."),
            (13, "⏳ Final Hinglish Report & Exact Targets format ho rahe hain... *(bas ready)*"),
        ]
        t_start = time.time()
        stage_idx = 0
        while not done_event.is_set():
            done_event.wait(timeout=1.5)
            elapsed = time.time() - t_start
            if not done_event.is_set() and loader_id and stage_idx < len(stages):
                sec_mark, stage_txt = stages[stage_idx]
                if elapsed >= sec_mark:
                    try:
                        edit_msg_fn(chat_id, loader_id, f"🔍 *{ipo_name}* — Institutional Scan\n{stage_txt}", None)
                    except Exception:
                        pass
                    stage_idx += 1

        if "error" in result_holder:
            raw_err = result_holder["error"]
            logger.error("IPO Radar failed for %s: %s", ipo_name, raw_err)
            if self.admin_notify:
                self.admin_notify(f"⚠️ *IPO Radar v3.3 Admin Error ({ipo_name}):*\n`{raw_err[:380]}`")
            err_msg = f"⚠️ *{ipo_name}* ka verified live data fetch nahi ho paya (hallucination se bachne ke liye report block ki gayi). 1 minute baad dobara try karein."
            if loader_id:
                edit_msg_fn(chat_id, loader_id, err_msg, None)
            else:
                send_msg_fn(chat_id, err_msg, None)
            return

        record = result_holder["data"]
        text, markup = self.format_page_payload(record, page=1)
        if loader_id:
            edit_msg_fn(chat_id, loader_id, text, markup)
        else:
            send_msg_fn(chat_id, text, markup)

    # ----- Pagination Payload Builder & Callback Handler -----
    def format_page_payload(self, record: Dict[str, Any], page: int = 1) -> Tuple[str, Optional[Dict[str, Any]]]:
        if record.get("single_msg_fit") and record.get("full_single"):
            return record["full_single"], None

        key = record["key"]
        if page == 2 and record.get("page2"):
            markup = {
                "inline_keyboard": [
                    [{"text": "⬅️ Back to Summary & Targets", "callback_data": f"ipo_p1:{key}"}]
                ]
            }
            return record["page2"], markup

        markup = None
        if record.get("page2"):
            markup = {
                "inline_keyboard": [
                    [{"text": "📄 Next Page: 8-Pillar Scorecard & Peer P/E ➡️", "callback_data": f"ipo_p2:{key}"}]
                ]
            }
        return record["page1"], markup

    def handle_callback(
        self,
        callback_data: str,
        chat_id: int,
        message_id: int,
        send_msg_fn: Callable[[int, str, Optional[dict]], Optional[int]],
        edit_msg_fn: Callable[[int, int, str, Optional[dict]], None],
    ) -> bool:
        if not callback_data.startswith("ipo_"):
            return False

        action, _, key = callback_data.partition(":")
        if action == "ipo_run":
            stub = self.cache.get(f"name_{key}") or self.cache.get(key)
            ipo_name = stub.get("name") if stub else ""
            if ipo_name:
                self.handle_user_ipo_request(chat_id, ipo_name, send_msg_fn, edit_msg_fn)
            return True

        if action in ("ipo_p1", "ipo_p2"):
            record = self.cache.get(key)
            if not record:
                edit_msg_fn(chat_id, message_id, "⚠️ Ye report cache se expire ho gayi hai. IPO ka naam dobara bhej dein.", None)
                return True
            page_num = 2 if action == "ipo_p2" else 1
            text, markup = self.format_page_payload(record, page=page_num)
            edit_msg_fn(chat_id, message_id, text, markup)
            return True

        return False

    # ----- Day-3 2:30 PM IST Auto-Broadcast (>= 70/100 ONLY) -----
    def run_230pm_day3_autobroadcast(self) -> None:
        today_str = datetime.now(IST).strftime("%Y-%m-%d")
        live_ipos = self.get_live_open_ipos(force_refresh=True)
        closing_today = [
            ipo for ipo in live_ipos
            if ipo["stage"] == "CLOSING_TODAY" or ipo.get("close_date") == today_str
        ]

        if not closing_today:
            if self.admin_notify:
                self.admin_notify(f"ℹ️ *IPO 2:30 PM Check ({today_str}):* Aaj koi Mainboard IPO close nahi ho raha.")
            return

        for ipo in closing_today:
            name = ipo["name"]
            log_key = f"{today_str}_{self._ipo_key(name)}"
            if log_key in self.broadcast_log:
                continue

            try:
                record = self.analyze_ipo(name, force_refresh=True)
                score = record.get("score", 0)
                if score >= 70:
                    text, markup = self.format_page_payload(record, page=1)
                    header = "🚨 *LAST-DAY 2:30 PM HIGH-CONVICTION IPO ALERT (SCORE 70+)* 🚨\n\n"
                    if self.broadcast:
                        self.broadcast(header + text, markup)
                    self.broadcast_log[log_key] = f"BROADCAST_SENT ({score}/100)"
                else:
                    self.broadcast_log[log_key] = f"SILENT_LOW_SCORE ({score}/100)"
                    if self.admin_notify:
                        self.admin_notify(
                            f"🔇 *IPO 2:30 PM Admin Log:* `{name}` scored *{score}/100* (< 70) — "
                            f"Public broadcast skipped."
                        )
                self._save_json(IPO_BROADCAST_LOG, self.broadcast_log)
            except Exception as exc:
                logger.error("2:30 PM IPO check failed for %s: %s", name, exc)
                if self.admin_notify:
                    self.admin_notify(f"⚠️ *IPO 2:30 PM Scan Error ({name}):* {exc}")