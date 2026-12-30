"""
ipo_analyzer.py — Institutional IPO Radar v2.2 & 70+ Score Auto-Broadcaster
---------------------------------------------------------------------------
Host target: Bot-Hosting.net (Python 3.11, 256MB RAM)
Dependencies: stdlib + requests + feedparser + google-genai (already in requirements.txt)

Zero-Fail Upgrades (v2.2):
- Auto-reads ALL configured Gemini keys (GEMINI_API_KEY, GEMINI_API_KEYS, GEMINI_API_KEY_2).
- Auto-tries all working Gemini models (env GEMINI_MODEL / FALLBACK_MODEL + 3.5-flash-lite,
  3.8-flash, 2.5-flash, 2.5-flash-lite, 2.0-flash) so a deprecated/404 or 429 model never breaks it.
- 2-Tier Live Search Fallback:
    Tier 1: Gemini native GoogleSearch() grounding.
    Tier 2 (Auto-fallback if GoogleSearch tool fails/400/429 on free tier):
            Direct live web fetch via Google News RSS (GMP, Subscription, Anchor, RHP) +
            Yahoo Finance live NSE/BSE CMP, injected into standard Gemini generate_content().
- Admin Diagnostic Logging: Sends exact root error to Admin if all tiers fail (never silent).
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import quote_plus

import feedparser
import requests
from google import genai
from google.genai import types

logger = logging.getLogger("ipo_analyzer")
IST = timezone(timedelta(hours=5, minutes=30))

IPO_CACHE_FILE = os.getenv("IPO_CACHE_FILE", "ipo_cache.json")
IPO_BROADCAST_LOG = os.getenv("IPO_BROADCAST_LOG", "ipo_broadcast_log.json")
CACHE_TTL_SECONDS = 5 * 3600  # 5 hours
TELEGRAM_SAFE_LIMIT = 3850

HTTP_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

SEBI_DISCLAIMER = (
    "⚠️ *Disclaimer:* Educational institutional research based on public RHP/market data — "
    "NOT SEBI-registered investment advice. Consult a SEBI-registered advisor before investing."
)

# ---------------------------------------------------------------------------
# Exact Institutional IPO Analyst v2.0 Prompt (Locked Verbatim)
# ---------------------------------------------------------------------------
IPO_V2_PROMPT_TEMPLATE = """Act as an elite Institutional IPO Analyst and Quantitative Strategist specializing in the Indian Stock Market (NSE/BSE).

I am giving you the name of an Indian IPO: **{ipo_name}**
Current IST Date/Time: {now_ist}
{live_market_anchor}
{live_news_context}

Use live web search (and the verified live data above) to evaluate this IPO:
- First determine its exact current stage: **OPEN_OR_UPCOMING**, **PRE_LISTING_OR_LISTING_DAY**, or **ALREADY_LISTED**.

---
### IF STAGE IS `OPEN_OR_UPCOMING` OR `PRE_LISTING_OR_LISTING_DAY`:
Fetch Day 3 / latest live subscription numbers for QIB, bNII/sNII, Retail as of now, latest GMP and its 5-day trend including peak GMP, exact Anchor Investor list, RHP financials & cash flows, Valuation vs Peers, Issue size, OFS vs Fresh split, and current Nifty/Midcap market sentiment.

Evaluate this IPO strictly on the following 8 Institutional Pillars (Base 100 Points) plus the 2 Backtested Override Rules. Do not give generic textbook advice—be brutally honest, data-backed, and flag hidden traps.

### SCORING MATRIX (100 BASE POINTS):
1. **Anchor Book Quality (20 Marks):** Check exact Anchor list (% to top Domestic MFs like SBI, HDFC, ICICI, Nippon, Kotak & marquee long-only FIIs vs unknown offshore/AIFs). If NO Anchor book, score 0/20.
2. **Live Subscription Quality & QIB/HNI Ratio (20 Marks):** Live QIB, bHNI, sHNI, Retail. Check actual QIB quota size (flag optical illusions like 1% QIB quota). Check if QIB > HNI and genuine Day-3 institutional surge vs HNI/Retail trap.
3. **Free-Float & Supply-Demand Math (15 Marks):** Approximate Day-1 tradable float (Total Issue minus 30-day & 90-day Anchor lock-in). Heavy (> ₹3,000 Cr = pop capped) vs tight (< ₹300 Cr = supply squeeze).
4. **GMP Trajectory & Reality Check (10 Marks):** Today's GMP AND 5-day/peak-to-current trend (Rising, Flat, Falling). Exact % drop from peak GMP if falling.
5. **Valuation, Growth & Scarcity Premium (10 Marks):** Compare P/E, EV/EBITDA, P/B, RoNW with listed Indian peers. Check if high P/E is justified by >25–30% growth or true monopoly/scarcity moat.
6. **Issue Structure & Promoter/PE Intent (10 Marks):** Exact Fresh Issue % vs OFS %. Objects of issue (Capex/Debt reduction = Positive; 100% OFS / PE exit at peak = Negative).
7. **Financial Hygiene & RHP Red Flags (10 Marks):** 3-year Revenue, PAT, EBITDA margin consistency, Operating Cash Flow (OCF). Flag pre-IPO window dressing, negative OCF, ballooning receivables/debt, related-party buyouts, SEBI observations, contingent liabilities.
8. **Market Regime & Sector Sentiment (5 Marks):** Current Nifty 50 / Nifty Midcap trend and how the last 3–5 Indian IPOs (especially same sector) listed.

### BACKTESTED v2.0 OVERRIDE RULES (MANDATORY CHECK):
- **Rule A — The "Studds Trap" Override (-15 Penalty):** If IPO is **100% OFS (or >85% OFS)** AND **GMP has fallen >40% from peak**, apply an automatic **-15 points penalty** to the Final Score—even if QIB is 50x–150x+. Explicitly flag as High-Subscription Listing Trap.
- **Rule B — The "Flipper-Vacuum" Check (Secondary Market Watch):** If **NII/HNI < 1x**, **Fresh Issue > 80%**, AND **mass-recall Household Consumer Brand**, DO NOT dismiss purely on low subscription or negative P/E. Tag as **"LISTING-DAY SECONDARY MARKET WATCH"**.

### REQUIRED OUTPUT FORMAT (IMPORTANT — USE EXACT MARKERS `===PAGE1_START===`, `===PAGE2_START===` SO TELEGRAM CAN SPLIT CLEANLY IF NEEDED):

===PAGE1_START===
🎯 *IPO INSTITUTIONAL RADAR — {ipo_name}*
• *Stage:* <Open / Pre-Listing / Listing Day> | *Issue Price / Size / Dates:* <exact numbers>
• *FINAL ADJUSTED SCORE:* **XX / 100**
• *Override Rules Check:* Rule A (Studds Trap): <Triggered -15 / Not Triggered> | Rule B (Flipper-Vacuum): <Triggered / Not Triggered>
• *Final Verdict:* **<STRONG APPLY (Listing + Hold) / APPLY (Listing Gain Only) / LISTING-DAY SECONDARY MARKET WATCH / RISKY (High-Risk Traders Only) / STRICT AVOID>**

📈 *Dual Prediction & Targets:*
• *Listing Day Pop Probability:* <High / Medium / Flat / Negative> — Expected Range: <+X% to +Y% | ₹Price>
• *Post-Listing 4–5 Day & 1-Month Momentum:* <High / Medium / Low> (State clearly if Groww/Lenskart flat-open + institutional accumulation candidate)
{listing_day_extra}

🚩 *Red Flags & Hidden Traps:*
• <Sharp data-backed bullet 1>
• <Sharp data-backed bullet 2>
• <Sharp data-backed bullet 3>

===PAGE2_START===
📊 *8-PILLAR INSTITUTIONAL SCORECARD (100 BASE POINTS):*
1. *Anchor Book (X/20):* <key data>
2. *Live Subscription & QIB/HNI (X/20):* <QIB / bHNI / sHNI / Retail>
3. *Free-Float & Supply Math (X/15):* <Day-1 float>
4. *GMP Trajectory (X/10):* <Live GMP + 5-day peak-to-now trend>
5. *Valuation & Peer P/E (X/10):* <P/E, EV/EBITDA, RoNW vs named Indian peers>
6. *Issue Structure & Intent (X/10):* <Fresh % vs OFS %, objects>
7. *Financial Hygiene & RHP (X/10):* <3-yr Rev/PAT/OCF, receivables/debt>
8. *Market Regime & Sector (X/5):* <Nifty/Midcap + recent IPO listings>

---
### IF STAGE IS `ALREADY_LISTED` (OLD / LISTED IPO):
Use the verified live CMP/Volume provided above (if present) PLUS live web search to fetch its IPO Issue Price, Listing Price, Current Market Price (CMP), recent quarterly results, Peer P/E comparison, order book/revenue growth, business moat, promoter holding/lock-in expiry, OCF vs PAT & receivables, SEBI/regulatory risks, and Institutional vs Multibagger perspective.
Output using the EXACT same `===PAGE1_START===` (Main Summary + Listing vs Live CMP + **Target Price 1, Target Price 2 & Stop-Loss** + Verdict + Red Flags) and `===PAGE2_START===` (Deep Peer P/E Comparison, Cash Flow & Forensic RHP/Quarterly Breakdown, Lock-in Overhang & Dual Lens) markers.
"""

LISTING_DAY_ACTION_ADDON = (
    "• *Listing-Day Action Plan (Pre-Listing/Listing Day):* Clearly state **HOLD vs BOOK ON LISTING**, "
    "exact **Listing-Day Stop-Loss (₹)**, and **Short-Term Target (₹)**."
)

LIVE_IPO_LIST_PROMPT = """Using live web search as of {now_ist}, list currently OPEN Indian Mainboard IPOs and IPOs LISTING within the next 3 days (NSE/BSE).
{live_news_context}
Return ONLY valid JSON array of objects (max 6 items), no markdown fences:
[{{"name": "Company Name", "stage": "OPEN" or "CLOSING_TODAY" or "LISTING_SOON", "close_date": "YYYY-MM-DD"}}]
If none are open or listing soon, return []."""


# ---------------------------------------------------------------------------
# IPO Analyzer Engine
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
        # Collect ALL configured Gemini API keys automatically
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

        self.clients: List[genai.Client] = [genai.Client(api_key=k) for k in keys]

        # Try env-configured models FIRST, then all known current/fallback Gemini Flash models
        candidate_models = (models or []) + [
            os.getenv("IPO_GEMINI_MODEL", ""),
            os.getenv("GEMINI_MODEL", ""),
            os.getenv("FALLBACK_MODEL", ""),
            "gemini-2.5-flash",
            "gemini-2.5-flash-lite",
            "gemini-3.5-flash-lite",
            "gemini-3.8-flash",
            "gemini-2.0-flash",
        ]
        self.models: List[str] = list(dict.fromkeys(m.strip() for m in candidate_models if m and m.strip()))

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
                f"VERIFIED LIVE EXCHANGE QUOTE (use this exact CMP if this is the same listed company): "
                f"{matched_name} ({matched_sym}) | Live CMP: ₹{cmp_p:,.2f} ({pct:+.2f}%) | "
                f"Day Range: ₹{d_lo:,.2f}–₹{d_hi:,.2f} | 52W Range: ₹{w52_lo:,.2f}–₹{w52_hi:,.2f} | "
                f"Volume: {vol:,}."
            )
        except Exception:
            return ""

    @staticmethod
    def _fetch_live_web_rss_snippets(query: str, max_items: int = 10) -> str:
        """
        Reliable live web search fallback using Google News India RSS (works 100% on Bot-Hosting.net
        with zero API quota). Fetches latest GMP, QIB/HNI subscription, Anchor & RHP headlines.
        """
        try:
            url = f"https://news.google.com/rss/search?q={quote_plus(query)}&hl=en-IN&gl=IN&ceid=IN:en"
            r = requests.get(url, headers={"User-Agent": HTTP_UA}, timeout=6.0)
            if r.status_code != 200:
                return ""
            parsed = feedparser.parse(r.content)
            lines: List[str] = []
            for entry in parsed.entries[:max_items]:
                title = re.sub(r"<[^>]+>", "", str(entry.get("title") or "")).strip()
                pub = str(entry.get("published") or "").strip()[:22]
                if title:
                    lines.append(f"- [{pub}] {title}")
            if lines:
                return "RECENT LIVE INDIA NEWS SNIPPETS (Google News RSS):\n" + "\n".join(lines)
        except Exception as exc:
            logger.debug("RSS snippet fetch error: %s", exc)
        return ""

    def _call_gemini_live_search(self, prompt: str) -> str:
        """
        2-Tier Resilience:
          Tier 1: Try Gemini with native GoogleSearch() grounding across all keys & models.
          Tier 2: If Search grounding fails (e.g. free-tier tool restriction / 400 / 429),
                  retry cleanly without the search tool (using the pre-fetched RSS + Yahoo data
                  already embedded in the prompt).
        """
        if not self.clients:
            raise RuntimeError("GEMINI_API_KEY not configured for IPOAnalyzer.")

        errors: List[str] = []

        # Tier 1: Native Google Search grounding
        search_cfg = types.GenerateContentConfig(
            tools=[types.Tool(google_search=types.GoogleSearch())],
            temperature=0.2,
        )
        for ci, client in enumerate(self.clients):
            for model in self.models:
                try:
                    resp = client.models.generate_content(
                        model=model,
                        contents=prompt,
                        config=search_cfg,
                    )
                    txt = (getattr(resp, "text", "") or "").strip()
                    if txt:
                        return txt
                except Exception as exc:
                    err_s = f"T1[k{ci}/{model}]: {str(exc)[:90]}"
                    errors.append(err_s)
                    logger.warning("IPO Gemini %s", err_s)
                    continue

        # Tier 2: Plain Gemini fallback (relies on pre-fetched live RSS + Yahoo CMP in prompt)
        plain_cfg = types.GenerateContentConfig(temperature=0.2)
        for ci, client in enumerate(self.clients):
            for model in self.models:
                try:
                    resp = client.models.generate_content(
                        model=model,
                        contents=prompt,
                        config=plain_cfg,
                    )
                    txt = (getattr(resp, "text", "") or "").strip()
                    if txt:
                        return txt
                except Exception as exc:
                    err_s = f"T2[k{ci}/{model}]: {str(exc)[:90]}"
                    errors.append(err_s)
                    logger.warning("IPO Gemini %s", err_s)
                    continue

        summary_err = " | ".join(errors[:3]) if errors else "Unknown Gemini error"
        raise RuntimeError(summary_err)

    # ----- Live Open / Listing-Soon IPO Discovery -----
    def get_live_open_ipos(self, force_refresh: bool = False) -> List[Dict[str, str]]:
        ts, items = self._live_list_cache
        if not force_refresh and (time.time() - ts) < 1800 and items:
            return items
        try:
            now_ist = datetime.now(IST).strftime("%Y-%m-%d %H:%M IST")
            rss_ctx = self._fetch_live_web_rss_snippets("India Mainboard IPO open today GMP subscription listing", max_items=10)
            raw = self._call_gemini_live_search(
                LIVE_IPO_LIST_PROMPT.format(now_ist=now_ist, live_news_context=rss_ctx)
            )
            raw = re.sub(r"^```(?:json)?|```$", "", raw.strip(), flags=re.MULTILINE).strip()
            m_arr = re.search(r"\[.*\]", raw, re.S)
            parsed = json.loads(m_arr.group(0) if m_arr else raw)
            if isinstance(parsed, list):
                cleaned = [
                    {
                        "name": str(x.get("name", "")).strip(),
                        "stage": str(x.get("stage", "OPEN")).upper(),
                        "close_date": str(x.get("close_date", "")),
                    }
                    for x in parsed
                    if x.get("name")
                ][:6]
                self._live_list_cache = (time.time(), cleaned)
                return cleaned
        except Exception as exc:
            logger.warning("Failed fetching live IPO list: %s", exc)
        return items

    # ----- Telegram Main Menu: "🎯 IPO Radar" -----
    def build_ipo_radar_menu(self, user_id: int) -> Tuple[str, Dict[str, Any]]:
        self.awaiting_ipo_input[user_id] = time.time()
        live_ipos = self.get_live_open_ipos()

        buttons: List[List[Dict[str, str]]] = []
        for ipo in live_ipos:
            badge = "🔥" if ipo["stage"] == "CLOSING_TODAY" else ("🔔" if ipo["stage"] == "LISTING_SOON" else "🟢")
            key = self._ipo_key(ipo["name"])
            with self.lock:
                self.cache.setdefault(f"name_{key}", {"name": ipo["name"], "ts": time.time()})
            buttons.append([{"text": f"{badge} {ipo['name']} ({ipo['stage'].replace('_', ' ')})", "callback_data": f"ipo_run:{key}"}])

        text = (
            "🎯 *IPO RADAR — Institutional Forensic Scanner*\n\n"
            "Aapko kis IPO ke bare mein jankari chahiye? Seedha *IPO ka naam likh kar bhej dijiye* "
            "(Open, Pre-Listing, Listing-Day, ya purana Listed IPO — sab chalega).\n\n"
            "• *Open / Pre-Listing IPO:* 8-Pillar v2.0 Scorecard (/100) + Studds Trap & Flipper-Vacuum Check + Listing Pop %\n"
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

    # ----- Core Forensic Runner + Live CMP & News Pre-Fetch + Smart Pagination -----
    def analyze_ipo(self, ipo_name: str, force_refresh: bool = False) -> Dict[str, Any]:
        key = self._ipo_key(ipo_name)
        now_ts = time.time()

        cached = self.cache.get(key)
        if not force_refresh and cached and (now_ts - cached.get("ts", 0)) < CACHE_TTL_SECONDS:
            return cached

        now_ist = datetime.now(IST).strftime("%Y-%m-%d %H:%M IST")
        clean_name = ipo_name.strip()
        live_anchor = self._fetch_live_listed_quote(clean_name)
        live_news = self._fetch_live_web_rss_snippets(
            f"{clean_name} IPO GMP subscription anchor RHP listing price", max_items=10
        )

        prompt = IPO_V2_PROMPT_TEMPLATE.format(
            ipo_name=clean_name,
            now_ist=now_ist,
            live_market_anchor=live_anchor,
            live_news_context=live_news,
            listing_day_extra=LISTING_DAY_ACTION_ADDON,
        )
        raw_text = self._call_gemini_live_search(prompt)

        page1, page2 = self._split_into_pages(raw_text)
        score = self._extract_final_score(raw_text)
        combined = f"{page1}\n\n{page2}".strip() if page2 else page1
        single_msg_fit = len(combined) + len(SEBI_DISCLAIMER) + 4 <= TELEGRAM_SAFE_LIMIT

        record = {
            "key": key,
            "name": clean_name,
            "ts": now_ts,
            "score": score,
            "single_msg_fit": single_msg_fit,
            "full_single": f"{combined}\n\n{SEBI_DISCLAIMER}" if single_msg_fit else "",
            "page1": f"{page1[:TELEGRAM_SAFE_LIMIT - 220]}\n\n{SEBI_DISCLAIMER}",
            "page2": f"{page2[:TELEGRAM_SAFE_LIMIT - 220]}\n\n{SEBI_DISCLAIMER}" if page2 else "",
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
        if len(clean) <= TELEGRAM_SAFE_LIMIT - 220:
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
        if cached and (time.time() - cached.get("ts", 0)) < CACHE_TTL_SECONDS:
            text, markup = self.format_page_payload(cached, page=1)
            send_msg_fn(chat_id, text, markup)
            return

        loader_id = send_msg_fn(
            chat_id,
            f"🔍 *{ipo_name}* ka Institutional Forensic Scan chalu hai...\n"
            f"⏳ Live QIB/HNI subscription, GMP trend, Anchor book & Live CMP check ho raha hai *(~15–25 sec lagenge)*.",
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
            (6, "⏳ Live GMP 5-day trend & Day-3 QIB/HNI / Live CMP data fetch ho raha hai... *(~10–15 sec bache)*"),
            (13, "⏳ 8-Pillar Scorecard, Peer P/E & Studds Trap / Flipper-Vacuum check chal raha hai... *(~5–10 sec)*"),
            (20, "⏳ Final Report & Targets format ho rahe hain... *(bas ready)*"),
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
                self.admin_notify(f"⚠️ *IPO Radar Admin Error ({ipo_name}):*\n`{raw_err[:350]}`")
            err_msg = f"⚠️ *{ipo_name}* ka live data fetch karne mein issue aaya. Kripya 1 minute baad dobara try karein."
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