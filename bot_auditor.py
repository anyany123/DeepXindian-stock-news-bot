"""
bot_auditor.py — DeepX Bot A-to-Z Telemetry & Forensic Audit Exporter (v1.0)
-----------------------------------------------------------------------------
Modular, zero-RAM-bloat companion for @DeepXstocknews_bot (Python 3.11, 256MB RAM).
Auto-loaded by fno_sniper.py (zero edits needed to indian_stock_news_bot.py or ipo_analyzer.py).

Features:
1. Rolling 7-Day A-to-Z Telemetry Log (`audit_telemetry.jsonl`, auto-pruned):
   - Every scored News Alert (timestamp, company, ticker, source, score, PDF_OK/NO_PDF, demerger tag, Zero-Guess/Contra guard)
   - Every F&O Sniper scan summary, engine hit, strike rejection reason, and executed/closed trade P&L
   - Every Dual BSE+NSE Express F&O Result flash (exchange source, grade, parse time)
   - Blocked/filtered bloat & Micro/SME samples + API/NSE/Gemini errors
2. Admin-Only `/audit` Command (Telegram):
   - `/audit` -> Today's full A-to-Z `.txt` file (`sendDocument`) + crisp summary
   - `/audit 7` -> Last 7 days full A-to-Z `.txt` file + weekly summary
3. Friday 4:30 PM IST Auto-Exporter:
   - Automatically sends the weekly A-to-Z `deepx_audit_YYYY-MM-DD.txt` file to Admin DM.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import requests

logger = logging.getLogger("bot_auditor")
IST = timezone(timedelta(hours=5, minutes=30))
AUDIT_LOG_FILE = os.getenv("DEEPX_AUDIT_LOG", "audit_telemetry.jsonl")
RETENTION_DAYS = 7
MAX_LOG_LINES = 2500


class BotAuditor:
    def __init__(self, sniper: Any):
        self.sniper = sniper
        self._lock = threading.Lock()
        self._hooks_attached = False
        self._friday_sent_date = ""
        self._blocked_sample_count = 0
        self._attach_hooks()
        self._start_weekly_daemon()

    # ------------------------------------------------------------------
    # Safe Admin Chat ID & Bot Token Resolution from main.py
    # ------------------------------------------------------------------
    @staticmethod
    def _get_admin_ids() -> List[str]:
        main_mod = sys.modules.get("__main__")
        if main_mod is None:
            return []
        ids = getattr(main_mod, "ADMIN_CHAT_IDS", None)
        if ids:
            return [str(x).strip() for x in ids if str(x).strip()]
        single = getattr(main_mod, "ADMIN_CHAT_ID", None)
        return [str(single).strip()] if single else []

    @staticmethod
    def _get_bot_token() -> str:
        main_mod = sys.modules.get("__main__")
        tok = getattr(main_mod, "TELEGRAM_BOT_TOKEN", "") if main_mod is not None else ""
        return str(tok or os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()

    # ------------------------------------------------------------------
    # Append-Only 7-Day Rolling JSONL Telemetry Logger
    # ------------------------------------------------------------------
    def record(self, kind: str, payload: Dict[str, Any]) -> None:
        try:
            now_ist = datetime.now(IST)
            entry = {
                "ts": int(time.time()),
                "ist": now_ist.strftime("%Y-%m-%d %H:%M:%S"),
                "date": now_ist.strftime("%Y-%m-%d"),
                "kind": kind,
                **payload,
            }
            line = json.dumps(entry, ensure_ascii=False)
            with self._lock:
                with open(AUDIT_LOG_FILE, "a", encoding="utf-8") as f:
                    f.write(line + "\n")
        except Exception as exc:
            logger.debug("Audit log write error: %s", exc)

    def _prune_old_logs(self) -> None:
        if not os.path.exists(AUDIT_LOG_FILE):
            return
        try:
            cutoff = int(time.time()) - (RETENTION_DAYS * 86400)
            with self._lock:
                with open(AUDIT_LOG_FILE, "r", encoding="utf-8") as f:
                    lines = f.readlines()
                kept: List[str] = []
                for ln in lines[-MAX_LOG_LINES:]:
                    try:
                        obj = json.loads(ln)
                        if int(obj.get("ts", 0)) >= cutoff:
                            kept.append(ln)
                    except Exception:
                        continue
                tmp = AUDIT_LOG_FILE + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    f.writelines(kept)
                os.replace(tmp, AUDIT_LOG_FILE)
        except Exception as exc:
            logger.debug("Audit log prune error: %s", exc)

    def _read_events(self, days: int = 1) -> List[Dict[str, Any]]:
        if not os.path.exists(AUDIT_LOG_FILE):
            return []
        cutoff = int(time.time()) - (max(1, days) * 86400)
        out: List[Dict[str, Any]] = []
        try:
            with self._lock:
                with open(AUDIT_LOG_FILE, "r", encoding="utf-8") as f:
                    for ln in f:
                        try:
                            obj = json.loads(ln)
                            if int(obj.get("ts", 0)) >= cutoff:
                                out.append(obj)
                        except Exception:
                            continue
        except Exception:
            pass
        return out

    # ------------------------------------------------------------------
    # Zero-Edit Hooks on main.py (process_natural_message + analyze_batch)
    # ------------------------------------------------------------------
    def _attach_hooks(self) -> None:
        if self._hooks_attached:
            return
        main_mod = sys.modules.get("__main__")
        if main_mod is None:
            return

        aud = self

        # 1. Admin `/audit` Command Hook via process_natural_message(client, conn, chat_id, text)
        if hasattr(main_mod, "process_natural_message"):
            orig_pnm = main_mod.process_natural_message

            def _wrapped_pnm(client: Any, conn: Any, chat_id: Any, text: str) -> Any:
                txt_l = (text or "").strip().lower()
                if txt_l.startswith("/audit"):
                    if str(chat_id) in aud._get_admin_ids():
                        parts = txt_l.split()
                        days = 7 if (len(parts) >= 2 and parts[1].isdigit() and int(parts[1]) >= 2) else 1
                        if len(parts) >= 2 and parts[1].isdigit():
                            days = max(1, min(7, int(parts[1])))
                        threading.Thread(
                            target=aud.export_and_send_audit,
                            args=(str(chat_id), days, "MANUAL_CMD"),
                            daemon=True,
                        ).start()
                        return None
                return orig_pnm(client, conn, chat_id, text)

            main_mod.process_natural_message = _wrapped_pnm

        # 2. Wrap current analyze_batch to log every scored news item (post-PDF/Zero-Guess/Contra)
        if hasattr(main_mod, "analyze_batch"):
            prev_ab = main_mod.analyze_batch

            def _audited_analyze_batch(client: Any, batch: List[Dict[str, Any]]) -> List[Any]:
                res_list = prev_ab(client, batch)
                for r in (res_list or []):
                    try:
                        idx = int(getattr(r, "item_index", -1))
                        it = batch[idx] if (0 <= idx < len(batch)) else {}
                        aud.record("NEWS_SCORED", {
                            "company": str(getattr(r, "company_name", "") or "")[:45],
                            "ticker": str(getattr(r, "ticker_or_code", "") or "")[:18],
                            "mcap": str(getattr(r, "market_cap", "") or ""),
                            "cat": str(getattr(r, "category", "") or ""),
                            "score": int(getattr(r, "impact_score", 0) or 0),
                            "pdf_ok": bool(it.get("_has_pdf_data", False)),
                            "quant_filing": bool(it.get("_needs_quant_verify", False)),
                            "source": str(it.get("source", ""))[:32],
                            "title": str(it.get("title", ""))[:110],
                            "summary": str(getattr(r, "summary_hinglish", "") or "")[:150],
                        })
                    except Exception:
                        pass
                return res_list

            main_mod.analyze_batch = _audited_analyze_batch

        # 3. Wrap sniper trade open/close & result fastlane for complete F&O telemetry
        if hasattr(self.sniper, "_open_and_broadcast_trade"):
            orig_open = self.sniper._open_and_broadcast_trade

            def _audited_open(symbol: str, engine: str, option_type: str, q: Dict[str, Any], strike_info: Dict[str, Any], score: int, reasons: List[str]) -> Any:
                aud.record("FNO_OPEN", {
                    "symbol": symbol, "engine": engine, "opt": f"{int(strike_info.get('strike', 0))}{option_type}",
                    "expiry": strike_info.get("expiry", ""), "tier": strike_info.get("tier", ""),
                    "entry": strike_info.get("entry", 0), "score": score, "spot": q.get("ltp", 0),
                    "reasons": reasons[:4],
                })
                return orig_open(symbol, engine, option_type, q, strike_info, score, reasons)

            self.sniper._open_and_broadcast_trade = _audited_open

        if hasattr(self.sniper, "_close_trade"):
            orig_close = self.sniper._close_trade

            def _audited_close(tr: Any, exit_prem: float, reason: str) -> Any:
                ret = orig_close(tr, exit_prem, reason)
                aud.record("FNO_CLOSE", {
                    "symbol": tr.symbol, "engine": tr.engine,
                    "opt": f"{int(tr.strike)}{tr.option_type}",
                    "entry": tr.entry_premium, "exit": exit_prem,
                    "pnl_pct": tr.pnl_pct, "pnl_inr": tr.pnl_inr, "reason": reason,
                })
                return ret

            self.sniper._close_trade = _audited_close

        self._hooks_attached = True
        logger.info("BotAuditor v1.0 attached (/audit + Friday 4:30 PM A-to-Z .txt exporter).")

    # ------------------------------------------------------------------
    # Friday 4:30 PM IST Weekly Auto-Export Daemon
    # ------------------------------------------------------------------
    def _start_weekly_daemon(self) -> None:
        def _loop() -> None:
            while True:
                try:
                    now = datetime.now(IST)
                    today_s = now.strftime("%Y-%m-%d")
                    if now.hour == 3 and now.minute <= 5:
                        self._prune_old_logs()
                    # Every Friday 4:30-4:42 PM IST -> Auto-send 7-day A-to-Z audit file to Admin
                    if now.weekday() == 4 and (16, 30) <= (now.hour, now.minute) <= (16, 42) and self._friday_sent_date != today_s:
                        self._friday_sent_date = today_s
                        for aid in self._get_admin_ids():
                            self.export_and_send_audit(aid, days=7, trigger="FRIDAY_AUTO")
                except Exception as exc:
                    logger.debug("Auditor daemon error: %s", exc)
                time.sleep(45)

        threading.Thread(target=_loop, name="deepx-bot-auditor", daemon=True).start()

    # ------------------------------------------------------------------
    # Build Full A-to-Z Audit Text Report & Send via Telegram sendDocument
    # ------------------------------------------------------------------
    def build_audit_text(self, days: int = 1) -> tuple[str, str]:
        now_ist = datetime.now(IST)
        events = self._read_events(days=days)
        news_ev = [e for e in events if e.get("kind") == "NEWS_SCORED"]
        fno_open = [e for e in events if e.get("kind") == "FNO_OPEN"]
        fno_close = [e for e in events if e.get("kind") == "FNO_CLOSE"]
        res_ev = [e for e in events if e.get("kind") == "FNO_RESULT"]
        err_ev = [e for e in events if e.get("kind") == "ERROR"]

        diag = getattr(self.sniper, "_scan_diag", {}) or {}
        wl = getattr(self.sniper, "premarket_watchlist", []) or []
        brain_data = getattr(getattr(self.sniper, "brain", None), "data", {}) or {}

        # Also pull recent digest_queue rows from main.py SQLite as backup ground truth
        db_news_rows: List[str] = []
        main_mod = sys.modules.get("__main__")
        if main_mod is not None and hasattr(main_mod, "init_db"):
            conn = None
            try:
                cutoff_ts = int(time.time()) - (days * 86400)
                db_lock = getattr(main_mod, "DB_LOCK", None)
                sql = (
                    "SELECT published_ist, company_name, ticker, market_cap, category, score, summary_hinglish "
                    "FROM digest_queue WHERE created_at >= ? ORDER BY id DESC LIMIT 120"
                )
                if db_lock is not None:
                    with db_lock:
                        conn = main_mod.init_db()
                        rows = conn.execute(sql, (cutoff_ts,)).fetchall()
                else:
                    conn = main_mod.init_db()
                    rows = conn.execute(sql, (cutoff_ts,)).fetchall()
                for r in rows:
                    vals = [r[i] for i in range(7)]
                    db_news_rows.append(
                        f"[{vals[0]}] {vals[1]} ({vals[2]} | {vals[3]}) | Cat: {vals[4]} | Score: {int(vals[5]):+d} | {str(vals[6])[:140]}"
                    )
            except Exception as exc:
                db_news_rows.append(f"(DB read note: {exc})")
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

        pdf_ok_cnt = sum(1 for e in news_ev if e.get("pdf_ok"))
        quant_cnt = sum(1 for e in news_ev if e.get("quant_filing"))
        zero_guard_cnt = sum(1 for e in news_ev if e.get("quant_filing") and e.get("score") == 0)

        lines: List[str] = [
            "========================================================================",
            f"DEEPX BOT A-TO-Z FORENSIC AUDIT REPORT (Last {days} Day(s))",
            f"Generated: {now_ist.strftime('%Y-%m-%d %H:%M:%S IST')}",
            "========================================================================",
            "",
            "[1] LIVE F&O SNIPER DIAGNOSTICS (TODAY)",
            f"- Nifty Regime: {getattr(self.sniper, 'nifty_regime', 'N/A')} ({getattr(self.sniper, 'nifty_chg_pct', 0.0):+.2f}%)",
            f"- India VIX: {getattr(self.sniper, 'india_vix', 0.0):.2f} | IV Rank: {getattr(self.sniper, 'iv_rank_pct', 0.0):.1f}%",
            f"- Scans Run: {diag.get('scans', 0)} | Stocks Checked: {diag.get('stocks_checked', 0)}",
            f"- Engine Hits: {diag.get('engine_hits', 0)} | Score Pass: {diag.get('score_pass', 0)}",
            f"- Highest Score Seen: {diag.get('best_score_seen', 0)}/100 ({diag.get('best_sym_seen', 'None')})",
            f"- Top Strike Reject: {diag.get('top_reject', 'None')}",
            f"- Active 6-Pool Mix: {json.dumps(diag.get('pool_counts', {}))}",
            f"- Current Watchlist ({len(wl)}): {', '.join(wl)}",
            f"- Alerts Sent Today: {getattr(self.sniper, 'alerts_sent_today', 0)} | Active Open Trades: {len(getattr(self.sniper, 'active_trades', {}))}",
            f"- NSE Option Chain Last Error: {getattr(getattr(self.sniper, 'nse', None), 'last_oc_error', '') or 'NONE (OK)'}",
            "",
            "[2] F&O TRADES EXECUTED & CLOSED",
        ]
        if fno_open or fno_close:
            for e in fno_open:
                lines.append(f"  OPEN  [{e['ist']}] {e['symbol']} {e['opt']} ({e['engine']}) | Tier: {e['tier']} | Entry: Rs {e['entry']} | Score: {e['score']} | Reasons: {e['reasons']}")
            for e in fno_close:
                lines.append(f"  CLOSE [{e['ist']}] {e['symbol']} {e['opt']} ({e['engine']}) | {e['entry']}->{e['exit']} | PnL: {e['pnl_pct']:+.1f}% (Rs {e['pnl_inr']:+,.0f}) | {e['reason']}")
        else:
            lines.append("  (No F&O sniper trades executed in this window)")

        lines.extend([
            "",
            f"[3] NEWS & IMPACT SCORE TELEMETRY (Logged: {len(news_ev)} | Quant Filings: {quant_cnt} | PDF Verified: {pdf_ok_cnt} | Zero-Guess Blocked: {zero_guard_cnt})",
        ])
        for e in news_ev[-120:]:
            pdf_tag = "PDF_OK" if e.get("pdf_ok") else ("NO_PDF" if e.get("quant_filing") else "TEXT")
            lines.append(
                f"  [{e['ist']}] {e['company']} ({e['ticker']} | {e['mcap']}) | Score: {int(e['score']):+d} | {pdf_tag} | {e['cat']} | {e['source']}"
            )
            lines.append(f"      Title: {e['title']}")
            lines.append(f"      Summary: {e['summary']}")

        lines.extend(["", f"[4] MAIN BOT DIGEST_QUEUE SNAPSHOT ({len(db_news_rows)} items)"])
        lines.extend(f"  {row}" for row in db_news_rows)

        lines.extend([
            "",
            "[5] AI BRAIN WEIGHTS & FAILURE TAGS",
            f"  Weights: {json.dumps(brain_data.get('weights', {}))}",
            f"  Failure Tags: {json.dumps(brain_data.get('failure_tags', {}))}",
            f"  Engine Stats: {json.dumps(brain_data.get('stats', {}))}",
            f"  Consecutive Losses: {brain_data.get('consecutive_losses', 0)}",
        ])

        if res_ev:
            lines.extend(["", f"[6] EXPRESS F&O RESULTS LOG ({len(res_ev)})"])
            for e in res_ev[-40:]:
                lines.append(f"  [{e['ist']}] {e}")

        if err_ev:
            lines.extend(["", f"[7] ERRORS / WARNINGS ({len(err_ev)})"])
            for e in err_ev[-30:]:
                lines.append(f"  [{e['ist']}] {e}")

        full_text = "\n".join(lines)
        summary_html = (
            f"📋 <b>DEEPX A-TO-Z AUDIT READY (Last {days}d)</b>\n"
            f"• <b>News Scored:</b> {len(news_ev)} (PDF Verified: {pdf_ok_cnt}, Zero-Guess Blocked: {zero_guard_cnt})\n"
            f"• <b>F&amp;O Scans Today:</b> {diag.get('scans', 0)} | Engine Hits: {diag.get('engine_hits', 0)} | Top Score: {diag.get('best_score_seen', 0)}/100\n"
            f"• <b>Trades:</b> {len(fno_open)} Opened / {len(fno_close)} Closed\n"
            f"• <b>Top Reject:</b> <code>{diag.get('top_reject', 'None')}</code>\n\n"
            f"📎 <i>Poori A-to-Z .txt file upar/niche attach hai — ise Gemini chat mein upload kar de full cross-verification ke liye!</i>"
        )
        return full_text, summary_html

    def export_and_send_audit(self, chat_id: str, days: int = 1, trigger: str = "MANUAL") -> None:
        full_text, summary_html = self.build_audit_text(days=days)
        fname = f"deepx_audit_{datetime.now(IST).strftime('%Y-%m-%d')}_{days}d.txt"
        tok = self._get_bot_token()
        main_mod = sys.modules.get("__main__")
        send_fn = getattr(main_mod, "send_telegram_text", None) if main_mod is not None else None

        sent_doc = False
        if tok:
            try:
                url = f"https://api.telegram.org/bot{tok}/sendDocument"
                resp = requests.post(
                    url,
                    data={"chat_id": str(chat_id), "caption": f"DeepX A-to-Z Audit ({days}d | {trigger})"},
                    files={"document": (fname, full_text.encode("utf-8"), "text/plain")},
                    timeout=15.0,
                )
                sent_doc = resp.status_code == 200
            except Exception as exc:
                logger.debug("Audit sendDocument error: %s", exc)

        if send_fn is not None:
            send_fn(str(chat_id), summary_html)
            if not sent_doc:
                send_fn(str(chat_id), f"<pre>{full_text[:3700]}</pre>")


def attach(sniper: Any) -> BotAuditor:
    return BotAuditor(sniper)