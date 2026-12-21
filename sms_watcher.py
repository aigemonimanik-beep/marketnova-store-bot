#!/usr/bin/env python3
"""Auto-deposit watcher for Developer Store mini app.

Reuses the owner's existing SMS-forwarder -> private Telegram channel ->
sell bot (@MarketNovaShopBot) pipeline WITHOUT touching the sell bot:
this process only READS the sell bot's data.json (atomic-replace writes,
safe to read) sms_records, syncs them to Firestore devstore_sms, and
auto-approves pending devstore deposits only on exact full-amount +
new TrxID match. Owner rule (2026-12-20): phone/data on -> exact SMS
match confirms within ~1 minute; phone/data off -> no SMS can arrive,
so an unmatched deposit is NEVER auto-rejected (owner rule
2026-12-20 15:34: SMS match -> auto-approve; SMS no match -> admin
rejects manually by hand only). It stays pending indefinitely with a
wait message, and an exact match at any time approves it. A TrxID submitted a second time
(same app, already-used SMS, or already present in sell-bot deposits)
is cancelled immediately and can never confirm, even if auto-deposit
is switched off (manual queue) -- it never sits pending for approval.
"""
import base64, hashlib, hmac, io, json, os, sys, time, subprocess, traceback, urllib.request, uuid, zipfile, threading
from xml.sax.saxutils import escape as xml_escape
from datetime import datetime, timezone, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fsutil import (fs_get, fs_list, fs_put, fs_delete, change_balance,
                    fs_get_fields, fs_list_fields, fs_query, fs_put_known, fs_recent, fs_latest_ut, fs_get_many, fs_recent_full)

SELL_DATA = os.environ.get("SELL_DATA", "/home/hatch/workspace/telegram-bot-live/data.json")
ADMIN_ID = "7570899892"
ADMIN_TG_ID = "7169508726"  # owner admin inbox (2026-12-20)
# Owner's existing sell-bot admin group/private payment channel: the same
# place sell-bot deposit audit notifications and PAYMENT_SMS posts arrive.
# Owner asked (2026-12-18) approved-deposit notifications go THERE, not
# only to him personally. No new bot wanted; link only.
NOTIFY_GROUP_ID = "-1005949609069"
METHOD_NAMES = {"bkash": "বিকাশ", "nagad": "নগদ", "rocket": "রকেট",
                "binance": "Binance"}
TG_HELPER = "/home/hatch/workspace/custom-connectors/custom.telegram/bin/telegram.py"
LOG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "watcher.log")
Dhaka = timezone(timedelta(hours=6))

def log(msg):
    line = f"{datetime.now(Dhaka).isoformat()} {msg}"
    print(line, flush=True)
    try:
        with open(LOG, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    except Exception:
        pass

def notify_group(text):
    """Send to the owner's sell-bot admin group. Returns True on API ok."""
    try:
        r = subprocess.run(["python3", TG_HELPER, "sendMessage",
                            NOTIFY_GROUP_ID, text],
                           timeout=30, capture_output=True, text=True)
        out = r.stdout or ""
        # Helper prints the Bot API result object (message_id...) on success.
        ok = ('"message_id"' in out or '"ok": true' in out
              or '"ok":true' in out)
        if not ok:
            log(f"group notify FAILED rc={r.returncode} out={(r.stdout or '')[:200]} err={(r.stderr or '')[:200]}")
        return ok
    except Exception as e:
        log(f"group notify error: {e}")
        return False

def approved_text(dep, auto):
    method = METHOD_NAMES.get(dep.get("method"), dep.get("method") or "")
    return (f"✅ ডেভেলপার স্টোর: ডিপোজিট অনুমোদন হয়ে গেছে!\n"
            f"💰 পরিমাণ: ৳{dep.get('approvedAmount', dep.get('amount'))} · {method}\n"
            f"🧾 TrxID: {dep.get('txn')}\n"
            f"👤 ইউজার: {dep.get('userName') or dep.get('uid')}"
            + (f" ({dep.get('userPhone')})" if dep.get("userPhone") else "")
            + ("\n🤖 অটোমেটিক (SMS-এর সাথে মিলে গেছে)" if auto
               else "\n✋ ম্যানুয়ালি অ্যাপ্রুভ করা হয়েছে"))

_sell_missing_logged = False
def read_sell():
    """GitHub-safe: sell-bot data.json exists only on the owner's local
    host. On GitHub Actions it is absent -- return {} so deposit
    matching still runs from devstore_sms (synced locally by
    sms_sync_only) instead of crashing the whole deposit cycle.
    Cross-shop sell-bot TrxID claims arrive via devstore_sms
    usedByDepositId='sell-bot' marking, so no guard is lost."""
    global _sell_missing_logged
    try:
        with open(SELL_DATA, encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else {}
    except (FileNotFoundError, NotADirectoryError):
        if not _sell_missing_logged:
            _sell_missing_logged = True
            log("sell data.json not on this host (GitHub) -- matching from devstore_sms only")
        return {}
    except Exception as e:
        log(f"read_sell error (treating as empty): {e}")
        return {}

def sync_sms(sell):
    """Copy sell-bot sms_records into devstore_sms (keyed by TXN upper).

    Records that already existed before this watcher first ran are marked
    pre-existing and can never auto-credit here (stale-money guard); only
    SMS arriving after the watermark count. Watermark persists across
    restarts, so SMS arriving during watcher downtime still match.
    2026-12-20 fast path: records at/before the watermark are never
    re-read or re-checked (they can never credit), and existence is a
    direct doc get instead of listing the whole SMS collection."""
    if not sell:
        return 0  # GitHub host: local sms_sync_only owns SMS sync
    state = fs_get_fields("devstore_settings", "watcher",
                          ["smsWatermark"], fresh=True) or {}
    watermark = state.get("smsWatermark")
    first_run = not watermark
    if first_run:
        watermark = datetime.now(Dhaka).isoformat()
    added = 0
    for r in sell.get("sms_records", []):
        txn = str(r.get("txn") or "").strip()
        if not txn:
            continue
        stale = bool(r.get("at")) and str(r["at"]) <= watermark
        if stale and not first_run:
            continue
        if fs_get_fields("devstore_sms", txn.upper(),
                         ["usedByDepositId"], fresh=True):
            continue
        fs_put("devstore_sms", txn.upper(), {
            "txn": txn, "amount": float(r["amount"]) if r.get("amount") is not None else None,
            "method": r.get("method"), "at": r.get("at"),
            "usedByDepositId": "pre-existing" if stale else "",
            "source": "sell-bot-sms-feed"})
        added += 1
    if first_run:
        fs_put("devstore_settings", "watcher", {"smsWatermark": watermark},
               mask=["smsWatermark"])
    if added:
        log(f"synced {added} SMS record(s) (first_run={first_run})")
    # Cross-shop guard that also works on GitHub: the local sync process
    # can see sell-bot deposits, GitHub cannot. When the set of sell-bot
    # TrxIDs changes, mark any matching SMS as used by the sell bot, so
    # the GitHub watcher cancels a second claim here instead of paying
    # the same payment twice. Never overwrites a devstore claim.
    global _sell_txn_fingerprint
    try:
        _sell_txn_fingerprint
    except NameError:
        _sell_txn_fingerprint = None
    sell_txns = frozenset(
        str(d.get("txn") or "").strip().upper()
        for d in sell.get("deposits", [])
        if d.get("status") in ("pending", "approved")
        and str(d.get("txn") or "").strip())
    if sell_txns != _sell_txn_fingerprint:
        for r in sell.get("sms_records", []):
            txn_up = str(r.get("txn") or "").strip().upper()
            if not txn_up or txn_up not in sell_txns:
                continue
            cur = fs_get_fields("devstore_sms", txn_up,
                                ["usedByDepositId"], fresh=True)
            if cur is None:
                fs_put("devstore_sms", txn_up, {
                    "txn": str(r.get("txn")).strip(),
                    "amount": float(r["amount"]) if r.get("amount") is not None else None,
                    "method": r.get("method"), "at": r.get("at"),
                    "usedByDepositId": "sell-bot",
                    "source": "sell-bot-sms-feed"})
                log(f"sms {txn_up} marked used by sell bot (cross-shop guard)")
            elif not cur.get("usedByDepositId"):
                fs_put("devstore_sms", txn_up,
                       {"usedByDepositId": "sell-bot"},
                       mask=["usedByDepositId"])
                log(f"sms {txn_up} marked used by sell bot (cross-shop guard)")
        _sell_txn_fingerprint = sell_txns
    return added

DEP_FIELDS = ["uid", "userName", "userPhone", "method", "amount", "txn",
              "status", "auto", "suspicious", "autoRejected",
              "createdAt", "decidedAt", "groupNotified", "approvedAmount"]

def pending_deposits():
    return fs_query("devstore_deposits", [("status", "pending")],
                    DEP_FIELDS, limit=200)

_dup_checked_ids = set()

def _maybe_bad_alert(dep, reason):
    """Repeated fake/wrong deposit alert to admin (2026-12-21): count
    this user's duplicate/suspicious deposits; at 3,6,9... notify
    admin inbox once (CAS flag on this deposit)."""
    try:
        uid = dep.get("uid")
        if not uid:
            return
        rows = fs_query("devstore_deposits", [("uid", uid)],
                        ["status", "duplicateRejected", "suspicious"], limit=200)
        bad = sum(1 for r in rows if r.get("duplicateRejected") or r.get("suspicious"))
        if bad < 3 or bad % 3 != 0:
            return
        # claim once: only the host that stamps badAlertCount sends
        fs_put("devstore_deposits", dep["id"], {"badAlertCount": bad},
               mask=["badAlertCount"], precondition_ut=dep.get("_ut"))
        queue_bot_msg(f"🚨 বারবার ভুল/ভুয়া ডিপোজিট! (MarketNova Store)\n"
                      f"👤 {dep.get('userName') or uid} 🆔 {uid}\n"
                      f"মোট ভুল চেষ্টা: {bad} বার\nশেষ কারণ: {reason}\n"
                      f"🧾 TrxID: {dep.get('txn')}\nসাবধান থাকুন ভাই।")
        log(f"bad-deposit alert user={uid} count={bad}")
    except Exception as e:
        log(f"bad-deposit alert skipped: {e}")


def _cancel_duplicate(dep, reason):
    """Second submit of a TrxID: cancel now, never confirm, never leave
    pending where a manual approve could still credit it. CAS claim so
    an already-decided deposit is never flipped."""
    try:
        fs_put("devstore_deposits", dep["id"],
               {"status": "rejected", "autoRejected": True,
                "duplicateRejected": True, "suspicious": True,
                "suspiciousReason": reason,
                "decidedAt": datetime.now(Dhaka).isoformat()},
               mask=["status", "autoRejected", "duplicateRejected",
                     "suspicious", "suspiciousReason", "decidedAt"],
               precondition_ut=dep.get("_ut"))
    except Exception as e:
        log(f"deposit {dep['id']} duplicate-cancel skipped (already decided?): {e}")
        return False
    log(f"deposit {dep['id']} DUPLICATE-CANCELLED txn={dep.get('txn')} "
        f"user={dep.get('uid')} reason={reason}")
    notify_group(f"❌ ডেভেলপার স্টোর: ডুপ্লিকেট ডিপোজিট বাতিল হয়েছে\n"
                 f"💰 পরিমাণ: ৳{dep.get('amount')} · {METHOD_NAMES.get(dep.get('method'), dep.get('method') or '')}\n"
                 f"🧾 TrxID: {dep.get('txn')}\n"
                 f"👤 ইউজার: {dep.get('userName') or dep.get('uid')}\n"
                 f"একই TrxID দুইবার জমা দেওয়া হয়েছে, তাই দ্বিতীয়টা বাতিল। "
                 f"এটা কনফার্ম হবে না।")
    _maybe_bad_alert(dep, reason)
    return True

def _prior_duplicate(dep, txn_up):
    """Any earlier deposit in this app with the same TrxID (any status),
    or an already-approved one. Case variants checked like the app."""
    if dep["id"] in _dup_checked_ids:
        return None
    key = (str(dep.get("createdAt") or ""), str(dep["id"]))
    seen_ids = set()
    for variant in {str(dep.get("txn") or "").strip(), txn_up, txn_up.lower()}:
        if not variant:
            continue
        for other in fs_query("devstore_deposits", [("txn", variant)],
                              ["txn", "status", "createdAt"], limit=50):
            if other["id"] == dep["id"] or other["id"] in seen_ids:
                continue
            seen_ids.add(other["id"])
            if str(other.get("txn") or "").strip().upper() != txn_up:
                continue
            okey = (str(other.get("createdAt") or ""), str(other["id"]))
            if okey < key or other.get("status") == "approved":
                return other
    if len(_dup_checked_ids) > 5000:
        _dup_checked_ids.clear()
    _dup_checked_ids.add(dep["id"])
    return None

def match_deposits(sell, settings=None, pending=None):
    """Exact amount + new TrxID + method SMS match auto-approves.
    Duplicate TrxID (second submit / used SMS / sell-bot claim) is
    cancelled immediately, even when auto-deposit is off.
    Returns deposits still pending (manual admin reject only)."""
    if settings is None:
        settings = fs_get_fields("devstore_settings", "main",
                                 ["autoDeposit", "autoRejectMinutes"],
                                 fresh=True) or {}
    if pending is None:
        pending = pending_deposits()
    auto_on = bool(settings.get("autoDeposit", True))
    sell_txns = {str(d.get("txn") or "").strip().upper()
                 for d in sell.get("deposits", [])
                 if d.get("status") in ("pending", "approved")}
    still = []
    seen_txn = {}
    # Earliest submit first, so the first claim is the one that can
    # confirm and every later submit of that TrxID is the duplicate.
    for dep in sorted(pending,
                      key=lambda d: (str(d.get("createdAt") or ""),
                                     str(d.get("id") or ""))):
        txn_up = str(dep.get("txn") or "").strip().upper()
        if txn_up:
            if txn_up in seen_txn:
                _cancel_duplicate(dep, "same TrxID submitted twice")
                continue
            seen_txn[txn_up] = dep["id"]
            if txn_up in sell_txns:
                _cancel_duplicate(dep, "same TrxID already used in sell bot")
                continue
            if _prior_duplicate(dep, txn_up):
                _cancel_duplicate(dep, "same TrxID already submitted in this app")
                continue
        if dep.get("method") not in ("bkash", "nagad"):
            still.append(dep)
            continue
        sms = fs_get_fields("devstore_sms", txn_up,
                            ["txn", "amount", "method", "usedByDepositId"],
                            fresh=True) if txn_up else None
        if sms and sms.get("usedByDepositId") \
                and sms.get("usedByDepositId") != dep["id"]:
            # Consumed / pre-existing / sell-bot SMS: second claim.
            _cancel_duplicate(dep, "TrxID SMS already used")
            continue
        if not auto_on:
            still.append(dep)  # manual queue; duplicates already cancelled
            continue
        if not sms:
            still.append(dep)  # no SMS yet -> stays pending, never credits
            continue
        amount_ok = (sms.get("amount") is not None
                     and abs(float(sms["amount"]) - float(dep.get("amount") or 0)) < 0.01)
        method_ok = sms.get("method") == dep.get("method")  # exact method, empty never passes
        suspicious_reason = None
        if not amount_ok:
            suspicious_reason = f"amount mismatch SMS={sms.get('amount')} user={dep.get('amount')}"
        elif not method_ok:
            suspicious_reason = f"method mismatch SMS={sms.get('method')} user={dep.get('method')}"
        if suspicious_reason:
            if not dep.get("suspicious"):
                rows = fs_put("devstore_deposits", dep["id"],
                       {"suspicious": True, "suspiciousReason": suspicious_reason},
                       mask=["suspicious", "suspiciousReason"])
                if rows and isinstance(rows, list) and rows[0].get("updated_at"):
                    dep["_ut"] = rows[0]["updated_at"]
                dep["suspicious"] = True
                log(f"deposit {dep['id']} suspicious: {suspicious_reason}")
                notify_group(f"⚠️ ডেভেলপার স্টোর: সন্দেহজনক ডিপোজিট পেন্ডিংয়ে রাখা হয়েছে\n"
                             f"💰 পরিমাণ: ৳{dep.get('amount')} · {METHOD_NAMES.get(dep.get('method'), dep.get('method') or '')}\n"
                             f"🧾 TrxID: {dep.get('txn')}\n"
                             f"👤 ইউজার: {dep.get('userName') or dep.get('uid')}\n"
                             f"কারণ: {suspicious_reason}\nঅ্যাডমিন প্যানেলে দেখে অ্যাপ্রুভ/রিজেক্ট করুন।")
                _maybe_bad_alert(dep, suspicious_reason)
            still.append(dep)
            continue
        sms_now = fs_get_fields("devstore_sms", txn_up,
                                ["usedByDepositId"], fresh=True)
        if sms_now and sms_now.get("usedByDepositId") \
                and sms_now.get("usedByDepositId") != dep["id"]:
            _cancel_duplicate(dep, "TrxID SMS already used")
            continue
        # exact match -> CLAIM first (CAS on updateTime): only the claimer
        # credits, so a double run/manual approve can never double-credit.
        now = datetime.now(Dhaka).isoformat()
        try:
            fs_put("devstore_deposits", dep["id"],
                   {"status": "approved", "auto": True, "suspicious": False,
                    "decidedAt": now, "groupNotified": True},
                   mask=["status", "auto", "suspicious", "decidedAt", "groupNotified"],
                   precondition_ut=dep.get("_ut"))
        except Exception as e:
            log(f"deposit {dep['id']} claim failed (already decided?): {e}")
            continue
        try:
            nb = change_balance(dep["uid"], float(dep["amount"]), allow_negative=True,
                                reason="auto-deposit", ref=dep["id"])
        except Exception as e:
            log(f"deposit {dep['id']} credit failed, reverting to pending: {e}")
            try:
                fs_put("devstore_deposits", dep["id"], {"status": "pending"},
                       mask=["status"])
            except Exception:
                pass
            still.append(dep)
            continue
        fs_put("devstore_sms", txn_up, {"usedByDepositId": dep["id"]},
               mask=["usedByDepositId"])
        log(f"deposit {dep['id']} AUTO-APPROVED ৳{dep['amount']} txn={dep['txn']} user={dep['uid']} newbal={nb}")
        notify_group(approved_text(dep, auto=True))
    return still


# --- SMS feed freshness guard (2026-12-20) ---
# bKash/Nagad SMS reach us only via owner's phone -> sell bot -> local
# sms_sync_only -> devstore_sms. If that feed is down, "no SMS match"
# proves nothing, so auto-rejecting would falsely reject real payments.
# sms_sync_only stamps smsFeedBeat every ~30s; if stale (>90s) unmatched
# deposits stay pending forever (duplicates still cancel, exact
# matches still approve; unmatched are manual-reject only, never
# auto-rejected -- owner rule 2026-12-20 15:34).
SMS_FEED_STALE_SECONDS = 90
_feed_state = {"stale": None, "fresh_since": None, "notified": False}

def _sms_feed_status():
    """(fresh: bool, fresh_since: datetime|None)"""
    now = datetime.now(timezone.utc)
    try:
        w = fs_get_fields("devstore_settings", "watcher",
                          ["smsFeedBeat", "smsFeedFreshSince"], fresh=True) or {}
    except Exception as e:
        log(f"sms feed check error: {e}")
        return False, None
    beat = _parse_ts(w.get("smsFeedBeat")) if "_parse_ts" in globals() else None
    if beat is None:
        try:
            beat = datetime.fromisoformat(str(w.get("smsFeedBeat")).replace("Z", "+00:00"))
        except Exception:
            beat = None
    if beat is not None and beat.tzinfo is None:
        beat = beat.replace(tzinfo=timezone.utc)
    fresh = bool(beat and (now - beat).total_seconds() <= SMS_FEED_STALE_SECONDS)
    if fresh:
        if _feed_state["stale"]:
            _feed_state["fresh_since"] = now
            _feed_state["notified"] = False
            try:
                fs_put("devstore_settings", "watcher",
                       {"smsFeedFreshSince": now.isoformat()},
                       mask=["smsFeedFreshSince"])
            except Exception:
                pass
            log("sms feed back fresh; matching resumes")
        elif _feed_state["fresh_since"] is None:
            fs_since = None
            try:
                fs_since = datetime.fromisoformat(
                    str(w.get("smsFeedFreshSince")).replace("Z", "+00:00"))
                if fs_since.tzinfo is None:
                    fs_since = fs_since.replace(tzinfo=timezone.utc)
            except Exception:
                fs_since = None
            # Unknown return time: be safe, window starts now.
            _feed_state["fresh_since"] = fs_since or now
    else:
        if not _feed_state["stale"]:
            log(f"sms feed STALE (last beat {w.get('smsFeedBeat')}); "
                f"deposits stay pending (never auto-rejected)")
        if not _feed_state["notified"]:
            _feed_state["notified"] = True
            notify_group("⚠️ ডেভেলপার স্টোর: SMS ফিড বন্ধ আছে\n"
                         "ডিপোজিট পেন্ডিং আছে, অটো বাতিল হবে না। ফোন চালু + "
                         "ডেটা অন আছে কিনা দেখুন। ফিড ফিরলে SMS মিললে "
                         "অটো কনফার্ম হবে; না মিললে অ্যাডমিন নিজে হাতে "
                         "রিজেক্ট করবেন।")
    _feed_state["stale"] = not fresh
    return fresh, _feed_state["fresh_since"]

def expire_deposits(settings=None, pending=None):
    """DISABLED by owner rule (2026-12-20 15:34): SMS match -> auto
    approve; SMS no match -> admin rejects MANUALLY by hand only.
    Unmatched deposits are NEVER auto-rejected, at any age -- they stay
    pending indefinitely until an exact SMS match approves them or the
    admin rejects them in the panel. (Duplicate TrxID second submits
    are still cancelled immediately in match_deposits, per owner's
    earlier order.) Kept as a no-op so deposit_cycle stays unchanged.
    settings.autoRejectMinutes is now ignored."""
    return

def notify_manual_approvals():
    """Manual approvals happen in the web admin panel (Firestore only), so
    the watcher spots newly approved deposits and posts them to the group
    once (groupNotified flag prevents repeats)."""
    for dep in fs_query("devstore_deposits", [("status", "approved")],
                        DEP_FIELDS, limit=500):
        if dep.get("groupNotified"):
            continue
        if notify_group(approved_text(dep, auto=bool(dep.get("auto")))):
            fs_put("devstore_deposits", dep["id"], {"groupNotified": True},
                   mask=["groupNotified"])
            log(f"deposit {dep['id']} approval notified to group")

def notify_hosted_orders():
    """Hosted/live orders: buyer submitted info/docs in the app; notify the
    owner's group once (groupNotified flag) so he can host manually and
    submit the live link from admin. Coding-file orders deliver instantly
    in-app and need no notification/approve."""
    for o in fs_query("devstore_orders", [("option", "host")],
                        ["option","groupNotified","title","price","userName","uid","buyerInfo","buyerDocs"], limit=200):
        if o.get("groupNotified"):
            continue
        lines = ["🚀 ডেভেলপার স্টোর: হোস্টসহ লাইভ অর্ডার এসেছে",
                 f"📦 প্রোডাক্ট: {o.get('title')}",
                 f"💰 দাম: ৳{o.get('price')}",
                 f"👤 ক্রেতা: {o.get('userName') or o.get('uid')}"]
        for x in (o.get("buyerInfo") or []):
            lines.append(f"• {x.get('label')}: {x.get('value')}")
        docs = o.get("buyerDocs") or []
        if docs:
            lines.append("📎 ডকুমেন্ট: " + ", ".join(
                str(d.get("label")) for d in docs) + " (অ্যাডমিন প্যানেলের অর্ডারে দেখুন)")
        lines.append("হোস্ট করে অ্যাডমিন প্যানেল → 🧾 অর্ডার থেকে ডেলিভারি দিন (ওয়েবসাইট/মিনি অ্যাপে ইউজার+অ্যাডমিন লিংক, টেলিগ্রাম বট/টুলসে শুধু মেসেজ)।")
        if notify_group("\n".join(lines)):
            fs_put("devstore_orders", o["id"], {"groupNotified": True},
                   mask=["groupNotified"])
            log(f"hosted order {o['id']} notified to group")

# ---------- sell-product stock protection + delivery ----------
# Stock pieces are stored encrypted (enc1:...) in devstore_sellstock; the key
# lives only in stock-key.txt here and in the secret admin page. Public
# Firestore reads therefore reveal only ciphertext + counts. Delivery is
# claimed/decrypted here and sent to the buyer via @MarketNovaOfficialBot.
DEVSTORE_TG_HELPER = "/home/hatch/workspace/custom-connectors/custom.telegram-devstore/bin/telegram.py"

def stock_key():
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                               "stock-key.txt"), encoding="utf-8") as fh:
            return base64.b64decode(fh.read().strip())
    except Exception:
        return None

def _xor_stream(key, nonce, data):
    out = bytearray(len(data)); done = 0; ctr = 0
    while done < len(data):
        ks = hashlib.sha256(key + nonce + ctr.to_bytes(4, "big")).digest()
        for b in ks:
            if done >= len(data): break
            out[done] = data[done] ^ b; done += 1
        ctr += 1
    return bytes(out)

def decrypt_piece(enc):
    key = stock_key()
    if not key or not str(enc).startswith("enc1:"):
        return str(enc)
    try:
        _, nonce_b64, tag, cipher_b64 = str(enc).split(":", 3)
        nonce = base64.b64decode(nonce_b64); cipher = base64.b64decode(cipher_b64)
        expect = base64.b64encode(
            hmac.new(key, nonce + cipher, hashlib.sha256).digest()[:16]).decode()
        if not hmac.compare_digest(expect, tag):
            return None
        return _xor_stream(key, nonce, cipher).decode("utf-8")
    except Exception:
        return None

def encrypt_piece(text):
    key = stock_key()
    nonce = os.urandom(12)
    cipher = _xor_stream(key, nonce, str(text).encode("utf-8"))
    tag = base64.b64encode(
        hmac.new(key, nonce + cipher, hashlib.sha256).digest()[:16]).decode()
    return "enc1:%s:%s:%s" % (base64.b64encode(nonce).decode(), tag,
                              base64.b64encode(cipher).decode())

def make_xlsx(rows):
    def col(i):
        s = ""; i += 1
        while i:
            i, m = divmod(i - 1, 26); s = chr(65 + m) + s
        return s
    sheet_rows = "".join(
        '<row r="%d">%s</row>' % (ri + 1, "".join(
            '<c r="%s%d" t="inlineStr"><is><t>%s</t></is></c>'
            % (col(ci), ri + 1, xml_escape(str(c)))
            for ci, c in enumerate(r)))
        for ri, r in enumerate(rows))
    files = {
        "[Content_Types].xml": '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/></Types>',
        "_rels/.rels": '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>',
        "xl/workbook.xml": '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Accounts" sheetId="1" r:id="rId1"/></sheets></workbook>',
        "xl/_rels/workbook.xml.rels": '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>',
        "xl/worksheets/sheet1.xml": '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>%s</sheetData></worksheet>' % sheet_rows,
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return buf.getvalue()

APP_URL = "https://aigemonimanik-beep.github.io/marketnova-store/"
BUYER_DM_SINCE = "2026-12-19T05:37:42+00:00"  # only new orders get buyer DMs, no spam to old buyers
STORE_NOTE = "\n\n📩 প্রোডাক্ট লিংকের ভিতরে আছে।\nনিচের বাটনে টিপ দিন।"

def store_markup():
    return {"inline_keyboard": [[
        {"text": "🛒 স্টোর খুলুন", "web_app": {"url": APP_URL}, "style": "success"},
        {"text": "🧾 হিস্ট্রিতে দেখুন", "web_app": {"url": APP_URL + "?page=history"}, "style": "primary"},
    ]]}

_TG_TLS = threading.local()
_TG_SURROGATE = [None]
def _tg_surrogate():
    if _TG_SURROGATE[0] is None:
        sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
        from dynamic_credentials import dynamic_credential_entry
        _TG_SURROGATE[0] = dynamic_credential_entry("custom.telegram-devstore")["surrogate"]
    return _TG_SURROGATE[0]
def _tg_session():
    import requests as _rq
    sess = getattr(_TG_TLS, "sess", None)
    if sess is None:
        sess = _rq.Session(); _TG_TLS.sess = sess
    return sess
def _tg_api(method, payload):
    # Keep-alive session: fresh TLS per send cost ~0.5-1s (2026-12-20).
    try:
        r = _tg_session().post(
            f"https://api.telegram.org/bot{_tg_surrogate()}/{method}",
            json=payload, timeout=(5, 30), allow_redirects=False)
        return r.json()
    except Exception:
        try: _TG_TLS.sess.close()
        except Exception: pass
        _TG_TLS.sess = None
        raise

def send_buyer_text(tg_id, text, parse_mode=None, markup=True):
    # Retry once on transient Telegram errors; log the API error
    # description (never the message/piece contents) so a rejected
    # delivery is never silent again (2026-12-20: >4096-char message
    # was rejected and ok=False was swallowed, product never arrived).
    payload = {"chat_id": int(tg_id), "text": text}
    if markup:
        payload["reply_markup"] = store_markup()
    if parse_mode:
        payload["parse_mode"] = parse_mode
    for attempt in range(2):
        try:
            result = _tg_api("sendMessage", payload)
            if result.get("ok"):
                return True
            log("buyer DM rejected: %s %s" % (result.get("error_code"),
                                              str(result.get("description"))[:160]))
            retry_after = ((result.get("parameters") or {}).get("retry_after"))
            if attempt == 0 and (result.get("error_code") == 429
                                 or int(result.get("error_code") or 0) >= 500):
                time.sleep(min(5, float(retry_after or 2)))
                continue
            return False
        except Exception as e:
            log(f"buyer DM failed: {e}")
            if attempt == 0:
                time.sleep(1)
                continue
            return False
    return False

def send_buyer_document(tg_id, filename, content, caption, mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"):
    try:
        surrogate = _tg_surrogate()
        boundary = "----devstore" + uuid.uuid4().hex
        parts = []
        for name, value in (("chat_id", str(tg_id)), ("caption", caption), ("reply_markup", json.dumps(store_markup()))):
            parts.append(("--%s\r\nContent-Disposition: form-data; name=\"%s\"\r\n\r\n%s\r\n"
                          % (boundary, name, value)).encode("utf-8"))
        parts.append(("--%s\r\nContent-Disposition: form-data; name=\"document\"; filename=\"%s\"\r\n"
                      "Content-Type: %s\r\n\r\n"
                      % (boundary, filename, mime)).encode("utf-8"))
        parts.append(content)
        parts.append(("\r\n--%s--\r\n" % boundary).encode("utf-8"))
        r = _tg_session().post(
            f"https://api.telegram.org/bot{surrogate}/sendDocument",
            data=b"".join(parts),
            headers={"Content-Type": "multipart/form-data; boundary=" + boundary},
            timeout=(5, 60), allow_redirects=False)
        return bool(r.json().get("ok"))
    except Exception as e:
        log(f"buyer document failed: {e}")
        return False

def order_explain(order, how):
    return "📩 প্রোডাক্ট লিংকের ভিতরে আছে।"

# ---------- copyable delivery messages (2026-12-20 owner order) ----------
# Every piece separately in its own <code> block = one-tap copy in
# Telegram, all pieces in one place, numbered, header says how many
# pieces + price + total. Long orders split into consecutive messages
# under Telegram's 4096-char limit instead of being rejected whole.
ORDER_DM_SINCE = "2026-12-20T16:17:00+00:00"  # order-placed DM only for new orders

def _bn(n):
    return "".join("০১২৩৪৫৬৭৮৯"[int(c)] if c.isdigit() else c for c in str(n))

def _money(v):
    try:
        f = float(v)
    except Exception:
        return str(v or 0)
    return ("%g" % f)

def order_summary_lines(order, qty=None):
    title = order.get("title") or "প্রোডাক্ট"
    q = qty if qty is not None else order.get("qty")
    lines = ["📦 %s" % title]
    if order.get("planLabel"):
        lines.append("🏷️ প্ল্যান: %s" % order["planLabel"])
    if q:
        lines.append("🧾 কত পিস: %s পিস" % _bn(q))
    unit = order.get("unitPrice") or order.get("planPrice")
    if unit and q and int(q) > 1:
        lines.append("💰 প্রতি পিস: ৳%s" % _money(unit))
    if order.get("price") is not None:
        lines.append("💵 মোট টাকা: ৳%s" % _money(order.get("price")))
    return lines

def split_pieces(items):
    """Manual paste of many lines in one item -> one piece per line."""
    items = [str(x) for x in (items or []) if str(x).strip()]
    if len(items) == 1 and "\n" in items[0]:
        lines = [ln.strip() for ln in items[0].splitlines() if ln.strip()]
        if len(lines) > 1:
            return lines
    return items

def build_delivery_messages(order, items, limit=3900):
    """Header + numbered separate <code> blocks; split under limit."""
    import html as _html
    items = split_pieces(items)
    header = ("✅ ডেলিভারি হয়েছে\n"
              + "\n".join(order_summary_lines(order, qty=len(items)))
              + "\n📦 মোট %s পিস দেওয়া হয়েছে" % _bn(len(items))
              + "\n\n👇 প্রতিটা পিসে এক টিপ দিলেই কপি হবে:\n")
    blocks = []
    for i, x in enumerate(items):
        piece = str(x).replace("\t", " | ")
        block = "%s. <code>%s</code>" % (_bn(i + 1), _html.escape(piece))
        if len(block) > limit - 80:
            # One very long piece: chunk it, each chunk still copyable.
            room = max(200, limit - 120)
            chunks = [piece[j:j + room] for j in range(0, len(piece), room)]
            for ci, ch in enumerate(chunks):
                blocks.append("%s (%s/%s). <code>%s</code>"
                              % (_bn(i + 1), _bn(ci + 1), _bn(len(chunks)),
                                 _html.escape(ch)))
        else:
            blocks.append(block)
    msgs, cur = [], header
    for b in blocks:
        if len(cur) + len(b) + 1 > limit and cur != header:
            msgs.append(cur)
            cur = "👇 বাকি পিসগুলো (এক টিপে কপি):\n" + b
        elif len(cur) + len(b) + 1 > limit:
            msgs.append(cur)
            cur = b
        else:
            cur += ("\n" if not cur.endswith("\n") else "") + b
    msgs.append(cur + STORE_NOTE)
    return msgs

def parse_xlsx_pieces(content):
    """Owner-uploaded sheet file -> row pieces for copyable text.
    Best-effort stdlib parse (inlineStr + sharedStrings); [] on fail."""
    try:
        import xml.etree.ElementTree as ET
        zf = zipfile.ZipFile(io.BytesIO(content))
        shared = []
        if "xl/sharedStrings.xml" in zf.namelist():
            root = ET.fromstring(zf.read("xl/sharedStrings.xml"))
            for si in root:
                shared.append("".join(t.text or "" for t in si.iter()
                                      if t.tag.endswith("}t")))
        sheet = next(n for n in zf.namelist()
                     if n.startswith("xl/worksheets/") and n.endswith(".xml"))
        root = ET.fromstring(zf.read(sheet))
        rows = []
        for row in root.iter():
            if not row.tag.endswith("}row"):
                continue
            cells = []
            for c in row:
                if not c.tag.endswith("}c"):
                    continue
                if c.get("t") == "inlineStr":
                    cells.append("".join(t.text or "" for t in c.iter()
                                         if t.tag.endswith("}t")))
                elif c.get("t") == "s":
                    v = next((x.text for x in c if x.tag.endswith("}v")), None)
                    cells.append(shared[int(v)] if v is not None else "")
                else:
                    v = next((x.text for x in c if x.tag.endswith("}v")), "")
                    cells.append(v or "")
            cells = [c.strip() for c in cells if c and c.strip()]
            if cells:
                rows.append(" | ".join(cells))
        # Drop a header row if it looks like labels, keep everything else.
        return rows
    except Exception:
        return []


def _mark_async(col, doc_id, fields):
    """Mark sent flags AFTER the buyer already has the product: the
    DB write (~0.6s) must not delay delivery. Immediate thread, so a
    duplicate resend would need a crash inside that sub-second window."""
    def _run():
        try:
            if fs_get(col, doc_id, fresh=True) is not None:
                fs_put(col, doc_id, fields, mask=list(fields))
        except Exception as e: log(f"mark {col}/{doc_id} failed: {e}")
    threading.Thread(target=_run, daemon=True).start()

def deliver_sell_order(order, items, file_part=None):
    """items: plaintext rows. Send header + each piece as its own
    one-tap-copy <code> block, split under Telegram's limit. Buyer format is exclusive: sheet=file only, text=copy boxes only.
    file_part=(filename, content, mime) appends the file as last part.
    Progress (botSentParts) is saved after each part so a retry never
    re-sends parts the buyer already got."""
    items = split_pieces(items)
    tg_id = order.get("tgId")
    if not tg_id:
        user = fs_get("devstore_users", order.get("uid") or "") or {}
        tg_id = user.get("tgId")
    if not tg_id:
        # Guest without Telegram: plaintext in history is the only route.
        fs_put("devstore_orders", order["id"],
               {"deliveryText": "\n".join(items), "botSent": True},
               mask=["deliveryText", "botSent"])
        return True
    if file_part is None and order.get("deliveryFmt") == "sheet" and items:
        rows = [str(x).split("\t") for x in items]
        file_part = ("order-accounts.xlsx", make_xlsx(rows),
                     "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    # Buyer chose ONE format: sheet = file only, text = copy boxes only.
    # Empty fmt (manual orders, no card shown) keeps both.
    if order.get("deliveryFmt") == "sheet" and file_part:
        msgs = []
    elif order.get("deliveryFmt") == "text":
        file_part = None
        msgs = build_delivery_messages(order, items) if items else []
    else:
        msgs = build_delivery_messages(order, items) if items else []
    total_parts = len(msgs) + (1 if file_part else 0)
    done = int(order.get("botSentParts") or 0)
    if done >= total_parts and total_parts:
        done = 0  # stale progress from an older delivery shape
    for idx in range(done, total_parts):
        if idx < len(msgs):
            ok = send_buyer_text(tg_id, msgs[idx], parse_mode="HTML",
                                 markup=(idx == total_parts - 1))
        else:
            fname, content, mime = file_part
            caption = ("✅ ডেলিভারি হয়েছে\n"
                       + "\n".join(order_summary_lines(order, qty=len(items) or order.get("qty")))
                       + "\n📊 শিট ফাইলও দেওয়া হলো" + STORE_NOTE)[:1000]
            ok = send_buyer_document(tg_id, fname, content, caption, mime=mime)
        if not ok:
            log(f"delivery part {idx + 1}/{total_parts} failed order {order.get('id')}; will retry")
            return False
        if idx + 1 < total_parts:
            _mark_async("devstore_orders", order["id"],
                        {"botSentParts": idx + 1})
    _mark_async("devstore_orders", order["id"],
                {"botSent": True, "resendRequested": False, "botSentParts": 0,
                 "deliveryError": ""})
    return True

_catalog_pub_timer=[None]
def _schedule_catalog_publish():
    """Debounced catalog republish after stock changes, so the user app
    (which reads the catalog snapshot) never shows pre-sale stock."""
    try:
        if _catalog_pub_timer[0]:
            _catalog_pub_timer[0].cancel()
        t=threading.Timer(2.0, lambda: publish_catalog(force=True))
        t.daemon=True; t.start(); _catalog_pub_timer[0]=t
    except Exception:
        pass

def recount_stock(product_id):
    """stockCount := actual remaining pieces (serial stock, sell-bot style).
    Blind +/- increments drifted (845 pieces showed 1690); recount cannot."""
    try:
        chunks = fs_query("devstore_sellstock", [("productId", product_id)],
                          None, limit=500)
        n = sum(len(c.get("pieces") or []) for c in chunks)
        fs_put("devstore_sellproducts", product_id, {"stockCount": n},
               mask=["stockCount"])
        _schedule_catalog_publish()
        return n
    except Exception as e:
        log(f"stock recount failed {product_id}: {e}")
        return None

def claim_stock_pieces(product_id, qty):
    taken = []
    for _ in range(6):
        if len(taken) >= qty:
            break
        chunks = [c for c in fs_query("devstore_sellstock",
                  [("productId", product_id)], None, limit=200)
                  if c.get("pieces")]
        chunks.sort(key=lambda c: str(c.get("createdAt") or ""))
        progressed = False
        for ch in chunks:
            if len(taken) >= qty:
                break
            pieces = list(ch.get("pieces") or [])
            take = pieces[:qty - len(taken)]
            rest = pieces[len(take):]
            try:
                if rest:
                    fs_put_known("devstore_sellstock", ch["id"], ch,
                                 {"pieces": rest})
                else:
                    fs_delete("devstore_sellstock", ch["id"])
                taken.extend(take); progressed = True
            except Exception:
                progressed = True  # conflict: re-read and retry
                break
        if not progressed:
            break
    if taken:
        # Sold pieces -> sheet-sync exclusion, so a public Google Sheet
        # still containing them can never re-add them to stock.
        _sheet_record_sold(product_id, taken)
        # Synchronous recount: async thread left stockCount/display stale
        # after delivery (37 shown after 5+1 sold, 2026-12-21).
        recount_stock(product_id)
    return taken

# ---------- Google Sheet auto-sync for sell products (2026-12-21) ----------
# Owner items 1-2: a sell product may carry a public Google Sheet link
# (sheetLink; aliases sheetUrl/googleSheetLink). The sheet is READ-ONLY
# for us (public link, no Google login), so sold pieces can never be
# deleted from the owner's sheet itself; instead this sync keeps the
# store stock true: new sheet pieces are pulled in automatically, sheet
# pieces the owner removes from the sheet leave stock, and sold/admin-
# removed pieces are NEVER re-added even while they still sit in the
# sheet. Provenance + exclusion are hash->count maps (no plaintext) in a
# separate state doc devstore_settings/sheetSync__<productId> so they
# never bloat or leak through the public catalog snapshot; publish_
# catalog also strips the link fields from sellProducts.
# Runs where STOCK_KEY exists (local delivery_only thread every 90s;
# watcher full_cycle calls the same code, guarded by key presence, so
# the GitHub watcher without the key is a no-op). Per-product CAS claim
# in the state doc prevents double-add if two hosts ever both have key.
import re as _re
import urllib.parse as _urlparse
from collections import Counter as _Counter

SHEET_SYNC_INTERVAL = 90          # seconds between sync passes
_SHEET_CLAIM_TTL = 180            # sync claim expiry (crash safety)
_SHEET_SOLD_CAP = 60000           # soldHashes entries cap (oldest pruned)
_SHEET_INSTANCE = uuid.uuid4().hex[:12]
_sheet_sync_last = [0.0]
_sheet_link_cache = {}

def _sheet_link(prod):
    for k in ("sheetLink", "sheetUrl", "googleSheetLink"):
        v = str((prod or {}).get(k) or "").strip()
        if v:
            return v
    return ""

def _piece_hash(text):
    return hashlib.sha256(str(text).encode("utf-8")).hexdigest()[:32]

def _sheet_csv_url(link):
    """Public Google Sheet link -> CSV export URL. docs.google.com only,
    mirroring googleSheetCsvUrl() in the admin HTML."""
    u = str(link or "").strip()
    try:
        host = (_urlparse.urlparse(u).hostname or "").lower()
    except Exception:
        return ""
    if host != "docs.google.com":
        return ""
    m = _re.search(r"docs\.google\.com/spreadsheets/d/e/([A-Za-z0-9_-]+)", u)
    if m:
        return ("https://docs.google.com/spreadsheets/d/e/" + m.group(1)
                + "/pub?output=csv")
    m = _re.search(r"docs\.google\.com/spreadsheets/d/([A-Za-z0-9_-]+)", u)
    if not m:
        return ""
    gid = _re.search(r"[?#&]gid=(\d+)", u)
    return ("https://docs.google.com/spreadsheets/d/" + m.group(1)
            + "/export?format=csv" + ("&gid=" + gid.group(1) if gid else ""))

class _SheetRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        host = (_urlparse.urlparse(newurl).hostname or "").lower()
        if not (host == "docs.google.com" or host.endswith(".google.com")
                or host.endswith(".googleusercontent.com")):
            raise RuntimeError("sheet redirect to non-Google host blocked")
        return super().redirect_request(req, fp, code, msg, headers, newurl)

def _fetch_sheet_csv(link):
    """Fetch public sheet CSV text. Raises on any failure; caller must
    make NO stock change on error (fetch failure = no change)."""
    url = _sheet_csv_url(link)
    if not url:
        raise RuntimeError("not a docs.google.com sheet link")
    req = urllib.request.Request(url, headers={"User-Agent": "MarketNovaStore/1.0"})
    opener = urllib.request.build_opener(_SheetRedirectHandler())
    with opener.open(req, timeout=20) as r:
        ctype = (r.headers.get("Content-Type") or "").lower()
        raw = r.read(25 * 1024 * 1024 + 1)
    if len(raw) > 25 * 1024 * 1024:
        raise RuntimeError("sheet CSV too large")
    if "text/html" in ctype:
        raise RuntimeError("sheet is not public (HTML login page)")
    text = raw.decode("utf-8-sig")  # strict: corrupt bytes = no change
    if text.lstrip().startswith("<"):
        raise RuntimeError("sheet is not public (HTML response)")
    return text

def _parse_sheet_csv(text):
    """Mirror parseStockText(csv) in the admin HTML exactly, so hashes
    match pieces the owner already added from the same sheet: cells
    split on , \\t ; with quote handling, trimmed, piece = cells joined
    by tab, first-row header skipped. (Column A alone would NOT match
    existing stock pieces, which are whole-row tab-joined.)"""
    out = []
    lines = _re.split(r"\r?\n", str(text or ""))
    for i, ln in enumerate(lines):
        if not ln.strip():
            continue
        cells, cur, q, j = [], "", False, 0
        while j < len(ln):
            ch = ln[j]
            if q:
                if ch == '"':
                    if j + 1 < len(ln) and ln[j + 1] == '"':
                        cur += '"'; j += 1
                    else:
                        q = False
                else:
                    cur += ch
            elif ch == '"':
                q = True
            elif ch in ",\t;":
                cells.append(cur.strip()); cur = ""
            else:
                cur += ch
            j += 1
        cells.append(cur.strip())
        if not cells[0]:
            continue
        if (i == 0 and len(cells) >= 2
                and _re.match(r"^(email|e-mail|account|id|name|username|user|password|login|আইডি|নাম|অ্যাকাউন্ট)$", cells[0], _re.I)
                and _re.match(r"^(email|e-mail|account|id|name|username|user|password|login|পাসওয়ার্ড)$", cells[1] or "", _re.I)):
            continue
        out.append("\t".join(cells))
    return out

def _sheet_state_id(product_id):
    return "sheetSync__" + str(product_id)

def _sheet_state(product_id):
    return fs_get("devstore_settings", _sheet_state_id(product_id),
                  fresh=True) or {}

def _product_has_sheet_link(product_id):
    hit = _sheet_link_cache.get(product_id)
    if hit and time.time() - hit[0] < 30:
        return hit[1]
    try:
        prod = fs_get_fields("devstore_sellproducts", product_id,
                             ["sheetLink", "sheetUrl", "googleSheetLink"]) or {}
        has = bool(_sheet_link(prod))
    except Exception:
        has = False
    _sheet_link_cache[product_id] = (time.time(), has)
    return has

def _enc_piece_hash(enc):
    """Hash of a stock piece's plaintext, or None if it cannot be
    decrypted here (enc1: without/with wrong key). Plaintext pieces
    hash as themselves."""
    if str(enc).startswith("enc1:"):
        text = decrypt_piece(enc)
        if text is None or str(text).startswith("enc1:"):
            return None
        return _piece_hash(text)
    return _piece_hash(enc)

def _sheet_record_sold(product_id, enc_pieces, delta=1):
    """Record claimed (sold) pieces in the exclusion map at claim time,
    so sync never re-adds them while they remain in the owner's sheet.
    delta=-1 undoes it when claimed pieces are restored to stock.
    No-op without STOCK_KEY or sheet link; sync's disappearance
    detection backstops any miss (e.g. claim on a keyless host)."""
    try:
        if not product_id or not enc_pieces or not stock_key():
            return
        if not _product_has_sheet_link(product_id):
            return
        hashes = [h for h in (_enc_piece_hash(x) for x in enc_pieces) if h]
        if not hashes:
            return
        for _ in range(5):
            st = _sheet_state(product_id)
            if not st and delta < 0:
                return
            sold = dict(st.get("soldHashes") or {})
            prov = dict(st.get("sheetHashes") or {})
            for h in hashes:
                sold[h] = max(0, int(sold.get(h) or 0) + delta)
                if sold[h] == 0:
                    sold.pop(h, None)
                if delta > 0 and prov.get(h):
                    prov[h] = max(0, int(prov[h]) - delta)
                    if prov[h] == 0:
                        prov.pop(h, None)
            if len(sold) > _SHEET_SOLD_CAP:
                sold = dict(list(sold.items())[-50000:])
                log(f"sheet sync {product_id}: soldHashes pruned to 50000")
            fields = {"productId": product_id, "sheetHashes": prov,
                      "soldHashes": sold}
            try:
                if st.get("_ut"):
                    fs_put("devstore_settings", _sheet_state_id(product_id),
                           fields, mask=list(fields),
                           precondition_ut=st["_ut"])
                else:
                    fs_put("devstore_settings", _sheet_state_id(product_id),
                           fields, mask=list(fields))
                return
            except RuntimeError:
                continue  # CAS conflict: re-read and retry
    except Exception:
        log(f"sheet sold-record failed {product_id}:\n" + traceback.format_exc())

def _sheet_unrecord_sold(product_id, enc_pieces):
    _sheet_record_sold(product_id, enc_pieces, delta=-1)

def _sheet_sync_plan(sheet_pieces, stock_counter, prov, sold):
    """Pure sync decision. Counters/dicts are hash->count.
    Returns additions {hash:(text,count)}, removals {hash:count},
    new_prov, new_sold, newly_excluded count.
    Rules: target sheet-sourced in stock = sheet - sold; add the
    shortfall; remove only provenance (sheet-sourced) excess, never
    manual/file pieces; provenance pieces that vanished from stock
    while still in the sheet were sold (unrecorded) or admin-removed
    -> exclusion, never re-added."""
    sheet_counter = _Counter()
    text_by_hash = {}
    for p in sheet_pieces:
        h = _piece_hash(p)
        sheet_counter[h] += 1
        text_by_hash.setdefault(h, p)
    prov = {h: int(c) for h, c in (prov or {}).items() if int(c or 0) > 0}
    sold = {h: int(c) for h, c in (sold or {}).items() if int(c or 0) > 0}
    additions, removals = {}, {}
    new_prov, newly_excluded = {}, 0
    for h in set(sheet_counter) | set(stock_counter) | set(prov) | set(sold):
        sheet_c = sheet_counter.get(h, 0)
        stock_c = int(stock_counter.get(h, 0) or 0)
        prov_c = prov.get(h, 0)
        sold_c = sold.get(h, 0)
        # Vanished provenance pieces still present in the sheet:
        # sold-without-record or admin-removed. The part explained by
        # the owner shrinking the sheet is not exclusion.
        disappeared = max(0, prov_c - stock_c)
        sheet_shrink = max(0, prov_c - sheet_c)
        excluded_now = max(0, disappeared - sheet_shrink)
        if excluded_now:
            sold_c += excluded_now
            prov_c -= excluded_now
            newly_excluded += excluded_now
            sold[h] = sold_c
        target = max(0, sheet_c - sold_c)
        add = max(0, target - stock_c)
        remove = max(0, min(prov_c, stock_c) - target)
        if add:
            additions[h] = (text_by_hash[h], add)
        if remove:
            removals[h] = remove
        prov_after = prov_c + add - remove
        prov_after = max(0, min(prov_after, stock_c + add - remove))
        if prov_after:
            new_prov[h] = prov_after
    return {"additions": additions, "removals": removals,
            "new_prov": new_prov, "new_sold": sold,
            "newly_excluded": newly_excluded,
            "sheet_count": sum(sheet_counter.values()),
            "sheet_counter": dict(sheet_counter)}

def _baseline_sold_hashes(product_id):
    """First sync only: pieces already delivered for this product (sold
    before sheet sync existed) must not be re-added from the sheet."""
    sold = {}
    try:
        orders = fs_query("devstore_orders", [("productId", product_id)],
                          None, limit=2000)
    except Exception:
        orders = []
    for o in orders:
        for enc in (o.get("deliveryItemsEnc") or []):
            h = _enc_piece_hash(enc)
            if h:
                sold[h] = sold.get(h, 0) + 1
    return sold

def _stock_chunks(product_id):
    chunks = fs_query("devstore_sellstock", [("productId", product_id)],
                      None, limit=500)
    counter = _Counter()
    total = 0
    for ch in chunks:
        for enc in (ch.get("pieces") or []):
            total += 1
            h = _enc_piece_hash(enc)
            if h:
                counter[h] += 1
    return chunks, counter, total

def _apply_sheet_removals(product_id, removals):
    """CAS-remove provenance pieces from stock chunks. Returns
    actual removed {hash:count}; partial on repeated conflict is
    retried next sync (provenance kept for the remainder)."""
    remaining = dict(removals)
    actual = {}
    for _round in range(4):
        if not any(remaining.values()):
            break
        chunks = fs_query("devstore_sellstock",
                          [("productId", product_id)], None, limit=500)
        chunks.sort(key=lambda c: str(c.get("createdAt") or ""))
        progressed = False
        for ch in chunks:
            if not any(remaining.values()):
                break
            pieces = list(ch.get("pieces") or [])
            keep, dropped = [], {}
            for enc in pieces:
                h = _enc_piece_hash(enc)
                if h and remaining.get(h, 0) > 0:
                    remaining[h] -= 1
                    dropped[h] = dropped.get(h, 0) + 1
                else:
                    keep.append(enc)
            if not dropped:
                continue
            try:
                if keep:
                    fs_put_known("devstore_sellstock", ch["id"], ch,
                                 {"pieces": keep})
                else:
                    fs_delete("devstore_sellstock", ch["id"])
                for h, c in dropped.items():
                    actual[h] = actual.get(h, 0) + c
                progressed = True
            except Exception:
                for h, c in dropped.items():
                    remaining[h] += c
                progressed = True  # conflict: re-read and retry
                break
        if not progressed:
            break
    return actual

def sheet_sync_product(prod, fetch=None):
    """Sync one sell product with its public Google Sheet. Returns a
    stats dict or None when skipped (no link / no key / claimed)."""
    pid = (prod or {}).get("id")
    link = _sheet_link(prod)
    if not pid or not link or not stock_key():
        return None
    fetch = fetch or _fetch_sheet_csv
    st = _sheet_state(pid)
    claim_at = 0.0
    try:
        claim_at = datetime.fromisoformat(
            str(st.get("syncClaimAt") or "")).timestamp()
    except Exception:
        claim_at = 0.0
    if (st.get("syncClaimBy") and st.get("syncClaimBy") != _SHEET_INSTANCE
            and time.time() - claim_at < _SHEET_CLAIM_TTL):
        return None  # another host is syncing this product
    claim_fields = {"productId": pid, "syncClaimBy": _SHEET_INSTANCE,
                    "syncClaimAt": datetime.now(Dhaka).isoformat()}
    try:
        if st.get("_ut"):
            fs_put("devstore_settings", _sheet_state_id(pid), claim_fields,
                   mask=list(claim_fields), precondition_ut=st["_ut"])
        else:
            fs_put("devstore_settings", _sheet_state_id(pid), claim_fields,
                   mask=list(claim_fields))
            if _sheet_state(pid).get("syncClaimBy") != _SHEET_INSTANCE:
                return None  # lost create race
    except RuntimeError:
        return None  # CAS lost: someone else claimed/updated
    try:
        return _sheet_sync_claimed(prod, link, fetch)
    except Exception:
        log(f"sheet sync failed {pid}:\n" + traceback.format_exc())
        try:
            fs_put("devstore_settings", _sheet_state_id(pid),
                   {"syncClaimBy": "", "lastError": "sync error",
                    "lastErrorAt": datetime.now(Dhaka).isoformat()},
                   mask=["syncClaimBy", "lastError", "lastErrorAt"])
        except Exception:
            pass
        return {"productId": pid, "error": "sync error"}
    finally:
        _sheet_link_cache[pid] = (time.time(), True)

def _sheet_sync_claimed(prod, link, fetch):
    pid = prod["id"]
    st = _sheet_state(pid)
    link_hash = hashlib.sha256(link.encode("utf-8")).hexdigest()[:16]
    baseline = (not st.get("baselined")) or st.get("linkHash") != link_hash
    try:
        sheet_pieces = _parse_sheet_csv(fetch(link))
    except Exception as e:
        # Fetch failure = NO stock change. Clear shrink confirmation so
        # a wipe needs two consecutive successful identical reads.
        fs_put("devstore_settings", _sheet_state_id(pid),
               {"syncClaimBy": "", "pendingSheetSig": "",
                "lastError": str(e)[:200],
                "lastErrorAt": datetime.now(Dhaka).isoformat()},
               mask=["syncClaimBy", "pendingSheetSig", "lastError",
                     "lastErrorAt"])
        log(f"sheet sync {pid}: fetch failed, stock untouched: {e}")
        return {"productId": pid, "error": str(e)}
    chunks, stock_counter, stock_total = _stock_chunks(pid)
    prov = dict(st.get("sheetHashes") or {})
    sold = dict(st.get("soldHashes") or {})
    if baseline:
        # Baseline provenance = sheet pieces already in stock; existing
        # (manual/file) stock is never deleted by first sync. Sold
        # before this feature are excluded via delivered orders.
        sheet_counter0 = _Counter(_piece_hash(p) for p in sheet_pieces)
        prov = {h: min(c, stock_counter.get(h, 0))
                for h, c in sheet_counter0.items()
                if min(c, stock_counter.get(h, 0)) > 0}
        # Cap exclusion to sheet pieces ABSENT from stock. A piece the
        # owner has (re-)added to stock is available even if an identical
        # piece was delivered before (2026-12-21: same 37-piece sheet
        # re-imported, 10 sold, first sync then wiped the remaining 27
        # because all 37 matched old delivered orders). Absent pieces
        # (incl. sales after import, before first sync) stay excluded.
        capped = {}
        for h, c in _baseline_sold_hashes(pid).items():
            cap = max(0, sheet_counter0.get(h, 0) - prov.get(h, 0))
            if min(int(c or 0), cap) > 0:
                capped[h] = min(int(c or 0), cap)
        for h, c in sold.items():  # sales recorded before first sync
            cap = max(0, sheet_counter0.get(h, 0) - prov.get(h, 0))
            if min(int(c or 0), cap) > capped.get(h, 0):
                capped[h] = min(int(c or 0), cap)
        sold = capped
    # Crash recovery: additions inserted last time but final state not
    # written -> tagged chunks prove they landed; count as provenance.
    pending_add = st.get("pendingAdd") or {}
    if pending_add.get("id") and any(
            ch.get("sheetSyncId") == pending_add["id"] for ch in chunks):
        for h, c in (pending_add.get("hashes") or {}).items():
            prov[h] = min(stock_counter.get(h, 0),
                          int(prov.get(h) or 0) + int(c or 0))
    plan = _sheet_sync_plan(sheet_pieces, stock_counter, prov, sold)
    prov_total = sum(int(c or 0) for c in prov.values())
    # Empty / drastic-shrink guard: never wipe provenance stock on one
    # suspicious read; the identical sheet must be seen twice in a row
    # (next sync pass) before removals apply.
    suspicious = bool(plan["removals"]) and prov_total > 0 and (
        plan["sheet_count"] == 0
        or (prov_total >= 50 and plan["sheet_count"] <= prov_total * 0.1))
    sheet_sig = hashlib.sha256(json.dumps(
        plan["sheet_counter"], sort_keys=True).encode()).hexdigest()[:16]
    if suspicious and st.get("pendingSheetSig") != sheet_sig:
        fs_put("devstore_settings", _sheet_state_id(pid),
               {"syncClaimBy": "", "pendingSheetSig": sheet_sig,
                "lastSyncAt": datetime.now(Dhaka).isoformat(),
                "lastSheetCount": plan["sheet_count"]},
               mask=["syncClaimBy", "pendingSheetSig", "lastSyncAt",
                     "lastSheetCount"])
        log(f"sheet sync {pid}: suspicious shrink sheet="
            f"{plan['sheet_count']} provenance={prov_total}; "
            f"waiting one more identical read, stock untouched")
        return {"productId": pid, "deferred": True,
                "sheet": plan["sheet_count"]}
    actual_removed = (_apply_sheet_removals(pid, plan["removals"])
                      if plan["removals"] else {})
    added = 0
    if plan["additions"]:
        sync_id = "ss_" + uuid.uuid4().hex[:12]
        add_hashes = {h: c for h, (_t, c) in plan["additions"].items()}
        fs_put("devstore_settings", _sheet_state_id(pid),
               {"pendingAdd": {"id": sync_id, "hashes": add_hashes,
                               "at": datetime.now(Dhaka).isoformat()}},
               mask=["pendingAdd"])
        enc_pieces = []
        for _h, (text, c) in plan["additions"].items():
            enc_pieces.extend(encrypt_piece(text) for _ in range(c))
        for i in range(0, len(enc_pieces), 200):
            fs_put("devstore_sellstock", "stk_" + uuid.uuid4().hex[:12],
                   {"productId": pid, "pieces": enc_pieces[i:i + 200],
                    "createdAt": datetime.now(Dhaka).isoformat(),
                    "source": "sheetSync", "sheetSyncId": sync_id})
            added += len(enc_pieces[i:i + 200])
    removed_total = sum(actual_removed.values())
    # Final provenance/sold merge against fresh state (a sale during
    # sync records sold + reduces provenance; never overwrite that).
    _ch2, stock_after, stock_after_total = _stock_chunks(pid)
    new_prov = dict(plan["new_prov"])
    for h, planned in plan["removals"].items():
        short = planned - actual_removed.get(h, 0)
        if short > 0:  # removal incomplete: keep provenance, retry later
            new_prov[h] = min(stock_after.get(h, 0),
                              int(new_prov.get(h) or 0) + short)
    for _ in range(3):
        fresh = _sheet_state(pid)
        merged_sold = dict(plan["new_sold"])
        for h, c in (fresh.get("soldHashes") or {}).items():
            merged_sold[h] = max(int(merged_sold.get(h) or 0), int(c or 0))
        if len(merged_sold) > _SHEET_SOLD_CAP:
            merged_sold = dict(list(merged_sold.items())[-50000:])
        final_prov = {}
        for h, c in new_prov.items():
            cap = stock_after.get(h, 0)
            if actual_removed.get(h, 0) >= plan["removals"].get(h, 0):
                cap = min(cap, max(0, plan["sheet_counter"].get(h, 0)
                                   - int(merged_sold.get(h) or 0)))
            v = max(0, min(int(c or 0), cap))
            if v:
                final_prov[h] = v
        fields = {"productId": pid, "sheetHashes": final_prov,
                  "soldHashes": merged_sold, "baselined": True,
                  "linkHash": link_hash, "syncClaimBy": "",
                  "pendingSheetSig": "", "pendingAdd": {},
                  "lastSyncAt": datetime.now(Dhaka).isoformat(),
                  "lastSheetCount": plan["sheet_count"],
                  "lastAdded": added, "lastRemoved": removed_total,
                  "lastError": ""}
        try:
            if fresh.get("_ut"):
                fs_put("devstore_settings", _sheet_state_id(pid), fields,
                       mask=list(fields), precondition_ut=fresh["_ut"])
            else:
                fs_put("devstore_settings", _sheet_state_id(pid), fields,
                       mask=list(fields))
            break
        except RuntimeError:
            continue
    changed = bool(added or removed_total or baseline)
    if changed or int(prod.get("stockCount") or 0) != stock_after_total:
        # True remaining count + debounced catalog republish, so the
        # app shows remaining stock after sales/sync (item 1).
        recount_stock(pid)
    if changed or st.get("lastError"):
        try:
            fs_put("devstore_sellproducts", pid,
                   {"sheetSyncAt": datetime.now(Dhaka).isoformat(),
                    "sheetSyncAdded": added,
                    "sheetSyncRemoved": removed_total,
                    "sheetSyncError": ""},
                   mask=["sheetSyncAt", "sheetSyncAdded",
                         "sheetSyncRemoved", "sheetSyncError"])
        except Exception:
            pass
    if changed or plan["newly_excluded"]:
        log(f"sheet sync {pid} ({prod.get('title') or ''}): "
            f"sheet={plan['sheet_count']} added={added} "
            f"removed={removed_total} excluded={plan['newly_excluded']} "
            f"stock={stock_after_total} baseline={baseline}")
    return {"productId": pid, "sheet": plan["sheet_count"],
            "added": added, "removed": removed_total,
            "excluded": plan["newly_excluded"],
            "stock": stock_after_total, "baseline": baseline}

def sheet_sync_all():
    """One sync pass over sell products carrying a sheet link.
    No STOCK_KEY on this host -> no-op (encrypted stock cannot be
    read/written safely); local delivery_only owns it then."""
    if not stock_key():
        return []
    if time.time() - _sheet_sync_last[0] < SHEET_SYNC_INTERVAL - 10:
        return []
    _sheet_sync_last[0] = time.time()
    out = []
    try:
        products = fs_list("devstore_sellproducts")
    except Exception:
        log("sheet sync product list failed:\n" + traceback.format_exc())
        return []
    for prod in products:
        if not _sheet_link(prod):
            continue
        try:
            r = sheet_sync_product(prod)
            if r:
                out.append(r)
        except Exception:
            log(f"sheet sync product error {prod.get('id')}:\n"
                + traceback.format_exc())
    return out

def _restore_plan_stock(order, qty):
    """Per-plan stock: give the reserved pieces back to that plan only."""
    try:
        prod = fs_get("devstore_sellproducts", order.get("productId") or "")
        if not prod:
            return
        plans = [dict(x) if isinstance(x, dict) else x
                 for x in (prod.get("plans") or [])]
        i = order.get("planIdx")
        if not (isinstance(i, int) and 0 <= i < len(plans)
                and str(plans[i].get("label") or "") == str(order.get("planLabel") or "")):
            i = next((j for j, x in enumerate(plans)
                      if isinstance(x, dict)
                      and str(x.get("label") or "") == str(order.get("planLabel") or "")), -1)
        if i < 0 or plans[i].get("stock") is None:
            return
        plans[i]["stock"] = max(0, int(plans[i].get("stock") or 0)) + int(qty or 0)
        fs_put("devstore_sellproducts", prod["id"], {"plans": plans}, mask=["plans"])
        log(f"plan stock restored order {order.get('id')} +{qty}")
    except Exception:
        log("plan stock restore error:\n" + traceback.format_exc())

def _delivery_candidates(orders):
    """Delivered sell orders still owed a bot-inbox send, ANY age.
    botSent=True (and no resend request) is never selected again."""
    out=[]
    for o in orders or []:
        if o.get("kind")!="sell" or o.get("status")!="delivered":
            continue
        if o.get("botSent") and not o.get("resendRequested"):
            continue
        if not (o.get("deliveryItemsEnc") or o.get("deliveryFileId")):
            continue
        out.append(o)
    return out

def _mark_delivery_error(order, err):
    # Visible failure reason on the order (no piece contents), written
    # only when it changes so updated_at does not churn every scan.
    if order.get("deliveryError")==err:
        return
    try:
        fs_put("devstore_orders", order["id"],
               {"deliveryError": err,
                "deliveryErrorAt": datetime.now(Dhaka).isoformat()},
               mask=["deliveryError","deliveryErrorAt"])
        order["deliveryError"]=err
    except Exception as e:
        log(f"deliveryError mark failed {order.get('id')}: {e}")

def process_sell_orders(orders=None):
    if orders is None:
        orders = fs_query("devstore_orders", [("kind", "sell")],
                        ["kind","option","status","qty","productId","uid","price","title","userName","tgId","createdAt","botSent","deliveryFileId","deliveryItemsEnc","groupNotified","resendRequested","planIdx","planLabel","planStockUsed","deliveryFmt","unitPrice","planPrice","botSentParts","deliveryError"], limit=500)
    for o in orders:
        if o.get("kind") != "sell":
            continue
        # Auto (sheet-stock) order: claim encrypted pieces, deliver.
        if o.get("option") == "instant" and o.get("status") == "pending-delivery":
            # RACE FIX 2026-12-21: no stock key on this host -> never claim
            # stock/reject/refund; local delivery_only (has key) handles it.
            if not stock_key():
                continue
            # CAS-claim order BEFORE claiming stock so local+GitHub cannot
            # both process (double refund seen 2026-12-21).
            try:
                fs_put("devstore_orders", o["id"],
                       {"status": "delivering", "botSent": True,
                        "deliveryClaimBy": "watcher"},
                       mask=["status", "botSent", "deliveryClaimBy"],
                       precondition_ut=o.get("_ut"))
            except Exception:
                continue
            qty = int(o.get("qty") or 1)
            enc_items = claim_stock_pieces(o.get("productId"), qty)
            if len(enc_items) < qty:
                # Stock ran out mid-buy: put back what was claimed, refund.
                if enc_items:
                    fs_put("devstore_sellstock", "stk_" + uuid.uuid4().hex[:12],
                           {"productId": o.get("productId"), "pieces": enc_items,
                            "createdAt": datetime.now(Dhaka).isoformat()})
                    _sheet_unrecord_sold(o.get("productId"), enc_items)
                    recount_stock(o.get("productId"))
                if o.get("planStockUsed"):
                    _restore_plan_stock(o, qty)
                change_balance(o["uid"], float(o.get("price") or 0), True, reason="refund", ref=o["id"])
                fs_put("devstore_orders", o["id"],
                       {"status": "rejected",
                        "deliveryMsg": "স্টক শেষ হয়ে গেছে, টাকা ব্যালেন্সে ফিরত দেওয়া হয়েছে।"},
                       mask=["status", "deliveryMsg"])
                log(f"sell order {o['id']} refunded: stock short")
                continue
            items = [decrypt_piece(x) for x in enc_items]
            if any(x is None for x in items):
                # restore claimed pieces; never lose stock on decrypt fail
                fs_put("devstore_sellstock", "stk_" + uuid.uuid4().hex[:12],
                       {"productId": o.get("productId"), "pieces": enc_items,
                        "createdAt": datetime.now(Dhaka).isoformat()})
                _sheet_unrecord_sold(o.get("productId"), enc_items)
                recount_stock(o.get("productId"))
                fs_put("devstore_orders", o["id"],
                       {"status": "pending-delivery", "botSent": False},
                       mask=["status", "botSent"])
                log(f"sell order {o['id']} decrypt failed, stock restored, pending")
                continue
            fs_put("devstore_orders", o["id"],
                   {"status": "delivered", "deliveryItemsEnc": enc_items,
                    "deliveredAt": datetime.now(Dhaka).isoformat()},
                   mask=["status", "deliveryItemsEnc", "deliveredAt"])
            o = dict(o, status="delivered", deliveryItemsEnc=enc_items)
            deliver_sell_order(o, items)
            log(f"sell order {o['id']} auto-delivered qty={qty}")
        # Manual delivery as owner-uploaded Google Sheet file.
        elif o.get("status") == "delivered" and o.get("deliveryFileId") \
                and (not o.get("botSent") or o.get("resendRequested")):
            # CAS-claim before sending: local delivery_only also sends
            # these; without claim both hosts could double-send the file.
            try:
                fs_put("devstore_orders", o["id"],
                       {"botSent": True, "resendRequested": False,
                        "deliveryClaimBy": "watcher"},
                       mask=["botSent", "resendRequested", "deliveryClaimBy"],
                       precondition_ut=o.get("_ut"))
            except Exception:
                continue
            tg_id = _buyer_tg(o)
            if not tg_id:
                fs_put("devstore_orders", o["id"], {"botSent": True}, mask=["botSent"])
                continue
            f = fs_get("devstore_files", o["deliveryFileId"]) or {}
            try:
                if f.get("data"):
                    content = base64.b64decode(f["data"])
                elif f.get("chunked") and f.get("chunks"):
                    parts = [fs_get("devstore_files", "%s__c%d" % (o["deliveryFileId"], i)) or {}
                             for i in range(int(f["chunks"]))]
                    content = base64.b64decode("".join(x.get("part") or "" for x in parts))
                else:
                    content = b""
            except Exception:
                content = b""
            if content:
                pieces = parse_xlsx_pieces(content)
                if deliver_sell_order(o, pieces, file_part=(
                        f.get("fileName") or "order-accounts.xlsx", content,
                        f.get("mime") or "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")):
                    log(f"manual sheet-file order {o['id']} sent to buyer inbox pieces={len(pieces)}")
                else:
                    fs_put("devstore_orders", o["id"], {"botSent": False},
                           mask=["botSent"])
        # Manual/manual-sell delivered by admin, or resend requested.
        elif o.get("status") == "delivered" and o.get("deliveryItemsEnc") \
                and (not o.get("botSent") or o.get("resendRequested")):
            # No stock key here (GitHub): local delivery_only owns these.
            # Never claim/mark them, or local delivery gets blocked.
            if not stock_key():
                continue
            try:
                fs_put("devstore_orders", o["id"],
                       {"botSent": True, "resendRequested": False,
                        "deliveryClaimBy": "watcher"},
                       mask=["botSent", "resendRequested", "deliveryClaimBy"],
                       precondition_ut=o.get("_ut"))
            except Exception:
                continue
            items = [decrypt_piece(x) for x in o["deliveryItemsEnc"]]
            if any(x is None for x in items):
                # Wrong/missing STOCK_KEY on this host: pieces exist but
                # cannot be decrypted, so nothing can be sent. Mark it
                # visibly instead of silently retrying forever.
                log(f"sell order {o['id']} decrypt failed on send (stock key mismatch?)")
                fs_put("devstore_orders", o["id"], {"botSent": False},
                       mask=["botSent"])
                _mark_delivery_error(o, "decrypt_failed_stock_key")
                continue
            if deliver_sell_order(o, items):
                log(f"sell order {o['id']} sent to buyer inbox")
            else:
                fs_put("devstore_orders", o["id"], {"botSent": False},
                       mask=["botSent"])
                _mark_delivery_error(o, "send_failed")
        # Notify owner group once for manual pending orders.
        if o.get("option") == "manual" and o.get("status") == "pending-delivery" \
                and not o.get("groupNotified"):
            text = ("🤝 ম্যানুয়াল অর্ডার: "
                    f"{o.get('title')} — {o.get('qty')} পিস — ৳{o.get('price')}\n"
                    f"👤 {o.get('userName') or ''} 🆔 {o.get('tgId') or o.get('uid')} • "
                    f"🗓 {str(o.get('createdAt') or '')[:16].replace('T', ' ')}\n"
                    "অ্যাডমিন → 🧾 অর্ডার ও হিস্ট্রি → ছোট কার্ডে টিপ দিয়ে টেক্সট/শিট ফাইল পাঠান।")
            if notify_group(text):
                fs_put("devstore_orders", o["id"], {"groupNotified": True},
                       mask=["groupNotified"])


def _parse_ts(v):
    try:
        return datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except Exception:
        return None

def _recent(v):
    t, since = _parse_ts(v), _parse_ts(BUYER_DM_SINCE)
    return bool(t and since and t >= since)

def _buyer_tg(o):
    if o.get("tgId"):
        return o["tgId"]
    user = fs_get("devstore_users", o.get("uid") or "") or {}
    return user.get("tgId") or ""

# ---------- user bot-inbox notifications (2026-12-21) ----------
# Owner audit: deposit submitted/approved/rejected notified ONLY admin/
# group, never the user. Now every money/order event DMs the user at
# once. CAS claim flag BEFORE send (local delivery_only + GitHub watcher
# both run these; only the claimer sends, so no duplicates). Send fail
# -> claim reverted, retried. Claim with no sent-mark for >180s (crash
# window) is reclaimed and resent by the recovery scan.
DEP_DM_SINCE = "2026-12-20T18:00:00+00:00"  # today 00:00 Dhaka: today's missed approvals still notify once, older stay silent

def _claim_dm(col, doc, flag):
    if doc.get(flag + "Sent"):
        return False
    if doc.get(flag) and not doc.get(flag + "At"):
        return False  # legacy flag=True from before claim system = already sent
    def _fresh_claim(d):
        at = _parse_ts(d.get(flag + "At"))
        if at is not None and at.tzinfo is None:
            at = at.replace(tzinfo=timezone.utc)
        return bool(d.get(flag) and at and
                    (datetime.now(timezone.utc) - at).total_seconds() < 180)
    if _fresh_claim(doc):
        return False
    for attempt in range(2):
        try:
            rows = fs_put(col, doc["id"],
                          {flag: True,
                           flag + "At": datetime.now(timezone.utc).isoformat()},
                          mask=[flag, flag + "At"],
                          precondition_ut=doc.get("_ut"))
            if rows and isinstance(rows, list) and rows[0].get("updated_at"):
                doc["_ut"] = rows[0]["updated_at"]
            doc[flag] = True
            return True
        except Exception:
            if attempt:
                return False
            fresh = fs_get(col, doc["id"], fresh=True)
            if not fresh or fresh.get(flag + "Sent") or _fresh_claim(fresh):
                return False
            doc.update(fresh)
    return False

def _finish_dm(col, doc, flag, ok):
    try:
        fields = {flag: True, flag + "Sent": True} if ok else {flag: False}
        rows = fs_put(col, doc["id"], fields, mask=list(fields))
        if rows and isinstance(rows, list) and rows[0].get("updated_at"):
            doc["_ut"] = rows[0]["updated_at"]
        doc.update(fields)
    except Exception as e:
        log(f"dm finish mark failed {col}/{doc.get('id')} {flag}: {e}")

def _send_claimed_dm(col, doc, flag, tg_id, text, parse_mode=None):
    if not tg_id or not _claim_dm(col, doc, flag):
        return False
    ok = send_buyer_text(tg_id, text, parse_mode=parse_mode)
    _finish_dm(col, doc, flag, ok)
    if ok:
        log(f"user DM sent {flag} {col}/{doc.get('id')}")
    return ok

def _dep_tg(d):
    if d.get("tgId"):
        return str(d["tgId"])
    uid = str(d.get("uid") or "")
    if uid.startswith("tg_") and uid[3:].isdigit():
        return uid[3:]
    user = fs_get("devstore_users", uid) or {}
    return str(user.get("tgId") or "")

def process_user_deposit_notifications(deposits=None):
    """Deposit submitted -> user DM at once; approved/rejected -> user
    DM at once (auto or manual). Decision DM replaces submitted DM if
    the decision landed first, so messages never arrive out of order."""
    if deposits is None:
        deposits = []
        for st in ("pending", "approved", "rejected"):
            deposits += fs_query("devstore_deposits", [("status", st)],
                                 None, limit=500)
    since = _parse_ts(DEP_DM_SINCE)
    sent = 0
    for d in deposits or []:
        if str(d.get("id") or "").startswith("test"):
            continue
        tg_id = _dep_tg(d)
        if not tg_id:
            continue
        status = d.get("status")
        method = METHOD_NAMES.get(d.get("method"), d.get("method") or "")
        decided = _parse_ts(d.get("decidedAt"))
        created = _parse_ts(d.get("createdAt"))
        if status == "approved" and decided and decided >= since:
            amt = d.get("approvedAmount", d.get("amount"))
            bal_line = ""
            try:
                u = fs_get("devstore_users", d.get("uid") or "", fresh=True) or {}
                if u.get("balance") is not None:
                    bal_line = "\n💰 বর্তমান ব্যালেন্স: ৳%s" % _money(u["balance"])
            except Exception:
                pass
            if _send_claimed_dm("devstore_deposits", d, "userDmApproved", tg_id,
                    "✅ ডিপোজিট অ্যাপ্রুভ হয়েছে!\n"
                    "💵 ব্যালেন্সে যোগ হয়েছে: ৳%s · %s\n"
                    "🧾 TrxID: %s%s\n\n"
                    "🛒 এখন স্টোর থেকে অর্ডার করতে পারবেন। নিচের বাটনে টিপ দিন।"
                    % (_money(amt), method, d.get("txn") or "", bal_line)):
                sent += 1
        elif status == "rejected" and decided and decided >= since:
            why = ("একই TrxID দুইবার জমা দেওয়া হয়েছে, তাই এইটা বাতিল হয়েছে।"
                   if d.get("duplicateRejected") else
                   "যাচাইয়ে মেলেনি, তাই এই ডিপোজিটটা বাতিল হয়েছে। "
                   "টাকা পাঠিয়ে থাকলে সাপোর্টে যোগাযোগ করুন।")
            if _send_claimed_dm("devstore_deposits", d, "userDmRejected", tg_id,
                    "❌ ডিপোজিট বাতিল হয়েছে\n"
                    "💵 পরিমাণ: ৳%s · %s\n🧾 TrxID: %s\n%s\n"
                    "ব্যালেন্সে টাকা যোগ হয়নি।"
                    % (_money(d.get("amount")), method, d.get("txn") or "", why)):
                sent += 1
        elif status == "pending" and created and created >= since:
            if _send_claimed_dm("devstore_deposits", d, "userDmSubmitted", tg_id,
                    "💰 ডিপোজিট রিকোয়েস্ট পেয়েছি!\n"
                    "💵 পরিমাণ: ৳%s · %s\n🧾 TrxID: %s\n\n"
                    "⏳ যাচাই হচ্ছে, একটু অপেক্ষা করুন। অ্যাপ্রুভ হলেই "
                    "এই বটেই সাথে সাথে জানিয়ে দেব আর টাকা ব্যালেন্সে যোগ হবে।"
                    % (_money(d.get("amount")), method, d.get("txn") or "")):
                sent += 1
    return sent

_dep_dm_wm = [DEP_DM_SINCE]
def process_user_deposit_notifications_recent():
    """Instant path: only deposits changed since last poll (~2s)."""
    rows = fs_recent_full("devstore_deposits", _dep_dm_wm[0], limit=100)
    if rows:
        process_user_deposit_notifications(rows)
        _dep_dm_wm[0] = max(r["_ut"] for r in rows)
    return len(rows)

def process_buyer_notifications(orders=None):
    """After order, product/news goes to buyer's bot inbox for ALL types.
    Guest without Telegram ID: delivery stays in history only."""
    if orders is None:
        orders = fs_query("devstore_orders", [], None, limit=500)
    for o in orders:
        tg_id = _buyer_tg(o)
        if not tg_id:
            continue
        title = o.get("title") or "প্রোডাক্ট"
        kind, option, status = o.get("kind"), o.get("option"), o.get("status")
        # Coding file: send the actual file to buyer inbox.
        if kind != "sell" and option == "file" and status in ("delivered", "done") \
                and not o.get("buyerDmSentSent") and _recent(o.get("createdAt")) \
                and _claim_dm("devstore_orders", o, "buyerDmSent"):
            ok = False
            f = fs_get("devstore_files", o.get("productId") or "") or {}
            try:
                if f.get("data"):
                    content = base64.b64decode(f["data"])
                elif f.get("chunked") and f.get("chunks"):
                    parts = [fs_get("devstore_files", "%s__c%d" % (o["productId"], i)) or {}
                             for i in range(int(f["chunks"]))]
                    content = base64.b64decode("".join(p.get("part") or "" for p in parts))
                else:
                    content = b""
                if content:
                    ok = send_buyer_document(
                        tg_id, f.get("fileName") or "product-file", content,
                        ("✅ ডেলিভারি হয়েছে\n" + "\n".join(order_summary_lines(o)) + STORE_NOTE)[:1000],
                        mime=f.get("mime") or "application/octet-stream")
            except Exception as e:
                log(f"buyer file DM failed {o['id']}: {e}")
            if not ok:
                ok = send_buyer_text(tg_id,
                    "✅ ডেলিভারি হয়েছে\n" + "\n".join(order_summary_lines(o)) + STORE_NOTE)
            if ok:
                _finish_dm("devstore_orders", o, "buyerDmSent", True)
                log(f"buyer file DM sent {o['id']}")
            else:
                _finish_dm("devstore_orders", o, "buyerDmSent", False)
        # Order placed (ALL types): pieces/price/total + wait, at once.
        # Fresh-status guard: instant orders can deliver BEFORE this DM;
        # a late "অপেক্ষা করুন" after the accounts is a mistake, skip it
        # (delivery message itself is the confirmation then).
        if status in ("pending", "pending-delivery", "pending-live") \
                and not o.get("buyerDmOrderPlacedSent") \
                and not o.get("buyerDmReceived") \
                and _parse_ts(o.get("createdAt")) \
                and _parse_ts(o.get("createdAt")) >= _parse_ts(ORDER_DM_SINCE):
            fresh_o = fs_get("devstore_orders", o["id"], fresh=True) or o
            if fresh_o.get("status") in ("pending", "pending-delivery", "pending-live") \
                    and not fresh_o.get("buyerDmOrderPlacedSent"):
                o.update(fresh_o)
                if _send_claimed_dm("devstore_orders", o, "buyerDmOrderPlaced", tg_id,
                        "🛒 অর্ডার হয়ে গেছে!\n"
                        + "\n".join(order_summary_lines(o))
                        + "\n\n⏳ অপেক্ষা করুন, ডেলিভারি দেওয়া হচ্ছে।"
                        + "\n📩 প্রোডাক্ট এই বটের ইনবক্সেই পাবেন।" + STORE_NOTE):
                    try:
                        fs_put("devstore_orders", o["id"],
                               {"buyerDmReceived": True},
                               mask=["buyerDmReceived"])
                    except Exception:
                        pass
        # Hosted delivery done: message + links to buyer inbox.
        if option == "host" and status == "done" and not o.get("buyerDmDeliveredSent") \
                and _recent(o.get("deliveredAt") or o.get("createdAt")):
            import html as _html
            lines = ["✅ ডেলিভারি হয়েছে"] + order_summary_lines(o)
            if o.get("deliveryMsg"):
                for ln in split_pieces([o["deliveryMsg"]]):
                    lines.append("\n✉️ <code>%s</code>" % _html.escape(ln))
            if o.get("userLink") or o.get("liveLink"):
                lines.append("\n👥 ইউজার লিংক (এক টিপে কপি):\n<code>%s</code>"
                             % _html.escape(o.get("userLink") or o.get("liveLink")))
            if o.get("adminLink"):
                lines.append("\n🔐 অ্যাডমিন লিংক (এক টিপে কপি):\n<code>%s</code>"
                             % _html.escape(o["adminLink"]))
            _send_claimed_dm("devstore_orders", o, "buyerDmDelivered", tg_id,
                             "\n".join(lines) + STORE_NOTE, parse_mode="HTML")
        # Rejected/refunded (ALL types incl. instant stock-short):
        # tell buyer at once, money back.
        if status == "rejected" and not o.get("buyerDmRejectedSent") \
                and _recent(o.get("createdAt")):
            _send_claimed_dm("devstore_orders", o, "buyerDmRejected", tg_id,
                    "❌ অর্ডার বাতিল হয়েছে\n📦 %s\n%s\n"
                    "টাকা ব্যালেন্সে ফেরত দেওয়া হয়েছে।"
                    % (title, o.get("deliveryMsg") or "") + STORE_NOTE)


_STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                           "watcher_state.json")
def _state():
    try:
        with open(_STATE_FILE, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return {}
def _save_state(st):
    try:
        with open(_STATE_FILE, "w", encoding="utf-8") as fh:
            json.dump(st, fh)
    except Exception:
        pass

def _due(key, interval, initial=None):
    """True (and stamps now) if `interval` seconds passed since last run,
    across restarts. `initial` seeds a missing stamp."""
    st = _state()
    last = st.get(key)
    if last is None:
        last = initial if initial is not None else 0
        st[key] = last
    if time.time() - float(last) < interval:
        return False
    st[key] = time.time()
    try:
        with open(_STATE_FILE, "w", encoding="utf-8") as fh:
            json.dump(st, fh)
    except Exception:
        pass
    return True
def _latest_backup_mtime():
    import glob as _g
    files = _g.glob(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                 "backups", "backup-2*.json"))
    return max((os.path.getmtime(f) for f in files), default=0)

def heartbeat():
    # Stamp ONLY after a successful write: _due() stamps before the write,
    # so one timeout used to suppress retries for 10 minutes and the admin
    # panel showed the system "বন্ধ আছে" while the watcher was alive.
    last = float(_state().get("last_beat") or 0)
    if time.time() - last < 120:  # every 2m
        return
    _k = stock_key()
    _fp = hashlib.sha256(_k).hexdigest()[:10] if _k else "none"
    fs_put("devstore_settings", "watcher",
           {"lastBeat": datetime.now(Dhaka).isoformat(),
            "stockKeyFp": _fp},
           mask=["lastBeat", "stockKeyFp"])
    st = _state(); st["last_beat"] = time.time(); _save_state(st)

BACKUP_COLLECTIONS = (
    "devstore_settings", "devstore_categories", "devstore_products",
    "devstore_payments", "devstore_users", "devstore_deposits",
    "devstore_orders", "devstore_sms", "devstore_messages",
    "devstore_voice", "devstore_sellcats", "devstore_sellproducts",
    "devstore_sellstock", "devstore_ledger", "devstore_files",
    "devstore_msgfiles")

def _backup_interval():
    """Hourly while small; slower as records grow so backups alone can
    never eat the free Firebase daily read quota at lakhs of users."""
    docs = _state().get("backup_docs") or 0
    if docs < 15000:
        return 21600
    if docs < 15000:
        return 21600
    return 86400

def _send_backup_to_channel(zip_path, caption):
    try:
        r = subprocess.run(["python3", TG_HELPER, "sendDocument",
                            NOTIFY_GROUP_ID, zip_path, caption],
                           timeout=180, capture_output=True, text=True)
        ok = '"message_id"' in (r.stdout or "")
        if not ok:
            log(f"channel backup FAILED rc={r.returncode} "
                f"out={(r.stdout or '')[:200]} err={(r.stderr or '')[:200]}")
        return ok
    except Exception as e:
        log(f"channel backup error: {e}")
        return False

def backup(force=False, channel=False):
    """FULL backup of EVERYTHING (users/balances/deposits/orders/history/
    products/stock/settings/payments/messages/ledger/coding files/
    screenshots) to 4 places: local JSON, chunked Firebase snapshot,
    daily zip in the owner's private Telegram channel, and a status doc
    the admin panel shows. Anti-wipe guard: a shrunk read never replaces
    the last good backup."""
    if not force and not _due("last_backup", _backup_interval(),
                              initial=_latest_backup_mtime()):
        return False
    try:
        base = os.path.join(os.path.dirname(os.path.abspath(__file__)), "backups")
        os.makedirs(base, exist_ok=True)
        data = {}
        for col in BACKUP_COLLECTIONS:
            data[col] = [{k: v for k, v in d.items() if k != "_ut"}
                         for d in fs_list(col)]
        stamp = datetime.now(Dhaka).strftime("%Y%m%d%H")
        import glob as _glob
        prev_counts = None
        for _pf in sorted(_glob.glob(os.path.join(base, "backup-2*.json"))):
            try:
                _pd = json.load(open(_pf, encoding="utf-8"))
                prev_counts = {c: len(v) for c, v in _pd.items()
                               if isinstance(v, list)}
            except Exception:
                pass
        new_counts = {c: len(v) for c, v in data.items()}
        total_balance = sum(float(u.get("balance") or 0)
                            for u in data["devstore_users"])
        wiped = False
        if prev_counts:
            if (prev_counts.get("devstore_users", 0) > 0
                    and new_counts.get("devstore_users", 0) == 0):
                wiped = True
            _pt = sum(prev_counts.values()); _nt = sum(new_counts.values())
            if _pt >= 20 and _nt < _pt * 0.5:
                wiped = True
        if wiped:
            with open(os.path.join(base, f"backup-suspicious-{stamp}.json"),
                      "w", encoding="utf-8") as fh:
                json.dump(data, fh, ensure_ascii=False)
            log(f"BACKUP GUARD: suspicious shrink prev={prev_counts} "
                f"new={new_counts}; kept previous good backup, "
                "Firebase snapshot NOT overwritten")
            notify_group("⚠️ ডেভেলপার স্টোর ব্যাকআপ সতর্কতা: হিসাব হঠাৎ কম "
                         "দেখাচ্ছে, আগের ভালো ব্যাকআপটাই রাখা হয়েছে। "
                         "কিছু মুছবেন না, আমাকে জানান।")
            return False
        payload = json.dumps(data, ensure_ascii=False)
        sha = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        path = os.path.join(base, f"backup-{stamp}.json")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(payload)
        # verify the written file re-reads with the same counts + checksum
        check = json.load(open(path, encoding="utf-8"))
        assert {c: len(v) for c, v in check.items()} == new_counts
        assert hashlib.sha256(open(path, "rb").read()).hexdigest() == sha
        log(f"backup written backup-{stamp}.json counts={new_counts} "
            f"totalBalance={total_balance} sha={sha[:12]}")
        st = _state(); st["backup_docs"] = sum(new_counts.values())
        _save_state(st)
        # retention: routine backups 30 days; first backup of each day 90
        for _pf in _glob.glob(os.path.join(base, "backup-2*.json")):
            try:
                age = time.time() - os.path.getmtime(_pf)
                first_of_day = os.path.basename(_pf)[-7:-5] in ("00", "01")
                if age > (90 if first_of_day else 30) * 86400:
                    os.remove(_pf)
            except Exception:
                pass
        # daily code copy (app + watcher + bot) beside the data
        code_dir = os.path.join(base, "code-" + datetime.now(Dhaka).strftime("%Y%m%d"))
        if not os.path.isdir(code_dir):
            os.makedirs(code_dir, exist_ok=True)
            here = os.path.dirname(os.path.abspath(__file__))
            for f in ("public/index.html", "sms_watcher.py", "devstore_bot.py",
                      "fsutil.py", "deploy.sh", "restore_backup.py"):
                src = os.path.join(here, f)
                if os.path.exists(src):
                    with open(src, "rb") as a, open(
                            os.path.join(code_dir, os.path.basename(f)), "wb") as b:
                        b.write(a.read())
        # chunked Firebase snapshot: works at any size, one meta doc +
        # __cN part docs; a bad snapshot never overwrites the previous one
        try:
            snap_id = "backup-" + datetime.now(Dhaka).strftime("%Y%m%d-%H")
            CH = 700000
            parts = [payload[i:i + CH] for i in range(0, len(payload), CH)] or [""]
            for i, part in enumerate(parts):
                fs_put("devstore_backups", f"{snap_id}__c{i}", {"part": part})
            fs_put("devstore_backups", snap_id, {
                "createdAt": datetime.now(Dhaka).isoformat(),
                "counts": new_counts, "totalBalance": total_balance,
                "sha256": sha, "chunks": len(parts),
                "bytes": len(payload.encode("utf-8"))})
            log(f"firebase backup snapshot written {snap_id} "
                f"chunks={len(parts)} counts={new_counts}")
        except Exception:
            log("firebase backup error:\n" + traceback.format_exc())
        # daily (or on-demand) zip to the owner's private channel: a copy
        # that survives even if this machine and Firebase both die
        if channel or _due("last_channel_backup", 86400, initial=0):
            try:
                zip_path = os.path.join(base, f"devstore-backup-{stamp}.zip")
                with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as z:
                    z.write(path, os.path.basename(path))
                    if os.path.isdir(code_dir):
                        for f in sorted(os.listdir(code_dir)):
                            z.write(os.path.join(code_dir, f), "code/" + f)
                caption = ("🛡️ ডেভেলপার স্টোর পূর্ণ ব্যাকআপ\n"
                           f"👥 ইউজার: {new_counts.get('devstore_users', 0)} জন\n"
                           f"💰 মোট ব্যালেন্স: ৳{total_balance:,.0f}\n"
                           f"🧾 অর্ডার: {new_counts.get('devstore_orders', 0)} · "
                           f"💳 ডিপোজিট: {new_counts.get('devstore_deposits', 0)}\n"
                           f"📦 প্রোডাক্ট: {new_counts.get('devstore_products', 0) + new_counts.get('devstore_sellproducts', 0)}")
                if _send_backup_to_channel(zip_path, caption):
                    log("channel backup sent")
            except Exception:
                log("channel backup error:\n" + traceback.format_exc())
        # status the admin panel shows
        try:
            fs_put("devstore_settings", "backupStatus", {
                "lastAt": datetime.now(Dhaka).isoformat(),
                "counts": new_counts, "totalBalance": total_balance,
                "sha256": sha[:16],
                "intervalHours": _backup_interval() // 3600})
        except Exception:
            log("backup status error:\n" + traceback.format_exc())
        return True
    except Exception:
        log("backup error:\n" + traceback.format_exc())
        return False

def publish_catalog(force=False):
    """One snapshot doc (chunked) holding settings+cats+products+payments+
    sell cats/products, so a user opening the app reads ~2 docs instead
    of ~25. That is what lets many more users run on the free quota.
    Admin saves also publish from the panel; this catches stock changes
    from purchases. Buy flow still re-reads the live product doc."""
    if not force and not _due("last_catalog_publish", 3600, initial=0):
        return
    try:
        def clean(docs):
            return [{k: v for k, v in d.items() if k != "_ut"} for d in docs]
        def clean_sell(docs):
            # Never publish the owner's Google Sheet link / sync hashes
            # in the public catalog: anyone could download all stock.
            drop = ("_ut", "sheetLink", "sheetUrl", "googleSheetLink",
                    "sheetHashes", "soldHashes")
            return [{k: v for k, v in d.items() if k not in drop}
                    for d in docs]
        main = fs_get("devstore_settings", "main") or {}
        main.pop("_ut", None)
        cat = {"settings": main,
               "cats": clean(fs_list("devstore_categories")),
               "products": clean(fs_list("devstore_products")),
               "payments": clean(fs_list("devstore_payments")),
               "sellCats": clean(fs_list("devstore_sellcats")),
               "sellProducts": clean_sell(fs_list("devstore_sellproducts"))}
        payload = json.dumps(cat, ensure_ascii=False)
        CH = 700000
        parts = [payload[i:i + CH] for i in range(0, len(payload), CH)] or [""]
        for i, part in enumerate(parts):
            fs_put("devstore_settings", f"catalog__c{i}", {"part": part})
        fs_put("devstore_settings", "catalog", {
            "updatedAt": datetime.now(Dhaka).isoformat(),
            "chunks": len(parts), "bytes": len(payload.encode("utf-8"))})
    except Exception:
        log("publish catalog error:\n" + traceback.format_exc())

def check_backup_request():
    """Admin panel 'এখনই ব্যাকআপ নিন' button: watcher runs a full backup
    (with channel copy) within one full cycle, then clears the request."""
    try:
        req = fs_get_fields("devstore_settings", "backupRequest",
                            ["requestedAt"], fresh=True) or {}
        at = req.get("requestedAt")
        if not at:
            return
        last = _state().get("last_backup_request_done") or ""
        if at <= last:
            return
        log(f"manual backup requested at {at}")
        if backup(force=True, channel=_due("last_channel_backup", 3600, initial=0)):
            st = _state(); st["last_backup_request_done"] = at
            _save_state(st)
    except Exception:
        log("backup request check error:\n" + traceback.format_exc())

def ensure_voice_intro():
    """Admin বদলালে অ্যাপের নাম, নতুন নামের intro অডিও বানিয়ে Firebase-এ রাখে।
    অ্যাপ ভয়েসের শুরুতে এই intro বাজায়, তাই ভয়েসে সবসময় বর্তমান নামই শোনা যায়।"""
    if not _due("last_voice_check", 1800, initial=time.time()):
        return
    try:
        st = fs_get_fields("devstore_settings", "main", ["appName"],
                           fresh=True) or {}
        name = (st.get("appName") or "ডেভেলপার স্টোর").strip()
        cur = fs_get_fields("devstore_voice", "intro",
                            ["generatedFor", "updatedAt"], fresh=True) or {}
        if cur.get("generatedFor") == name:
            return
        out = "/tmp/devstore-intro-voice.mp3"
        r = subprocess.run(["/opt/hatch/bin/tts", "speak", "--language", "bn",
                            "--output", out, "--text-stdin"],
                           input=name + "।", capture_output=True, text=True, timeout=120)
        if r.returncode != 0 or not os.path.exists(out):
            log(f"voice intro tts failed rc={r.returncode} {(r.stderr or '')[:200]}")
            return
        with open(out, "rb") as fh:
            b64 = base64.b64encode(fh.read()).decode()
        fs_put("devstore_voice", "intro",
               {"generatedFor": name, "data": b64,
                "updatedAt": datetime.now(Dhaka).isoformat()})
        log(f"voice intro generated for app name: {name}")
    except Exception:
        log("voice intro error:\n" + traceback.format_exc())

def deposit_cycle():
    """The money path, run every ~15s: sync SMS, approve exact matches.
    Unmatched stay pending for manual admin reject (never auto-reject).
    Nothing heavy may block this."""
    started = time.time()
    sell = read_sell()
    global _dep_settings_cache
    try:
        _dep_settings_cache
    except NameError:
        _dep_settings_cache = (0, {})
    if time.time() - _dep_settings_cache[0] > 60:
        _dep_settings_cache = (time.time(), fs_get_fields(
            "devstore_settings", "main",
            ["autoDeposit", "autoRejectMinutes"], fresh=True) or {})
    settings = _dep_settings_cache[1]
    try:
        sync_sms(sell)
    except Exception:
        log("step sync_sms error:\n" + traceback.format_exc())
    try:
        pending = pending_deposits()
    except Exception:
        log("step pending_deposits error:\n" + traceback.format_exc())
        return 0
    if pending:
        try:
            still = match_deposits(sell, settings=settings, pending=pending)
        except Exception:
            log("step match_deposits error:\n" + traceback.format_exc())
            still = pending
        try:
            expire_deposits(settings=settings, pending=still)
        except Exception:
            log("step expire_deposits error:\n" + traceback.format_exc())
        log(f"deposit check: {len(pending)} pending, "
            f"{time.time() - started:.1f}s")
    return len(pending)

_delivery_lock = threading.Lock()
def _locked_delivery(fn):
    if _delivery_lock.acquire(blocking=False):
        try: fn()
        finally: _delivery_lock.release()
def fast_delivery_loop():
    """Product delivery to buyer inbox as fast as the network allows.
    Each Supabase call is ~0.3s through the proxy, so the critical path
    is kept to: tiny poll -> ONE fetch of only changed orders -> send.
    Sent-flag writes happen async after the send. First run processes
    anything already waiting; full_cycle re-scans all every 5 min."""
    watermark = "1970-01-01T00:00:00+00:00"
    first = True
    _last_resend_scan = 0
    while True:
        # Age-independent resend scan (~45s): ANY delivered order with
        # botSent=False is retried even if its updated_at is old and the
        # watermark already passed it (2026-12-20 stuck deliveries).
        if time.time() - _last_resend_scan >= 45:
            _last_resend_scan = time.time()
            try:
                if _delivery_lock.acquire(timeout=20):
                    try:
                        _all = fs_query("devstore_orders",
                            [("kind","sell"),("status","delivered")], None, limit=500)
                        _cand = _delivery_candidates(_all)
                        if _cand:
                            log("resend scan: %d delivered unsent order(s)" % len(_cand))
                            process_sell_orders(_cand)
                    finally:
                        _delivery_lock.release()
            except Exception:
                log("resend scan error: " + str(sys.exc_info()[1])[:200])
        started = time.time()
        try:
            rows = fs_recent_full("devstore_orders", watermark, limit=100)
            if rows or first:
                # DELIVERY-DELAY FIX (2026-12-20): the watermark used to
                # advance BEFORE the lock check, so if full_cycle held
                # the delivery lock (or processing raised), those changed
                # orders were silently dropped and only re-scanned by
                # full_cycle up to 5 minutes later -- the owner saw
                # manual delivery reach the buyer inbox very late.
                # Now: wait for the lock (bounded), process, and only
                # then advance; on any error the rows are retried next
                # poll. Sends are flag-guarded (botSent/buyerDm*), so a
                # retry never double-sends.
                if _delivery_lock.acquire(timeout=20):
                    try:
                        if first:
                            process_sell_orders()
                            process_buyer_notifications()
                            first = False
                        else:
                            orders = rows  # data came with the poll
                            process_sell_orders(orders)
                            process_buyer_notifications(orders)
                        if rows:
                            watermark = max(r["_ut"] for r in rows)
                    finally:
                        _delivery_lock.release()
                # lock busy >20s: watermark untouched, retry next poll
        except Exception:
            log("fast delivery error: " + str(sys.exc_info()[1])[:200])
            time.sleep(2)
        # Poll call itself takes ~0.3s; short pause keeps detection
        # delay low without hammering Supabase (tiny id-only response).
        time.sleep(max(0.02, 0.35 - (time.time() - started)))


# ---------- instant notifications (2026-12-20) ----------
# New product/stock -> ALL users bot inbox. Upload/order/deposit/approve
# -> ONLY admin (7169508726) bot inbox. Via devstore_messages queue,
# bot queue_worker sends within ~0.25s poll.
def queue_bot_msg(text, kind="direct", target=ADMIN_TG_ID):
    mid = "msg_" + uuid.uuid4().hex[:14]
    fs_put("devstore_messages", mid, {
        "kind": kind, "type": "text", "text": text, "caption": text,
        "targetUid": "", "targetTgId": str(target) if kind == "direct" else "",
        "targetName": "", "mediaChunks": 0, "mediaMime": "", "mediaName": "",
        "status": "pending", "total": 0, "sent": 0, "failed": 0, "error": "",
        "createdAt": datetime.now(timezone.utc).isoformat()})
    return mid

def _notify_init_state():
    st = _state()
    if "notify_wm" not in st:
        now = datetime.now(timezone.utc).isoformat()
        st["notify_wm"] = {c: now for c in
            ("devstore_orders", "devstore_deposits",
             "devstore_products", "devstore_sellproducts")}
        st["notify_order_status"] = {}
        st["notify_dep_status"] = {}
        # snapshot existing products/stock silently (no flood for old items)
        snap = {}
        for col in ("devstore_products", "devstore_sellproducts"):
            for x in fs_list_fields(col, ["title", "stockCount", "manualStock", "mode"]):
                snap[x["id"]] = [x.get("title") or "",
                                 int(x.get("stockCount") or 0)
                                 + (int(x.get("manualStock") or 0)
                                    if x.get("mode") == "manual" else 0)]
        st["notify_prod_snap"] = snap
        _save_state(st)
        log("notify system initialized (watermark now, old items silent)")
    return st

def notify_events():
    st = _notify_init_state()
    wm = st["notify_wm"]; changed = False
    # orders: new -> admin; status -> delivered/done/rejected -> admin
    rows = fs_recent_full("devstore_orders", wm["devstore_orders"], limit=100)
    for o in rows:
        if str(o["id"]).startswith("test"):
            continue
        prev = st["notify_order_status"].get(o["id"])
        cur = o.get("status") or ""
        if prev is None:
            _det = o.get("buyerDetails") or o.get("buyerInfo") or []
            _det_txt = "".join(
                f"\n📝 {x.get('label')}: {x.get('value')}"
                for x in _det if isinstance(x, dict) and x.get("label"))
            queue_bot_msg(f"🛒 নতুন অর্ডার এসেছে!\n📦 {o.get('title') or ''}"
                          f" ×{o.get('qty') or 1} — ৳{o.get('price')}\n"
                          f"👤 {o.get('userName') or ''} 🆔 {o.get('tgId') or o.get('uid') or ''}\n"
                          f"📌 অবস্থা: {cur}" + _det_txt)
            log(f"admin notified new order {o['id']}")
        elif cur != prev and cur in ("delivered", "done", "rejected"):
            queue_bot_msg(f"✅ অর্ডার {cur} হয়েছে\n📦 {o.get('title') or ''} — ৳{o.get('price')}\n"
                          f"👤 {o.get('userName') or ''} 🆔 {o.get('tgId') or o.get('uid') or ''}")
            log(f"admin notified order {cur} {o['id']}")
        st["notify_order_status"][o["id"]] = cur; changed = True
    if rows:
        wm["devstore_orders"] = max(r["_ut"] for r in rows); changed = True
    # deposits: new request -> admin; approved/rejected -> admin
    rows = fs_recent_full("devstore_deposits", wm["devstore_deposits"], limit=100)
    for d in rows:
        prev = st["notify_dep_status"].get(d["id"])
        cur = d.get("status") or ""
        method = METHOD_NAMES.get(d.get("method"), d.get("method") or "")
        if prev is None:
            queue_bot_msg(f"💰 নতুন ডিপোজিট রিকোয়েস্ট!\n৳{d.get('amount')} · {method}\n"
                          f"🧾 TrxID: {d.get('txn')}\n👤 {d.get('userName') or d.get('uid') or ''}")
            log(f"admin notified deposit request {d['id']}")
        elif cur != prev and cur in ("approved", "rejected"):
            queue_bot_msg(f"{'✅' if cur=='approved' else '❌'} ডিপোজিট {cur} হয়েছে\n"
                          f"৳{d.get('approvedAmount', d.get('amount'))} · {method}\n"
                          f"🧾 TrxID: {d.get('txn')}\n👤 {d.get('userName') or d.get('uid') or ''}")
            log(f"admin notified deposit {cur} {d['id']}")
        st["notify_dep_status"][d["id"]] = cur; changed = True
    if rows:
        wm["devstore_deposits"] = max(r["_ut"] for r in rows); changed = True
    # products/stock: new product or stock increase -> ALL users;
    # other edits (upload/update) -> admin only
    for col in ("devstore_products", "devstore_sellproducts"):
        rows = fs_recent_full(col, wm[col], limit=100)
        for x in rows:
            title = x.get("title") or "প্রোডাক্ট"
            stock = int(x.get("stockCount") or 0) + (
                int(x.get("manualStock") or 0) if x.get("mode") == "manual" else 0)
            old = st["notify_prod_snap"].get(x["id"])
            if old is None:
                queue_bot_msg(f"🆕 নতুন প্রোডাক্ট এসেছে!\n📦 {title}\n"
                              f"🛒 স্টোর খুলে এখনই দেখুন 👇", kind="broadcast")
                log(f"broadcast new product {x['id']}")
            elif stock > int(old[1]):
                queue_bot_msg(f"📦 স্টক এসেছে!\n{title} — এখন {stock} পিস স্টকে আছে\n"
                              f"🛒 স্টোর খুলে অর্ডার করুন 👇", kind="broadcast")
                log(f"broadcast stock {x['id']} {old[1]}->{stock}")
            elif title != old[0]:
                queue_bot_msg(f"✏️ প্রোডাক্ট আপডেট/আপলোড হয়েছে: {title}")
            st["notify_prod_snap"][x["id"]] = [title, stock]; changed = True
        if rows:
            wm[col] = max(r["_ut"] for r in rows); changed = True
    if changed:
        # keep state bounded
        for k in ("notify_order_status", "notify_dep_status"):
            if len(st[k]) > 2000:
                st[k] = dict(list(st[k].items())[-1000:])
        _save_state(st)

def notify_loop():
    while True:
        try:
            process_user_deposit_notifications_recent()
        except Exception:
            log("user deposit DM error:\n" + traceback.format_exc())
        try:
            process_api_reveal_validations()
            process_api_key_deliveries()
        except Exception:
            log("api notify loop error:\n" + traceback.format_exc())
        try:
            notify_events()
        except Exception:
            log("notify loop error:\n" + traceback.format_exc())
            time.sleep(3)
        time.sleep(2)

# ---------- API key / reseller system (2026-12-21) ----------
# Owner spec: reseller applies in profile -> admin approves -> only then
# key + docs. Approved reseller's own bot/website/mini-app sends signed
# requests (HMAC with the secret key; the key itself is NEVER sent or
# stored plaintext -- DB holds only sha256 hash + enc1 copy under the
# stock key). Buy = balance deducted (CAS, ledger) + serial stock pieces
# claimed, response encrypted with the API key so only the key holder
# can read delivered pieces. Idempotency: request doc id is
# <keyId>_<requestId> and a CAS claim pending->processing means the same
# request can never charge twice. Runs only where STOCK_KEY exists
# (local delivery_only every cycle; GitHub watcher without key = no-op,
# requests stay pending until the key host processes them).
API_RATE_PER_MIN = 0  # unlimited use: balance + stock are the only limits
API_RATE_PER_DAY = 0
API_MAX_QTY = 0

def _api_result_enc(api_key, obj):
    key = hashlib.sha256(str(api_key).encode()).digest()
    nonce = os.urandom(12)
    cipher = _xor_stream(key, nonce, json.dumps(obj, ensure_ascii=False).encode("utf-8"))
    tag = base64.b64encode(
        hmac.new(key, nonce + cipher, hashlib.sha256).digest()[:16]).decode()
    return "api1:%s:%s:%s" % (base64.b64encode(nonce).decode(), tag,
                              base64.b64encode(cipher).decode())

def _api_canonical(req):
    base=[str(req.get("action") or ""), str(req.get("productId") or ""),
          str(int(req.get("qty") or 1)), str(req.get("planLabel") or ""),
          str(int(req.get("ts") or 0)), str(req.get("requestId") or "")]
    if int(req.get("v") or 1)>=2:
        details=json.dumps(req.get("buyerDetails") or [],ensure_ascii=False,sort_keys=True,separators=(",",":"))
        base += [str(req.get("option") or ""),str(req.get("orderId") or ""),
                 hashlib.sha256(details.encode()).hexdigest()]
    return "|".join(base)

def _api_finish(req, status, fields):
    data = {"status": status,
            "finishedAt": datetime.now(timezone.utc).isoformat()}
    data.update(fields)
    try:
        fs_put("devstore_apirequests", req["id"], data, mask=list(data.keys()))
    except Exception:
        log("api finish save failed %s:\n%s" % (req.get("id"), traceback.format_exc()))

def _api_rate_ok(app):
    """Unlimited API use: balance + stock are the only limits."""
    return True

def _api_plan_reserve(prod, plan_label, qty, collection="devstore_sellproducts"):
    """Decrement per-plan stock if the plan has its own stock.
    Returns (plan_idx, reserved_bool) or raises ValueError('out_of_stock')."""
    plans = [dict(x) if isinstance(x, dict) else x for x in (prod.get("plans") or [])]
    valid = [(i, x) for i, x in enumerate(plans)
             if isinstance(x, dict) and str(x.get("label") or "").strip()
             and float(x.get("price") or 0) > 0]
    if not valid:
        return -1, False, float(prod.get("priceFile") or 0)
    chosen = None
    for i, x in valid:
        if str(x.get("label")).strip() == str(plan_label or "").strip():
            chosen = (i, x); break
    if chosen is None:
        if plan_label:
            raise ValueError("plan_not_found")
        chosen = valid[0]
    i, plan = chosen
    price = round(float(plan.get("price") or 0), 2)
    if plan.get("stock") is None or plan.get("stock") == "":
        return i, False, price
    # CAS decrement on the product doc
    for _ in range(5):
        fresh = fs_get(collection, prod["id"], fresh=True)
        fplans = [dict(x) if isinstance(x, dict) else x
                  for x in (fresh.get("plans") or [])]
        if i >= len(fplans) or str(fplans[i].get("label") or "") != str(plan.get("label") or ""):
            raise ValueError("plan_not_found")
        cur = fplans[i].get("stock")
        if cur is None or cur == "":
            return i, False, price
        if int(cur) < qty:
            raise ValueError("out_of_stock")
        fplans[i]["stock"] = int(cur) - qty
        try:
            fs_put(collection, prod["id"], {"plans": fplans},
                   mask=["plans"], precondition_ut=fresh["_ut"])
            return i, True, price
        except Exception:
            continue
    raise ValueError("busy_retry")

def _api_restore_pieces(product_id, enc_pieces):
    if not enc_pieces:
        return
    fs_put("devstore_sellstock", "stk_" + uuid.uuid4().hex[:12],
           {"productId": product_id, "pieces": enc_pieces,
            "createdAt": datetime.now(Dhaka).isoformat()})
    _sheet_unrecord_sold(product_id, enc_pieces)
    recount_stock(product_id)

def _api_buyer_details(req, prod):
    raw=req.get("buyerDetails") or []
    vals={}
    if isinstance(raw,dict):
        vals={str(k):str(v) for k,v in raw.items()}
        raw=[{"label":k,"value":v} for k,v in raw.items()]
    out=[]
    for x in raw if isinstance(raw,list) else []:
        if isinstance(x,dict) and str(x.get("label") or "").strip():
            out.append({"key":str(x.get("key") or "custom"),"label":str(x["label"]).strip(),"value":str(x.get("value") or "")})
            vals[str(x["label"]).strip()]=str(x.get("value") or "")
            if x.get("key"): vals[str(x["key"])]=str(x.get("value") or "")
    fields=[x for x in (prod.get("buyerFields") or []) if isinstance(x,dict) and str(x.get("label") or "").strip()]
    if fields:
        out=[]
        for f in fields:
            v=vals.get(str(f.get("key") or "")) or vals.get(str(f.get("label")).strip()) or ""
            if not str(v).strip(): raise ValueError("buyer_details_required:"+str(f.get("label")))
            out.append({"key":str(f.get("key") or "custom"),"label":str(f["label"]).strip(),"value":str(v)})
    return out

def _api_manual_reserve(product_id,qty):
    for _ in range(6):
        fresh=fs_get("devstore_sellproducts",product_id,fresh=True)
        if not fresh: raise ValueError("product_not_found")
        cur=int(fresh.get("manualStock") or 0)
        if cur<qty: raise ValueError("out_of_stock")
        try:
            fs_put("devstore_sellproducts",product_id,{"manualStock":cur-qty},mask=["manualStock"],precondition_ut=fresh["_ut"])
            return cur-qty
        except Exception: continue
    raise ValueError("busy_retry")

def _api_manual_restore(product_id,qty):
    for _ in range(6):
        fresh=fs_get("devstore_sellproducts",product_id,fresh=True)
        if not fresh: return
        try:
            fs_put("devstore_sellproducts",product_id,{"manualStock":int(fresh.get("manualStock") or 0)+qty},mask=["manualStock"],precondition_ut=fresh["_ut"]); return
        except Exception: continue

def _api_order_base(app,prod,req,oid,total,balance_after,unit,plan_idx,plan_reserved,details):
    user=fs_get("devstore_users",app["id"]) or {}
    return {"uid":app["id"],"userName":user.get("name") or app.get("name") or "",
      "tgId":user.get("tgId") or app.get("tgId") or "","productId":prod["id"],
      "title":prod.get("title") or "","qty":int(req.get("qty") or 1),
      "unitPrice":unit,"price":total,"planLabel":str(req.get("planLabel") or ""),
      "planPrice":unit if plan_idx>=0 else 0,"planIdx":plan_idx,
      "planStockUsed":bool(plan_reserved),"balanceAfter":balance_after,
      "buyerInfo":details,"buyerDetails":details,"buyerDocs":[],
      "groupNotified":False,"deliveryText":"","deliveryItems":[],"deliveryItemsEnc":[],
      "botSent":False,"apiOrder":True,"apiKeyId":app.get("keyId") or "",
      "apiRequestId":req.get("requestId") or "","liveLink":"","userLink":"",
      "adminLink":"","deliveryMsg":"","createdAt":datetime.now(timezone.utc).isoformat()}

def _api_count_order(app,total):
    try:
        fresh=fs_get("devstore_apiapps",app["id"],fresh=True) or app
        fs_put("devstore_apiapps",app["id"],{"totalOrders":int(fresh.get("totalOrders") or 0)+1,
          "totalSpent":round(float(fresh.get("totalSpent") or 0)+total,2)},mask=["totalOrders","totalSpent"])
    except Exception: pass

def _api_manual_buy(app,req,prod=None):
    product_id=str(req.get("productId") or ""); qty=int(req.get("qty") or 0)
    if qty<1: raise ValueError("bad_qty")
    prod=prod or fs_get("devstore_sellproducts",product_id,fresh=True)
    if not prod or prod.get("active") is False: raise ValueError("product_not_found")
    min_qty=max(1,int(prod.get("minQty") or 1))
    if qty<min_qty: raise ValueError("below_min_qty")
    details=_api_buyer_details(req,prod)
    plan_idx,plan_reserved,unit=_api_plan_reserve(prod,req.get("planLabel"),qty)
    total=round(unit*qty,2)
    def undo_plan():
        if plan_reserved: _restore_plan_stock({"productId":product_id,"planIdx":plan_idx,"planLabel":req.get("planLabel")},qty)
    if total<=0: undo_plan(); raise ValueError("bad_price")
    try: _api_manual_reserve(product_id,qty)
    except Exception: undo_plan(); raise
    oid="ord_api_"+uuid.uuid4().hex[:14]
    try: balance_after=change_balance(app["id"],-total,False,reason="api-manual-purchase",ref=oid)
    except Exception:
        _api_manual_restore(product_id,qty); undo_plan(); raise ValueError("insufficient_balance")
    order=_api_order_base(app,prod,req,oid,total,balance_after,unit,plan_idx,plan_reserved,details)
    order.update({"option":"manual","kind":"sell","deliveryFmt":"","status":"pending-delivery","ptype":"other"})
    try: fs_put("devstore_orders",oid,order)
    except Exception:
        change_balance(app["id"],total,True,reason="refund",ref=oid)
        _api_manual_restore(product_id,qty); undo_plan(); raise ValueError("order_failed_retry")
    _api_count_order(app,total)
    return {"ok":True,"orderId":oid,"productId":product_id,"title":prod.get("title") or "",
      "qty":qty,"unitPrice":unit,"total":total,"balanceAfter":balance_after,
      "status":"pending-manual","delivery":"manual","items":[]}

def _api_dev_buy(app,req):
    product_id=str(req.get("productId") or "")
    prod=fs_get("devstore_products",product_id,fresh=True)
    if not prod or prod.get("active") is False: raise ValueError("product_not_found")
    option=str(req.get("option") or ("file" if prod.get("hasFile") else "host")).lower()
    if option not in ("file","host"): raise ValueError("bad_option")
    if option=="file" and not prod.get("hasFile"): raise ValueError("file_not_available")
    details=_api_buyer_details(req,prod)
    plan_idx,plan_reserved,unit=_api_plan_reserve(prod,req.get("planLabel"),1,"devstore_products")
    if plan_idx<0:
        unit=round(float(prod.get("priceHost" if option=="host" else "priceFile") or 0),2)
    total=unit
    def undo_plan():
        if plan_reserved:
            # restore in dev collection
            for _ in range(5):
                fresh=fs_get("devstore_products",product_id,fresh=True); plans=[dict(x) if isinstance(x,dict) else x for x in (fresh.get("plans") or [])]
                if plan_idx>=len(plans): return
                plans[plan_idx]["stock"]=int(plans[plan_idx].get("stock") or 0)+1
                try: fs_put("devstore_products",product_id,{"plans":plans},mask=["plans"],precondition_ut=fresh["_ut"]); return
                except Exception: continue
    if total<=0: undo_plan(); raise ValueError("bad_price")
    oid="ord_api_"+uuid.uuid4().hex[:14]
    try: balance_after=change_balance(app["id"],-total,False,reason="api-purchase",ref=oid)
    except Exception: undo_plan(); raise ValueError("insufficient_balance")
    req1=dict(req); req1["qty"]=1
    order=_api_order_base(app,prod,req1,oid,total,balance_after,unit,plan_idx,plan_reserved,details)
    order.update({"option":option,"kind":"dev","deliveryFmt":"api" if option=="file" else "",
      "status":"pending-live" if option=="host" else "delivered","ptype":str(prod.get("type") or "other"),
      "botSent":option=="file"})
    if option=="file": order["deliveredAt"]=datetime.now(timezone.utc).isoformat()
    try: fs_put("devstore_orders",oid,order)
    except Exception:
        change_balance(app["id"],total,True,reason="refund",ref=oid); undo_plan(); raise ValueError("order_failed_retry")
    _api_count_order(app,total)
    return {"ok":True,"orderId":oid,"productId":product_id,"title":prod.get("title") or "",
      "qty":1,"unitPrice":unit,"total":total,"balanceAfter":balance_after,
      "status":order["status"],"delivery":option,"fileName":prod.get("fileName") or "",
      "items":[],"note":"coding file bot inbox-e jabe" if option=="file" else "hosted delivery admin korbe, order_status diye check korun"}

def _api_order_status(app,req):
    oid=str(req.get("orderId") or req.get("productId") or "")
    o=fs_get("devstore_orders",oid,fresh=True)
    if not o or o.get("uid")!=app["id"]: raise ValueError("order_not_found")
    items=[]
    if o.get("status") in ("delivered","done") and o.get("deliveryItemsEnc"):
        items=[decrypt_piece(x) for x in o.get("deliveryItemsEnc") or []]
    return {"ok":True,"orderId":oid,"productId":o.get("productId") or "","title":o.get("title") or "",
      "qty":o.get("qty") or 1,"total":o.get("price") or 0,"status":o.get("status") or "",
      "option":o.get("option") or "","items":items,"deliveryText":o.get("deliveryText") or "",
      "deliveryMsg":o.get("deliveryMsg") or "","userLink":o.get("userLink") or o.get("liveLink") or "",
      "adminLink":o.get("adminLink") or ""}


def _api_buy(app, req, api_key):
    product_id = str(req.get("productId") or "")
    qty = int(req.get("qty") or 0)
    if qty < 1:
        raise ValueError("bad_qty")
    prod = fs_get("devstore_sellproducts", product_id, fresh=True)
    if not prod:
        return _api_dev_buy(app, req)
    if prod.get("active") is False:
        raise ValueError("product_not_found")
    min_qty = int(prod.get("minQty") or 0)
    if min_qty < 1:
        try:
            st = fs_get("devstore_settings", "main") or {}
            min_qty = max(1, int(st.get("sellMinQty") or 1))
        except Exception:
            min_qty = 1
    if qty < min_qty:
        raise ValueError("below_min_qty")
    sheet_stock = max(0, int(prod.get("stockCount") or 0))
    if qty > sheet_stock:
        # Automatic stock short -> manual product order (admin hand-delivers),
        # so one buy call works for automatic + manual products.
        if int(prod.get("manualStock") or 0) >= qty:
            return _api_manual_buy(app, req, prod)
        raise ValueError("out_of_stock")
    details = _api_buyer_details(req, prod)
    plan_idx, plan_reserved, unit = _api_plan_reserve(
        prod, req.get("planLabel"), qty)
    total = round(unit * qty, 2)
    if total <= 0:
        if plan_reserved:
            _restore_plan_stock({"productId": product_id, "planIdx": plan_idx,
                                 "planLabel": req.get("planLabel")}, qty)
        raise ValueError("bad_price")
    enc = claim_stock_pieces(product_id, qty)
    if len(enc) < qty:
        _api_restore_pieces(product_id, enc)
        if plan_reserved:
            _restore_plan_stock({"productId": product_id, "planIdx": plan_idx,
                                 "planLabel": req.get("planLabel")}, qty)
        raise ValueError("out_of_stock")
    items = [decrypt_piece(x) for x in enc]
    if any(x is None for x in items):
        _api_restore_pieces(product_id, enc)
        if plan_reserved:
            _restore_plan_stock({"productId": product_id, "planIdx": plan_idx,
                                 "planLabel": req.get("planLabel")}, qty)
        raise ValueError("delivery_failed_retry")
    oid = "ord_api_" + uuid.uuid4().hex[:14]
    try:
        balance_after = change_balance(app["id"], -total, False,
                                       reason="api-purchase", ref=oid)
    except Exception:
        _api_restore_pieces(product_id, enc)
        if plan_reserved:
            _restore_plan_stock({"productId": product_id, "planIdx": plan_idx,
                                 "planLabel": req.get("planLabel")}, qty)
        raise ValueError("insufficient_balance")
    user = fs_get("devstore_users", app["id"]) or {}
    order = {"uid": app["id"], "userName": user.get("name") or app.get("name") or "",
             "tgId": user.get("tgId") or app.get("tgId") or "",
             "productId": product_id, "title": prod.get("title") or "",
             "option": "instant", "kind": "sell", "qty": qty,
             "unitPrice": unit, "price": total,
             "planLabel": str(req.get("planLabel") or ""), "planPrice": unit if plan_idx >= 0 else 0,
             "planIdx": plan_idx, "planStockUsed": bool(plan_reserved),
             "deliveryFmt": "api", "balanceAfter": balance_after,
             "status": "delivered", "buyerInfo": details, "buyerDetails": details,
             "buyerDocs": [], "groupNotified": False, "deliveryText": "",
             "deliveryItems": [], "deliveryItemsEnc": enc, "botSent": True,
             "apiOrder": True, "apiKeyId": app.get("keyId") or "",
             "apiRequestId": req.get("requestId") or "",
             "liveLink": "", "userLink": "", "adminLink": "",
             "deliveryMsg": "", "ptype": "other",
             "deliveredAt": datetime.now(timezone.utc).isoformat(),
             "createdAt": datetime.now(timezone.utc).isoformat()}
    fs_put("devstore_orders", oid, order)
    try:
        fresh = fs_get("devstore_apiapps", app["id"], fresh=True) or app
        fs_put("devstore_apiapps", app["id"],
               {"totalOrders": int(fresh.get("totalOrders") or 0) + 1,
                "totalSpent": round(float(fresh.get("totalSpent") or 0) + total, 2)},
               mask=["totalOrders", "totalSpent"])
    except Exception:
        pass
    log("api buy ok key=%s product=%s qty=%s total=%s order=%s"
        % (app.get("keyId"), product_id, qty, total, oid))
    return {"ok": True, "orderId": oid, "productId": product_id,
            "title": prod.get("title") or "", "qty": qty, "unitPrice": unit,
            "total": total, "balanceAfter": balance_after, "items": items}

def _api_products():
    out=[]
    for p in fs_list("devstore_sellproducts"):
        if p.get("active") is False: continue
        plans=[{"label":str(x.get("label")),"price":round(float(x.get("price") or 0),2),
                "stock":(None if x.get("stock") in (None,"") else int(x.get("stock") or 0))}
               for x in (p.get("plans") or []) if isinstance(x,dict)
               and str(x.get("label") or "").strip() and float(x.get("price") or 0)>0]
        auto=max(0,int(p.get("stockCount") or 0)); manual=max(0,int(p.get("manualStock") or 0))
        out.append({"id":p["id"],"kind":"sell","title":p.get("title") or "",
          "price":round(float(p.get("priceFile") or 0),2),"stock":auto+manual,
          "automaticStock":auto,"manualStock":manual,
          "delivery":"automatic" if auto else ("manual" if manual else "out_of_stock"),
          "minQty":max(1,int(p.get("minQty") or 1)),"plans":plans,
          "buyerFields":[{"key":str(x.get("key") or "custom"),"label":str(x.get("label"))}
                         for x in (p.get("buyerFields") or []) if isinstance(x,dict) and x.get("label")]})
    dev=[]
    for p in fs_list("devstore_products"):
        if p.get("active") is False: continue
        plans=[{"label":str(x.get("label")),"price":round(float(x.get("price") or 0),2),
                "stock":(None if x.get("stock") in (None,"") else int(x.get("stock") or 0))}
               for x in (p.get("plans") or []) if isinstance(x,dict)
               and str(x.get("label") or "").strip() and float(x.get("price") or 0)>0]
        dev.append({"id":p["id"],"kind":"dev","type":p.get("type") or "",
          "title":p.get("title") or "","priceFile":round(float(p.get("priceFile") or 0),2),
          "priceHost":round(float(p.get("priceHost") or 0),2),"hasFile":bool(p.get("hasFile")),
          "fileName":p.get("fileName") or "","plans":plans,
          "buyerFields":[{"key":str(x.get("key") or "custom"),"label":str(x.get("label"))}
                         for x in (p.get("buyerFields") or []) if isinstance(x,dict) and x.get("label")]})
    return {"ok":True,"products":out,"developerProducts":dev}

def process_api_requests():
    if not stock_key():
        return 0
    try:
        pending = fs_query("devstore_apirequests", [("status", "pending")],
                           None, limit=50)
    except Exception:
        return 0
    done = 0
    for req in pending:
        try:
            # CAS claim: the same requestId can never be charged twice,
            # even if two hosts ever process at the same time.
            fs_put("devstore_apirequests", req["id"],
                   {"status": "processing",
                    "claimedAt": datetime.now(timezone.utc).isoformat()},
                   mask=["status", "claimedAt"], precondition_ut=req["_ut"])
        except Exception:
            continue
        try:
            key_id = str(req.get("keyId") or "")
            apps = fs_query("devstore_apiapps", [("keyId", key_id)], None, limit=2)
            app = apps[0] if apps else None
            if not app or app.get("status") != "approved" or not app.get("keyEnc"):
                raise ValueError("key_not_approved")
            api_key = decrypt_piece(app.get("keyEnc"))
            if not api_key:
                raise ValueError("key_unavailable")
            if hashlib.sha256(api_key.encode()).hexdigest() != str(app.get("keyHash") or ""):
                raise ValueError("key_mismatch")
            ts = int(req.get("ts") or 0)
            if abs(time.time() - ts) > 600:
                raise ValueError("stale_request")
            expect = hmac.new(api_key.encode(),
                              _api_canonical(req).encode(),
                              hashlib.sha256).hexdigest()
            if not hmac.compare_digest(expect, str(req.get("signature") or "")):
                raise ValueError("bad_signature")
            action = str(req.get("action") or "")
            if action == "buy":
                result = _api_buy(app, req, api_key)
            elif action == "manual_buy":
                result = _api_manual_buy(app, req)
            elif action == "developer_buy":
                result = _api_dev_buy(app, req)
            elif action == "order_status":
                result = _api_order_status(app, req)
            elif action == "products":
                result = _api_products()
            elif action == "balance":
                user = fs_get("devstore_users", app["id"], fresh=True) or {}
                result = {"ok": True, "balance": round(float(user.get("balance") or 0), 2)}
            else:
                raise ValueError("bad_action")
            _api_finish(req, "done",
                        {"resultEnc": _api_result_enc(api_key, result), "error": ""})
            done += 1
        except ValueError as e:
            _api_finish(req, "error", {"error": str(e), "resultEnc": ""})
        except Exception:
            log("api request error %s:\n%s" % (req.get("id"), traceback.format_exc()))
            _api_finish(req, "error", {"error": "server_error_retry_new_request", "resultEnc": ""})
    return done


# ---------- API key reveal (user checks/copies own key in mini app) ----------
# Flow: mini app creates a reveal doc with an ephemeral P-256 public key ->
# bot inbox gets a 6-digit code -> user enters code in mini app -> secret
# key is encrypted to that ephemeral key (ECDH) and returned. Plaintext key
# never sits in the database; a forged reveal doc only sends the code to
# the real owner's inbox, so it cannot steal the key.
_P256_P = 0xffffffff00000001000000000000000000000000ffffffffffffffffffffffff
_P256_A = _P256_P - 3
_P256_B = 0x5ac635d8aa3a93e7b3ebbd55769886bc651d06b0cc53b0f63bce3c3e27d2604b
_P256_G = (0x6b17d1f2e12c4247f8bce6e563a440f277037d812deb33a0f4a13945d898c296,
           0x4fe342e2fe1a7f9b8ee7eb4a7c0f9e162bce33576b315ececbb6406837bf51f5)
_P256_N = 0xffffffff00000000ffffffffffffffffbce6faada7179e84f3b9cac2fc632551

def _p256_add(p1, p2):
    if p1 is None:
        return p2
    if p2 is None:
        return p1
    x1, y1 = p1; x2, y2 = p2
    if x1 == x2 and (y1 + y2) % _P256_P == 0:
        return None
    if p1 == p2:
        m = (3 * x1 * x1 + _P256_A) * pow(2 * y1, -1, _P256_P) % _P256_P
    else:
        m = (y2 - y1) * pow(x2 - x1, -1, _P256_P) % _P256_P
    x3 = (m * m - x1 - x2) % _P256_P
    return (x3, (m * (x1 - x3) - y1) % _P256_P)

def _p256_mul(k, point):
    result = None
    addend = point
    while k:
        if k & 1:
            result = _p256_add(result, addend)
        addend = _p256_add(addend, addend)
        k >>= 1
    return result

def _b64u_decode(t):
    t = str(t or "").replace("-", "+").replace("_", "/")
    t += "=" * (-len(t) % 4)
    return base64.b64decode(t)

def _b64u_encode(b):
    return base64.urlsafe_b64encode(b).decode().rstrip("=")

def _p256_pub_from_jwk(jwk):
    try:
        x = int.from_bytes(_b64u_decode(jwk.get("x")), "big")
        y = int.from_bytes(_b64u_decode(jwk.get("y")), "big")
    except Exception:
        return None
    if not (0 < x < _P256_P and 0 < y < _P256_P):
        return None
    if (y * y - (x * x * x + _P256_A * x + _P256_B)) % _P256_P != 0:
        return None
    return (x, y)

def _api_docs_text(key_id):
    try:
        import fsutil as _fs
        pub = _fs.KEY or ""
    except Exception:
        pub = ""
    return chr(10).join([
        'MarketNova Store — Reseller API Document (Coding)',
        '================================================',
        'Key ID (public): "+str(key_id or "")+"',
        'API Key (secret): প্রোফাইল → 🔑 API Key থেকে কপি করুন। বটের ইনবক্সেও পাঠানো হয়েছে।',
        'গুরুত্বপূর্ণ: secret key ওয়েবসাইট/মিনি অ্যাপের frontend কোডে রাখবেন না। নিজের bot/server/backend থেকে API call করুন, key environment variable-এ রাখুন।',
        '',
        'কী কী করা যাবে (সব control কোড দিয়ে):',
        '1) products  — সব automatic + manual sell product এবং developer product (coding file/hosted) list, দাম, stock, plan, buyerFields দেখা।',
        '2) balance   — নিজের store balance দেখা।',
        '3) buy       — automatic stock থাকলে সাথে সাথে items; automatic না থাকলে manual stock থাকলে manual order (admin হাতে delivery দেবে)। Developer product id দিলেও buy কাজ করবে।',
        '4) manual_buy— manual stock product-এর order; balance কাটবে, manual stock কমবে, admin bot-এ খবর যাবে, delivery হলে buyer bot inbox-এ যাবে।',
        '5) developer_buy — coding file (option=file, file buyer bot inbox-এ) অথবা hosted/live (option=host, admin setup করবে)।',
        '6) order_status — manual/hosted order-এর অবস্থা, delivery হলে items/text/link দেখা।',
        'ব্যবহারের কোনো fixed limit নেই: balance আর stock থাকলেই order হবে। একই requestId আবার পাঠালে দুইবার টাকা কাটবে না (idempotent)।',
        '',
        'Endpoint:',
        'POST https://vnlqhfikobekmbvoefup.supabase.co/rest/v1/devstore_docs',
        'Headers: apikey + Authorization Bearer = publishable key, Content-Type application/json, Prefer resolution=merge-duplicates',
        'Publishable key: "+pub+"',
        '',
        'Request JSON:',
        '{"collection":"devstore_apirequests","id":"<KEY_ID>_<requestId>","data":{',
        ' "v":2,"keyId":"<KEY_ID>","requestId":"unique-id","action":"buy","productId":"sellprod_...","qty":1,',
        ' "planLabel":"","option":"","orderId":"","buyerDetails":[],"ts":<unix seconds>,',
        ' "signature":"<hmac hex>","status":"pending"}}',
        'buyerDetails: product-এর buyerFields থাকলে সব দিতে হবে, যেমন [{"key":"gmail","label":"জিমেল অ্যাড্রেস","value":"a@gmail.com"}] অথবা {"gmail":"a@gmail.com"}।',
        'Signature (v2): HMAC-SHA256(API_KEY, action|productId|qty|planLabel|ts|requestId|option|orderId|SHA256(JSON buyerDetails sorted)) hex।',
        'ts এখনকার সময়ের ১০ মিনিটের মধ্যে হতে হবে।',
        '',
        'Result পড়া:',
        'GET .../devstore_docs?select=data&collection=eq.devstore_apirequests&id=eq.<KEY_ID>_<requestId>',
        'status=done হলে data.resultEnc খুলুন (নিচের code-এ open_result আছে)। status=error হলে data.error দেখুন, টাকা কাটবে না।',
        'buy automatic result: {ok,orderId,title,qty,unitPrice,total,balanceAfter,items:[...]}',
        'manual result: {ok,orderId,status:pending-manual,total,balanceAfter} — পরে order_status call করুন।',
        'products result: {ok,products:[{id,title,price,stock,automaticStock,manualStock,delivery,minQty,plans,buyerFields}],developerProducts:[...]}',
        '',
        '================ Python complete code ================',
        'import os,hashlib,hmac,json,time,uuid,base64,requests',
        "KEY_ID=os.environ['MARKETNOVA_KEY_ID']",
        "API_KEY=os.environ['MARKETNOVA_API_KEY']",
        "SB='https://vnlqhfikobekmbvoefup.supabase.co/rest/v1/devstore_docs'",
        'PUB=\'"+pub+"\'',
        "H={'apikey':PUB,'Authorization':'Bearer '+PUB,'Content-Type':'application/json'}",
        'def open_result(enc):',
        "    _,nb,tag,cb=enc.split(':',3); key=hashlib.sha256(API_KEY.encode()).digest()",
        '    nonce=base64.b64decode(nb); cipher=base64.b64decode(cb)',
        '    expect=base64.b64encode(hmac.new(key,nonce+cipher,hashlib.sha256).digest()[:16]).decode()',
        "    assert hmac.compare_digest(expect,tag), 'bad result tag'",
        '    out=bytearray(); ctr=0',
        '    while len(out)<len(cipher):',
        "        ks=hashlib.sha256(key+nonce+ctr.to_bytes(4,'big')).digest(); ctr+=1",
        '        out+=bytes(a^b for a,b in zip(cipher[len(out):],ks))',
        '    return json.loads(bytes(out[:len(cipher)]).decode())',
        "def call(action,product_id='',qty=1,plan='',option='',order_id='',buyer_details=None,request_id=None):",
        '    rid=request_id or uuid.uuid4().hex[:20]; ts=int(time.time()); bd=buyer_details or []',
        "    bd_hash=hashlib.sha256(json.dumps(bd,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()",
        "    msg=f'{action}|{product_id}|{qty}|{plan}|{ts}|{rid}|{option}|{order_id}|{bd_hash}'",
        '    sig=hmac.new(API_KEY.encode(),msg.encode(),hashlib.sha256).hexdigest()',
        "    data={'v':2,'keyId':KEY_ID,'requestId':rid,'action':action,'productId':product_id,'qty':qty,",
        "          'planLabel':plan,'option':option,'orderId':order_id,'buyerDetails':bd,'ts':ts,'signature':sig,'status':'pending'}",
        '    requests.post(SB,headers={**H,\'Prefer\':\'resolution=merge-duplicates\'},json={\'collection\':\'devstore_apirequests\',\'id\':f\'"+str(key_id or "")+"_{rid}\',\'data\':data},timeout=30).raise_for_status()',
        '    for _ in range(120):',
        "        rows=requests.get(SB,headers=H,params={'select':'data','collection':'eq.devstore_apirequests','id':'eq.'+KEY_ID+'_'+rid},timeout=30).json()",
        "        d=rows[0]['data'] if rows else {}",
        "        if d.get('status')=='done': return open_result(d['resultEnc'])",
        "        if d.get('status')=='error': raise RuntimeError(d.get('error'))",
        '        time.sleep(1)',
        "    raise TimeoutError('result আসেনি; একই request_id দিয়ে আবার check করুন, নতুন order দেবেন না')",
        '# উদাহরণ:',
        "# print(call('products'))",
        "# print(call('balance'))",
        "# print(call('buy','sellprod_xxx',qty=2))",
        "# print(call('manual_buy','sellprod_xxx',qty=1,buyer_details=[{'key':'gmail','label':'জিমেল অ্যাড্রেস','value':'a@gmail.com'}]))",
        "# print(call('developer_buy','prod_xxx',option='file'))  # বা option='host'",
        "# print(call('order_status',order_id='ord_api_xxx'))",
        '',
        '================ JavaScript / Node complete code ================',
        '// npm i node-fetch  (Node 18+ হলে fetch built-in)',
        "const crypto=require('crypto');",
        'const KEY_ID=process.env.MARKETNOVA_KEY_ID, API_KEY=process.env.MARKETNOVA_API_KEY;',
        "const SB='https://vnlqhfikobekmbvoefup.supabase.co/rest/v1/devstore_docs';",
        'const PUB=\'"+pub+"\';',
        "const H={apikey:PUB,Authorization:'Bearer '+PUB,'Content-Type':'application/json'};",
        "function stable(v){ if(Array.isArray(v)) return '['+v.map(stable).join(',')+']';",
        "  if(v&&typeof v==='object') return '{'+Object.keys(v).sort().map(k=>JSON.stringify(k)+':'+stable(v[k])).join(',')+'}';",
        '  return JSON.stringify(v); }',
        "function openResult(enc){ const [,nb,tag,cb]=enc.split(':');",
        "  const key=crypto.createHash('sha256').update(API_KEY).digest();",
        "  const nonce=Buffer.from(nb,'base64'), cipher=Buffer.from(cb,'base64');",
        "  const expect=crypto.createHmac('sha256',key).update(Buffer.concat([nonce,cipher])).digest().subarray(0,16).toString('base64');",
        "  if(expect!==tag) throw new Error('bad result tag');",
        '  const out=Buffer.alloc(cipher.length); let ctr=0;',
        '  while(ctr*32<cipher.length){ const c=Buffer.alloc(4); c.writeUInt32BE(ctr);',
        "    const ks=crypto.createHash('sha256').update(Buffer.concat([key,nonce,c])).digest();",
        '    for(let i=0;i<32&&ctr*32+i<cipher.length;i++) out[ctr*32+i]=cipher[ctr*32+i]^ks[i]; ctr++; }',
        '  return JSON.parse(out.toString()); }',
        "async function call(action,productId='',qty=1,plan='',option='',orderId='',buyerDetails=[],requestId){",
        "  const rid=requestId||crypto.randomUUID().replaceAll('-','').slice(0,20), ts=Math.floor(Date.now()/1000);",
        "  const bdHash=crypto.createHash('sha256').update(stable(buyerDetails)).digest('hex');",
        "  const msg=[action,productId,qty,plan,ts,rid,option,orderId,bdHash].join('|');",
        "  const signature=crypto.createHmac('sha256',API_KEY).update(msg).digest('hex');",
        "  const data={v:2,keyId:KEY_ID,requestId:rid,action,productId,qty,planLabel:plan,option,orderId,buyerDetails,ts,signature,status:'pending'};",
        "  await fetch(SB,{method:'POST',headers:{...H,Prefer:'resolution=merge-duplicates'},body:JSON.stringify({collection:'devstore_apirequests',id:KEY_ID+'_'+rid,data})});",
        "  for(let i=0;i<120;i++){ const rows=await (await fetch(SB+'?select=data&collection=eq.devstore_apirequests&id=eq.'+KEY_ID+'_'+rid,{headers:H})).json();",
        "    const d=rows[0]?.data||{}; if(d.status==='done') return openResult(d.resultEnc);",
        "    if(d.status==='error') throw new Error(d.error); await new Promise(r=>setTimeout(r,1000)); }",
        "  throw new Error('timeout; same requestId diye check korun'); }",
        "// উদাহরণ: console.log(await call('products')); console.log(await call('buy','sellprod_xxx',2));",
        '',
        'Bot/Website/Mini App বানানোর নিয়ম:',
        "- User আপনার bot/app-এ product বাছবে → আপনার server call('buy',...) করবে → items পেলে user-কে delivery দেবেন।",
        "- Manual order হলে orderId save রাখুন, মাঝে মাঝে call('order_status',...) করে delivery হলে user-কে পাঠান।",
        '- নিজের user-এর কাছ থেকে টাকা নেওয়া, নিজের দাম/লাভ, নিজের balance — এগুলো আপনার system; MarketNova balance থেকে wholesale দাম কাটবে।',
        '- Error হলে টাকা কাটবে না: insufficient_balance, out_of_stock, below_min_qty, plan_not_found, buyer_details_required, bad_signature, stale_request।',
        '- Key ফাঁস হলে প্রোফাইল → 🔑 API Key → Reset করুন। পুরনো key সাথে সাথে বন্ধ, নতুন key bot inbox-এও যাবে। বারবার Reset করা যাবে।',
    ])

def _bot_token():
    tok=os.environ.get("BOT_TOKEN","").strip()
    if tok:
        return tok
    try:
        return _tg_surrogate()
    except Exception:
        return ""

def _validate_init_data(init_data):
    """Telegram WebApp initData HMAC validation. Returns user dict/None."""
    try:
        from urllib.parse import parse_qsl
        pairs=dict(parse_qsl(str(init_data or ""), keep_blank_values=True))
        got=pairs.pop("hash","")
        if not got or not pairs.get("user") or not pairs.get("auth_date"):
            return None
        auth_date=int(pairs["auth_date"])
        if abs(time.time()-auth_date)>86400:
            return None
        check="\n".join("%s=%s"%(k,pairs[k]) for k in sorted(pairs))
        secret=hmac.new(b"WebAppData",_bot_token().encode(),hashlib.sha256).digest()
        expect=hmac.new(secret,check.encode(),hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expect,got):
            return None
        user=json.loads(pairs["user"])
        return user if user.get("id") else None
    except Exception:
        return None

def _api_reveal_server_priv():
    key=stock_key()
    if not key:
        return None
    return int.from_bytes(hmac.new(key,b"api-reveal-server-v1",hashlib.sha256).digest(),"big")%(_P256_N-1)+1

def _ensure_api_reveal_server():
    priv=_api_reveal_server_priv()
    if not priv:
        return None
    pub=_p256_mul(priv,_P256_G)
    jwk={"kty":"EC","crv":"P-256","x":_b64u_encode(pub[0].to_bytes(32,"big")),
         "y":_b64u_encode(pub[1].to_bytes(32,"big"))}
    try:
        cur=fs_get("devstore_settings","apiRevealServer") or {}
        if cur.get("pubJwk")!=jwk:
            fs_put("devstore_settings","apiRevealServer",{"pubJwk":jwk,
                   "updatedAt":datetime.now(timezone.utc).isoformat()})
    except Exception:
        log("api reveal server publish failed:\n"+traceback.format_exc())
    return priv

def _api_encrypt_to_client(client_pub, plain):
    priv=int.from_bytes(os.urandom(32),"big")%(_P256_N-1)+1
    server_pub=_p256_mul(priv,_P256_G)
    shared=_p256_mul(priv,client_pub)
    derived=hashlib.sha256(shared[0].to_bytes(32,"big")).digest()
    nonce=os.urandom(12)
    cipher=_xor_stream(derived,nonce,plain.encode())
    tag=base64.b64encode(hmac.new(derived,nonce+cipher,hashlib.sha256).digest()[:16]).decode()
    return ("api1:%s:%s:%s"%(base64.b64encode(nonce).decode(),tag,
            base64.b64encode(cipher).decode()),
            {"kty":"EC","crv":"P-256","x":_b64u_encode(server_pub[0].to_bytes(32,"big")),
             "y":_b64u_encode(server_pub[1].to_bytes(32,"big"))})

# --- Telegram initData validation split across hosts ---
# Local stock host only has a Secure-Vault surrogate, NOT the real bot
# token, so HMAC(initData) failed there (bad_init_data, user could not
# reset). GitHub host has real BOT_TOKEN: it validates initData and
# ECDSA-signs a proof; local host verifies proof with validator public
# key (pinned locally on first sight) and only then reveals/resets.
def _api_validator_priv():
    tok=os.environ.get("BOT_TOKEN","").strip()
    if not tok:
        return None
    return int.from_bytes(hmac.new(tok.encode(),b"api-validator-v1",hashlib.sha256).digest(),"big")%(_P256_N-1)+1

def _p256_jwk(point):
    return {"kty":"EC","crv":"P-256","x":_b64u_encode(point[0].to_bytes(32,"big")),
            "y":_b64u_encode(point[1].to_bytes(32,"big"))}

def _ensure_api_validator():
    priv=_api_validator_priv()
    if not priv:
        return None
    jwk=_p256_jwk(_p256_mul(priv,_P256_G))
    try:
        cur=fs_get("devstore_settings","apiValidatorServer") or {}
        if cur.get("pubJwk")!=jwk:
            fs_put("devstore_settings","apiValidatorServer",{"pubJwk":jwk,
                   "updatedAt":datetime.now(timezone.utc).isoformat()})
    except Exception:
        log("api validator publish failed:\n"+traceback.format_exc())
    return priv

def _ecdsa_sign(priv,msg):
    z=int.from_bytes(hashlib.sha256(msg).digest(),"big")
    for ctr in range(100):
        k=int.from_bytes(hmac.new(priv.to_bytes(32,"big"),
            hashlib.sha256(msg).digest()+bytes([ctr]),hashlib.sha256).digest(),"big")%(_P256_N-1)+1
        r=_p256_mul(k,_P256_G)[0]%_P256_N
        if not r: continue
        s=(pow(k,-1,_P256_N)*(z+r*priv))%_P256_N
        if s:
            if s>_P256_N//2: s=_P256_N-s
            return r,s
    raise RuntimeError("sign failed")

def _ecdsa_verify(pub,msg,r,s):
    if not pub or not (0<r<_P256_N and 0<s<_P256_N): return False
    z=int.from_bytes(hashlib.sha256(msg).digest(),"big")
    w=pow(s,-1,_P256_N); u1=(z*w)%_P256_N; u2=(r*w)%_P256_N
    p=_p256_add(_p256_mul(u1,_P256_G),_p256_mul(u2,pub))
    return bool(p and p[0]%_P256_N==r)

def _api_proof_canonical(d):
    return "|".join(str(d.get(k) or "") for k in
        ("revealId","uid","tgId","keyId","action","nonce","ts"))

def _api_validator_pub():
    priv=_api_validator_priv()
    if priv:
        return _p256_mul(priv,_P256_G)
    cur=fs_get("devstore_settings","apiValidatorServer") or {}
    pub=_p256_pub_from_jwk(cur.get("pubJwk") or {})
    if not pub:
        return None
    pin_path=os.path.join(os.path.dirname(os.path.abspath(__file__)),"api-validator-pub.json")
    try:
        if os.path.exists(pin_path):
            pinned=json.load(open(pin_path))
            if pinned!=cur.get("pubJwk"):
                log("api validator pubkey mismatch vs local pin; refusing")
                return None
        else:
            json.dump(cur.get("pubJwk"),open(pin_path,"w"))
    except Exception:
        log("api validator pin error:\n"+traceback.format_exc()); return None
    return pub

def process_api_reveal_validations():
    """GitHub/token host: validate Telegram initData, sign proof."""
    priv=_ensure_api_validator()
    if not priv:
        return 0
    try:
        revs=fs_query("devstore_apireveals",[("status","pending-validation")],None,limit=50)
    except Exception:
        return 0
    done=0
    for rev in revs:
        try:
            fs_put("devstore_apireveals",rev["id"],{"status":"validating"},
                   mask=["status"],precondition_ut=rev["_ut"])
        except Exception:
            continue
        def fail(err):
            try: fs_put("devstore_apireveals",rev["id"],
                {"status":"error","error":err,"authEnc":"","validatorEnc":""},
                mask=["status","error","authEnc","validatorEnc"])
            except Exception: pass
        try:
            client_pub=_p256_pub_from_jwk(rev.get("pubJwk") or {})
            parts=str(rev.get("validatorEnc") or "").split(":")
            if not client_pub or len(parts)!=4 or parts[0]!="api1":
                fail("bad_auth"); continue
            shared=_p256_mul(priv,client_pub)
            derived=hashlib.sha256(shared[0].to_bytes(32,"big")).digest()
            nonce=base64.b64decode(parts[1]); cipher=base64.b64decode(parts[3])
            tag=base64.b64encode(hmac.new(derived,nonce+cipher,hashlib.sha256).digest()[:16]).decode()
            if not hmac.compare_digest(tag,parts[2]):
                fail("bad_auth"); continue
            payload=json.loads(_xor_stream(derived,nonce,cipher).decode())
            if abs(time.time()-int(payload.get("ts") or 0))>300:
                fail("stale"); continue
            user=_validate_init_data(payload.get("initData"))
            if not user or str(user["id"])!=str(payload.get("tgId") or ""):
                fail("bad_init_data"); continue
            if str(payload.get("uid") or "")!=str(rev.get("uid") or "") or \
               str(payload.get("keyId") or "")!=str(rev.get("keyId") or "") or \
               str(payload.get("action") or "")!=str(rev.get("action") or ""):
                fail("user_mismatch"); continue
            proof={"revealId":rev["id"],"uid":payload.get("uid"),"tgId":str(user["id"]),
                   "keyId":payload.get("keyId"),"action":payload.get("action"),
                   "nonce":payload.get("nonce"),"ts":payload.get("ts")}
            r,s=_ecdsa_sign(priv,_api_proof_canonical(proof).encode())
            proof["r"]=_b64u_encode(r.to_bytes(32,"big"))
            proof["s"]=_b64u_encode(s.to_bytes(32,"big"))
            fs_put("devstore_apireveals",rev["id"],
                   {"status":"validated","validationProof":proof,"validatorEnc":""},
                   mask=["status","validationProof","validatorEnc"])
            done+=1
        except Exception:
            log("api validation error:\n"+traceback.format_exc()); fail("server_error")
    return done


def process_api_reveals():
    """Direct key view/reset, no code. Client encrypts Telegram initData
    + ephemeral pubkey to this host's published P-256 key; initData HMAC
    is validated with the bot token, then the secret key returns encrypted
    to the client's ephemeral key. Reset rotates secret (same Key ID),
    old key stops immediately, bot notification queued via apiNotifyPending."""
    if not stock_key():
        return 0
    server_priv=_ensure_api_reveal_server()
    if not server_priv:
        return 0
    done=0
    # Legacy code-flow docs: close them, never send/accept codes again.
    for want in ("pending-code","code-entered","code-sent"):
        try:
            for rev in fs_query("devstore_apireveals",[("status",want)],None,limit=50):
                try:
                    fs_put("devstore_apireveals",rev["id"],
                           {"status":"expired","code":"","codeHash":"","authEnc":""},
                           mask=["status","code","codeHash","authEnc"],
                           precondition_ut=rev["_ut"])
                except Exception:
                    pass
        except Exception:
            pass
    process_api_reveal_validations()
    try:
        revs=fs_query("devstore_apireveals",[("status","validated")],None,limit=50)
        if os.environ.get("BOT_TOKEN","").strip():
            revs+=fs_query("devstore_apireveals",[("status","pending")],None,limit=50)
    except Exception:
        return 0
    for rev in revs:
        try:
            # CAS claim first: two hosts can never reveal/reset twice.
            fs_put("devstore_apireveals",rev["id"],{"status":"processing"},
                   mask=["status"],precondition_ut=rev["_ut"])
        except Exception:
            continue
        def fail(err):
            try:
                fs_put("devstore_apireveals",rev["id"],
                       {"status":"error","error":err,"authEnc":"","resultEnc":""},
                       mask=["status","error","authEnc","resultEnc"])
            except Exception:
                pass
        try:
            exp=rev.get("expiresAt") or ""
            if exp and datetime.now(timezone.utc)>datetime.fromisoformat(str(exp).replace("Z","+00:00")):
                fs_put("devstore_apireveals",rev["id"],
                       {"status":"expired","authEnc":""},mask=["status","authEnc"])
                continue
            parts=str(rev.get("authEnc") or "").split(":")
            if len(parts)!=4 or parts[0]!="api1":
                fail("bad_auth"); continue
            # Client pubkey is inside encrypted payload; first need it to
            # derive shared secret, so payload carries pubJwk also as the
            # ECDH peer via a second field set by newer clients. Current
            # client puts pubJwk only inside payload, therefore decrypt
            # uses rev pubJwk if present else fails closed.
            client_pub=_p256_pub_from_jwk(rev.get("pubJwk") or {})
            if not client_pub:
                fail("bad_pubkey"); continue
            shared=_p256_mul(server_priv,client_pub)
            derived=hashlib.sha256(shared[0].to_bytes(32,"big")).digest()
            nonce=base64.b64decode(parts[1]); cipher=base64.b64decode(parts[3])
            tag=base64.b64encode(hmac.new(derived,nonce+cipher,hashlib.sha256).digest()[:16]).decode()
            if not hmac.compare_digest(tag,parts[2]):
                fail("bad_auth"); continue
            payload=json.loads(_xor_stream(derived,nonce,cipher).decode())
            if abs(time.time()-int(payload.get("ts") or 0))>300:
                fail("stale"); continue
            if payload.get("pubJwk")!=rev.get("pubJwk"):
                fail("bad_pubkey"); continue
            proof=rev.get("validationProof") or {}
            if proof:
                expect={"revealId":rev["id"],"uid":payload.get("uid"),
                        "tgId":str(payload.get("tgId") or ""),"keyId":payload.get("keyId"),
                        "action":payload.get("action"),"nonce":payload.get("nonce"),
                        "ts":payload.get("ts")}
                pub=_api_validator_pub()
                try:
                    r=int.from_bytes(_b64u_decode(proof.get("r")),"big")
                    ss=int.from_bytes(_b64u_decode(proof.get("s")),"big")
                except Exception:
                    r=ss=0
                if any(str(proof.get(k) or "")!=str(v or "") for k,v in expect.items()) or not _ecdsa_verify(pub,_api_proof_canonical(proof).encode(),r,ss):
                    fail("bad_validation_proof"); continue
                tg=str(payload.get("tgId") or "")
            else:
                user=_validate_init_data(payload.get("initData"))
                if not user:
                    fail("bad_init_data"); continue
                tg=str(user["id"])
            uid=str(payload.get("uid") or "")
            if not uid or str(payload.get("tgId") or "")!=tg:
                fail("user_mismatch"); continue
            app=fs_get("devstore_apiapps",uid,fresh=True)
            if not app or app.get("status") not in ("approved","suspended"):
                fail("not_approved"); continue
            app_tg=app.get("tgId")
            if not app_tg:
                app_tg=(fs_get("devstore_users",uid) or {}).get("tgId")
            if str(app_tg or "")!=tg or str(app.get("keyId") or "")!=str(payload.get("keyId") or ""):
                fail("user_mismatch"); continue
            if payload.get("nonce") and payload.get("nonce")==app.get("lastApiAuthNonce"):
                fail("replay"); continue
            action=payload.get("action") if payload.get("action") in ("reveal","reset") else "reveal"
            now=datetime.now(timezone.utc)
            last_field="lastApiResetAt" if action=="reset" else "lastApiRevealAt"
            try:
                last=app.get(last_field) or ""
                recent=last and (now-datetime.fromisoformat(str(last).replace("Z","+00:00"))).total_seconds()<3
            except Exception:
                recent=False
            if recent:
                fail("rate_limited"); continue
            if action=="reset":
                import secrets as _secrets
                api_key="mn_live_"+_secrets.token_hex(24)
                fs_put("devstore_apiapps",uid,
                       {"keyHash":hashlib.sha256(api_key.encode()).hexdigest(),
                        "keyEnc":encrypt_piece(api_key),"keyDelivered":False,
                        "apiNotifyPending":True,"apiAdminNotifyPending":True,"keyNotifyReason":"reset",
                        "resetAt":now.isoformat(),"updatedAt":now.isoformat(),
                        "lastApiAuthNonce":payload.get("nonce") or "",
                        "lastApiResetAt":now.isoformat()},
                       mask=["keyHash","keyEnc","keyDelivered","apiNotifyPending","apiAdminNotifyPending",
                             "keyNotifyReason","resetAt","updatedAt",
                             "lastApiAuthNonce","lastApiResetAt"],
                       precondition_ut=app["_ut"])
            else:
                api_key=decrypt_piece(app.get("keyEnc"))
                if not api_key:
                    fail("key_unavailable"); continue
                try:
                    fs_put("devstore_apiapps",uid,
                           {"lastApiAuthNonce":payload.get("nonce") or "",
                            "lastApiRevealAt":now.isoformat()},
                           mask=["lastApiAuthNonce","lastApiRevealAt"])
                except Exception:
                    pass
            result_enc,server_jwk=_api_encrypt_to_client(client_pub,api_key)
            fs_put("devstore_apireveals",rev["id"],
                   {"status":"done","resultEnc":result_enc,"serverPubJwk":server_jwk,
                    "authEnc":"","error":""},
                   mask=["status","resultEnc","serverPubJwk","authEnc","error"])
            done+=1
            log("api key %s done keyId=%s"%(action,app.get("keyId")))
        except Exception:
            log("api reveal error:\n"+traceback.format_exc())
            fail("server_error")
    return done

def _api_admin_text(app,reason):
    heads={"submitted":"🔑 নতুন API key আবেদন এসেছে ভাই",
           "approve":"✅ API key অ্যাপ্রুভ হয়েছে",
           "reset":"🔄 API key Reset হয়েছে",
           "reject":"❌ API key আবেদন রিজেক্ট হয়েছে",
           "suspend":"⏸️ API key সাময়িক বন্ধ করা হয়েছে",
           "revoke":"🚫 API key বাতিল করা হয়েছে"}
    lines=[heads.get(reason,"🔑 API key আপডেট হয়েছে"),
      "👤 %s (%s)"%(app.get("name") or app.get("userName") or "",app.get("tgUsername") or ""),
      "🆔 ID: %s"%(app.get("tgId") or "")]
    if app.get("channel"): lines.append("📢 চ্যানেল: %s"%app.get("channel"))
    if app.get("whatsapp"): lines.append("💬 WhatsApp: %s"%app.get("whatsapp"))
    if app.get("purpose"): lines.append("🎯 কারণ: %s"%app.get("purpose"))
    if app.get("keyId"): lines.append("🔑 Key ID: %s"%app.get("keyId"))
    lines.append("অ্যাডমিন প্যানেল → 🔑 API Key থেকে দেখুন।")
    return chr(10).join(lines)

def process_api_key_deliveries():
    """Bot inbox notify ALL sides: application submitted, approve,
    reject, suspend, revoke, reset -> user AND admin. Separate CAS
    flags per side so local+GitHub never double-send and one side
    failing retries without repeating the other. Key+docs only to user,
    only from stock-key host."""
    apps=[]
    for filt in ([("apiNotifyPending","true")],[("apiAdminNotifyPending","true")],
                 [("status","pending")],[("status","approved")]):
        try: apps+=fs_query("devstore_apiapps",filt,None,limit=100)
        except Exception: pass
    sent=0; seen=set()
    for app in apps:
        if app["id"] in seen: continue
        seen.add(app["id"])
        reason=str(app.get("keyNotifyReason") or "")
        status=app.get("status")
        # Legacy/robust: pending application not yet notified, approved
        # key not yet delivered -> queue both sides once.
        legacy_user=legacy_admin=False
        if status=="pending" and not app.get("applicationNotifiedFor"):
            reason=reason or "submitted"; legacy_user=legacy_admin=True
        if status=="approved" and not app.get("keyDelivered") and not app.get("apiNotifyPending"):
            reason=reason or "approve"; legacy_user=True
        user_pending=bool(app.get("apiNotifyPending")) or legacy_user
        admin_pending=bool(app.get("apiAdminNotifyPending")) or legacy_admin
        if not user_pending and not admin_pending:
            continue
        tg=app.get("tgId")
        if not tg:
            tg=(fs_get("devstore_users",app["id"]) or {}).get("tgId")
        include_key=status in ("approved","suspended") and reason in ("approve","reset") and app.get("keyEnc")
        # --- admin side (any host, no secret) ---
        if admin_pending and ADMIN_TG_ID:
            try:
                fs_put("devstore_apiapps",app["id"],
                       {"apiAdminNotifyPending":False,
                        "applicationNotifiedFor":app.get("updatedAt") or app.get("createdAt") or "1"},
                       mask=["apiAdminNotifyPending","applicationNotifiedFor"],
                       precondition_ut=app["_ut"])
                app=dict(app,apiAdminNotifyPending=False)
                # refresh _ut for user claim
                fresh=fs_get("devstore_apiapps",app["id"],fresh=True)
                if fresh: app=fresh
                if send_buyer_text(ADMIN_TG_ID,_api_admin_text(app,reason)):
                    sent+=1; log("api admin notify sent reason=%s id=%s"%(reason,app["id"]))
                else:
                    fs_put("devstore_apiapps",app["id"],{"apiAdminNotifyPending":True},
                           mask=["apiAdminNotifyPending"])
            except Exception:
                pass
        # --- user side ---
        if not user_pending or not tg:
            continue
        if include_key and not stock_key():
            continue  # stock host will send key+docs; admin already notified
        api_key=decrypt_piece(app.get("keyEnc")) if include_key else None
        if include_key and not api_key:
            continue
        if reason=="submitted" or status=="pending":
            text=("📨 আপনার API key আবেদন জমা হয়েছে!"+chr(10)+
                  "অ্যাডমিন দেখছেন। অ্যাপ্রুভ বা রিজেক্ট হলেই এই বটেই জানিয়ে দেব।")
        elif reason=="reset" and include_key:
            text="🔄 আপনার API key Reset হয়েছে!"+chr(10)+"পুরনো key বন্ধ, নতুন key নিচে।"
        elif include_key:
            text="🔑 আপনার API key অ্যাপ্রুভ হয়েছে!"
        elif status=="suspended" or reason=="suspend":
            text="⏸️ আপনার API key সাময়িক বন্ধ করা হয়েছে।"
        elif status=="revoked" or reason=="revoke":
            text="🚫 আপনার API key বাতিল করা হয়েছে।"
        elif status=="rejected" or reason=="reject":
            text="❌ আপনার API key আবেদন রিজেক্ট হয়েছে।"
        else:
            text="🔑 API key আপডেট হয়েছে।"
        if include_key:
            text+=(chr(10)+chr(10)+"Key ID (ট্যাপ করলেই কপি হবে):"+chr(10)+"<code>"+str(app.get("keyId") or "")+"</code>"+chr(10)+chr(10)+
                   "API Key (secret, ট্যাপ করলেই কপি হবে):"+chr(10)+"<code>"+api_key+"</code>"+chr(10)+chr(10)+
                   "⚠️ এই key কাউকে দেবেন না। প্রোফাইল → 🔑 API Key-তে key সরাসরি দেখা/কপি, "
                   "Reset আর ডকুমেন্ট ডাউনলোড/কপি করা যাবে।")
        try:
            fs_put("devstore_apiapps",app["id"],
                   {"keyDelivered":True,"apiNotifyPending":False,
                    "applicationNotifiedFor":app.get("updatedAt") or app.get("createdAt") or "1"},
                   mask=["keyDelivered","apiNotifyPending","applicationNotifiedFor"],
                   precondition_ut=app["_ut"])
        except Exception:
            continue
        if send_buyer_text(tg,text,parse_mode="HTML"):
            sent+=1
            if include_key:
                try:
                    send_buyer_document(tg,"marketnova-api-document.txt",
                        _api_docs_text(app.get("keyId")).encode("utf-8"),
                        "📄 API ডকুমেন্ট ফাইল — ডাউনলোড করে রাখুন",mime="text/plain")
                except Exception:
                    log("api docs document send failed keyId=%s"%app.get("keyId"))
            log("api notify sent reason=%s keyId=%s"%(reason,app.get("keyId")))
        else:
            try:
                fs_put("devstore_apiapps",app["id"],
                       {"keyDelivered":False,"apiNotifyPending":True},
                       mask=["keyDelivered","apiNotifyPending"])
            except Exception:
                pass
    return sent


def full_cycle():
    """Orders, notifications, heartbeat, voice, backup — every 5 minutes,
    each step isolated so one failure blocks nothing else."""
    for name, fn in [("heartbeat", heartbeat),
                     ("user_deposit_dms", process_user_deposit_notifications),
                     ("notify_manual_approvals", notify_manual_approvals),
                     ("notify_hosted_orders", notify_hosted_orders),
                     ("process_sell_orders", lambda: _locked_delivery(process_sell_orders)),
                     ("process_buyer_notifications", lambda: _locked_delivery(process_buyer_notifications)),
                     ("ensure_voice_intro", ensure_voice_intro),
                     ("publish_catalog", publish_catalog),
                     ("sheet_sync", sheet_sync_all),
                     ("api_validate", process_api_reveal_validations),
                     ("api_keys", process_api_key_deliveries),
                     ("api_reveals", process_api_reveals),
                     ("api_requests", process_api_requests),
                     ("check_backup_request", check_backup_request),
                     ("backup", backup)]:
        try:
            fn()
        except Exception:
            log(f"step {name} error:\n" + traceback.format_exc())

def cycle():
    deposit_cycle()
    full_cycle()

if __name__ == "__main__":
    if "--test-notify" in sys.argv:
        ok = notify_group("🧪 TEST — ডেভেলপার স্টোর নোটিফিকেশন টেস্ট\n"
                          "এটা শুধু টেস্ট মেসেজ, কোনো আসল ডিপোজিট না।\n"
                          "এখন থেকে ডিপোজিট অ্যাপ্রুভ হলে টাকার পরিমাণ, "
                          "TrxID আর ইউজারসহ নোটিফিকেশন এই গ্রুপেই আসবে।")
        print("test notify ok=" + str(ok))
    elif "--once" in sys.argv:
        cycle()
        print("one cycle done")
    elif "--backup-now" in sys.argv:
        print("backup ok =", backup(force=True, channel=_due("last_channel_backup", 3600, initial=0)))
    elif "--deposit-once" in sys.argv:
        print("pending:", deposit_cycle())
    else:
        log("watcher started")
        threading.Thread(target=fast_delivery_loop, daemon=True).start()
        threading.Thread(target=notify_loop, daemon=True).start()
        _last_full = 0
        while True:
            started = time.time()
            try:
                heartbeat()
            except Exception:
                log("heartbeat error:\n" + traceback.format_exc())
            try:
                deposit_cycle()
            except Exception as _e:
                log("deposit cycle error:\n" + traceback.format_exc())
                if "429" in str(_e) or "Quota" in str(_e):
                    log("quota backoff: sleeping 15m")
                    time.sleep(900)
                    continue
            if time.time() - _last_full >= 300:
                _last_full = time.time()
                try:
                    full_cycle()
                except Exception:
                    log("full cycle error:\n" + traceback.format_exc())
            # ~15s between deposit checks: exact-match approval lands
            # well inside the minute; unmatched stay pending (manual reject only).
            time.sleep(max(3, 15 - (time.time() - started)))
