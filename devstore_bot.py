#!/usr/bin/env python3
"""@MarketNovaOfficialBot runner: /start -> Bengali welcome + mini app button.
Token via Secure Vault surrogate (custom.telegram-devstore), never in file.
"""
import sys, time, pathlib, base64, urllib.request, urllib.error, datetime, json, re, threading, uuid
sys.path.insert(0, str(pathlib.Path(__file__).parent))
from telegram import api, bot_token
from fsutil import fs_get, fs_put, fs_list, fs_delete, fs_query

APP = "https://aigemonimanik-beep.github.io/marketnova-store/?v=20261220i"  # cache-bust: history auto-refresh fix
_settings_cache = {"at": 0, "data": {}}
_settings_refreshing = threading.Lock()
def _refresh_settings():
    if not _settings_refreshing.acquire(blocking=False):
        return
    try:
        data = fs_get("devstore_settings", "main", fresh=True) or {}
        if data:
            _settings_cache.update(at=time.time(), data=data)
    except Exception as e:
        print("settings err", e, flush=True)
    finally:
        _settings_refreshing.release()
def shop_settings():
    """Cached settings; NEVER block a /start reply on a DB read.
    Stale cache triggers a background refresh; reply uses cache/defaults."""
    if time.time() - _settings_cache["at"] >= 60:
        threading.Thread(target=_refresh_settings, daemon=True).start()
    return _settings_cache["data"] or {}

_products_cache = {"at": 0, "names": []}
_products_refreshing = threading.Lock()
def _refresh_products():
    if not _products_refreshing.acquire(blocking=False):
        return
    try:
        names = []
        sell = [r for r in fs_list("devstore_sellproducts")
                if r.get("active") is not False
                and (int(r.get("stockCount") or 0) > 0
                     or int(r.get("manualStock") or 0) > 0)]
        sell.sort(key=lambda r: (r.get("sort") or 999))
        for r in sell:
            t = str(r.get("title") or "").strip()
            if not t:
                continue
            d = int(r.get("durationDays") or 0)
            names.append(t + (f" ({d} দিন)" if d > 0 else ""))
        dev = [r for r in fs_list("devstore_products")
               if r.get("active") is not False
               and (r.get("hasFile") or float(r.get("priceHost") or 0) > 0)]
        dev.sort(key=lambda r: (r.get("sort") or 999))
        for r in dev:
            t = str(r.get("title") or "").strip()
            if t:
                names.append(t)
        _products_cache.update(at=time.time(), names=names)
    except Exception as e:
        print("products err", e, flush=True)
    finally:
        _products_refreshing.release()
def stock_product_names():
    """Cached in-stock product NAMES only (never counts); refresh in bg,
    /start reply never blocks on DB."""
    if time.time() - _products_cache["at"] >= 120:
        threading.Thread(target=_refresh_products, daemon=True).start()
    return _products_cache["names"]

def norm_tme(link):
    link = str(link or "").strip()
    if not link:
        return ""
    if link.startswith("@"):
        return "https://t.me/" + link[1:]
    if link.startswith("t.me/"):
        return "https://" + link
    return link

def welcome_and_buttons():
    st = shop_settings()
    name = str(st.get("appName") or "𝐌𝐚𝐫𝐤𝐞𝐭𝐍𝐨𝐯𝐚 𝐒𝐭𝐨𝐫𝐞").strip()
    names = stock_product_names()
    plist = "\n".join("• " + n for n in names)
    custom = str(st.get("welcomeText") or "").strip()
    if custom:
        welcome = custom.replace("{name}", name).replace("{products}", plist)
    else:
        welcome = f"👋 {name}-এ স্বাগতম! ✨\n\n"
        if plist:
            welcome += "🛒 এখন স্টকে আছে:\n" + plist + "\n\n"
        welcome += ("এখানে ওয়েবসাইট, মিনি অ্যাপ, টেলিগ্রাম বট, টুলস আর কোডিং ফাইল কিনতে পারবেন।\n"
                    "নিচের বাটনে ট্যাপ করে স্টোর খুলুন 👇")
    support = norm_tme(st.get("supportLink")) or "https://t.me/SmartBDOfficial_Admin"
    channel = norm_tme(st.get("channelLink"))
    # Premium coloured buttons like the sell bot (Telegram button styles;
    # send_welcome falls back to plain buttons if a client/API rejects style).
    row2 = [{"text": "🎧 সাপোর্ট আইডি", "url": support, "style": "primary"}]
    if channel:
        row2.append({"text": "📢 টেলিগ্রাম চ্যানেল", "url": channel, "style": "danger"})
    else:
        # Channel link not set in admin yet: open the support page, where the
        # channel section lives; never invent a channel link.
        row2.append({"text": "📢 টেলিগ্রাম চ্যানেল", "web_app": {"url": APP + "&page=support"}, "style": "danger"})
    btn = {"inline_keyboard": [
        [{"text": "🛒 স্টোর খুলুন", "web_app": {"url": APP}, "style": "success"}],
        row2,
    ]}
    return welcome, btn

def send_welcome(chat):
    welcome, btn = welcome_and_buttons()
    try:
        return api("sendMessage", {"chat_id": chat, "text": welcome, "reply_markup": btn})
    except Exception as e:
        print("styled buttons rejected, plain fallback:", e, flush=True)
        for row in btn["inline_keyboard"]:
            for b in row:
                b.pop("style", None)
        return api("sendMessage", {"chat_id": chat, "text": welcome, "reply_markup": btn})

def photo_data_uri(user_id):
    """Telegram profile photo (smallest) as data URI; token never stored/shown."""
    try:
        r = api("getUserProfilePhotos", {"user_id": user_id, "limit": 1})
        photos = r.get("photos") or []
        if not photos:
            return ""
        f = api("getFile", {"file_id": photos[0][0]["file_id"]})
        surrogate = bot_token()
        url = f"https://api.telegram.org/file/bot{surrogate}/{f['file_path']}"
        with urllib.request.urlopen(url, timeout=20) as resp:
            data = resp.read(200000)
        if not data or len(data) > 190000:
            return ""
        return "data:image/jpeg;base64," + base64.b64encode(data).decode()
    except Exception as e:
        print("photo err", e, flush=True)
        return ""

ADMIN_TG_ID = "7169508726"  # owner: new-user /start notification
NEW_USER_NOTIFY_SINCE = "2026-12-20T16:00:00+00:00"  # deploy time (UTC)
_registered = {}
def _notify_new_user(frm, name):
    """First time ever this user starts the bot -> tell the owner at once
    with name, @username and Telegram ID. Called only for a brand-new
    user record created after this update, so existing users never
    trigger it (no flood), and the persisted record makes it once-ever
    across restarts."""
    uname = frm.get("username") or ""
    text = ("🆕 নতুন ইউজার বটে ঢুকেছে!\n"
            f"👤 নাম: {name}\n"
            + (f"🔗 ইউজারনেম: @{uname}\n" if uname else "🔗 ইউজারনেম: নেই\n")
            + f"🆔 টেলিগ্রাম আইডি: {frm['id']}")
    try:
        api("sendMessage", {"chat_id": int(ADMIN_TG_ID), "text": text})
        print("new user notified admin", frm["id"], flush=True)
    except Exception as e:
        print("new user notify err", e, flush=True)

def register_user(frm):
    """Bot diye dhuklei user toiri: Telegram name/username/ID/photo admin-e dekha jabe.
    Existing balance/history kokhono overwrite hoy na (mask merge)."""
    if not frm or not frm.get("id") or frm.get("is_bot"):
        return
    uid = f"tg_{frm['id']}"
    # quota fix: same user messaging repeatedly = no Firestore read/write
    sig = (frm.get("first_name"), frm.get("last_name"), frm.get("username"))
    if _registered.get(uid) == sig and time.time() - _registered.get(uid + ":at", 0) < 21600:
        return
    name = ((frm.get("first_name") or "") + " " + (frm.get("last_name") or "")).strip() or "ইউজার"
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    patch = {"name": name, "username": frm.get("username") or "",
             "tgId": str(frm["id"]), "lastSeen": now}
    photo = photo_data_uri(frm["id"])
    if photo:
        patch["photo"] = photo
    for attempt in range(3):
        try:
            existing = fs_get("devstore_users", uid)
            if existing:
                # Already known (incl. everyone from before this update):
                # never notify. Backfill the seen flag once, merge-only.
                if not existing.get("adminNotifiedNew"):
                    patch = dict(patch, adminNotifiedNew=True)
                fs_put("devstore_users", uid, patch, mask=list(patch.keys()))
            else:
                doc = dict(patch, balance=0, banned=False, createdAt=now,
                           adminNotifiedNew=True)
                fs_put("devstore_users", uid, doc)
                if now >= NEW_USER_NOTIFY_SINCE and str(frm["id"]) != ADMIN_TG_ID:
                    _notify_new_user(frm, name)
            _registered[uid] = sig; _registered[uid + ":at"] = time.time()
            print("registered", uid, name, "photo" if photo else "no-photo", flush=True)
            return
        except Exception as e:
            print("register err", e, flush=True)
            time.sleep(2)

# ---------- admin message queue (broadcast / direct: text, photo, voice) ----------
def api_multipart(method, fields, file_field, filename, mime, data):
    surrogate = bot_token()
    url = f"https://api.telegram.org/bot{surrogate}/{method}"
    boundary = "----devstore" + uuid.uuid4().hex
    body = b""
    for k, v in fields.items():
        body += f"--{boundary}\r\nContent-Disposition: form-data; name=\"{k}\"\r\n\r\n{v}\r\n".encode()
    body += (f"--{boundary}\r\nContent-Disposition: form-data; name=\"{file_field}\"; "
             f"filename=\"{filename}\"\r\nContent-Type: {mime}\r\n\r\n").encode() + data + f"\r\n--{boundary}--\r\n".encode()
    req = urllib.request.Request(url, data=body, method="POST")
    req.add_header("Content-Type", f"multipart/form-data; boundary={boundary}")
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            result = json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"Telegram API {method} HTTP {e.code}: {e.read().decode(errors='replace')}")
    if not result.get("ok"):
        raise RuntimeError(f"Telegram API {method} failed: {result}")
    return result["result"]

def send_one(tg_id, msg, media):
    """One recipient. Retries once on Telegram 429 with its retry_after."""
    text = msg.get("text") or msg.get("caption") or ""
    for attempt in range(3):
        try:
            if msg.get("type") == "photo" and media:
                fields = {"chat_id": str(tg_id)}
                if text: fields["caption"] = text[:1024]
                return api_multipart("sendPhoto", fields, "photo",
                                     msg.get("mediaName") or "photo.jpg",
                                     msg.get("mediaMime") or "image/jpeg", media)
            if msg.get("type") == "voice" and media:
                mime = msg.get("mediaMime") or ""
                name = msg.get("mediaName") or "voice.ogg"
                is_voice = "ogg" in mime or "opus" in mime or name.lower().endswith(".ogg")
                fields = {"chat_id": str(tg_id)}
                if text: fields["caption"] = text[:1024]
                return api_multipart("sendVoice" if is_voice else "sendAudio", fields,
                                     "voice" if is_voice else "audio", name,
                                     mime or "audio/ogg", media)
            return api("sendMessage", {"chat_id": int(tg_id), "text": text})
        except Exception as e:
            m = re.search(r'"retry_after"\s*:\s*(\d+)', str(e))
            if m and attempt < 2:
                time.sleep(min(int(m.group(1)) + 1, 60))
                continue
            raise

def load_media(msg):
    chunks = int(msg.get("mediaChunks") or 0)
    if not chunks:
        return None
    parts = []
    for i in range(chunks):
        doc = fs_get("devstore_msgfiles", f"{msg['id']}__c{i}")
        if not doc:
            raise RuntimeError("media chunk missing")
        parts.append(doc.get("part") or "")
    return base64.b64decode("".join(parts))

def recipients(msg):
    if msg.get("kind") == "direct":
        return [str(msg["targetTgId"])] if msg.get("targetTgId") else []
    seen, out = set(), []
    for u in fs_list("devstore_users"):
        tg = str(u.get("tgId") or "")
        if tg and not u.get("mergedInto") and not u.get("banned") and tg not in seen:
            seen.add(tg); out.append(tg)
    return out

def process_message(msg):
    mid = msg["id"]
    direct = msg.get("kind") == "direct"
    if not direct:
        fs_put("devstore_messages", mid,
               {"status": "sending", "startedAt": datetime.datetime.now(datetime.timezone.utc).isoformat()},
               mask=["status", "startedAt"])
    sent = failed = 0
    try:
        media = load_media(msg)
        targets = recipients(msg)
        if not direct:
            fs_put("devstore_messages", mid, {"total": len(targets)}, mask=["total"])
        for tg in targets:
            try:
                send_one(tg, msg, media); sent += 1
            except Exception as e:
                failed += 1
                print("msg send fail", mid, tg, e, flush=True)
            if msg.get("kind") != "direct":
                fs_put("devstore_messages", mid, {"sent": sent, "failed": failed},
                       mask=["sent", "failed"])
                time.sleep(0.08)  # safe rate, well under Telegram limits
        fs_put("devstore_messages", mid,
               {"status": "done" if failed == 0 else "done", "sent": sent, "failed": failed,
                "finishedAt": datetime.datetime.now(datetime.timezone.utc).isoformat()},
               mask=["status", "sent", "failed", "finishedAt"])
        print("msg done", mid, msg.get("kind"), msg.get("type"), sent, failed, flush=True)
    except Exception as e:
        print("msg error", mid, e, flush=True)
        try:
            fs_put("devstore_messages", mid,
                   {"status": "failed", "sent": sent, "failed": failed, "error": str(e)[:200],
                    "finishedAt": datetime.datetime.now(datetime.timezone.utc).isoformat()},
                   mask=["status", "sent", "failed", "error", "finishedAt"])
        except Exception:
            pass
    finally:
        for i in range(int(msg.get("mediaChunks") or 0)):
            try: fs_delete("devstore_msgfiles", f"{mid}__c{i}")
            except Exception: pass

def queue_worker():
    # A 'sending' doc at startup means a previous run died mid-send: mark it
    # failed (never resend, so nobody gets a duplicate); admin can send anew.
    try:
        for m in fs_list("devstore_messages"):
            if m.get("status") == "sending":
                fs_put("devstore_messages", m["id"],
                       {"status": "failed", "error": "মাঝপথে বন্ধ হয়েছিল, আবার পাঠান"},
                       mask=["status", "error"])
    except Exception as e:
        print("queue startup err", e, flush=True)
    while True:
        _sleep = 0.25  # near-instant delivery: Supabase pending-only query
        try:
            pending = fs_query("devstore_messages", [("status", "pending")],
                               ["status","createdAt","kind","targetTgId","type","text","mediaName","mediaMime","mediaChunks"])
            pending.sort(key=lambda m: str(m.get("createdAt") or ""))
            # direct (order/product) messages first, then broadcast
            pending.sort(key=lambda m: (0 if m.get("kind") == "direct" else 1,
                                        str(m.get("createdAt") or "")))
            for m in pending:
                process_message(m)
            if pending:
                _sleep = 0.2
        except Exception as e:
            print("queue err", e, flush=True)
            _sleep = 10  # DB unreachable: back off, don't flood Allow cards
            if "429" in str(e) or "Quota" in str(e):
                _sleep = 30
        time.sleep(_sleep)


def handle(u):
    msg = u.get("message") or {}
    chat = (msg.get("chat") or {}).get("id")
    if not chat:
        return
    # Reply FIRST: a slow/timing-out DB register must never delay /start.
    send_welcome(chat)
    threading.Thread(target=register_user, args=(msg.get("from") or {},),
                     daemon=True).start()

def main():
    me = api("getMe")
    assert me.get("username") == "MarketNovaOfficialBot", me
    api("setChatMenuButton", {"menu_button": {"type": "web_app", "text": "🛒 স্টোর", "web_app": {"url": APP}}})
    threading.Thread(target=_refresh_settings, daemon=True).start()  # prewarm in bg
    threading.Thread(target=_refresh_products, daemon=True).start()
    print("devstore bot live:", me["username"], flush=True)
    threading.Thread(target=queue_worker, daemon=True).start()
    offset = 0
    while True:
        try:
            for u in api("getUpdates", {"timeout": 25, "offset": offset}, timeout=55):
                offset = u["update_id"] + 1
                try:
                    handle(u)
                except Exception as e:
                    print("handle err", e, flush=True)
        except Exception as e:
            print("poll err", e, flush=True)
            time.sleep(5)

if __name__ == "__main__":
    main()
