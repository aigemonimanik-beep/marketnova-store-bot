#!/usr/bin/env python3
"""Telegram Bot API helper. Token from BOT_TOKEN env (GitHub Secrets);
locally falls back to Secure Vault surrogate. Token never in file."""
import json, os, sys, urllib.error, urllib.request
def _token():
    t=os.environ.get("BOT_TOKEN","").strip()
    if t: return t
    sys.path.insert(0,"/opt/muse/skills/custom-connector-setup/bin")
    from dynamic_credentials import dynamic_credential_entry
    return dynamic_credential_entry("custom.telegram-devstore")["surrogate"]
def bot_token(): return _token()
def api(method, payload=None, timeout=60.0):
    url=f"https://api.telegram.org/bot{_token()}/{method}"
    data=json.dumps(payload or {}).encode() if payload is not None else None
    req=urllib.request.Request(url,data=data,method="POST")
    req.add_header("Content-Type","application/json")
    try:
        with urllib.request.urlopen(req,timeout=timeout) as r:
            result=json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"Telegram {method} HTTP {e.code}: {e.read().decode(errors='replace')[:300]}")
    if not result.get("ok"): raise RuntimeError(f"Telegram {method} failed: {result}")
    return result["result"]
if __name__=="__main__":
    print(json.dumps(api(sys.argv[1]),ensure_ascii=False))
