"""Supabase (PostgREST) data layer for Developer Store.

Drop-in replacement for the Firestore fsutil.py: same function signatures,
same devstore_* collection names, docs stored as rows in public.devstore_docs
(collection, id, data jsonb, updated_at). CAS uses updated_at equality.
The anon/publishable key is read from supabase-key.txt next to this file
(it is also embedded in the public web app; RLS parity with old public
Firestore rules). No service-role key anywhere.
"""
import json, os, time, uuid, datetime, urllib.parse, threading

SB = "https://vnlqhfikobekmbvoefup.supabase.co/rest/v1/devstore_docs"
_KEY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "supabase-key.txt")
try:
    KEY = open(_KEY_FILE).read().strip()
except Exception:
    KEY = os.environ.get("SUPABASE_ANON_KEY", "")

try:
    import requests as _requests
except Exception:
    _requests = None
# Thread-local keep-alive sessions: fresh TLS+proxy handshake per request
# took 1-60s (2026-12-20); reusing the connection is ~0.4s. On any error
# that thread's session is dropped so a dead tunnel never poisons retries.
_TLS = threading.local()
def _session():
    sess = getattr(_TLS, "sess", None)
    if sess is None:
        sess = _requests.Session()
        _TLS.sess = sess
    return sess
def _reset_session():
    sess = getattr(_TLS, "sess", None)
    try:
        if sess is not None:
            sess.close()
    except Exception:
        pass
    _TLS.sess = None

_FAIL_UNTIL=[0.0]
def _req(params="", method="GET", body=None, prefer=None):
    # Circuit breaker: if egress/proxy is blocked (e.g. Allow card pending),
    # fail fast instead of flooding approval requests every poll.
    if time.time() < _FAIL_UNTIL[0]:
        raise RuntimeError("Supabase temporarily unreachable (circuit breaker)")
    headers = {"apikey": KEY, "Authorization": "Bearer " + KEY,
               "Content-Type": "application/json",
               "Accept-Encoding": "identity"}
    if prefer:
        headers["Prefer"] = prefer
    last = None
    for attempt in range(2):
        try:
            r = _session().request(method, SB + params, json=body, timeout=(3, 4),
                                 headers=headers)
            if r.status_code >= 400:
                raise RuntimeError(f"Supabase {r.status_code}: {r.content[:300]!r}")
            return r.json() if r.content else []
        except RuntimeError:
            raise
        except Exception as e:
            last = e
            _reset_session()
            if attempt < 1:
                time.sleep(0.3)
    _FAIL_UNTIL[0]=time.time()+15
    raise last

def _obj(row, fields=None):
    if row is None:
        return None
    data = dict(row.get("data") or {})
    if fields is not None:
        data = {k: data.get(k) for k in fields if k in data}
    data["id"] = row["id"]
    data["_ut"] = row.get("updated_at")
    return data

_CACHE = {}
_CACHE_TTL = 20
def _cache_get(key):
    hit = _CACHE.get(key)
    if hit and time.time() - hit[0] < _CACHE_TTL:
        return hit[1]
    return None
def _cache_put(key, val):
    _CACHE[key] = (time.time(), val)
    return val
def _cache_clear(col):
    for k in [k for k in _CACHE if k[0] == col]:
        del _CACHE[k]

def _q(**kw):
    return "?" + urllib.parse.urlencode(kw)

def fs_get(col, doc_id, fresh=False):
    if not fresh:
        hit = _cache_get((col, doc_id))
        if hit is not None:
            return hit
    rows = _req(_q(select="id,data,updated_at", collection=f"eq.{col}",
                   id=f"eq.{doc_id}"))
    out = _obj(rows[0]) if rows else None
    if out is not None:
        _cache_put((col, doc_id), out)
    return out

def fs_list(col):
    hit = _cache_get((col, "*"))
    if hit is not None:
        return hit
    out, offset = [], 0
    while True:
        rows = _req(_q(select="id,data,updated_at", collection=f"eq.{col}",
                       order="id.asc", limit=1000, offset=offset))
        out += [_obj(r) for r in rows]
        if len(rows) < 1000:
            break
        offset += 1000
    return _cache_put((col, "*"), out)

def fs_get_fields(col, doc_id, fields, fresh=False):
    d = fs_get(col, doc_id, fresh=fresh)
    if d is None:
        return None
    return _obj({"id": doc_id, "data": d, "updated_at": d.get("_ut")}, fields)

def fs_list_fields(col, fields, fresh=False):
    return [_obj({"id": d["id"], "data": d, "updated_at": d.get("_ut")}, fields)
            for d in fs_list(col)]

def fs_query(col, filters, fields, limit=100):
    params = {"select": "id,data,updated_at", "collection": f"eq.{col}",
              "limit": limit}
    for f, v in filters:
        params[f"data->>{f}"] = f"eq.{v}"
    rows = _req(_q(**params))
    return [_obj(r, fields) for r in rows]

def fs_put(col, doc_id, obj, mask=None, precondition_ut=None):
    _cache_clear(col)
    clean = {k: v for k, v in obj.items() if k not in ("id", "_ut") and v is not None}
    if mask is not None or precondition_ut:
        # Merge-update existing row; CAS on updated_at when precondition given.
        existing = fs_get(col, doc_id, fresh=True)
        if existing is None:
            if precondition_ut:
                raise RuntimeError("CAS precondition failed: doc missing")
            data = clean
        else:
            data = {k: v for k, v in existing.items() if k not in ("id", "_ut")}
            data.update(clean)
        params = {"collection": f"eq.{col}", "id": f"eq.{doc_id}"}
        if precondition_ut:
            params["updated_at"] = f"eq.{precondition_ut}"
        rows = _req(_q(**params), "PATCH",
                    {"data": data, "updated_at": datetime.datetime.now(
                        datetime.timezone.utc).isoformat()},
                    prefer="return=representation")
        if precondition_ut and not rows:
            raise RuntimeError("CAS precondition failed")
        if not rows:  # row did not exist: insert
            rows = _req("", "POST",
                        {"collection": col, "id": doc_id, "data": data},
                        prefer="return=representation,resolution=merge-duplicates")
        return rows
    return _req("", "POST",
                {"collection": col, "id": doc_id, "data": clean},
                prefer="return=representation,resolution=merge-duplicates")

def fs_put_known(col, doc_id, existing, fields):
    """Fast merge-update when caller already has the full doc (from a
    query): one PATCH with CAS on existing _ut, no extra GET RTT.
    Returns new updated_at. Raises on CAS conflict."""
    _cache_clear(col)
    data = {k: v for k, v in (existing or {}).items() if k not in ("id", "_ut")}
    data.update({k: v for k, v in fields.items() if v is not None})
    params = {"collection": f"eq.{col}", "id": f"eq.{doc_id}"}
    if existing and existing.get("_ut"):
        params["updated_at"] = f"eq.{existing['_ut']}"
    rows = _req(_q(**params), "PATCH",
                {"data": data, "updated_at": datetime.datetime.now(
                    datetime.timezone.utc).isoformat()},
                prefer="return=representation")
    if not rows:
        raise RuntimeError("CAS precondition failed")
    return rows[0].get("updated_at")

def fs_delete(col, doc_id):
    _cache_clear(col)
    return _req(_q(collection=f"eq.{col}", id=f"eq.{doc_id}"), "DELETE")

def change_balance(uid, delta, allow_negative=True, reason="", ref=""):
    for _ in range(6):
        u = fs_get("devstore_users", uid, fresh=True)
        if not u:
            raise RuntimeError("user not found")
        before = round(float(u.get("balance") or 0), 2)
        nb = round(before + delta, 2)
        if not allow_negative and nb < 0:
            raise RuntimeError("insufficient balance")
        try:
            fs_put("devstore_users", uid, {"balance": nb}, mask=["balance"],
                   precondition_ut=u["_ut"])
        except RuntimeError:
            continue
        try:
            lid = "led_" + uuid.uuid4().hex[:20]
            fs_put("devstore_ledger", lid,
                   {"uid": uid, "delta": round(float(delta), 2),
                    "before": before, "after": nb,
                    "reason": reason or "balance-change", "ref": str(ref or ""),
                    "createdAt": datetime.datetime.now(
                        datetime.timezone.utc).isoformat()})
        except Exception:
            pass
        return nb
    raise RuntimeError("balance CAS failed")


def fs_recent(col, since_iso, limit=20):
    """Tiny poll: ids+updated_at of rows changed after since_iso."""
    params = {"select": "id,updated_at", "collection": f"eq.{col}",
              "updated_at": f"gt.{since_iso}", "order": "updated_at.asc",
              "limit": limit}
    return _req(_q(**params))

def fs_latest_ut(col):
    rows = _req(_q(select="updated_at", collection=f"eq.{col}",
                   order="updated_at.desc", limit=1))
    return rows[0]["updated_at"] if rows else "1970-01-01T00:00:00+00:00"

def fs_get_many(col, ids):
    """Fetch several docs in ONE request (id=in.(...))."""
    ids=[str(i) for i in ids if i]
    if not ids: return []
    rows=_req(_q(select="id,data,updated_at", collection=f"eq.{col}",
                 id="in.("+",".join(ids)+")"))
    by={r["id"]:_obj(r) for r in rows}
    return [by[i] for i in ids if i in by]

def fs_recent_full(col, since_iso, limit=100):
    """Changed rows WITH data in one call: poll+fetch combined, so the
    delivery path needs no second DB round-trip (~0.3s saved)."""
    params={"select":"id,data,updated_at","collection":f"eq.{col}",
            "updated_at":f"gt.{since_iso}","order":"updated_at.asc","limit":limit}
    return [_obj(r) for r in _req(_q(**params))]
