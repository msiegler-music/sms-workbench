import argparse
import json
import mimetypes
import os
import re
import sqlite3
import sys
from datetime import datetime
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

WORK_DIR = os.path.abspath(".")
DB_PATH = os.path.join(WORK_DIR, "messages.db")
MEDIA_DIR = os.path.join(WORK_DIR, "media")
HOST = "127.0.0.1"
PORT = 8765

for ext, mime in (
    (".webp", "image/webp"),
    (".heic", "image/heic"),
    (".3gp", "video/3gpp"),
    (".amr", "audio/amr"),
    (".m4a", "audio/mp4"),
    (".aac", "audio/aac"),
):
    mimetypes.add_type(mime, ext)


def get_conn(db_path=None):
    conn = sqlite3.connect(db_path or DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = ON")
    return conn


def build_fts_query(term):
    tokens = [t.replace('"', "") for t in term.strip().split() if t.replace('"', "")]
    if not tokens:
        return ""
    return " ".join(f'"{t}"' for t in tokens)


def parse_int(val, default=None):
    if val is None or val == "":
        return default
    try:
        return int(val)
    except ValueError:
        return default


def resolve_media_path(rel_path, media_dir=None):
    clean = unquote(rel_path).lstrip("/")
    if not clean or ".." in clean.split("/"):
        return None
    mdir = media_dir or MEDIA_DIR
    base_real = os.path.realpath(mdir)
    candidates = [os.path.join(mdir, clean)]
    if "/" not in clean and len(clean) >= 2:
        candidates.append(os.path.join(mdir, clean[:2], clean))
    elif "/" in clean:
        candidates.append(os.path.join(mdir, os.path.basename(clean)))
    for cand in candidates:
        real = os.path.realpath(cand)
        if real.startswith(base_real + os.sep) and os.path.isfile(real):
            return real
    return None


def _attach_media_bytes(conn, rows):
    if not rows:
        return []
    tks = [r["thread_key"] for r in rows]
    placeholders = ",".join("?" for _ in tks)
    media_rows = conn.execute(
        f"SELECT thread_key, media FROM messages WHERE thread_key IN ({placeholders}) AND media != '' AND media IS NOT NULL",
        tks,
    ).fetchall()
    size_cache = {}
    bytes_by_tk = {}
    for tk, media_str in media_rows:
        total = bytes_by_tk.get(tk, 0)
        for tok in media_str.split(";"):
            if "|" not in tok:
                continue
            rel = tok.split("|", 1)[1]
            if rel not in size_cache:
                fpath = resolve_media_path(rel)
                size_cache[rel] = os.path.getsize(fpath) if fpath else 0
            total += size_cache[rel]
        bytes_by_tk[tk] = total
    out = []
    for r in rows:
        d = dict(r)
        d["media_bytes"] = bytes_by_tk.get(d["thread_key"], 0)
        out.append(d)
    return out


SORT_COLS = {
    "last_ts": "last_ts",
    "first_ts": "first_ts",
    "cnt": "cnt",
    "media_cnt": "media_cnt",
    "msg_bytes": "msg_bytes",
    "name": "LOWER(COALESCE(NULLIF(display_name, ''), NULLIF(NULLIF(contact, ''), '(Unknown)'), m.thread_key))",
}


def query_threads(conn, term, sort="last_ts", direction="desc"):
    sort = sort if sort in (*SORT_COLS, "media_bytes") else "last_ts"
    direction = "asc" if direction == "asc" else "desc"
    has_meta = (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='thread_meta'"
        ).fetchone()
        is not None
    )
    meta_join = "LEFT JOIN thread_meta tm ON m.thread_key = tm.thread_key" if has_meta else ""
    meta_cols = (
        "COALESCE(tm.display_name, '') AS display_name, COALESCE(tm.participants, '') AS participants"
        if has_meta
        else "'' AS display_name, '' AS participants"
    )
    agg_cols = """
        COUNT(*) AS cnt,
        COALESCE(SUM(LENGTH(CAST(m.body AS BLOB))), 0) AS msg_bytes,
        COALESCE(SUM(CASE WHEN m.media != '' AND m.media IS NOT NULL THEN 1 ELSE 0 END), 0) AS media_cnt,
        MIN(m.ts) AS first_ts,
        MAX(m.ts) AS last_ts
    """
    order_sql = f"{SORT_COLS.get(sort, 'last_ts')} {direction.upper()}, last_ts DESC"
    limit_val = 5000 if sort == "media_bytes" else (250 if term else 500)

    def finish(rows):
        out = _attach_media_bytes(conn, rows)
        if sort == "media_bytes":
            out.sort(key=lambda r: (r["media_bytes"], r["last_ts"]), reverse=(direction == "desc"))
            out = out[: (250 if term else 500)]
        return out

    if term:
        fts_q = build_fts_query(term)
        if fts_q:
            try:
                rows = conn.execute(
                    f"""
                    SELECT m.thread_key, MAX(m.contact) AS contact,
                           {meta_cols},
                           {agg_cols}
                    FROM messages m
                    JOIN messages_fts f ON m.id = f.rowid
                    {meta_join}
                    WHERE messages_fts MATCH ?
                    GROUP BY m.thread_key
                    ORDER BY {order_sql}
                    LIMIT ?
                    """,
                    (fts_q, limit_val),
                ).fetchall()
                return finish(rows)
            except sqlite3.OperationalError:
                pass
        like = f"%{term}%"
        meta_where = "OR tm.display_name LIKE ? OR tm.participants LIKE ?" if has_meta else ""
        args = (like, like, like, like, like, limit_val) if has_meta else (like, like, like, limit_val)
        rows = conn.execute(
            f"""
            SELECT m.thread_key, MAX(m.contact) AS contact,
                   {meta_cols},
                   {agg_cols}
            FROM messages m
            {meta_join}
            WHERE m.body LIKE ? OR m.contact LIKE ? OR m.thread_key LIKE ? {meta_where}
            GROUP BY m.thread_key
            ORDER BY {order_sql}
            LIMIT ?
            """,
            args,
        ).fetchall()
        return finish(rows)
    rows = conn.execute(
        f"""
        SELECT m.thread_key, MAX(m.contact) AS contact,
               {meta_cols},
               {agg_cols}
        FROM messages m
        {meta_join}
        GROUP BY m.thread_key
        ORDER BY {order_sql}
        LIMIT ?
        """,
        (limit_val,),
    ).fetchall()
    return finish(rows)


def query_stats(conn, by="year"):
    by = by if by in ("year", "quarter", "month") else "year"
    if by == "month":
        period_expr = "strftime('%Y-%m', ts / 1000, 'unixepoch', 'localtime')"
    elif by == "quarter":
        period_expr = (
            "strftime('%Y', ts / 1000, 'unixepoch', 'localtime') || '-Q' || "
            "((CAST(strftime('%m', ts / 1000, 'unixepoch', 'localtime') AS INTEGER) - 1) / 3 + 1)"
        )
    else:
        period_expr = "strftime('%Y', ts / 1000, 'unixepoch', 'localtime')"

    rows = conn.execute(
        f"""
        SELECT {period_expr} AS period,
               COUNT(*) AS msg_cnt,
               COUNT(DISTINCT thread_key) AS thread_cnt,
               COALESCE(SUM(LENGTH(CAST(body AS BLOB))), 0) AS msg_bytes,
               COALESCE(SUM(CASE WHEN media != '' AND media IS NOT NULL THEN 1 ELSE 0 END), 0) AS media_cnt
        FROM messages
        WHERE ts > 0
        GROUP BY period
        ORDER BY period ASC
        """
    ).fetchall()

    size_cache = {}
    media_bytes_by_period = {}
    img_cnt_by_p, img_bytes_by_p = {}, {}
    vid_cnt_by_p, vid_bytes_by_p = {}, {}
    top_media = []
    top_images = []
    media_rows = conn.execute(
        f"""
        SELECT id, thread_key, contact, ts, media, {period_expr} AS period
        FROM messages
        WHERE media != '' AND media IS NOT NULL AND ts > 0
        """
    ).fetchall()

    for r in media_rows:
        p = r["period"]
        p_total = media_bytes_by_period.get(p, 0)
        for tok in r["media"].split(";"):
            if "|" not in tok:
                continue
            ct, rel = tok.split("|", 1)
            if rel not in size_cache:
                fpath = resolve_media_path(rel)
                size_cache[rel] = os.path.getsize(fpath) if fpath else 0
            sz = size_cache[rel]
            p_total += sz
            if ct.startswith("image/"):
                img_cnt_by_p[p] = img_cnt_by_p.get(p, 0) + 1
                img_bytes_by_p[p] = img_bytes_by_p.get(p, 0) + sz
                if sz > 0:
                    top_images.append((sz, r["id"], r["thread_key"], r["contact"], r["ts"], ct, rel))
            elif ct.startswith("video/"):
                vid_cnt_by_p[p] = vid_cnt_by_p.get(p, 0) + 1
                vid_bytes_by_p[p] = vid_bytes_by_p.get(p, 0) + sz
            if sz > 0:
                top_media.append((sz, r["id"], r["thread_key"], r["contact"], r["ts"], ct, rel))
        media_bytes_by_period[p] = p_total

    def fmt_top(items):
        items.sort(reverse=True)
        return [
            {
                "bytes": sz,
                "id": mid,
                "thread_key": tk,
                "contact": contact,
                "ts": ts,
                "ct": ct,
                "fn": rel,
            }
            for sz, mid, tk, contact, ts, ct, rel in items[:15]
        ]

    top_list = fmt_top(top_media)
    top_img_list = fmt_top(top_images)

    buckets = []
    totals = {"msg_cnt": 0, "msg_bytes": 0, "media_cnt": 0, "media_bytes": 0, "img_cnt": 0, "img_bytes": 0, "vid_cnt": 0, "vid_bytes": 0}
    for r in rows:
        d = dict(r)
        p = d["period"]
        d["media_bytes"] = media_bytes_by_period.get(p, 0)
        d["img_cnt"] = img_cnt_by_p.get(p, 0)
        d["img_bytes"] = img_bytes_by_p.get(p, 0)
        d["img_avg"] = d["img_bytes"] // d["img_cnt"] if d["img_cnt"] else 0
        d["vid_cnt"] = vid_cnt_by_p.get(p, 0)
        d["vid_bytes"] = vid_bytes_by_p.get(p, 0)
        d["vid_avg"] = d["vid_bytes"] // d["vid_cnt"] if d["vid_cnt"] else 0
        buckets.append(d)
        for k in ("msg_cnt", "msg_bytes", "media_cnt", "media_bytes", "img_cnt", "img_bytes", "vid_cnt", "vid_bytes"):
            totals[k] += d[k]

    totals["thread_cnt"] = conn.execute("SELECT COUNT(DISTINCT thread_key) FROM messages").fetchone()[0]
    span = conn.execute("SELECT MIN(ts), MAX(ts) FROM messages WHERE ts > 0").fetchone()
    totals["min_ts"] = span[0]
    totals["max_ts"] = span[1]

    return {"by": by, "totals": totals, "buckets": buckets, "top_media": top_list, "top_images": top_img_list}


def query_diet_analysis(conn):
    size_cache = {}
    items = []
    img_samples = []
    rows = conn.execute(
        "SELECT ts, media FROM messages WHERE media != '' AND media IS NOT NULL AND ts > 0 ORDER BY ts DESC"
    ).fetchall()
    for ts, media_str in rows:
        for tok in media_str.split(";"):
            if "|" not in tok:
                continue
            ct, rel = tok.split("|", 1)
            if rel not in size_cache:
                fpath = resolve_media_path(rel)
                size_cache[rel] = os.path.getsize(fpath) if fpath else 0
            sz = size_cache[rel]
            if sz > 0:
                kind = "img" if ct.startswith("image/") else ("vid" if ct.startswith("video/") else "oth")
                items.append([ts, sz, kind])
                if kind == "img" and len(img_samples) < 40:
                    img_samples.append([ts, sz, rel])

    msg_buckets = conn.execute(
        """
        SELECT (ts / 86400000) * 86400000 AS day_ts,
               COUNT(*) AS cnt,
               COALESCE(SUM(LENGTH(CAST(body AS BLOB))), 0) AS bytes
        FROM messages WHERE ts > 0
        GROUP BY day_ts ORDER BY day_ts ASC
        """
    ).fetchall()
    span = conn.execute("SELECT MIN(ts), MAX(ts) FROM messages WHERE ts > 0").fetchone()
    return {
        "min_ts": span[0] or 0,
        "max_ts": span[1] or 0,
        "items": items,
        "days": [[r[0], r[1], r[2]] for r in msg_buckets],
        "recent_imgs": img_samples,
    }


def query_thread_matches(conn, tk, term):
    fts_q = build_fts_query(term)
    if fts_q:
        try:
            return conn.execute(
                """
                SELECT m.id, m.ts, m.direction, m.body, m.media
                FROM messages m
                JOIN messages_fts f ON m.id = f.rowid
                WHERE m.thread_key = ? AND messages_fts MATCH ?
                ORDER BY m.ts ASC, m.id ASC
                LIMIT 500
                """,
                (tk, fts_q),
            ).fetchall()
        except sqlite3.OperationalError:
            pass
    like = f"%{term}%"
    return conn.execute(
        """
        SELECT id, ts, direction, body, media
        FROM messages
        WHERE thread_key = ? AND body LIKE ?
        ORDER BY ts ASC, id ASC
        LIMIT 500
        """,
        (tk, like),
    ).fetchall()


def query_msgs(conn, params):
    tk = params.get("thread", [""])[0]
    limit = max(1, min(parse_int(params.get("limit", ["200"])[0], 200), 1000))
    media_only = params.get("media_only", ["0"])[0] in ("1", "true")
    before_ts = parse_int(params.get("before_ts", [None])[0])
    before_id = parse_int(params.get("before_id", [None])[0])
    after_ts = parse_int(params.get("after_ts", [None])[0])
    after_id = parse_int(params.get("after_id", [None])[0])
    around_id = parse_int(params.get("around_id", [None])[0])
    date_str = params.get("date", [""])[0].strip()
    from_ts = parse_int(params.get("from_ts", [None])[0])
    to_ts = parse_int(params.get("to_ts", [None])[0])

    stats = conn.execute(
        """
        SELECT COUNT(*) AS total,
               COALESCE(SUM(CASE WHEN media != '' AND media IS NOT NULL THEN 1 ELSE 0 END), 0) AS media_count,
               MIN(ts) AS min_ts,
               MAX(ts) AS max_ts
        FROM messages
        WHERE thread_key = ?
        """,
        (tk,),
    ).fetchone()

    base_where = ["thread_key = ?"]
    base_args = [tk]
    if media_only:
        base_where.append("(media != '' AND media IS NOT NULL)")
    if from_ts is not None:
        base_where.append("ts >= ?")
        base_args.append(from_ts)
    if to_ts is not None:
        base_where.append("ts <= ?")
        base_args.append(to_ts)

    where_sql = " AND ".join(base_where)

    if date_str and around_id is None and before_ts is None and after_ts is None:
        try:
            dt = datetime.strptime(date_str, "%Y-%m-%d")
            day_ms = int(dt.timestamp() * 1000)
            target = conn.execute(
                f"SELECT id FROM messages WHERE {where_sql} AND ts >= ? ORDER BY ts ASC, id ASC LIMIT 1",
                (*base_args, day_ms),
            ).fetchone()
            if target is None:
                target = conn.execute(
                    f"SELECT id FROM messages WHERE {where_sql} ORDER BY ts DESC, id DESC LIMIT 1",
                    tuple(base_args),
                ).fetchone()
            if target is not None:
                around_id = target["id"]
        except ValueError:
            pass

    if around_id is not None:
        anchor = conn.execute(
            "SELECT id, ts FROM messages WHERE id = ? AND thread_key = ?",
            (around_id, tk),
        ).fetchone()
        if anchor is not None:
            half = limit // 2
            older = conn.execute(
                f"""
                SELECT * FROM messages
                WHERE {where_sql} AND (ts < ? OR (ts = ? AND id < ?))
                ORDER BY ts DESC, id DESC
                LIMIT ?
                """,
                (*base_args, anchor["ts"], anchor["ts"], anchor["id"], half),
            ).fetchall()
            newer = conn.execute(
                f"""
                SELECT * FROM messages
                WHERE {where_sql} AND (ts > ? OR (ts = ? AND id >= ?))
                ORDER BY ts ASC, id ASC
                LIMIT ?
                """,
                (*base_args, anchor["ts"], anchor["ts"], anchor["id"], limit - len(older)),
            ).fetchall()
            rows = list(reversed(older)) + list(newer)
        else:
            rows = []
    elif before_ts is not None:
        bid = before_id if before_id is not None else 0
        rows = conn.execute(
            f"""
            SELECT * FROM messages
            WHERE {where_sql} AND (ts < ? OR (ts = ? AND id < ?))
            ORDER BY ts DESC, id DESC
            LIMIT ?
            """,
            (*base_args, before_ts, before_ts, bid, limit),
        ).fetchall()
        rows = list(reversed(rows))
    elif after_ts is not None:
        aid = after_id if after_id is not None else 0
        rows = conn.execute(
            f"""
            SELECT * FROM messages
            WHERE {where_sql} AND (ts > ? OR (ts = ? AND id > ?))
            ORDER BY ts ASC, id ASC
            LIMIT ?
            """,
            (*base_args, after_ts, after_ts, aid, limit),
        ).fetchall()
    else:
        rows = conn.execute(
            f"""
            SELECT * FROM messages
            WHERE {where_sql}
            ORDER BY ts DESC, id DESC
            LIMIT ?
            """,
            (*base_args, limit),
        ).fetchall()
        rows = list(reversed(rows))

    has_older = False
    has_newer = False
    if rows:
        first, last = rows[0], rows[-1]
        has_older = (
            conn.execute(
                f"SELECT 1 FROM messages WHERE {where_sql} AND (ts < ? OR (ts = ? AND id < ?)) LIMIT 1",
                (*base_args, first["ts"], first["ts"], first["id"]),
            ).fetchone()
            is not None
        )
        has_newer = (
            conn.execute(
                f"SELECT 1 FROM messages WHERE {where_sql} AND (ts > ? OR (ts = ? AND id > ?)) LIMIT 1",
                (*base_args, last["ts"], last["ts"], last["id"]),
            ).fetchone()
            is not None
        )

    return {
        "messages": [dict(r) for r in rows],
        "total": stats["total"],
        "media_count": stats["media_count"],
        "min_ts": stats["min_ts"],
        "max_ts": stats["max_ts"],
        "has_older": has_older,
        "has_newer": has_newer,
    }


HTML = """<!doctype html><html><head><meta charset="utf-8"><title>SMS Workbench</title>
<style>
  *{box-sizing:border-box}
  body{margin:0;font:12px/1.4 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;display:flex;height:100vh;background:#0e0f11;color:#d4d4d4;overflow:hidden}
  #side{width:330px;min-width:260px;border-right:1px solid #2a2d32;display:flex;flex-direction:column;background:#121417}
  #q-wrap{display:flex;border-bottom:1px solid #2a2d32}
  #q{flex:1;padding:8px 10px;background:#181b20;color:#fff;border:0;font:inherit;outline:none}
  #q-clr{background:#181b20;color:#888;border:0;border-left:1px solid #2a2d32;padding:0 10px;cursor:pointer;font:inherit}
  #q-clr:hover{color:#fff}
  #sort-bar{display:flex;gap:4px;padding:5px 8px;border-bottom:1px solid #2a2d32;background:#15181c;align-items:center}
  #sort-sel{flex:1;background:#1b1f24;color:#d4d4d4;border:1px solid #30363d;padding:3px 6px;font:inherit;font-size:11px}
  #threads{overflow-y:auto;flex:1}
  .t{padding:7px 10px;border-bottom:1px solid #1e2126;cursor:pointer;overflow:hidden}
  .t-name{font-weight:bold;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
  .t:hover,.t.act{background:#1f242b}
  .t.act{border-left:3px solid #4ea1ff;padding-left:7px}
  .t-meta{color:#7d8590;font-size:11px}

  #right{flex:1;display:flex;flex-direction:column;min-width:0}
  #tabs{display:flex;gap:2px;padding:4px 12px 0;border-bottom:1px solid #2a2d32;background:#121417}
  .tab{padding:6px 12px;border:1px solid transparent;border-bottom:0;cursor:pointer;color:#8b949e;font-size:12px}
  .tab:hover{color:#fff}
  .tab.act{background:#15181c;color:#fff;border-color:#2a2d32;border-bottom:1px solid #15181c;margin-bottom:-1px}
  #msg-view{flex:1;display:flex;flex-direction:column;min-height:0}
  #stats-view,#diet-view{display:none;flex:1;overflow-y:auto;padding:16px;flex-direction:column;gap:14px}
  .sl-box{border:1px solid #2a2d32;background:#121417;padding:12px;display:flex;flex-direction:column;gap:10px}
  .sl-row{display:flex;align-items:center;gap:12px;font-size:12px}
  .sl-row label{width:210px;color:#8b949e}
  .sl-row input[type=range]{flex:1;accent-color:#4ea1ff}
  .sl-val{width:130px;text-align:right;color:#fff;font-weight:bold}
  .cmd-box{border:1px solid #30363d;background:#161b22;padding:10px;font-size:12px;color:#79c0ff;white-space:pre-wrap;word-break:break-all}
  .ba-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(340px,1fr));gap:10px}
  .ba-card{border:1px solid #2a2d32;background:#121417;padding:8px;display:flex;flex-direction:column;gap:6px}
  .ba-pair{display:grid;grid-template-columns:1fr 1fr;gap:8px}
  .ba-side{display:flex;flex-direction:column;gap:4px;font-size:11px;color:#8b949e}
  .ba-side img{width:100%;height:150px;object-fit:cover;border:1px solid #30363d;cursor:pointer}
  .ba-side a{color:#58a6ff;text-decoration:none}
  .ba-side a:hover{text-decoration:underline}
  .kpi-row{display:flex;flex-wrap:wrap;gap:10px}
  .kpi{border:1px solid #2a2d32;background:#15181c;padding:8px 12px;min-width:130px}
  .kpi-lbl{font-size:10px;color:#8b949e;text-transform:uppercase}
  .kpi-val{font-size:16px;font-weight:bold;color:#fff;margin-top:2px}
  .st-bar{display:flex;flex-wrap:wrap;gap:8px;align-items:center}
  .chart{display:flex;flex-direction:column;gap:4px;border:1px solid #2a2d32;background:#121417;padding:10px}
  .c-row{display:flex;align-items:center;gap:8px;font-size:11px}
  .c-lbl{width:64px;text-align:right;color:#8b949e;flex-shrink:0}
  .c-track{flex:1;height:14px;background:#1b1f24;position:relative}
  .c-fill{height:100%;background:#2f6feb}
  .c-val{width:90px;text-align:right;color:#d4d4d4;flex-shrink:0}
  table.st{width:100%;border-collapse:collapse;font-size:11px}
  table.st th,table.st td{border:1px solid #2a2d32;padding:5px 8px;text-align:right}
  table.st th{background:#15181c;color:#8b949e;font-weight:normal}
  table.st td:first-child,table.st th:first-child{text-align:left}
  #toolbar{display:none;flex-wrap:wrap;gap:8px;align-items:center;padding:7px 12px;border-bottom:1px solid #2a2d32;background:#15181c}
  #t-title{font-weight:bold;color:#fff;margin-right:auto;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:360px}
  .tb-grp{display:flex;align-items:center;gap:4px}
  .btn,input[type=date],#find-in{background:#1b1f24;color:#d4d4d4;border:1px solid #30363d;padding:3px 7px;font:inherit;font-size:11px;cursor:pointer}
  .btn:hover{background:#252a31;color:#fff}
  .btn.on{background:#1e3a5f;border-color:#4ea1ff;color:#fff}
  .btn:disabled{opacity:.4;cursor:default}
  #find-in{cursor:text;width:150px}
  #match-stat{font-size:11px;color:#8b949e;min-width:46px;text-align:center}

  #main{flex:1;overflow-y:auto;padding:12px 16px;display:flex;flex-direction:column;gap:6px}
  .pager{align-self:center;margin:4px 0}
  .m{max-width:78%;padding:6px 9px;border:1px solid #2a2d32;background:#16191d;white-space:pre-wrap;word-break:break-word}
  .m.out{align-self:flex-end;background:#12221a;border-color:#234433}
  .m.hi{border-color:#e3b341;box-shadow:0 0 0 1px #e3b341}
  .meta{font-size:11px;color:#7d8590;margin-bottom:3px;display:flex;justify-content:space-between;gap:12px}
  .m img,.m video{max-width:340px;max-height:340px;display:block;margin-top:5px;border:1px solid #30363d;cursor:pointer}
  mark{background:#6e5000;color:#fff;padding:0 1px}
  mark.cur{background:#d29922;color:#000}

  .gal{display:grid;grid-template-columns:repeat(auto-fill,minmax(160px,1fr));gap:8px}
  .g-item{border:1px solid #2a2d32;background:#16191d;padding:5px;display:flex;flex-direction:column;gap:4px}
  .g-item img,.g-item video{width:100%;height:140px;object-fit:cover;border:1px solid #222;cursor:pointer}
  .g-foot{display:flex;justify-content:space-between;align-items:center;font-size:10px;color:#8b949e}

  #lb{display:none;position:fixed;inset:0;background:rgba(0,0,0,.88);z-index:50;align-items:center;justify-content:center;flex-direction:column;gap:8px}
  #lb.open{display:flex}
  #lb img,#lb video{max-width:92vw;max-height:86vh;border:1px solid #444}
  #lb-bar{color:#ccc;font-size:12px}
</style></head><body>
<div id="side">
  <div id="q-wrap">
    <input id="q" placeholder="Search all threads (Enter) [/]" autocomplete="off">
    <button id="q-clr" title="Clear global search">×</button>
  </div>
  <div id="sort-bar">
    <select id="sort-sel" title="Sort threads by">
      <option value="last_ts">Sort: Latest message</option>
      <option value="first_ts">Sort: First message</option>
      <option value="cnt">Sort: Message count</option>
      <option value="media_cnt">Sort: Attachment count</option>
      <option value="msg_bytes">Sort: Message bytes</option>
      <option value="media_bytes">Sort: Attachment bytes</option>
      <option value="name">Sort: Name / Contact</option>
    </select>
    <button class="btn" id="sort-dir" title="Toggle sort direction">↓</button>
  </div>
  <div id="threads"></div>
</div>
<div id="right">
  <div id="tabs">
    <div class="tab act" id="tab-msgs">Messages</div>
    <div class="tab" id="tab-stats">Stats &amp; Herd Analysis</div>
    <div class="tab" id="tab-diet">Diet Strategy</div>
  </div>
  <div id="msg-view">
    <div id="toolbar">
      <div id="t-title"></div>
      <div class="tb-grp">
        <input type="date" id="jump-date" title="Jump to date">
        <button class="btn" id="btn-jump">Jump</button>
        <button class="btn" id="btn-latest">Latest</button>
      </div>
      <div class="tb-grp">
        <button class="btn" id="btn-media">Media (0)</button>
      </div>
      <div class="tb-grp">
        <input id="find-in" placeholder="Find in thread (Enter)">
        <button class="btn" id="btn-prev" title="Previous match">&lt;</button>
        <span id="match-stat">0/0</span>
        <button class="btn" id="btn-next" title="Next match">&gt;</button>
      </div>
    </div>
    <div id="main"><div style="color:#7d8590">Select a conversation on the left or press Enter in search.</div></div>
  </div>
  <div id="stats-view"></div>
  <div id="diet-view"></div>
</div>
<div id="lb"><div id="lb-media"></div><div id="lb-bar">Click outside or press Esc to close</div></div>

<script>
const qEl=document.getElementById('q'),thEl=document.getElementById('threads'),mnEl=document.getElementById('main');
const tbEl=document.getElementById('toolbar'),titleEl=document.getElementById('t-title');
const dateEl=document.getElementById('jump-date'),mediaBtn=document.getElementById('btn-media');
const findEl=document.getElementById('find-in'),matchStat=document.getElementById('match-stat');
const lbEl=document.getElementById('lb'),lbMedia=document.getElementById('lb-media');

const S={thread:null,contact:'',mediaOnly:false,msgs:[],hasOlder:false,hasNewer:false,
         findTerm:'',matches:[],matchIdx:-1,highlightId:null,globalTerm:'',sort:'last_ts',dir:'desc'};

const esc=s=>(s||'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function fmtBytes(b){
  if(!b)return '0B';
  const u=['B','KB','MB','GB'];let i=0,v=b;
  while(v>=1024&&i<u.length-1){v/=1024;i++;}
  return (i===0?v:v.toFixed(1))+u[i];
}
function fmtDate(ts){
  if(!ts)return '';
  const d=new Date(ts);
  const mm=String(d.getMonth()+1).padStart(2,'0');
  const dd=String(d.getDate()).padStart(2,'0');
  return `${mm}/${dd}/${d.getFullYear()}`;
}
function hiText(text,term,isCurMsg){
  const safe=esc(text);
  if(!term)return safe;
  const parts=term.trim().split(/\\s+/).filter(Boolean).map(p=>p.replace(/[.*+?^${}()|[\\]\\\\]/g,'\\\\$&'));
  if(!parts.length)return safe;
  const re=new RegExp('('+parts.join('|')+')','gi');
  return safe.replace(re,`<mark class="${isCurMsg?'cur':''}">$1</mark>`);
}

function renderMediaTag(s,inGal){
  const [ct,fn]=s.split('|');
  const src='/media/'+encodeURI(fn);
  if(ct.startsWith('image/'))return `<img src="${src}" loading="lazy" onclick="openLb('img','${src}')">`;
  if(ct.startsWith('video/'))return `<video src="${src}" controls preload="metadata"></video>`;
  return `<a href="${src}" target="_blank" style="color:#58a6ff">${esc(fn)} (${esc(ct)})</a>`;
}

function openLb(kind,src){
  lbMedia.innerHTML=kind==='img'?`<img src="${src}">`:`<video src="${src}" controls autoplay></video>`;
  lbEl.classList.add('open');
}
lbEl.addEventListener('click',e=>{if(e.target===lbEl)lbEl.classList.remove('open');});

async function loadThreads(term=S.globalTerm){
  S.globalTerm=term.trim();
  const p=new URLSearchParams({q:S.globalTerm,sort:S.sort,dir:S.dir});
  const r=await fetch('/api/threads?'+p.toString()).then(x=>x.json());
  thEl.innerHTML=r.map(x=>{
    const isRcs=x.thread_key.includes('@rcs.google.com');
    const title=x.display_name||(x.contact&&x.contact!=='(Unknown)'?`${x.contact} ${x.thread_key}`:x.thread_key);
    const tip=x.participants?`${title} (${x.participants})`:x.thread_key;
    const act=S.thread===x.thread_key?'act':'';
    const range=x.first_ts&&x.last_ts?`${fmtDate(x.first_ts)} - ${fmtDate(x.last_ts)}`:'';
    return `<div class="t ${act}" title="${esc(tip)}" data-tk="${encodeURIComponent(x.thread_key)}" data-name="${esc(title)}">
      <div class="t-name">${esc(title)}${isRcs?' <span style="color:#4ea1ff;font-weight:normal;font-size:10px">[RCS]</span>':''}</div>
      <div class="t-meta">${x.cnt.toLocaleString()} ${S.globalTerm?'matches':'msgs'} (${fmtBytes(x.msg_bytes)}) · ${(x.media_cnt||0).toLocaleString()} media (${fmtBytes(x.media_bytes)})</div>
      <div class="t-meta">${range}</div></div>`;
  }).join('');
}

thEl.addEventListener('click',e=>{
  const card=e.target.closest('.t');
  if(!card)return;
  selectThread(decodeURIComponent(card.dataset.tk),card.dataset.name,card);
});

async function selectThread(tk,displayName,el){
  S.thread=tk;S.contact=displayName;S.mediaOnly=false;S.highlightId=null;
  document.querySelectorAll('.t').forEach(e=>e.classList.remove('act'));
  if(el)el.classList.add('act');
  tbEl.style.display='flex';
  mediaBtn.classList.remove('on');
  if(S.globalTerm){
    findEl.value=S.globalTerm;S.findTerm=S.globalTerm;
    await runFind(true);
  }else{
    findEl.value='';S.findTerm='';S.matches=[];S.matchIdx=-1;matchStat.textContent='0/0';
    await loadWindow({},'bottom');
  }
}

async function loadWindow(opts={},scrollMode='bottom'){
  if(!S.thread)return;
  const p=new URLSearchParams({thread:S.thread,limit:'200'});
  if(S.mediaOnly)p.set('media_only','1');
  for(const [k,v] of Object.entries(opts))if(v!==undefined&&v!==null&&v!=='')p.set(k,String(v));
  const data=await fetch('/api/msgs?'+p.toString()).then(x=>x.json());

  const prevHeight=mnEl.scrollHeight,prevTop=mnEl.scrollTop;
  if(opts.before_ts!==undefined){
    S.msgs=[...data.messages,...S.msgs];
    S.hasOlder=data.has_older;
  }else if(opts.after_ts!==undefined){
    S.msgs=[...S.msgs,...data.messages];
    S.hasNewer=data.has_newer;
  }else{
    S.msgs=data.messages;
    S.hasOlder=data.has_older;
    S.hasNewer=data.has_newer;
  }

  const label=S.contact||S.thread;
  titleEl.textContent=`${label} (${data.total.toLocaleString()} msgs)`;
  titleEl.title=S.thread;
  mediaBtn.textContent=`Media (${data.media_count.toLocaleString()})`;
  if(data.min_ts)dateEl.min=new Date(data.min_ts).toISOString().slice(0,10);
  if(data.max_ts)dateEl.max=new Date(data.max_ts).toISOString().slice(0,10);

  renderMsgs();
  if(scrollMode==='bottom'){mnEl.scrollTop=mnEl.scrollHeight;}
  else if(scrollMode==='preserve'){mnEl.scrollTop=mnEl.scrollHeight-prevHeight+prevTop;}
  else if(scrollMode==='highlight'&&S.highlightId){
    const target=document.getElementById('msg-'+S.highlightId);
    if(target)target.scrollIntoView({block:'center'});
  }else if(scrollMode==='top'){mnEl.scrollTop=0;}
}

function renderMsgs(){
  let html='';
  if(S.hasOlder){
    html+=`<button class="btn pager" onclick="loadOlder()">▲ Load older</button>`;
  }
  if(!S.msgs.length){
    html+='<div style="color:#7d8590;padding:12px">No messages in this view.</div>';
  }else if(S.mediaOnly){
    html+='<div class="gal">';
    for(const m of S.msgs){
      for(const tok of (m.media||'').split(';').filter(Boolean)){
        html+=`<div class="g-item">${renderMediaTag(tok,true)}
          <div class="g-foot"><span>${new Date(m.ts).toLocaleDateString()}</span>
          <button class="btn" onclick="jumpToContext(${m.id})">Context</button></div></div>`;
      }
    }
    html+='</div>';
  }else{
    for(const m of S.msgs){
      const isHi=S.highlightId===m.id;
      const media=(m.media?m.media.split(';').filter(Boolean):[]).map(s=>renderMediaTag(s,false)).join('');
      const dir=m.direction===2?'OUT':'IN';
      html+=`<div id="msg-${m.id}" class="m ${m.direction===2?'out':''} ${isHi?'hi':''}">
        <div class="meta"><span>${new Date(m.ts).toLocaleString()}</span><span>${dir} #${m.id}</span></div>
        <div>${hiText(m.body||'',S.findTerm,isHi)}</div>${media}</div>`;
    }
  }
  if(S.hasNewer){
    html+=`<button class="btn pager" onclick="loadNewer()">▼ Load newer</button>`;
  }
  mnEl.innerHTML=html;
}

window.loadOlder=()=>{if(S.msgs.length)loadWindow({before_ts:S.msgs[0].ts,before_id:S.msgs[0].id},'preserve');};
window.loadNewer=()=>{if(S.msgs.length)loadWindow({after_ts:S.msgs[S.msgs.length-1].ts,after_id:S.msgs[S.msgs.length-1].id},'none');};
window.jumpToContext=async id=>{
  S.mediaOnly=false;mediaBtn.classList.remove('on');S.highlightId=id;
  await loadWindow({around_id:id},'highlight');
};

document.getElementById('btn-jump').onclick=()=>{if(dateEl.value)loadWindow({date:dateEl.value},'top');};
document.getElementById('btn-latest').onclick=()=>{S.highlightId=null;loadWindow({},'bottom');};
mediaBtn.onclick=()=>{S.mediaOnly=!S.mediaOnly;mediaBtn.classList.toggle('on',S.mediaOnly);loadWindow({},'bottom');};

async function runFind(jumpToLatest=false){
  if(!S.thread)return;
  S.findTerm=findEl.value.trim();
  if(!S.findTerm){
    S.matches=[];S.matchIdx=-1;S.highlightId=null;matchStat.textContent='0/0';
    return loadWindow({},'bottom');
  }
  const p=new URLSearchParams({thread:S.thread,q:S.findTerm});
  S.matches=await fetch('/api/thread_matches?'+p.toString()).then(x=>x.json());
  if(!S.matches.length){
    S.matchIdx=-1;S.highlightId=null;matchStat.textContent='0/0';
    return loadWindow({},'bottom');
  }
  S.matchIdx=jumpToLatest?S.matches.length-1:0;
  await stepMatch(0);
}

async function stepMatch(delta){
  if(!S.matches.length)return;
  S.matchIdx=(S.matchIdx+delta+S.matches.length)%S.matches.length;
  matchStat.textContent=`${S.matchIdx+1}/${S.matches.length}`;
  const m=S.matches[S.matchIdx];
  S.mediaOnly=false;mediaBtn.classList.remove('on');
  S.highlightId=m.id;
  await loadWindow({around_id:m.id},'highlight');
}

findEl.addEventListener('keydown',e=>{
  if(e.key==='Enter'){
    e.preventDefault();
    if(S.findTerm===findEl.value.trim()&&S.matches.length)stepMatch(e.shiftKey?-1:1);
    else runFind(false);
  }
});
document.getElementById('btn-prev').onclick=()=>stepMatch(-1);
document.getElementById('btn-next').onclick=()=>stepMatch(1);

qEl.addEventListener('keydown',e=>{if(e.key==='Enter')loadThreads(qEl.value);});
document.getElementById('q-clr').onclick=()=>{qEl.value='';loadThreads('');};
const sortSel=document.getElementById('sort-sel'),sortDirBtn=document.getElementById('sort-dir');
sortSel.onchange=()=>{S.sort=sortSel.value;if(S.sort==='name'){S.dir='asc';sortDirBtn.textContent='↑';}const tabMsgs=document.getElementById('tab-msgs'),tabStats=document.getElementById('tab-stats'),tabDiet=document.getElementById('tab-diet');
const msgView=document.getElementById('msg-view'),statsView=document.getElementById('stats-view'),dietView=document.getElementById('diet-view');
let statsBy='year',statsMetric='media_bytes',statsData=null,dietData=null;

function showTab(which){
  tabMsgs.classList.toggle('act',which==='msgs');
  tabStats.classList.toggle('act',which==='stats');
  tabDiet.classList.toggle('act',which==='diet');
  msgView.style.display=which==='msgs'?'flex':'none';
  statsView.style.display=which==='stats'?'flex':'none';
  dietView.style.display=which==='diet'?'flex':'none';
  if(which==='stats'&&!statsData)loadStats();
  if(which==='diet'&&!dietData)loadDiet();
}
tabMsgs.onclick=()=>showTab('msgs');
tabStats.onclick=()=>showTab('stats');
tabDiet.onclick=()=>showTab('diet');

async function loadStats(by=statsBy){
  statsBy=by;
  statsView.innerHTML='<div style="color:#8b949e">Computing archive statistics...</div>';
  statsData=await fetch('/api/stats?by='+encodeURIComponent(statsBy)).then(x=>x.json());
  renderStats();
}

function renderStats(){
  if(!statsData)return;
  const t=statsData.totals,buckets=statsData.buckets;
  const maxVal=Math.max(1,...buckets.map(b=>b[statsMetric]||0));
  const fmtMetric=(b,m)=>(m.endsWith('bytes')||m.endsWith('avg'))?fmtBytes(b[m]):(b[m]||0).toLocaleString();
  const span=t.min_ts&&t.max_ts?`${fmtDate(t.min_ts)} - ${fmtDate(t.max_ts)}`:'-';

  let cumMedia=0;
  const rowsHtml=buckets.map(b=>{
    cumMedia+=b.media_bytes;
    const pct=t.media_bytes?(cumMedia/t.media_bytes*100).toFixed(1)+'%':'0%';
    return `<tr><td>${esc(b.period)}</td><td>${b.thread_cnt.toLocaleString()}</td><td>${b.msg_cnt.toLocaleString()}</td>
      <td>${fmtBytes(b.msg_bytes)}</td><td>${b.img_cnt.toLocaleString()} (${fmtBytes(b.img_bytes)}, avg ${fmtBytes(b.img_avg)})</td>
      <td>${b.vid_cnt.toLocaleString()} (${fmtBytes(b.vid_bytes)})</td><td>${fmtBytes(b.media_bytes)}</td><td>${pct}</td></tr>`;
  }).join('');

  const mkTopRows=list=>list.map(m=>`<tr>
    <td>${fmtBytes(m.bytes)}</td><td>${fmtDate(m.ts)}</td>
    <td>${esc(m.contact&&m.contact!=='(Unknown)'?m.contact:m.thread_key)}</td>
    <td>${esc(m.ct)}</td>
    <td><button class="btn" onclick="jumpFromStats('${encodeURIComponent(m.thread_key)}',${m.id})">Jump</button></td>
  </tr>`).join('');
  const topHtml=mkTopRows(statsData.top_media);
  const topImgHtml=mkTopRows(statsData.top_images||[]);

  statsView.innerHTML=`
    <div class="kpi-row">
      <div class="kpi"><div class="kpi-lbl">Messages</div><div class="kpi-val">${t.msg_cnt.toLocaleString()}</div></div>
      <div class="kpi"><div class="kpi-lbl">Threads</div><div class="kpi-val">${t.thread_cnt.toLocaleString()}</div></div>
      <div class="kpi"><div class="kpi-lbl">Text Size</div><div class="kpi-val">${fmtBytes(t.msg_bytes)}</div></div>
      <div class="kpi"><div class="kpi-lbl">Images</div><div class="kpi-val">${t.img_cnt.toLocaleString()} (${fmtBytes(t.img_bytes)})</div></div>
      <div class="kpi"><div class="kpi-lbl">Videos</div><div class="kpi-val">${t.vid_cnt.toLocaleString()} (${fmtBytes(t.vid_bytes)})</div></div>
      <div class="kpi"><div class="kpi-lbl">Total Media</div><div class="kpi-val">${fmtBytes(t.media_bytes)}</div></div>
      <div class="kpi"><div class="kpi-lbl">Date Span</div><div class="kpi-val" style="font-size:13px">${span}</div></div>
    </div>
    <div class="st-bar">
      <span>Group by:</span>
      <button class="btn ${statsBy==='year'?'on':''}" onclick="loadStats('year')">Year</button>
      <button class="btn ${statsBy==='quarter'?'on':''}" onclick="loadStats('quarter')">Quarter</button>
      <button class="btn ${statsBy==='month'?'on':''}" onclick="loadStats('month')">Month</button>
      <span style="margin-left:12px">Chart metric:</span>
      <button class="btn ${statsMetric==='media_bytes'?'on':''}" onclick="statsMetric='media_bytes';renderStats()">Media Size</button>
      <button class="btn ${statsMetric==='img_avg'?'on':''}" onclick="statsMetric='img_avg';renderStats()">Image Avg</button>
      <button class="btn ${statsMetric==='img_cnt'?'on':''}" onclick="statsMetric='img_cnt';renderStats()">Image Count</button>
      <button class="btn ${statsMetric==='img_bytes'?'on':''}" onclick="statsMetric='img_bytes';renderStats()">Image Size</button>
      <button class="btn ${statsMetric==='vid_cnt'?'on':''}" onclick="statsMetric='vid_cnt';renderStats()">Video Count</button>
      <button class="btn ${statsMetric==='vid_bytes'?'on':''}" onclick="statsMetric='vid_bytes';renderStats()">Video Size</button>
      <button class="btn ${statsMetric==='msg_cnt'?'on':''}" onclick="statsMetric='msg_cnt';renderStats()">Messages</button>
    </div>
    <div class="chart">${buckets.map(b=>{
      const w=Math.round((b[statsMetric]||0)/maxVal*100);
      return `<div class="c-row"><div class="c-lbl">${esc(b.period)}</div><div class="c-track"><div class="c-fill" style="width:${w}%"></div></div><div class="c-val">${fmtMetric(b,statsMetric)}</div></div>`;
    }).join('')}</div>
    <table class="st"><thead><tr><th>Period</th><th>Threads</th><th>Messages</th><th>Text Size</th><th>Images (Size, Avg)</th><th>Videos (Size)</th><th>Total Media</th><th>Cum. Media %</th></tr></thead><tbody>${rowsHtml}</tbody></table>
    <div style="color:#8b949e;margin-top:4px">Top 15 Largest Images</div>
    <table class="st"><thead><tr><th>Size</th><th>Date</th><th>Thread</th><th>Type</th><th></th></tr></thead><tbody>${topImgHtml}</tbody></table>
    <div style="color:#8b949e;margin-top:4px">Top 15 Largest Attachments (All)</div>
    <table class="st"><thead><tr><th>Size</th><th>Date</th><th>Thread</th><th>Type</th><th></th></tr></thead><tbody>${topHtml}</tbody></table>`;
}

window.jumpFromStats=async(tkEnc,id)=>{
  showTab('msgs');
  await selectThread(decodeURIComponent(tkEnc),'',null);
  await jumpToContext(id);
};

async function loadDiet(){
  dietView.innerHTML='<div style="color:#8b949e">Analyzing attachment & message distribution...</div>';
  dietData=await fetch('/api/diet_analysis').then(x=>x.json());
  renderDietShell();
}

function renderDietShell(){
  if(!dietData)return;
  const items=dietData.items,totalMedia=items.reduce((a,x)=>a+x[1],0);
  const totalText=dietData.days.reduce((a,x)=>a+x[2],0);
  const totalAll=totalMedia+totalText;
  const vidItems=items.filter(x=>x[2]==='vid'),vidBytes=vidItems.reduce((a,x)=>a+x[1],0);
  const imgItems=items.filter(x=>x[2]==='img'),imgBytes=imgItems.reduce((a,x)=>a+x[1],0);
  const othItems=items.filter(x=>x[2]==='oth'),othBytes=othItems.reduce((a,x)=>a+x[1],0);
  const bigImgs=imgItems.filter(x=>x[1]>512*1024),bigImgBytes=bigImgs.reduce((a,x)=>a+x[1],0);
  const smallImgs=imgItems.filter(x=>x[1]<=512*1024),smallImgBytes=smallImgs.reduce((a,x)=>a+x[1],0);
  const sorted=[...items].sort((a,b)=>b[1]-a[1]);
  const top20=sorted.slice(0,20).reduce((a,x)=>a+x[1],0);
  const pct=(part,whole)=>whole?(part/whole*100).toFixed(1)+'%':'0.0%';

  const rec=[
    `Archive composition (raw): ${fmtBytes(totalMedia)} media (${pct(totalMedia,totalAll)}) + ${fmtBytes(totalText)} text (${pct(totalText,totalAll)}). Note: XML export adds ~33% base64 overhead on media (~${fmtBytes(Math.round(totalMedia*1.33+totalText))} XML).`,
    `Videos: ${vidItems.length.toLocaleString()} files = ${fmtBytes(vidBytes)} (${pct(vidBytes,totalMedia)} of media). Videos are not resampled; use "Max attachment size" or "Drop attachments before" to trim them.`,
    `Images > 512KB: ${bigImgs.length.toLocaleString()} files = ${fmtBytes(bigImgBytes)} (${pct(bigImgBytes,totalMedia)} of media). Targeted by the "Image resample" slider (--img-max-px / --img-quality).`,
    `Images ≤ 512KB: ${smallImgs.length.toLocaleString()} files = ${fmtBytes(smallImgBytes)} (${pct(smallImgBytes,totalMedia)} of media). Kept untouched unless dropped by date.`,
  ];
  if(othItems.length)rec.push(`Other attachments: ${othItems.length.toLocaleString()} files = ${fmtBytes(othBytes)} (${pct(othBytes,totalMedia)} of media).`);
  if(totalMedia&&top20/totalMedia>0.25)rec.push(`Concentration: Top 20 largest attachments alone = ${fmtBytes(top20)} (${pct(top20,totalMedia)} of all media).`);

  const minDay=Math.floor(dietData.min_ts/86400000),maxDay=Math.ceil(dietData.max_ts/86400000);
  dietView.innerHTML=`
    <div class="sl-box">
      <div style="color:#fff;font-weight:bold">Strategy Diagnosis</div>
      ${rec.map(r=>`<div style="color:#d4d4d4">• ${esc(r)}</div>`).join('')}
    </div>
    <div class="sl-box">
      <div style="color:#fff;font-weight:bold">Tradeoff Sliders</div>
      <div class="sl-row"><label>Max attachment size (MB)</label><input id="sl-mb" type="range" min="1" max="101" value="101"><span class="sl-val" id="v-mb">No limit</span></div>
      <div class="sl-row"><label>Max video size (MB)</label><input id="sl-vmb" type="range" min="0" max="51" value="51"><span class="sl-val" id="v-vmb">No limit</span></div>
      <div class="sl-row"><label>Drop attachments before</label><input id="sl-mdate" type="range" min="${minDay}" max="${maxDay}" value="${minDay}"><span class="sl-val" id="v-mdate">Keep all</span></div>
      <div class="sl-row"><label>Drop messages before</label><input id="sl-msgdate" type="range" min="${minDay}" max="${maxDay}" value="${minDay}"><span class="sl-val" id="v-msgdate">Keep all</span></div>
      <div class="sl-row"><label>Max image dimension (px)</label><input id="sl-px" type="range" min="0" max="5" value="0"><span class="sl-val" id="v-px">No limit</span></div>
      <div class="sl-row"><label>Image JPEG quality</label><input id="sl-q" type="range" min="0" max="5" value="0"><span class="sl-val" id="v-q">Original (Off)</span></div>
      <div class="sl-row"><label>Resample images above (KB)</label><input id="sl-iminkb" type="range" min="0" max="1024" step="64" value="512"><span class="sl-val" id="v-iminkb">512 KB</span></div>
    </div>
    <div class="kpi-row" id="diet-kpis"></div>
    <div style="color:#8b949e">Generated <code>diet.py</code> command:</div>
    <div class="cmd-box" id="diet-cmd"></div>
    <div id="diet-delta"></div>
    <div id="diet-previews"></div>`;

  ['sl-mb','sl-vmb','sl-mdate','sl-msgdate','sl-px','sl-q','sl-iminkb'].forEach(id=>document.getElementById(id).oninput=updateDiet);
  updateDiet();
}

function updateDiet(){
  const mb=Number(document.getElementById('sl-mb').value);
  const vmb=Number(document.getElementById('sl-vmb').value);
  const mDay=Number(document.getElementById('sl-mdate').value);
  const msgDay=Number(document.getElementById('sl-msgdate').value);
  const pxIdx=Number(document.getElementById('sl-px').value);
  const qIdx=Number(document.getElementById('sl-q').value);
  const imgMinKb=Number(document.getElementById('sl-iminkb').value);
  const minDay=Number(document.getElementById('sl-mdate').min);

  const pxOpts=[null,2048,1600,1200,800,512],pxFactors=[1.0,0.65,0.5,0.35,0.22,0.12];
  const qOpts=[null,90,80,75,65,50],qFactors=[1.0,0.8,0.6,0.5,0.38,0.28];
  const maxPx=pxOpts[pxIdx],imgQ=qOpts[qIdx];
  const resFactor=(pxIdx===0&&qIdx===0)?1.0:Math.max(0.08,pxFactors[pxIdx]*qFactors[qIdx]);

  const maxBytes=mb>100?Infinity:mb*1024*1024;
  const maxVidBytes=vmb===0?-1:(vmb>50?Infinity:vmb*1024*1024);
  const minMediaTs=mDay<=minDay?0:mDay*86400000;
  const minMsgTs=msgDay<=minDay?0:msgDay*86400000;

  document.getElementById('v-mb').textContent=mb>100?'No limit':`${mb} MB`;
  document.getElementById('v-vmb').textContent=vmb===0?'Drop all':(vmb>50?'No limit':`${vmb} MB`);
  document.getElementById('v-mdate').textContent=mDay<=minDay?'Keep all':fmtDate(minMediaTs);
  document.getElementById('v-msgdate').textContent=msgDay<=minDay?'Keep all':fmtDate(minMsgTs);
  document.getElementById('v-px').textContent=maxPx?`${maxPx} px`:'No limit';
  document.getElementById('v-q').textContent=imgQ?`Q${imgQ}`:'Original (Off)';
  document.getElementById('v-iminkb').textContent=`${imgMinKb} KB`;

  let origM=0,keptM=0,keptMCnt=0;
  let oVidC=0,oVidB=0,kVidC=0,kVidB=0;
  let oImgBigC=0,oImgBigB=0,kImgBigC=0,kImgBigB=0;
  let oImgSmC=0,oImgSmB=0,kImgSmC=0,kImgSmB=0;
  let oOthC=0,oOthB=0,kOthC=0,kOthB=0;
  for(const [ts,sz,kind] of dietData.items){
    origM+=sz;
    const isBigImg=kind==='img'&&sz>imgMinKb*1024;
    if(kind==='vid'){oVidC++;oVidB+=sz;}
    else if(isBigImg){oImgBigC++;oImgBigB+=sz;}
    else if(kind==='img'){oImgSmC++;oImgSmB+=sz;}
    else{oOthC++;oOthB+=sz;}

    const okSize=sz<=maxBytes&&(kind!=='vid'||sz<=maxVidBytes);
    if(ts>=minMsgTs&&ts>=minMediaTs&&okSize){
      keptMCnt++;
      const newSz=isBigImg?Math.round(sz*resFactor):sz;
      keptM+=newSz;
      if(kind==='vid'){kVidC++;kVidB+=newSz;}
      else if(isBigImg){kImgBigC++;kImgBigB+=newSz;}
      else if(kind==='img'){kImgSmC++;kImgSmB+=newSz;}
      else{kOthC++;kOthB+=newSz;}
    }
  }
  let origT=0,keptT=0,origTCnt=0,keptTCnt=0;
  for(const [dts,cnt,b] of dietData.days){
    origT+=b;origTCnt+=cnt;
    if(dts>=minMsgTs){keptT+=b;keptTCnt+=cnt;}
  }
  const origAll=origM+origT,keptAll=keptM+keptT;
  const savedPct=origAll?((origAll-keptAll)/origAll*100).toFixed(1):'0.0';

  document.getElementById('diet-kpis').innerHTML=`
    <div class="kpi"><div class="kpi-lbl">Original Total</div><div class="kpi-val">${fmtBytes(origAll)}</div></div>
    <div class="kpi"><div class="kpi-lbl">Projected Total</div><div class="kpi-val">${fmtBytes(keptAll)}</div></div>
    <div class="kpi"><div class="kpi-lbl">Space Saved</div><div class="kpi-val" style="color:#3fb950">${savedPct}% (${fmtBytes(origAll-keptAll)})</div></div>
    <div class="kpi"><div class="kpi-lbl">Attachments Kept</div><div class="kpi-val">${keptMCnt.toLocaleString()} / ${dietData.items.length.toLocaleString()}</div></div>
    <div class="kpi"><div class="kpi-lbl">Messages Kept</div><div class="kpi-val">${keptTCnt.toLocaleString()} / ${origTCnt.toLocaleString()}</div></div>`;

  const args=['python3 diet.py'];
  if(minMsgTs)args.push(`--min-msg-date ${fmtDate(minMsgTs)}`);
  if(minMediaTs)args.push(`--min-media-date ${fmtDate(minMediaTs)}`);
  if(mb<=100)args.push(`--max-media-mb ${mb}`);
  if(vmb===0)args.push('--drop-videos');
  else if(vmb<=50)args.push(`--max-video-mb ${vmb}`);
  if(maxPx)args.push(`--img-max-px ${maxPx}`);
  if(imgQ)args.push(`--img-quality ${imgQ}`);
  if((maxPx||imgQ)&&imgMinKb!==512)args.push(`--img-min-kb ${imgMinKb}`);
  args.push('input.xml output.xml');
  document.getElementById('diet-cmd').textContent=args.join(' ');

  const dRow=(lbl,oc,ob,kc,kb)=>{
    const dc=kc-oc,db=kb-ob,dp=ob?((db/ob)*100).toFixed(1)+'%':'0.0%';
    return `<tr><td>${lbl}</td><td>${oc.toLocaleString()} (${fmtBytes(ob)})</td>
      <td>${kc.toLocaleString()} (${fmtBytes(kb)})</td>
      <td style="color:${db<0?'#3fb950':'#8b949e'}">${dc.toLocaleString()} (${db<0?'-':''}${fmtBytes(Math.abs(db))}, ${dp})</td></tr>`;
  };
  const oXml=Math.round(origM*1.33+origT),kXml=Math.round(keptM*1.33+keptT);
  document.getElementById('diet-delta').innerHTML=`
    <div style="color:#8b949e;margin-bottom:4px">Herd-Analysis Delta</div>
    <table class="st"><thead><tr><th>Category</th><th>Before</th><th>After</th><th>Delta</th></tr></thead><tbody>
      ${dRow('Videos',oVidC,oVidB,kVidC,kVidB)}
      ${dRow(`Images &gt; ${imgMinKb}KB`,oImgBigC,oImgBigB,kImgBigC,kImgBigB)}
      ${dRow(`Images &le; ${imgMinKb}KB`,oImgSmC,oImgSmB,kImgSmC,kImgSmB)}
      ${dRow('Other Media',oOthC,oOthB,kOthC,kOthB)}
      ${dRow('Messages (Text)',origTCnt,origT,keptTCnt,keptT)}
      ${dRow('Est. XML Export',origTCnt+dietData.items.length,oXml,keptTCnt+keptMCnt,kXml)}
    </tbody></table>`;

  const samples=(dietData.recent_imgs||[]).filter(([ts,sz])=>ts>=minMsgTs&&ts>=minMediaTs&&sz<=maxBytes&&sz>imgMinKb*1024).slice(0,4);
  const prevEl=document.getElementById('diet-previews');
  if(!samples.length||(!maxPx&&!imgQ)){
    prevEl.innerHTML=`<div style="color:#8b949e">${(!maxPx&&!imgQ)?'Set "Max image dimension" or "Image JPEG quality" to preview Before/After examples.':'No images match the current threshold.'}</div>`;
    return;
  }
  const effQ=imgQ||80,effPx=maxPx||'';
  prevEl.innerHTML=`<div style="color:#8b949e;margin-bottom:6px">4 Recent Resample Examples (Before / After)</div>
    <div class="ba-grid">${samples.map(([ts,sz,fn],i)=>{
      const origUrl=(fn.endsWith('.bin')||fn.endsWith('.heic'))?`/api/resample_preview?fn=${encodeURIComponent(fn)}&orig=1`:'/media/'+encodeURI(fn);
      const resUrl=`/api/resample_preview?fn=${encodeURIComponent(fn)}&q=${effQ}&max_px=${effPx}`;
      return `<div class="ba-card">
        <div style="font-size:11px;color:#d4d4d4">${fmtDate(ts)} · ${esc(fn)}</div>
        <div class="ba-pair">
          <div class="ba-side">
            <div>Before: <b>${fmtBytes(sz)}</b> · <a href="${origUrl}" target="_blank">Open ↗</a></div>
            <img src="${origUrl}" loading="lazy" onclick="window.open('${origUrl}','_blank')">
          </div>
          <div class="ba-side">
            <div>After: <b id="ba-sz-${i}">...</b> · <a href="${resUrl}" target="_blank">Open ↗</a></div>
            <img src="${resUrl}" loading="lazy" onclick="window.open('${resUrl}','_blank')">
          </div>
        </div>
      </div>`;
    }).join('')}</div>`;
  samples.forEach(([ts,sz,fn],i)=>{
    const resUrl=`/api/resample_preview?fn=${encodeURIComponent(fn)}&q=${effQ}&max_px=${effPx}`;
    fetch(resUrl,{method:'HEAD'}).then(r=>{
      const nb=Number(r.headers.get('Content-Length')||0);
      const el=document.getElementById('ba-sz-'+i);
      if(el&&nb)el.textContent=`${fmtBytes(nb)} (-${((sz-nb)/sz*100).toFixed(0)}%)`;
    }).catch(()=>{});
  });
}

loadThreads();};
sortDirBtn.onclick=()=>{S.dir=S.dir==='desc'?'asc':'desc';sortDirBtn.textContent=S.dir==='desc'?'↓':'↑';const tabMsgs=document.getElementById('tab-msgs'),tabStats=document.getElementById('tab-stats'),tabDiet=document.getElementById('tab-diet');
const msgView=document.getElementById('msg-view'),statsView=document.getElementById('stats-view'),dietView=document.getElementById('diet-view');
let statsBy='year',statsMetric='media_bytes',statsData=null,dietData=null;

function showTab(which){
  tabMsgs.classList.toggle('act',which==='msgs');
  tabStats.classList.toggle('act',which==='stats');
  tabDiet.classList.toggle('act',which==='diet');
  msgView.style.display=which==='msgs'?'flex':'none';
  statsView.style.display=which==='stats'?'flex':'none';
  dietView.style.display=which==='diet'?'flex':'none';
  if(which==='stats'&&!statsData)loadStats();
  if(which==='diet'&&!dietData)loadDiet();
}
tabMsgs.onclick=()=>showTab('msgs');
tabStats.onclick=()=>showTab('stats');
tabDiet.onclick=()=>showTab('diet');

async function loadStats(by=statsBy){
  statsBy=by;
  statsView.innerHTML='<div style="color:#8b949e">Computing archive statistics...</div>';
  statsData=await fetch('/api/stats?by='+encodeURIComponent(statsBy)).then(x=>x.json());
  renderStats();
}

function renderStats(){
  if(!statsData)return;
  const t=statsData.totals,buckets=statsData.buckets;
  const maxVal=Math.max(1,...buckets.map(b=>b[statsMetric]||0));
  const fmtMetric=(b,m)=>(m.endsWith('bytes')||m.endsWith('avg'))?fmtBytes(b[m]):(b[m]||0).toLocaleString();
  const span=t.min_ts&&t.max_ts?`${fmtDate(t.min_ts)} - ${fmtDate(t.max_ts)}`:'-';

  let cumMedia=0;
  const rowsHtml=buckets.map(b=>{
    cumMedia+=b.media_bytes;
    const pct=t.media_bytes?(cumMedia/t.media_bytes*100).toFixed(1)+'%':'0%';
    return `<tr><td>${esc(b.period)}</td><td>${b.thread_cnt.toLocaleString()}</td><td>${b.msg_cnt.toLocaleString()}</td>
      <td>${fmtBytes(b.msg_bytes)}</td><td>${b.img_cnt.toLocaleString()} (${fmtBytes(b.img_bytes)}, avg ${fmtBytes(b.img_avg)})</td>
      <td>${b.vid_cnt.toLocaleString()} (${fmtBytes(b.vid_bytes)})</td><td>${fmtBytes(b.media_bytes)}</td><td>${pct}</td></tr>`;
  }).join('');

  const mkTopRows=list=>list.map(m=>`<tr>
    <td>${fmtBytes(m.bytes)}</td><td>${fmtDate(m.ts)}</td>
    <td>${esc(m.contact&&m.contact!=='(Unknown)'?m.contact:m.thread_key)}</td>
    <td>${esc(m.ct)}</td>
    <td><button class="btn" onclick="jumpFromStats('${encodeURIComponent(m.thread_key)}',${m.id})">Jump</button></td>
  </tr>`).join('');
  const topHtml=mkTopRows(statsData.top_media);
  const topImgHtml=mkTopRows(statsData.top_images||[]);

  statsView.innerHTML=`
    <div class="kpi-row">
      <div class="kpi"><div class="kpi-lbl">Messages</div><div class="kpi-val">${t.msg_cnt.toLocaleString()}</div></div>
      <div class="kpi"><div class="kpi-lbl">Threads</div><div class="kpi-val">${t.thread_cnt.toLocaleString()}</div></div>
      <div class="kpi"><div class="kpi-lbl">Text Size</div><div class="kpi-val">${fmtBytes(t.msg_bytes)}</div></div>
      <div class="kpi"><div class="kpi-lbl">Images</div><div class="kpi-val">${t.img_cnt.toLocaleString()} (${fmtBytes(t.img_bytes)})</div></div>
      <div class="kpi"><div class="kpi-lbl">Videos</div><div class="kpi-val">${t.vid_cnt.toLocaleString()} (${fmtBytes(t.vid_bytes)})</div></div>
      <div class="kpi"><div class="kpi-lbl">Total Media</div><div class="kpi-val">${fmtBytes(t.media_bytes)}</div></div>
      <div class="kpi"><div class="kpi-lbl">Date Span</div><div class="kpi-val" style="font-size:13px">${span}</div></div>
    </div>
    <div class="st-bar">
      <span>Group by:</span>
      <button class="btn ${statsBy==='year'?'on':''}" onclick="loadStats('year')">Year</button>
      <button class="btn ${statsBy==='quarter'?'on':''}" onclick="loadStats('quarter')">Quarter</button>
      <button class="btn ${statsBy==='month'?'on':''}" onclick="loadStats('month')">Month</button>
      <span style="margin-left:12px">Chart metric:</span>
      <button class="btn ${statsMetric==='media_bytes'?'on':''}" onclick="statsMetric='media_bytes';renderStats()">Media Size</button>
      <button class="btn ${statsMetric==='img_avg'?'on':''}" onclick="statsMetric='img_avg';renderStats()">Image Avg</button>
      <button class="btn ${statsMetric==='img_cnt'?'on':''}" onclick="statsMetric='img_cnt';renderStats()">Image Count</button>
      <button class="btn ${statsMetric==='img_bytes'?'on':''}" onclick="statsMetric='img_bytes';renderStats()">Image Size</button>
      <button class="btn ${statsMetric==='vid_cnt'?'on':''}" onclick="statsMetric='vid_cnt';renderStats()">Video Count</button>
      <button class="btn ${statsMetric==='vid_bytes'?'on':''}" onclick="statsMetric='vid_bytes';renderStats()">Video Size</button>
      <button class="btn ${statsMetric==='msg_cnt'?'on':''}" onclick="statsMetric='msg_cnt';renderStats()">Messages</button>
    </div>
    <div class="chart">${buckets.map(b=>{
      const w=Math.round((b[statsMetric]||0)/maxVal*100);
      return `<div class="c-row"><div class="c-lbl">${esc(b.period)}</div><div class="c-track"><div class="c-fill" style="width:${w}%"></div></div><div class="c-val">${fmtMetric(b,statsMetric)}</div></div>`;
    }).join('')}</div>
    <table class="st"><thead><tr><th>Period</th><th>Threads</th><th>Messages</th><th>Text Size</th><th>Images (Size, Avg)</th><th>Videos (Size)</th><th>Total Media</th><th>Cum. Media %</th></tr></thead><tbody>${rowsHtml}</tbody></table>
    <div style="color:#8b949e;margin-top:4px">Top 15 Largest Images</div>
    <table class="st"><thead><tr><th>Size</th><th>Date</th><th>Thread</th><th>Type</th><th></th></tr></thead><tbody>${topImgHtml}</tbody></table>
    <div style="color:#8b949e;margin-top:4px">Top 15 Largest Attachments (All)</div>
    <table class="st"><thead><tr><th>Size</th><th>Date</th><th>Thread</th><th>Type</th><th></th></tr></thead><tbody>${topHtml}</tbody></table>`;
}

window.jumpFromStats=async(tkEnc,id)=>{
  showTab('msgs');
  await selectThread(decodeURIComponent(tkEnc),'',null);
  await jumpToContext(id);
};

async function loadDiet(){
  dietView.innerHTML='<div style="color:#8b949e">Analyzing attachment & message distribution...</div>';
  dietData=await fetch('/api/diet_analysis').then(x=>x.json());
  renderDietShell();
}

function renderDietShell(){
  if(!dietData)return;
  const items=dietData.items,totalMedia=items.reduce((a,x)=>a+x[1],0);
  const totalText=dietData.days.reduce((a,x)=>a+x[2],0);
  const totalAll=totalMedia+totalText;
  const vidItems=items.filter(x=>x[2]==='vid'),vidBytes=vidItems.reduce((a,x)=>a+x[1],0);
  const imgItems=items.filter(x=>x[2]==='img'),imgBytes=imgItems.reduce((a,x)=>a+x[1],0);
  const othItems=items.filter(x=>x[2]==='oth'),othBytes=othItems.reduce((a,x)=>a+x[1],0);
  const bigImgs=imgItems.filter(x=>x[1]>512*1024),bigImgBytes=bigImgs.reduce((a,x)=>a+x[1],0);
  const smallImgs=imgItems.filter(x=>x[1]<=512*1024),smallImgBytes=smallImgs.reduce((a,x)=>a+x[1],0);
  const sorted=[...items].sort((a,b)=>b[1]-a[1]);
  const top20=sorted.slice(0,20).reduce((a,x)=>a+x[1],0);
  const pct=(part,whole)=>whole?(part/whole*100).toFixed(1)+'%':'0.0%';

  const rec=[
    `Archive composition (raw): ${fmtBytes(totalMedia)} media (${pct(totalMedia,totalAll)}) + ${fmtBytes(totalText)} text (${pct(totalText,totalAll)}). Note: XML export adds ~33% base64 overhead on media (~${fmtBytes(Math.round(totalMedia*1.33+totalText))} XML).`,
    `Videos: ${vidItems.length.toLocaleString()} files = ${fmtBytes(vidBytes)} (${pct(vidBytes,totalMedia)} of media). Videos are not resampled; use "Max attachment size" or "Drop attachments before" to trim them.`,
    `Images > 512KB: ${bigImgs.length.toLocaleString()} files = ${fmtBytes(bigImgBytes)} (${pct(bigImgBytes,totalMedia)} of media). Targeted by the "Image resample" slider (--img-max-px / --img-quality).`,
    `Images ≤ 512KB: ${smallImgs.length.toLocaleString()} files = ${fmtBytes(smallImgBytes)} (${pct(smallImgBytes,totalMedia)} of media). Kept untouched unless dropped by date.`,
  ];
  if(othItems.length)rec.push(`Other attachments: ${othItems.length.toLocaleString()} files = ${fmtBytes(othBytes)} (${pct(othBytes,totalMedia)} of media).`);
  if(totalMedia&&top20/totalMedia>0.25)rec.push(`Concentration: Top 20 largest attachments alone = ${fmtBytes(top20)} (${pct(top20,totalMedia)} of all media).`);

  const minDay=Math.floor(dietData.min_ts/86400000),maxDay=Math.ceil(dietData.max_ts/86400000);
  dietView.innerHTML=`
    <div class="sl-box">
      <div style="color:#fff;font-weight:bold">Strategy Diagnosis</div>
      ${rec.map(r=>`<div style="color:#d4d4d4">• ${esc(r)}</div>`).join('')}
    </div>
    <div class="sl-box">
      <div style="color:#fff;font-weight:bold">Tradeoff Sliders</div>
      <div class="sl-row"><label>Max attachment size (MB)</label><input id="sl-mb" type="range" min="1" max="101" value="101"><span class="sl-val" id="v-mb">No limit</span></div>
      <div class="sl-row"><label>Max video size (MB)</label><input id="sl-vmb" type="range" min="0" max="51" value="51"><span class="sl-val" id="v-vmb">No limit</span></div>
      <div class="sl-row"><label>Drop attachments before</label><input id="sl-mdate" type="range" min="${minDay}" max="${maxDay}" value="${minDay}"><span class="sl-val" id="v-mdate">Keep all</span></div>
      <div class="sl-row"><label>Drop messages before</label><input id="sl-msgdate" type="range" min="${minDay}" max="${maxDay}" value="${minDay}"><span class="sl-val" id="v-msgdate">Keep all</span></div>
      <div class="sl-row"><label>Max image dimension (px)</label><input id="sl-px" type="range" min="0" max="5" value="0"><span class="sl-val" id="v-px">No limit</span></div>
      <div class="sl-row"><label>Image JPEG quality</label><input id="sl-q" type="range" min="0" max="5" value="0"><span class="sl-val" id="v-q">Original (Off)</span></div>
      <div class="sl-row"><label>Resample images above (KB)</label><input id="sl-iminkb" type="range" min="0" max="1024" step="64" value="512"><span class="sl-val" id="v-iminkb">512 KB</span></div>
    </div>
    <div class="kpi-row" id="diet-kpis"></div>
    <div style="color:#8b949e">Generated <code>diet.py</code> command:</div>
    <div class="cmd-box" id="diet-cmd"></div>
    <div id="diet-delta"></div>
    <div id="diet-previews"></div>`;

  ['sl-mb','sl-vmb','sl-mdate','sl-msgdate','sl-px','sl-q','sl-iminkb'].forEach(id=>document.getElementById(id).oninput=updateDiet);
  updateDiet();
}

function updateDiet(){
  const mb=Number(document.getElementById('sl-mb').value);
  const vmb=Number(document.getElementById('sl-vmb').value);
  const mDay=Number(document.getElementById('sl-mdate').value);
  const msgDay=Number(document.getElementById('sl-msgdate').value);
  const pxIdx=Number(document.getElementById('sl-px').value);
  const qIdx=Number(document.getElementById('sl-q').value);
  const imgMinKb=Number(document.getElementById('sl-iminkb').value);
  const minDay=Number(document.getElementById('sl-mdate').min);

  const pxOpts=[null,2048,1600,1200,800,512],pxFactors=[1.0,0.65,0.5,0.35,0.22,0.12];
  const qOpts=[null,90,80,75,65,50],qFactors=[1.0,0.8,0.6,0.5,0.38,0.28];
  const maxPx=pxOpts[pxIdx],imgQ=qOpts[qIdx];
  const resFactor=(pxIdx===0&&qIdx===0)?1.0:Math.max(0.08,pxFactors[pxIdx]*qFactors[qIdx]);

  const maxBytes=mb>100?Infinity:mb*1024*1024;
  const maxVidBytes=vmb===0?-1:(vmb>50?Infinity:vmb*1024*1024);
  const minMediaTs=mDay<=minDay?0:mDay*86400000;
  const minMsgTs=msgDay<=minDay?0:msgDay*86400000;

  document.getElementById('v-mb').textContent=mb>100?'No limit':`${mb} MB`;
  document.getElementById('v-vmb').textContent=vmb===0?'Drop all':(vmb>50?'No limit':`${vmb} MB`);
  document.getElementById('v-mdate').textContent=mDay<=minDay?'Keep all':fmtDate(minMediaTs);
  document.getElementById('v-msgdate').textContent=msgDay<=minDay?'Keep all':fmtDate(minMsgTs);
  document.getElementById('v-px').textContent=maxPx?`${maxPx} px`:'No limit';
  document.getElementById('v-q').textContent=imgQ?`Q${imgQ}`:'Original (Off)';
  document.getElementById('v-iminkb').textContent=`${imgMinKb} KB`;

  let origM=0,keptM=0,keptMCnt=0;
  let oVidC=0,oVidB=0,kVidC=0,kVidB=0;
  let oImgBigC=0,oImgBigB=0,kImgBigC=0,kImgBigB=0;
  let oImgSmC=0,oImgSmB=0,kImgSmC=0,kImgSmB=0;
  let oOthC=0,oOthB=0,kOthC=0,kOthB=0;
  for(const [ts,sz,kind] of dietData.items){
    origM+=sz;
    const isBigImg=kind==='img'&&sz>imgMinKb*1024;
    if(kind==='vid'){oVidC++;oVidB+=sz;}
    else if(isBigImg){oImgBigC++;oImgBigB+=sz;}
    else if(kind==='img'){oImgSmC++;oImgSmB+=sz;}
    else{oOthC++;oOthB+=sz;}

    const okSize=sz<=maxBytes&&(kind!=='vid'||sz<=maxVidBytes);
    if(ts>=minMsgTs&&ts>=minMediaTs&&okSize){
      keptMCnt++;
      const newSz=isBigImg?Math.round(sz*resFactor):sz;
      keptM+=newSz;
      if(kind==='vid'){kVidC++;kVidB+=newSz;}
      else if(isBigImg){kImgBigC++;kImgBigB+=newSz;}
      else if(kind==='img'){kImgSmC++;kImgSmB+=newSz;}
      else{kOthC++;kOthB+=newSz;}
    }
  }
  let origT=0,keptT=0,origTCnt=0,keptTCnt=0;
  for(const [dts,cnt,b] of dietData.days){
    origT+=b;origTCnt+=cnt;
    if(dts>=minMsgTs){keptT+=b;keptTCnt+=cnt;}
  }
  const origAll=origM+origT,keptAll=keptM+keptT;
  const savedPct=origAll?((origAll-keptAll)/origAll*100).toFixed(1):'0.0';

  document.getElementById('diet-kpis').innerHTML=`
    <div class="kpi"><div class="kpi-lbl">Original Total</div><div class="kpi-val">${fmtBytes(origAll)}</div></div>
    <div class="kpi"><div class="kpi-lbl">Projected Total</div><div class="kpi-val">${fmtBytes(keptAll)}</div></div>
    <div class="kpi"><div class="kpi-lbl">Space Saved</div><div class="kpi-val" style="color:#3fb950">${savedPct}% (${fmtBytes(origAll-keptAll)})</div></div>
    <div class="kpi"><div class="kpi-lbl">Attachments Kept</div><div class="kpi-val">${keptMCnt.toLocaleString()} / ${dietData.items.length.toLocaleString()}</div></div>
    <div class="kpi"><div class="kpi-lbl">Messages Kept</div><div class="kpi-val">${keptTCnt.toLocaleString()} / ${origTCnt.toLocaleString()}</div></div>`;

  const args=['python3 diet.py'];
  if(minMsgTs)args.push(`--min-msg-date ${fmtDate(minMsgTs)}`);
  if(minMediaTs)args.push(`--min-media-date ${fmtDate(minMediaTs)}`);
  if(mb<=100)args.push(`--max-media-mb ${mb}`);
  if(vmb===0)args.push('--drop-videos');
  else if(vmb<=50)args.push(`--max-video-mb ${vmb}`);
  if(maxPx)args.push(`--img-max-px ${maxPx}`);
  if(imgQ)args.push(`--img-quality ${imgQ}`);
  if((maxPx||imgQ)&&imgMinKb!==512)args.push(`--img-min-kb ${imgMinKb}`);
  args.push('input.xml output.xml');
  document.getElementById('diet-cmd').textContent=args.join(' ');

  const dRow=(lbl,oc,ob,kc,kb)=>{
    const dc=kc-oc,db=kb-ob,dp=ob?((db/ob)*100).toFixed(1)+'%':'0.0%';
    return `<tr><td>${lbl}</td><td>${oc.toLocaleString()} (${fmtBytes(ob)})</td>
      <td>${kc.toLocaleString()} (${fmtBytes(kb)})</td>
      <td style="color:${db<0?'#3fb950':'#8b949e'}">${dc.toLocaleString()} (${db<0?'-':''}${fmtBytes(Math.abs(db))}, ${dp})</td></tr>`;
  };
  const oXml=Math.round(origM*1.33+origT),kXml=Math.round(keptM*1.33+keptT);
  document.getElementById('diet-delta').innerHTML=`
    <div style="color:#8b949e;margin-bottom:4px">Herd-Analysis Delta</div>
    <table class="st"><thead><tr><th>Category</th><th>Before</th><th>After</th><th>Delta</th></tr></thead><tbody>
      ${dRow('Videos',oVidC,oVidB,kVidC,kVidB)}
      ${dRow(`Images &gt; ${imgMinKb}KB`,oImgBigC,oImgBigB,kImgBigC,kImgBigB)}
      ${dRow(`Images &le; ${imgMinKb}KB`,oImgSmC,oImgSmB,kImgSmC,kImgSmB)}
      ${dRow('Other Media',oOthC,oOthB,kOthC,kOthB)}
      ${dRow('Messages (Text)',origTCnt,origT,keptTCnt,keptT)}
      ${dRow('Est. XML Export',origTCnt+dietData.items.length,oXml,keptTCnt+keptMCnt,kXml)}
    </tbody></table>`;

  const samples=(dietData.recent_imgs||[]).filter(([ts,sz])=>ts>=minMsgTs&&ts>=minMediaTs&&sz<=maxBytes&&sz>imgMinKb*1024).slice(0,4);
  const prevEl=document.getElementById('diet-previews');
  if(!samples.length||(!maxPx&&!imgQ)){
    prevEl.innerHTML=`<div style="color:#8b949e">${(!maxPx&&!imgQ)?'Set "Max image dimension" or "Image JPEG quality" to preview Before/After examples.':'No images match the current threshold.'}</div>`;
    return;
  }
  const effQ=imgQ||80,effPx=maxPx||'';
  prevEl.innerHTML=`<div style="color:#8b949e;margin-bottom:6px">4 Recent Resample Examples (Before / After)</div>
    <div class="ba-grid">${samples.map(([ts,sz,fn],i)=>{
      const origUrl=(fn.endsWith('.bin')||fn.endsWith('.heic'))?`/api/resample_preview?fn=${encodeURIComponent(fn)}&orig=1`:'/media/'+encodeURI(fn);
      const resUrl=`/api/resample_preview?fn=${encodeURIComponent(fn)}&q=${effQ}&max_px=${effPx}`;
      return `<div class="ba-card">
        <div style="font-size:11px;color:#d4d4d4">${fmtDate(ts)} · ${esc(fn)}</div>
        <div class="ba-pair">
          <div class="ba-side">
            <div>Before: <b>${fmtBytes(sz)}</b> · <a href="${origUrl}" target="_blank">Open ↗</a></div>
            <img src="${origUrl}" loading="lazy" onclick="window.open('${origUrl}','_blank')">
          </div>
          <div class="ba-side">
            <div>After: <b id="ba-sz-${i}">...</b> · <a href="${resUrl}" target="_blank">Open ↗</a></div>
            <img src="${resUrl}" loading="lazy" onclick="window.open('${resUrl}','_blank')">
          </div>
        </div>
      </div>`;
    }).join('')}</div>`;
  samples.forEach(([ts,sz,fn],i)=>{
    const resUrl=`/api/resample_preview?fn=${encodeURIComponent(fn)}&q=${effQ}&max_px=${effPx}`;
    fetch(resUrl,{method:'HEAD'}).then(r=>{
      const nb=Number(r.headers.get('Content-Length')||0);
      const el=document.getElementById('ba-sz-'+i);
      if(el&&nb)el.textContent=`${fmtBytes(nb)} (-${((sz-nb)/sz*100).toFixed(0)}%)`;
    }).catch(()=>{});
  });
}

loadThreads();};

document.addEventListener('keydown',e=>{
  if(e.key==='Escape'){
    if(lbEl.classList.contains('open'))lbEl.classList.remove('open');
  }else if(e.key==='/'&&document.activeElement!==qEl&&document.activeElement!==findEl){
    e.preventDefault();qEl.focus();qEl.select();
  }else if((e.ctrlKey||e.metaKey)&&e.key.toLowerCase()==='f'&&S.thread){
    e.preventDefault();findEl.focus();findEl.select();
  }
});

const tabMsgs=document.getElementById('tab-msgs'),tabStats=document.getElementById('tab-stats'),tabDiet=document.getElementById('tab-diet');
const msgView=document.getElementById('msg-view'),statsView=document.getElementById('stats-view'),dietView=document.getElementById('diet-view');
let statsBy='year',statsMetric='media_bytes',statsData=null,dietData=null;

function showTab(which){
  tabMsgs.classList.toggle('act',which==='msgs');
  tabStats.classList.toggle('act',which==='stats');
  tabDiet.classList.toggle('act',which==='diet');
  msgView.style.display=which==='msgs'?'flex':'none';
  statsView.style.display=which==='stats'?'flex':'none';
  dietView.style.display=which==='diet'?'flex':'none';
  if(which==='stats'&&!statsData)loadStats();
  if(which==='diet'&&!dietData)loadDiet();
}
tabMsgs.onclick=()=>showTab('msgs');
tabStats.onclick=()=>showTab('stats');
tabDiet.onclick=()=>showTab('diet');

async function loadStats(by=statsBy){
  statsBy=by;
  statsView.innerHTML='<div style="color:#8b949e">Computing archive statistics...</div>';
  statsData=await fetch('/api/stats?by='+encodeURIComponent(statsBy)).then(x=>x.json());
  renderStats();
}

function renderStats(){
  if(!statsData)return;
  const t=statsData.totals,buckets=statsData.buckets;
  const maxVal=Math.max(1,...buckets.map(b=>b[statsMetric]||0));
  const fmtMetric=(b,m)=>(m.endsWith('bytes')||m.endsWith('avg'))?fmtBytes(b[m]):(b[m]||0).toLocaleString();
  const span=t.min_ts&&t.max_ts?`${fmtDate(t.min_ts)} - ${fmtDate(t.max_ts)}`:'-';

  let cumMedia=0;
  const rowsHtml=buckets.map(b=>{
    cumMedia+=b.media_bytes;
    const pct=t.media_bytes?(cumMedia/t.media_bytes*100).toFixed(1)+'%':'0%';
    return `<tr><td>${esc(b.period)}</td><td>${b.thread_cnt.toLocaleString()}</td><td>${b.msg_cnt.toLocaleString()}</td>
      <td>${fmtBytes(b.msg_bytes)}</td><td>${b.img_cnt.toLocaleString()} (${fmtBytes(b.img_bytes)}, avg ${fmtBytes(b.img_avg)})</td>
      <td>${b.vid_cnt.toLocaleString()} (${fmtBytes(b.vid_bytes)})</td><td>${fmtBytes(b.media_bytes)}</td><td>${pct}</td></tr>`;
  }).join('');

  const mkTopRows=list=>list.map(m=>`<tr>
    <td>${fmtBytes(m.bytes)}</td><td>${fmtDate(m.ts)}</td>
    <td>${esc(m.contact&&m.contact!=='(Unknown)'?m.contact:m.thread_key)}</td>
    <td>${esc(m.ct)}</td>
    <td><button class="btn" onclick="jumpFromStats('${encodeURIComponent(m.thread_key)}',${m.id})">Jump</button></td>
  </tr>`).join('');
  const topHtml=mkTopRows(statsData.top_media);
  const topImgHtml=mkTopRows(statsData.top_images||[]);

  statsView.innerHTML=`
    <div class="kpi-row">
      <div class="kpi"><div class="kpi-lbl">Messages</div><div class="kpi-val">${t.msg_cnt.toLocaleString()}</div></div>
      <div class="kpi"><div class="kpi-lbl">Threads</div><div class="kpi-val">${t.thread_cnt.toLocaleString()}</div></div>
      <div class="kpi"><div class="kpi-lbl">Text Size</div><div class="kpi-val">${fmtBytes(t.msg_bytes)}</div></div>
      <div class="kpi"><div class="kpi-lbl">Images</div><div class="kpi-val">${t.img_cnt.toLocaleString()} (${fmtBytes(t.img_bytes)})</div></div>
      <div class="kpi"><div class="kpi-lbl">Videos</div><div class="kpi-val">${t.vid_cnt.toLocaleString()} (${fmtBytes(t.vid_bytes)})</div></div>
      <div class="kpi"><div class="kpi-lbl">Total Media</div><div class="kpi-val">${fmtBytes(t.media_bytes)}</div></div>
      <div class="kpi"><div class="kpi-lbl">Date Span</div><div class="kpi-val" style="font-size:13px">${span}</div></div>
    </div>
    <div class="st-bar">
      <span>Group by:</span>
      <button class="btn ${statsBy==='year'?'on':''}" onclick="loadStats('year')">Year</button>
      <button class="btn ${statsBy==='quarter'?'on':''}" onclick="loadStats('quarter')">Quarter</button>
      <button class="btn ${statsBy==='month'?'on':''}" onclick="loadStats('month')">Month</button>
      <span style="margin-left:12px">Chart metric:</span>
      <button class="btn ${statsMetric==='media_bytes'?'on':''}" onclick="statsMetric='media_bytes';renderStats()">Media Size</button>
      <button class="btn ${statsMetric==='img_avg'?'on':''}" onclick="statsMetric='img_avg';renderStats()">Image Avg</button>
      <button class="btn ${statsMetric==='img_cnt'?'on':''}" onclick="statsMetric='img_cnt';renderStats()">Image Count</button>
      <button class="btn ${statsMetric==='img_bytes'?'on':''}" onclick="statsMetric='img_bytes';renderStats()">Image Size</button>
      <button class="btn ${statsMetric==='vid_cnt'?'on':''}" onclick="statsMetric='vid_cnt';renderStats()">Video Count</button>
      <button class="btn ${statsMetric==='vid_bytes'?'on':''}" onclick="statsMetric='vid_bytes';renderStats()">Video Size</button>
      <button class="btn ${statsMetric==='msg_cnt'?'on':''}" onclick="statsMetric='msg_cnt';renderStats()">Messages</button>
    </div>
    <div class="chart">${buckets.map(b=>{
      const w=Math.round((b[statsMetric]||0)/maxVal*100);
      return `<div class="c-row"><div class="c-lbl">${esc(b.period)}</div><div class="c-track"><div class="c-fill" style="width:${w}%"></div></div><div class="c-val">${fmtMetric(b,statsMetric)}</div></div>`;
    }).join('')}</div>
    <table class="st"><thead><tr><th>Period</th><th>Threads</th><th>Messages</th><th>Text Size</th><th>Images (Size, Avg)</th><th>Videos (Size)</th><th>Total Media</th><th>Cum. Media %</th></tr></thead><tbody>${rowsHtml}</tbody></table>
    <div style="color:#8b949e;margin-top:4px">Top 15 Largest Images</div>
    <table class="st"><thead><tr><th>Size</th><th>Date</th><th>Thread</th><th>Type</th><th></th></tr></thead><tbody>${topImgHtml}</tbody></table>
    <div style="color:#8b949e;margin-top:4px">Top 15 Largest Attachments (All)</div>
    <table class="st"><thead><tr><th>Size</th><th>Date</th><th>Thread</th><th>Type</th><th></th></tr></thead><tbody>${topHtml}</tbody></table>`;
}

window.jumpFromStats=async(tkEnc,id)=>{
  showTab('msgs');
  await selectThread(decodeURIComponent(tkEnc),'',null);
  await jumpToContext(id);
};

async function loadDiet(){
  dietView.innerHTML='<div style="color:#8b949e">Analyzing attachment & message distribution...</div>';
  dietData=await fetch('/api/diet_analysis').then(x=>x.json());
  renderDietShell();
}

function renderDietShell(){
  if(!dietData)return;
  const items=dietData.items,totalMedia=items.reduce((a,x)=>a+x[1],0);
  const totalText=dietData.days.reduce((a,x)=>a+x[2],0);
  const totalAll=totalMedia+totalText;
  const vidItems=items.filter(x=>x[2]==='vid'),vidBytes=vidItems.reduce((a,x)=>a+x[1],0);
  const imgItems=items.filter(x=>x[2]==='img'),imgBytes=imgItems.reduce((a,x)=>a+x[1],0);
  const othItems=items.filter(x=>x[2]==='oth'),othBytes=othItems.reduce((a,x)=>a+x[1],0);
  const bigImgs=imgItems.filter(x=>x[1]>512*1024),bigImgBytes=bigImgs.reduce((a,x)=>a+x[1],0);
  const smallImgs=imgItems.filter(x=>x[1]<=512*1024),smallImgBytes=smallImgs.reduce((a,x)=>a+x[1],0);
  const sorted=[...items].sort((a,b)=>b[1]-a[1]);
  const top20=sorted.slice(0,20).reduce((a,x)=>a+x[1],0);
  const pct=(part,whole)=>whole?(part/whole*100).toFixed(1)+'%':'0.0%';

  const rec=[
    `Archive composition (raw): ${fmtBytes(totalMedia)} media (${pct(totalMedia,totalAll)}) + ${fmtBytes(totalText)} text (${pct(totalText,totalAll)}). Note: XML export adds ~33% base64 overhead on media (~${fmtBytes(Math.round(totalMedia*1.33+totalText))} XML).`,
    `Videos: ${vidItems.length.toLocaleString()} files = ${fmtBytes(vidBytes)} (${pct(vidBytes,totalMedia)} of media). Videos are not resampled; use "Max attachment size" or "Drop attachments before" to trim them.`,
    `Images > 512KB: ${bigImgs.length.toLocaleString()} files = ${fmtBytes(bigImgBytes)} (${pct(bigImgBytes,totalMedia)} of media). Targeted by the "Image resample" slider (--img-max-px / --img-quality).`,
    `Images ≤ 512KB: ${smallImgs.length.toLocaleString()} files = ${fmtBytes(smallImgBytes)} (${pct(smallImgBytes,totalMedia)} of media). Kept untouched unless dropped by date.`,
  ];
  if(othItems.length)rec.push(`Other attachments: ${othItems.length.toLocaleString()} files = ${fmtBytes(othBytes)} (${pct(othBytes,totalMedia)} of media).`);
  if(totalMedia&&top20/totalMedia>0.25)rec.push(`Concentration: Top 20 largest attachments alone = ${fmtBytes(top20)} (${pct(top20,totalMedia)} of all media).`);

  const minDay=Math.floor(dietData.min_ts/86400000),maxDay=Math.ceil(dietData.max_ts/86400000);
  dietView.innerHTML=`
    <div class="sl-box">
      <div style="color:#fff;font-weight:bold">Strategy Diagnosis</div>
      ${rec.map(r=>`<div style="color:#d4d4d4">• ${esc(r)}</div>`).join('')}
    </div>
    <div class="sl-box">
      <div style="color:#fff;font-weight:bold">Tradeoff Sliders</div>
      <div class="sl-row"><label>Max attachment size (MB)</label><input id="sl-mb" type="range" min="1" max="101" value="101"><span class="sl-val" id="v-mb">No limit</span></div>
      <div class="sl-row"><label>Max video size (MB)</label><input id="sl-vmb" type="range" min="0" max="51" value="51"><span class="sl-val" id="v-vmb">No limit</span></div>
      <div class="sl-row"><label>Drop attachments before</label><input id="sl-mdate" type="range" min="${minDay}" max="${maxDay}" value="${minDay}"><span class="sl-val" id="v-mdate">Keep all</span></div>
      <div class="sl-row"><label>Drop messages before</label><input id="sl-msgdate" type="range" min="${minDay}" max="${maxDay}" value="${minDay}"><span class="sl-val" id="v-msgdate">Keep all</span></div>
      <div class="sl-row"><label>Max image dimension (px)</label><input id="sl-px" type="range" min="0" max="5" value="0"><span class="sl-val" id="v-px">No limit</span></div>
      <div class="sl-row"><label>Image JPEG quality</label><input id="sl-q" type="range" min="0" max="5" value="0"><span class="sl-val" id="v-q">Original (Off)</span></div>
      <div class="sl-row"><label>Resample images above (KB)</label><input id="sl-iminkb" type="range" min="0" max="1024" step="64" value="512"><span class="sl-val" id="v-iminkb">512 KB</span></div>
    </div>
    <div class="kpi-row" id="diet-kpis"></div>
    <div style="color:#8b949e">Generated <code>diet.py</code> command:</div>
    <div class="cmd-box" id="diet-cmd"></div>
    <div id="diet-delta"></div>
    <div id="diet-previews"></div>`;

  ['sl-mb','sl-vmb','sl-mdate','sl-msgdate','sl-px','sl-q','sl-iminkb'].forEach(id=>document.getElementById(id).oninput=updateDiet);
  updateDiet();
}

function updateDiet(){
  const mb=Number(document.getElementById('sl-mb').value);
  const vmb=Number(document.getElementById('sl-vmb').value);
  const mDay=Number(document.getElementById('sl-mdate').value);
  const msgDay=Number(document.getElementById('sl-msgdate').value);
  const pxIdx=Number(document.getElementById('sl-px').value);
  const qIdx=Number(document.getElementById('sl-q').value);
  const imgMinKb=Number(document.getElementById('sl-iminkb').value);
  const minDay=Number(document.getElementById('sl-mdate').min);

  const pxOpts=[null,2048,1600,1200,800,512],pxFactors=[1.0,0.65,0.5,0.35,0.22,0.12];
  const qOpts=[null,90,80,75,65,50],qFactors=[1.0,0.8,0.6,0.5,0.38,0.28];
  const maxPx=pxOpts[pxIdx],imgQ=qOpts[qIdx];
  const resFactor=(pxIdx===0&&qIdx===0)?1.0:Math.max(0.08,pxFactors[pxIdx]*qFactors[qIdx]);

  const maxBytes=mb>100?Infinity:mb*1024*1024;
  const maxVidBytes=vmb===0?-1:(vmb>50?Infinity:vmb*1024*1024);
  const minMediaTs=mDay<=minDay?0:mDay*86400000;
  const minMsgTs=msgDay<=minDay?0:msgDay*86400000;

  document.getElementById('v-mb').textContent=mb>100?'No limit':`${mb} MB`;
  document.getElementById('v-vmb').textContent=vmb===0?'Drop all':(vmb>50?'No limit':`${vmb} MB`);
  document.getElementById('v-mdate').textContent=mDay<=minDay?'Keep all':fmtDate(minMediaTs);
  document.getElementById('v-msgdate').textContent=msgDay<=minDay?'Keep all':fmtDate(minMsgTs);
  document.getElementById('v-px').textContent=maxPx?`${maxPx} px`:'No limit';
  document.getElementById('v-q').textContent=imgQ?`Q${imgQ}`:'Original (Off)';
  document.getElementById('v-iminkb').textContent=`${imgMinKb} KB`;

  let origM=0,keptM=0,keptMCnt=0;
  let oVidC=0,oVidB=0,kVidC=0,kVidB=0;
  let oImgBigC=0,oImgBigB=0,kImgBigC=0,kImgBigB=0;
  let oImgSmC=0,oImgSmB=0,kImgSmC=0,kImgSmB=0;
  let oOthC=0,oOthB=0,kOthC=0,kOthB=0;
  for(const [ts,sz,kind] of dietData.items){
    origM+=sz;
    const isBigImg=kind==='img'&&sz>imgMinKb*1024;
    if(kind==='vid'){oVidC++;oVidB+=sz;}
    else if(isBigImg){oImgBigC++;oImgBigB+=sz;}
    else if(kind==='img'){oImgSmC++;oImgSmB+=sz;}
    else{oOthC++;oOthB+=sz;}

    const okSize=sz<=maxBytes&&(kind!=='vid'||sz<=maxVidBytes);
    if(ts>=minMsgTs&&ts>=minMediaTs&&okSize){
      keptMCnt++;
      const newSz=isBigImg?Math.round(sz*resFactor):sz;
      keptM+=newSz;
      if(kind==='vid'){kVidC++;kVidB+=newSz;}
      else if(isBigImg){kImgBigC++;kImgBigB+=newSz;}
      else if(kind==='img'){kImgSmC++;kImgSmB+=newSz;}
      else{kOthC++;kOthB+=newSz;}
    }
  }
  let origT=0,keptT=0,origTCnt=0,keptTCnt=0;
  for(const [dts,cnt,b] of dietData.days){
    origT+=b;origTCnt+=cnt;
    if(dts>=minMsgTs){keptT+=b;keptTCnt+=cnt;}
  }
  const origAll=origM+origT,keptAll=keptM+keptT;
  const savedPct=origAll?((origAll-keptAll)/origAll*100).toFixed(1):'0.0';

  document.getElementById('diet-kpis').innerHTML=`
    <div class="kpi"><div class="kpi-lbl">Original Total</div><div class="kpi-val">${fmtBytes(origAll)}</div></div>
    <div class="kpi"><div class="kpi-lbl">Projected Total</div><div class="kpi-val">${fmtBytes(keptAll)}</div></div>
    <div class="kpi"><div class="kpi-lbl">Space Saved</div><div class="kpi-val" style="color:#3fb950">${savedPct}% (${fmtBytes(origAll-keptAll)})</div></div>
    <div class="kpi"><div class="kpi-lbl">Attachments Kept</div><div class="kpi-val">${keptMCnt.toLocaleString()} / ${dietData.items.length.toLocaleString()}</div></div>
    <div class="kpi"><div class="kpi-lbl">Messages Kept</div><div class="kpi-val">${keptTCnt.toLocaleString()} / ${origTCnt.toLocaleString()}</div></div>`;

  const args=['python3 diet.py'];
  if(minMsgTs)args.push(`--min-msg-date ${fmtDate(minMsgTs)}`);
  if(minMediaTs)args.push(`--min-media-date ${fmtDate(minMediaTs)}`);
  if(mb<=100)args.push(`--max-media-mb ${mb}`);
  if(vmb===0)args.push('--drop-videos');
  else if(vmb<=50)args.push(`--max-video-mb ${vmb}`);
  if(maxPx)args.push(`--img-max-px ${maxPx}`);
  if(imgQ)args.push(`--img-quality ${imgQ}`);
  if((maxPx||imgQ)&&imgMinKb!==512)args.push(`--img-min-kb ${imgMinKb}`);
  args.push('input.xml output.xml');
  document.getElementById('diet-cmd').textContent=args.join(' ');

  const dRow=(lbl,oc,ob,kc,kb)=>{
    const dc=kc-oc,db=kb-ob,dp=ob?((db/ob)*100).toFixed(1)+'%':'0.0%';
    return `<tr><td>${lbl}</td><td>${oc.toLocaleString()} (${fmtBytes(ob)})</td>
      <td>${kc.toLocaleString()} (${fmtBytes(kb)})</td>
      <td style="color:${db<0?'#3fb950':'#8b949e'}">${dc.toLocaleString()} (${db<0?'-':''}${fmtBytes(Math.abs(db))}, ${dp})</td></tr>`;
  };
  const oXml=Math.round(origM*1.33+origT),kXml=Math.round(keptM*1.33+keptT);
  document.getElementById('diet-delta').innerHTML=`
    <div style="color:#8b949e;margin-bottom:4px">Herd-Analysis Delta</div>
    <table class="st"><thead><tr><th>Category</th><th>Before</th><th>After</th><th>Delta</th></tr></thead><tbody>
      ${dRow('Videos',oVidC,oVidB,kVidC,kVidB)}
      ${dRow(`Images &gt; ${imgMinKb}KB`,oImgBigC,oImgBigB,kImgBigC,kImgBigB)}
      ${dRow(`Images &le; ${imgMinKb}KB`,oImgSmC,oImgSmB,kImgSmC,kImgSmB)}
      ${dRow('Other Media',oOthC,oOthB,kOthC,kOthB)}
      ${dRow('Messages (Text)',origTCnt,origT,keptTCnt,keptT)}
      ${dRow('Est. XML Export',origTCnt+dietData.items.length,oXml,keptTCnt+keptMCnt,kXml)}
    </tbody></table>`;

  const samples=(dietData.recent_imgs||[]).filter(([ts,sz])=>ts>=minMsgTs&&ts>=minMediaTs&&sz<=maxBytes&&sz>imgMinKb*1024).slice(0,4);
  const prevEl=document.getElementById('diet-previews');
  if(!samples.length||(!maxPx&&!imgQ)){
    prevEl.innerHTML=`<div style="color:#8b949e">${(!maxPx&&!imgQ)?'Set "Max image dimension" or "Image JPEG quality" to preview Before/After examples.':'No images match the current threshold.'}</div>`;
    return;
  }
  const effQ=imgQ||80,effPx=maxPx||'';
  prevEl.innerHTML=`<div style="color:#8b949e;margin-bottom:6px">4 Recent Resample Examples (Before / After)</div>
    <div class="ba-grid">${samples.map(([ts,sz,fn],i)=>{
      const origUrl=(fn.endsWith('.bin')||fn.endsWith('.heic'))?`/api/resample_preview?fn=${encodeURIComponent(fn)}&orig=1`:'/media/'+encodeURI(fn);
      const resUrl=`/api/resample_preview?fn=${encodeURIComponent(fn)}&q=${effQ}&max_px=${effPx}`;
      return `<div class="ba-card">
        <div style="font-size:11px;color:#d4d4d4">${fmtDate(ts)} · ${esc(fn)}</div>
        <div class="ba-pair">
          <div class="ba-side">
            <div>Before: <b>${fmtBytes(sz)}</b> · <a href="${origUrl}" target="_blank">Open ↗</a></div>
            <img src="${origUrl}" loading="lazy" onclick="window.open('${origUrl}','_blank')">
          </div>
          <div class="ba-side">
            <div>After: <b id="ba-sz-${i}">...</b> · <a href="${resUrl}" target="_blank">Open ↗</a></div>
            <img src="${resUrl}" loading="lazy" onclick="window.open('${resUrl}','_blank')">
          </div>
        </div>
      </div>`;
    }).join('')}</div>`;
  samples.forEach(([ts,sz,fn],i)=>{
    const resUrl=`/api/resample_preview?fn=${encodeURIComponent(fn)}&q=${effQ}&max_px=${effPx}`;
    fetch(resUrl,{method:'HEAD'}).then(r=>{
      const nb=Number(r.headers.get('Content-Length')||0);
      const el=document.getElementById('ba-sz-'+i);
      if(el&&nb)el.textContent=`${fmtBytes(nb)} (-${((sz-nb)/sz*100).toFixed(0)}%)`;
    }).catch(()=>{});
  });
}

loadThreads();
</script></body></html>"""


def sniff_mime(fpath, fallback):
    if fallback != "application/octet-stream":
        return fallback
    try:
        with open(fpath, "rb") as f:
            hdr = f.read(16)
        if hdr.startswith(b"\xff\xd8\xff"):
            return "image/jpeg"
        if hdr.startswith(b"\x89PNG\r\n\x1a\n"):
            return "image/png"
        if hdr.startswith((b"GIF87a", b"GIF89a")):
            return "image/gif"
        if hdr[:4] == b"RIFF" and hdr[8:12] == b"WEBP":
            return "image/webp"
        if len(hdr) >= 12 and hdr[4:8] == b"ftyp":
            return "image/heic"
    except OSError:
        pass
    return fallback


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=WORK_DIR, **kwargs)

    def handle(self):
        try:
            super().handle()
        except (BrokenPipeError, ConnectionResetError):
            pass

    def send_json(self, data, status=200):
        payload = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _serve_media(self, fpath):
        size = os.path.getsize(fpath)
        ctype = sniff_mime(fpath, self.guess_type(fpath))
        rng = self.headers.get("Range")
        start, end = 0, size - 1
        status = 200
        if rng and rng.startswith("bytes=") and size > 0:
            spec = rng[6:].split(",")[0].strip()
            s_str, _, e_str = spec.partition("-")
            try:
                if s_str == "":
                    length = int(e_str)
                    start = max(0, size - length)
                else:
                    start = int(s_str)
                    end = int(e_str) if e_str else size - 1
                if start > end or start >= size:
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{size}")
                    self.end_headers()
                    return
                end = min(end, size - 1)
                status = 206
            except ValueError:
                start, end, status = 0, size - 1, 200

        length = max(0, end - start + 1) if size > 0 else 0
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Length", str(length))
        if status == 206:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.send_header("Cache-Control", "public, max-age=86400")
        self.end_headers()
        with open(fpath, "rb") as f:
            if start:
                f.seek(start)
            remaining = length
            while remaining > 0:
                chunk = f.read(min(65536, remaining))
                if not chunk:
                    break
                self.wfile.write(chunk)
                remaining -= len(chunk)

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        u = urlparse(self.path)
        if u.path == "/":
            payload = HTML.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        elif u.path == "/api/threads":
            params = parse_qs(u.query)
            term = params.get("q", [""])[0].strip()
            sort = params.get("sort", ["last_ts"])[0].strip()
            direction = params.get("dir", ["desc"])[0].strip()
            with get_conn() as conn:
                rows = query_threads(conn, term, sort=sort, direction=direction)
            self.send_json([dict(r) for r in rows])
        elif u.path == "/api/stats":
            by = parse_qs(u.query).get("by", ["year"])[0].strip()
            with get_conn() as conn:
                data = query_stats(conn, by=by)
            self.send_json(data)
        elif u.path == "/api/diet_analysis":
            with get_conn() as conn:
                data = query_diet_analysis(conn)
            self.send_json(data)
        elif u.path == "/api/resample_preview":
            params = parse_qs(u.query)
            fn = params.get("fn", [""])[0]
            orig = params.get("orig", ["0"])[0] == "1"
            q = 100 if orig else parse_int(params.get("q", ["80"])[0], 80)
            max_px = None if orig else parse_int(params.get("max_px", [""])[0], None)
            fpath = resolve_media_path(fn)
            if not fpath:
                self.send_error(404, "Media not found")
                return
            import shutil, subprocess, tempfile
            data = open(fpath, "rb").read()
            if shutil.which("sips"):
                with tempfile.TemporaryDirectory() as tmp:
                    out_p = os.path.join(tmp, "out.jpg")
                    cmd = ["sips", "-s", "format", "jpeg", "-s", "formatOptions", str(q)]
                    if max_px:
                        cmd.extend(["-Z", str(max_px)])
                    cmd.extend([fpath, "--out", out_p])
                    subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    if os.path.isfile(out_p):
                        data = open(out_p, "rb").read()
            self.send_response(200)
            self.send_header("Content-Type", "image/jpeg")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)
        elif u.path == "/api/msgs":
            params = parse_qs(u.query)
            with get_conn() as conn:
                data = query_msgs(conn, params)
            self.send_json(data)
        elif u.path == "/api/thread_matches":
            params = parse_qs(u.query)
            tk = params.get("thread", [""])[0]
            term = params.get("q", [""])[0].strip()
            if not tk or not term:
                self.send_json([])
                return
            with get_conn() as conn:
                rows = query_thread_matches(conn, tk, term)
            self.send_json([dict(r) for r in rows])
        elif u.path.startswith("/media/"):
            fpath = resolve_media_path(u.path[len("/media/"):])
            if not fpath:
                self.send_error(404, "Media not found")
                return
            self._serve_media(fpath)
        else:
            self.send_error(404, "Not found")

    def log_message(self, *args):
        pass


def main(argv=None):
    global WORK_DIR, DB_PATH, MEDIA_DIR, HOST, PORT
    parser = argparse.ArgumentParser(
        description="Serve the local SMS/MMS Workbench UI for any messages.db + media/ archive.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""examples:
  python3 server.py -d .
  python3 server.py -d ~/mySMS -p 8766
  python3 server.py --db /data/sms/messages.db --media /data/sms/media --host 127.0.0.1 -p 8765""",
    )
    parser.add_argument("-d", "--dir", dest="work_dir", default=".", help="Archive directory (default: current directory)")
    parser.add_argument("--db", dest="db_path", help="SQLite database path (default: <dir>/messages.db)")
    parser.add_argument("--media", dest="media_dir", help="Media directory path (default: <dir>/media or <db_dir>/media)")
    parser.add_argument("--host", default=HOST, help=f"Bind host (default: {HOST})")
    parser.add_argument("-p", "--port", type=int, default=PORT, help=f"Bind port (default: {PORT})")

    raw_args = sys.argv[1:] if argv is None else argv
    if not raw_args:
        parser.print_help()
        sys.exit(1)

    args = parser.parse_args(raw_args)

    WORK_DIR = os.path.abspath(os.path.expanduser(args.work_dir))
    DB_PATH = os.path.abspath(os.path.expanduser(args.db_path)) if args.db_path else os.path.join(WORK_DIR, "messages.db")
    if args.media_dir:
        MEDIA_DIR = os.path.abspath(os.path.expanduser(args.media_dir))
    elif args.db_path:
        MEDIA_DIR = os.path.join(os.path.dirname(DB_PATH), "media")
    else:
        MEDIA_DIR = os.path.join(WORK_DIR, "media")

    HOST = args.host
    PORT = args.port

    if not os.path.isfile(DB_PATH):
        print(f"Error: database not found at {DB_PATH}", file=sys.stderr)
        sys.exit(1)

    print(f"Serving SMS Workbench at http://{HOST}:{PORT} (db={DB_PATH}, media={MEDIA_DIR})")
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
