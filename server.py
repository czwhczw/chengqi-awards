#!/usr/bin/env python3
"""
澄空学院 · 首届「十二澄器」决赛投票极速后端 (零依赖 Python 3 + Turso 云端 SQLite 持久化 / 本地 SQLite 自动降级)
运行：python3 server.py
访问：http://localhost:8000

不丢票云端持久化配置（Render 环境变量）：
  TURSO_DATABASE_URL = https://xxx-xxx.turso.io   (也可直接粘贴 libsql://...，程序会自动转换)
  TURSO_AUTH_TOKEN   = eyJhbGciOi...
"""
import gzip
import json
import os
import sqlite3
import threading
import urllib.error
import urllib.request
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PORT = int(os.environ.get("PORT", 8000))
MAX_VOTES = int(os.environ.get("MAX_VOTES", 6))
DB_PATH = os.environ.get("DB_PATH", "chengqi.db")
TURSO_RAW_URL = os.environ.get("TURSO_DATABASE_URL", "").strip()
TURSO_TOKEN = os.environ.get("TURSO_AUTH_TOKEN", "").strip()
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
WORKS_JSON = os.path.join(BASE_DIR, "works.json")
WRITE_LOCK = threading.Lock()


def _normalize_turso_url(raw_url):
    u = raw_url.strip().rstrip("/")
    if u.startswith("libsql://"):
        u = "https://" + u[len("libsql://"):]
    elif u.startswith("turso://"):
        u = "https://" + u[len("turso://"):]
    if u and not u.endswith("/v2/pipeline"):
        u = u + "/v2/pipeline"
    return u


TURSO_PIPELINE_URL = _normalize_turso_url(TURSO_RAW_URL) if (TURSO_RAW_URL and TURSO_TOKEN) else ""
USE_TURSO = bool(TURSO_PIPELINE_URL and TURSO_TOKEN)


def _encode_arg(val):
    if val is None:
        return {"type": "null"}
    if isinstance(val, bool):
        return {"type": "integer", "value": "1" if val else "0"}
    if isinstance(val, int):
        return {"type": "integer", "value": str(val)}
    if isinstance(val, float):
        return {"type": "float", "value": val}
    return {"type": "text", "value": str(val)}


def _decode_cell(cell):
    if not isinstance(cell, dict):
        return cell
    t = cell.get("type")
    if t == "null":
        return None
    if t == "integer":
        return int(cell.get("value", 0))
    if t == "float":
        return float(cell.get("value", 0.0))
    return cell.get("value")


def turso_pipeline(statements):
    """
    Execute a list of (sql, params) tuples in a single HTTPS /v2/pipeline request.
    Returns a list of row-lists (one per statement).
    """
    reqs = []
    for sql, params in statements:
        stmt = {"sql": sql}
        if params:
            stmt["args"] = [_encode_arg(p) for p in params]
        reqs.append({"type": "execute", "stmt": stmt})
    reqs.append({"type": "close"})

    payload = json.dumps({"requests": reqs}, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        TURSO_PIPELINE_URL,
        data=payload,
        headers={
            "Authorization": f"Bearer {TURSO_TOKEN}",
            "Content-Type": "application/json",
            "User-Agent": "chengqi-awards/1.0",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Turso HTTP {e.code}: {detail}") from e

    out = []
    for item in data.get("results", [])[:-1]:  # skip trailing 'close'
        if item.get("type") == "error":
            err = item.get("error", {})
            raise RuntimeError(f"Turso SQL error: {err.get('message', err)}")
        result = item.get("response", {}).get("result", {})
        rows = [[_decode_cell(c) for c in row] for row in result.get("rows", [])]
        out.append(rows)
    return out


def db_batch(statements):
    """Run a batch of (sql, params) on either Turso Cloud or local SQLite."""
    if USE_TURSO:
        return turso_pipeline(statements)
    conn = sqlite3.connect(DB_PATH)
    try:
        c = conn.cursor()
        out = []
        for sql, params in statements:
            cur = c.execute(sql, params or ())
            if cur.description:
                out.append([list(r) for r in cur.fetchall()])
            else:
                out.append([])
        conn.commit()
        return out
    finally:
        conn.close()


def init_db():
    schema_stmts = [
        (
            """CREATE TABLE IF NOT EXISTS works (
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                cat TEXT NOT NULL,
                nominations INTEGER DEFAULT 1,
                votes INTEGER DEFAULT 0,
                reviews_json TEXT DEFAULT '[]',
                images_json TEXT DEFAULT '[]'
            )""",
            (),
        ),
        (
            """CREATE TABLE IF NOT EXISTS voter_log (
                voter_id TEXT NOT NULL,
                work_id TEXT NOT NULL,
                PRIMARY KEY (voter_id, work_id)
            )""",
            (),
        ),
    ]
    db_batch(schema_stmts)

    if not os.path.exists(WORKS_JSON):
        return

    with open(WORKS_JSON, "r", encoding="utf-8") as f:
        items = json.load(f)

    valid_ids = [item["id"] for item in items]
    existing_rows = db_batch([("SELECT id FROM works", ())])[0]
    existing_ids = {r[0] for r in existing_rows}

    sync_stmts = []
    if valid_ids:
        placeholders = ",".join("?" for _ in valid_ids)
        sync_stmts.append((f"DELETE FROM works WHERE id NOT IN ({placeholders})", tuple(valid_ids)))
        sync_stmts.append((f"DELETE FROM voter_log WHERE work_id NOT IN ({placeholders})", tuple(valid_ids)))

    for item in items:
        wid = item["id"]
        if wid not in existing_ids:
            sync_stmts.append(
                (
                    """INSERT INTO works (id, title, cat, nominations, votes, reviews_json, images_json)
                       VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (
                        wid,
                        item["title"],
                        item["cat"],
                        int(item.get("nominations", 1)),
                        int(item.get("votes", 0)),
                        json.dumps(item.get("reviews", []), ensure_ascii=False),
                        json.dumps(item.get("images", []), ensure_ascii=False),
                    ),
                )
            )
        else:
            sync_stmts.append(
                (
                    """UPDATE works SET title=?, cat=?, nominations=?, images_json=? WHERE id=?""",
                    (
                        item["title"],
                        item["cat"],
                        int(item.get("nominations", 1)),
                        json.dumps(item.get("images", []), ensure_ascii=False),
                        wid,
                    ),
                )
            )

    # Chunk sync statements to keep each HTTP pipeline fast and well within payload limits
    chunk_size = 40
    for i in range(0, len(sync_stmts), chunk_size):
        db_batch(sync_stmts[i:i + chunk_size])


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=BASE_DIR, **kwargs)

    def end_headers(self):
        if self.path.startswith("/assets/"):
            self.send_header("Cache-Control", "public, max-age=604800")
        super().end_headers()

    def _send_bytes(self, code, content_type, raw_bytes):
        accept_enc = self.headers.get("Accept-Encoding", "")
        use_gzip = "gzip" in accept_enc and len(raw_bytes) > 512
        body = gzip.compress(raw_bytes, compresslevel=6) if use_gzip else raw_bytes
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        if use_gzip:
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, code, data):
        raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self._send_bytes(code, "application/json; charset=utf-8", raw)

    def _read_json(self):
        length = int(self.headers.get("Content-Length", 0))
        if not length:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path in ("/", "/index.html"):
            index_path = os.path.join(BASE_DIR, "index.html")
            with open(index_path, "rb") as f:
                return self._send_bytes(200, "text/html; charset=utf-8", f.read())

        if parsed.path == "/api/health":
            return self._send_json(
                200,
                {"ok": True, "storage": "turso" if USE_TURSO else "local_sqlite"},
            )

        if parsed.path == "/api/state":
            qs = parse_qs(parsed.query)
            voter_id = (qs.get("voter_id", [""])[0] or "").strip()
            stmts = [
                (
                    "SELECT id, title, cat, nominations, votes, reviews_json, images_json FROM works ORDER BY votes DESC, nominations DESC, id ASC",
                    (),
                )
            ]
            if voter_id:
                stmts.append(("SELECT work_id FROM voter_log WHERE voter_id=?", (voter_id,)))
            try:
                res = db_batch(stmts)
            except Exception as e:
                return self._send_json(500, {"error": f"读取数据失败: {e}"})
            rows = res[0]
            my_votes = [r[0] for r in res[1]] if voter_id else []
            works = [
                {
                    "id": r[0],
                    "title": r[1],
                    "cat": r[2],
                    "nominations": r[3],
                    "votes": r[4],
                    "reviews": json.loads(r[5] or "[]"),
                    "images": json.loads(r[6] or "[]"),
                }
                for r in rows
            ]
            return self._send_json(200, {"works": works, "my_votes": my_votes, "max_votes": MAX_VOTES})

        return super().do_GET()

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path == "/api/vote":
            data = self._read_json()
            voter_id = str(data.get("voter_id", "")).strip()
            work_id = str(data.get("work_id", "")).strip()
            if not voter_id or not voter_id.isdigit() or not (5 <= len(voter_id) <= 15):
                return self._send_json(400, {"error": "请先绑定有效的 QQ 号（5–15位数字）"})
            if not work_id:
                return self._send_json(400, {"error": "缺少作品 ID"})

            with WRITE_LOCK:
                try:
                    check = db_batch(
                        [
                            ("SELECT reviews_json FROM works WHERE id=?", (work_id,)),
                            ("SELECT 1 FROM voter_log WHERE voter_id=? AND work_id=?", (voter_id, work_id)),
                            ("SELECT COUNT(*) FROM voter_log WHERE voter_id=?", (voter_id,)),
                        ]
                    )
                    work_rows, already_rows, cnt_rows = check
                    if not work_rows:
                        return self._send_json(404, {"error": "作品不存在"})

                    if already_rows:
                        db_batch(
                            [
                                ("DELETE FROM voter_log WHERE voter_id=? AND work_id=?", (voter_id, work_id)),
                                ("UPDATE works SET votes = MAX(0, votes - 1) WHERE id=?", (work_id,)),
                            ]
                        )
                        action = "removed"
                    else:
                        cnt = int(cnt_rows[0][0]) if cnt_rows else 0
                        if cnt >= MAX_VOTES:
                            return self._send_json(400, {"error": f"每人最多投 {MAX_VOTES} 票，请先撤销一票再改投"})

                        write_stmts = [
                            ("INSERT INTO voter_log (voter_id, work_id) VALUES (?, ?)", (voter_id, work_id)),
                            ("UPDATE works SET votes = votes + 1 WHERE id=?", (work_id,)),
                        ]
                        reason = str(data.get("reason", "")).strip()[:140]
                        author = str(data.get("author", "")).strip()[:20] or "匿名群U"
                        if reason:
                            revs = json.loads((work_rows[0][0] or "[]"))
                            revs.insert(0, {"author": author, "text": reason, "source": "vote"})
                            write_stmts.append(
                                (
                                    "UPDATE works SET reviews_json=? WHERE id=?",
                                    (json.dumps(revs, ensure_ascii=False), work_id),
                                )
                            )
                        db_batch(write_stmts)
                        action = "added"
                    return self._send_json(200, {"ok": True, "action": action})
                except Exception as e:
                    return self._send_json(500, {"error": f"投票保存失败: {e}"})

        return self._send_json(404, {"error": "Not found"})


if __name__ == "__main__":
    init_db()
    mode_label = "Turso 云端持久化 SQLite（不丢票）" if USE_TURSO else f"本地 SQLite ({DB_PATH})"
    print(f"澄空学院「十二澄器」极速投票服务已启动：http://localhost:{PORT} | 存储：{mode_label} | 每人最多 {MAX_VOTES} 票")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
