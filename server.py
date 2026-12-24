#!/usr/bin/env python3
"""
澄空学院 · 首届「十二澄器」决赛投票极速后端 (零依赖 Python 3 + SQLite + Gzip 压缩 + 静态缓存)
运行：python3 server.py
访问：http://localhost:8000
"""
import gzip
import json
import os
import sqlite3
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PORT = int(os.environ.get("PORT", 8000))
MAX_VOTES = int(os.environ.get("MAX_VOTES", 6))
DB_PATH = os.environ.get("DB_PATH", "chengqi.db")
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
WORKS_JSON = os.path.join(BASE_DIR, "works.json")


def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS works (
            id TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            cat TEXT NOT NULL,
            nominations INTEGER DEFAULT 1,
            votes INTEGER DEFAULT 0,
            reviews_json TEXT DEFAULT '[]',
            images_json TEXT DEFAULT '[]'
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS voter_log (
            voter_id TEXT NOT NULL,
            work_id TEXT NOT NULL,
            PRIMARY KEY (voter_id, work_id)
        )
    """)
    if os.path.exists(WORKS_JSON):
        with open(WORKS_JSON, "r", encoding="utf-8") as f:
            items = json.load(f)
        valid_ids = [item["id"] for item in items]
        # Remove obsolete demo rows (e.g. w1..w15) not in the official works.json
        if valid_ids:
            placeholders = ",".join("?" for _ in valid_ids)
            c.execute(f"DELETE FROM works WHERE id NOT IN ({placeholders})", valid_ids)
            c.execute(f"DELETE FROM voter_log WHERE work_id NOT IN ({placeholders})", valid_ids)
        for item in items:
            exists = c.execute("SELECT 1 FROM works WHERE id=?", (item["id"],)).fetchone()
            if not exists:
                c.execute(
                    """INSERT INTO works (id, title, cat, nominations, votes, reviews_json, images_json)
                       VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (
                        item["id"],
                        item["title"],
                        item["cat"],
                        int(item.get("nominations", 1)),
                        int(item.get("votes", 0)),
                        json.dumps(item.get("reviews", []), ensure_ascii=False),
                        json.dumps(item.get("images", []), ensure_ascii=False),
                    ),
                )
            else:
                c.execute(
                    """UPDATE works SET title=?, cat=?, nominations=?, images_json=? WHERE id=?""",
                    (
                        item["title"],
                        item["cat"],
                        int(item.get("nominations", 1)),
                        json.dumps(item.get("images", []), ensure_ascii=False),
                        item["id"],
                    ),
                )
    conn.commit()
    conn.close()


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

        if parsed.path == "/api/state":
            qs = parse_qs(parsed.query)
            voter_id = (qs.get("voter_id", [""])[0] or "").strip()
            conn = sqlite3.connect(DB_PATH)
            c = conn.cursor()
            rows = c.execute(
                "SELECT id, title, cat, nominations, votes, reviews_json, images_json FROM works ORDER BY votes DESC, nominations DESC, id ASC"
            ).fetchall()
            my_votes = []
            if voter_id:
                my_votes = [
                    r[0]
                    for r in c.execute(
                        "SELECT work_id FROM voter_log WHERE voter_id=?", (voter_id,)
                    ).fetchall()
                ]
            conn.close()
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

            conn = sqlite3.connect(DB_PATH)
            c = conn.cursor()
            if not c.execute("SELECT 1 FROM works WHERE id=?", (work_id,)).fetchone():
                conn.close()
                return self._send_json(404, {"error": "作品不存在"})

            already = c.execute(
                "SELECT 1 FROM voter_log WHERE voter_id=? AND work_id=?",
                (voter_id, work_id),
            ).fetchone()
            if already:
                c.execute("DELETE FROM voter_log WHERE voter_id=? AND work_id=?", (voter_id, work_id))
                c.execute("UPDATE works SET votes = MAX(0, votes - 1) WHERE id=?", (work_id,))
                action = "removed"
            else:
                cnt = c.execute("SELECT COUNT(*) FROM voter_log WHERE voter_id=?", (voter_id,)).fetchone()[0]
                if cnt >= MAX_VOTES:
                    conn.close()
                    return self._send_json(400, {"error": f"每人最多投 {MAX_VOTES} 票，请先撤销一票再改投"})
                c.execute("INSERT INTO voter_log (voter_id, work_id) VALUES (?, ?)", (voter_id, work_id))
                c.execute("UPDATE works SET votes = votes + 1 WHERE id=?", (work_id,))
                reason = str(data.get("reason", "")).strip()[:140]
                author = str(data.get("author", "")).strip()[:20] or "匿名群U"
                if reason:
                    row_r = c.execute("SELECT reviews_json FROM works WHERE id=?", (work_id,)).fetchone()
                    revs = json.loads((row_r[0] if row_r else "[]") or "[]")
                    revs.insert(0, {"author": author, "text": reason, "source": "vote"})
                    c.execute("UPDATE works SET reviews_json=? WHERE id=?", (json.dumps(revs, ensure_ascii=False), work_id))
                action = "added"
            conn.commit()
            conn.close()
            return self._send_json(200, {"ok": True, "action": action})

        return self._send_json(404, {"error": "Not found"})


if __name__ == "__main__":
    init_db()
    print(f"澄空学院「十二澄器」极速投票服务已启动：http://localhost:{PORT}  (每人最多 {MAX_VOTES} 票)")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
