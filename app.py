#!/usr/bin/env python3
"""Read World 多端同步服务（仅同步订阅源列表 + 已读/收藏状态）

只依赖 Python 标准库（http.server + sqlite3），直接 `python3 app.py` 即可运行。
- 监听 0.0.0.0:8787（可用环境变量 READWORLD_SYNC_HOST / READWORLD_SYNC_PORT 覆盖）
- 数据库：<本目录>/data/sync.db（SQLite WAL）
- 令牌：环境变量 READWORLD_SYNC_TOKEN，否则读取/生成 <本目录>/data/token.txt
"""

import hmac
import json
import os
import secrets
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("READWORLD_SYNC_DATA", os.path.join(BASE_DIR, "data"))
DB_PATH = os.path.join(DATA_DIR, "sync.db")
TOKEN_PATH = os.path.join(DATA_DIR, "token.txt")
HOST = os.environ.get("READWORLD_SYNC_HOST", "0.0.0.0")
PORT = int(os.environ.get("READWORLD_SYNC_PORT", "8787"))

PULL_LIMIT_DEFAULT = 2000
PULL_LIMIT_MAX = 5000
PUSH_LIMIT_MAX = 5000
MAX_BODY = 16 * 1024 * 1024

DB_LOCK = threading.Lock()
CONN = None
TOKEN = ""


def log(msg):
    print("[%s] %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg), flush=True)


def load_token():
    env = os.environ.get("READWORLD_SYNC_TOKEN", "").strip()
    if env:
        return env
    if os.path.exists(TOKEN_PATH):
        with open(TOKEN_PATH, "r", encoding="utf-8") as f:
            tok = f.read().strip()
        if tok:
            return tok
    tok = secrets.token_urlsafe(24)
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(TOKEN_PATH, "w", encoding="utf-8") as f:
        f.write(tok + "\n")
    try:
        os.chmod(TOKEN_PATH, 0o600)
    except Exception:
        pass
    log("已生成同步令牌：%s" % TOKEN_PATH)
    return tok


def init_db():
    global CONN
    os.makedirs(DATA_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, check_same_thread=False, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS meta(
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        INSERT OR IGNORE INTO meta(key, value) VALUES('rev', '0');

        CREATE TABLE IF NOT EXISTS groups(
            key TEXT PRIMARY KEY,
            name TEXT NOT NULL DEFAULT '',
            sort_order INTEGER NOT NULL DEFAULT 0,
            is_default INTEGER NOT NULL DEFAULT 0,
            pinned INTEGER NOT NULL DEFAULT 0,
            use_proxy INTEGER NOT NULL DEFAULT 0,
            deleted INTEGER NOT NULL DEFAULT 0,
            rev INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_groups_rev ON groups(rev);

        CREATE TABLE IF NOT EXISTS feeds(
            url TEXT PRIMARY KEY,
            group_key TEXT,
            title TEXT NOT NULL DEFAULT '',
            site_url TEXT NOT NULL DEFAULT '',
            description TEXT NOT NULL DEFAULT '',
            notify INTEGER NOT NULL DEFAULT 1,
            use_proxy INTEGER NOT NULL DEFAULT 0,
            sort_order INTEGER NOT NULL DEFAULT 0,
            deleted INTEGER NOT NULL DEFAULT 0,
            rev INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_feeds_rev ON feeds(rev);

        CREATE TABLE IF NOT EXISTS article_states(
            feed_url TEXT NOT NULL,
            guid TEXT NOT NULL,
            is_read INTEGER NOT NULL DEFAULT 0,
            read_rev INTEGER NOT NULL DEFAULT 0,
            is_starred INTEGER NOT NULL DEFAULT 0,
            star_rev INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(feed_url, guid)
        );
        CREATE INDEX IF NOT EXISTS idx_states_read_rev ON article_states(read_rev);
        CREATE INDEX IF NOT EXISTS idx_states_star_rev ON article_states(star_rev);
        """
    )
    CONN = conn


def current_rev(conn):
    row = conn.execute("SELECT value FROM meta WHERE key='rev'").fetchone()
    return int(row["value"]) if row else 0


def _as_int(v, default=0):
    try:
        if isinstance(v, bool):
            return 1 if v else 0
        return int(v)
    except Exception:
        return default


def _as_str(v, default=""):
    if v is None:
        return default
    if isinstance(v, str):
        return v
    return str(v)


def apply_push(conn, changes):
    """按顺序应用客户端变更，每条变更分配一个全局递增 rev（服务端到达顺序即冲突裁决顺序）。"""
    if not isinstance(changes, list):
        raise ValueError("changes 必须是数组")
    if len(changes) > PUSH_LIMIT_MAX:
        raise ValueError("单次推送变更过多")
    conn.execute("BEGIN IMMEDIATE")
    try:
        rev = current_rev(conn)
        for ch in changes:
            if not isinstance(ch, dict):
                raise ValueError("变更项必须是对象")
            kind = ch.get("kind")
            if kind == "group":
                key = _as_str(ch.get("key") or ch.get("uuid")).strip()
                if not key:
                    raise ValueError("group 缺少 key")
                rev += 1
                is_default = 1 if key == "default" else _as_int(ch.get("is_default"))
                deleted = 1 if ch.get("deleted") else 0
                conn.execute(
                    """
                    INSERT INTO groups(key, name, sort_order, is_default, pinned, use_proxy, deleted, rev)
                    VALUES(?,?,?,?,?,?,?,?)
                    ON CONFLICT(key) DO UPDATE SET
                        name=excluded.name,
                        sort_order=excluded.sort_order,
                        is_default=excluded.is_default,
                        pinned=excluded.pinned,
                        use_proxy=excluded.use_proxy,
                        deleted=excluded.deleted,
                        rev=excluded.rev
                    """,
                    (
                        key,
                        _as_str(ch.get("name")),
                        _as_int(ch.get("sort_order")),
                        is_default,
                        _as_int(ch.get("pinned")),
                        _as_int(ch.get("use_proxy")),
                        deleted,
                        rev,
                    ),
                )
            elif kind == "feed":
                url = _as_str(ch.get("key") or ch.get("url")).strip()
                if not url:
                    raise ValueError("feed 缺少 url")
                rev += 1
                deleted = 1 if ch.get("deleted") else 0
                group_key = ch.get("group_key")
                group_key = _as_str(group_key).strip() if group_key is not None else None
                if group_key == "":
                    group_key = None
                conn.execute(
                    """
                    INSERT INTO feeds(url, group_key, title, site_url, description, notify,
                                      use_proxy, sort_order, deleted, rev)
                    VALUES(?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(url) DO UPDATE SET
                        group_key=excluded.group_key,
                        title=excluded.title,
                        site_url=excluded.site_url,
                        description=excluded.description,
                        notify=excluded.notify,
                        use_proxy=excluded.use_proxy,
                        sort_order=excluded.sort_order,
                        deleted=excluded.deleted,
                        rev=excluded.rev
                    """,
                    (
                        url,
                        group_key,
                        _as_str(ch.get("title")),
                        _as_str(ch.get("site_url")),
                        _as_str(ch.get("description")),
                        _as_int(ch.get("notify"), 1),
                        _as_int(ch.get("use_proxy")),
                        _as_int(ch.get("sort_order")),
                        deleted,
                        rev,
                    ),
                )
                if deleted:
                    # 取消订阅：同时清掉该订阅源的全部已读/收藏状态
                    conn.execute("DELETE FROM article_states WHERE feed_url=?", (url,))
            elif kind in ("read", "star"):
                feed_url = _as_str(ch.get("feed_url")).strip()
                guid = _as_str(ch.get("guid"))
                if not feed_url:
                    raise ValueError("状态变更缺少 feed_url")
                value = 1 if _as_int(ch.get("value")) else 0
                rev += 1
                if kind == "read":
                    conn.execute(
                        """
                        INSERT INTO article_states(feed_url, guid, is_read, read_rev)
                        VALUES(?,?,?,?)
                        ON CONFLICT(feed_url, guid) DO UPDATE SET
                            is_read=excluded.is_read,
                            read_rev=excluded.read_rev
                        """,
                        (feed_url, guid, value, rev),
                    )
                else:
                    conn.execute(
                        """
                        INSERT INTO article_states(feed_url, guid, is_starred, star_rev)
                        VALUES(?,?,?,?)
                        ON CONFLICT(feed_url, guid) DO UPDATE SET
                            is_starred=excluded.is_starred,
                            star_rev=excluded.star_rev
                        """,
                        (feed_url, guid, value, rev),
                    )
            else:
                raise ValueError("未知变更类型：%r" % (kind,))
        conn.execute("UPDATE meta SET value=? WHERE key='rev'", (str(rev),))
        conn.execute("COMMIT")
        return rev
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except Exception:
            pass
        raise


def pull_changes(conn, since, limit):
    """返回 rev > since 的变更（按 rev 升序分页），每类最多取 limit+1 条再归并。"""
    if limit <= 0:
        limit = PULL_LIMIT_DEFAULT
    if limit > PULL_LIMIT_MAX:
        limit = PULL_LIMIT_MAX
    cap = limit + 1
    items = []

    for r in conn.execute(
        "SELECT * FROM groups WHERE rev > ? ORDER BY rev LIMIT ?", (since, cap)
    ):
        items.append(
            (
                r["rev"],
                {
                    "rev": r["rev"],
                    "kind": "group",
                    "key": r["key"],
                    "name": r["name"],
                    "sort_order": r["sort_order"],
                    "is_default": bool(r["is_default"]),
                    "pinned": bool(r["pinned"]),
                    "use_proxy": bool(r["use_proxy"]),
                    "deleted": bool(r["deleted"]),
                },
            )
        )
    for r in conn.execute(
        "SELECT * FROM feeds WHERE rev > ? ORDER BY rev LIMIT ?", (since, cap)
    ):
        items.append(
            (
                r["rev"],
                {
                    "rev": r["rev"],
                    "kind": "feed",
                    "url": r["url"],
                    "group_key": r["group_key"],
                    "title": r["title"],
                    "site_url": r["site_url"],
                    "description": r["description"],
                    "notify": bool(r["notify"]),
                    "use_proxy": bool(r["use_proxy"]),
                    "sort_order": r["sort_order"],
                    "deleted": bool(r["deleted"]),
                },
            )
        )
    for r in conn.execute(
        "SELECT feed_url, guid, read_rev, is_read FROM article_states "
        "WHERE read_rev > ? ORDER BY read_rev LIMIT ?",
        (since, cap),
    ):
        items.append(
            (
                r["read_rev"],
                {
                    "rev": r["read_rev"],
                    "kind": "read",
                    "feed_url": r["feed_url"],
                    "guid": r["guid"],
                    "value": r["is_read"],
                },
            )
        )
    for r in conn.execute(
        "SELECT feed_url, guid, star_rev, is_starred FROM article_states "
        "WHERE star_rev > ? ORDER BY star_rev LIMIT ?",
        (since, cap),
    ):
        items.append(
            (
                r["star_rev"],
                {
                    "rev": r["star_rev"],
                    "kind": "star",
                    "feed_url": r["feed_url"],
                    "guid": r["guid"],
                    "value": r["is_starred"],
                },
            )
        )

    items.sort(key=lambda x: x[0])
    has_more = len(items) > limit
    page = [it[1] for it in items[:limit]]
    if page:
        next_since = page[-1]["rev"]
    else:
        next_since = since
    rev = current_rev(conn)
    return {
        "ok": True,
        "rev": rev,
        "items": page,
        "next_since": next_since,
        "has_more": has_more,
    }


class SyncHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "ReadWorldSync/1.0"

    def log_message(self, fmt, *args):
        # 访问日志保持精简，仅输出到 stdout（systemd 收集到 service.log）
        log("%s %s" % (self.address_string(), fmt % args))

    def _send(self, code, obj):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except Exception:
            pass

    def _read_json(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except Exception:
            raise ValueError("Content-Length 无效")
        if length < 0 or length > MAX_BODY:
            raise ValueError("请求体过大")
        raw = self.rfile.read(length) if length else b""
        if not raw:
            return {}
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception:
            raise ValueError("请求体不是合法 JSON")

    def _authorized(self):
        tok = self.headers.get("Authorization", "").strip()
        if tok.lower().startswith("bearer "):
            tok = tok[7:].strip()
        else:
            tok = self.headers.get("X-Sync-Token", "").strip()
        return bool(tok) and hmac.compare_digest(tok, TOKEN)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/health":
            with DB_LOCK:
                rev = current_rev(CONN)
            self._send(200, {"ok": True, "service": "readworld-sync", "rev": rev})
            return
        if path == "/api/sync/pull":
            self._send(405, {"ok": False, "error": "请使用 POST"})
            return
        self._send(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path not in ("/api/sync/push", "/api/sync/pull"):
            self._send(404, {"ok": False, "error": "not found"})
            return
        if not self._authorized():
            self._send(401, {"ok": False, "error": "未授权：同步令牌无效"})
            return
        try:
            body = self._read_json()
        except ValueError as e:
            self._send(400, {"ok": False, "error": str(e)})
            return
        if not isinstance(body, dict):
            self._send(400, {"ok": False, "error": "请求体必须是 JSON 对象"})
            return

        if path == "/api/sync/push":
            try:
                with DB_LOCK:
                    rev = apply_push(CONN, body.get("changes"))
                self._send(
                    200,
                    {"ok": True, "rev": rev, "applied": len(body.get("changes") or [])},
                )
            except ValueError as e:
                self._send(400, {"ok": False, "error": str(e)})
            except Exception as e:
                log("push 失败：%r" % (e,))
                self._send(500, {"ok": False, "error": "服务端处理失败"})
            return

        # /api/sync/pull
        try:
            since = int(body.get("since") or 0)
            if since < 0:
                raise ValueError
        except Exception:
            since = 0
        limit = _as_int(body.get("limit"), PULL_LIMIT_DEFAULT)
        try:
            with DB_LOCK:
                result = pull_changes(CONN, since, limit)
            self._send(200, result)
        except Exception as e:
            log("pull 失败：%r" % (e,))
            self._send(500, {"ok": False, "error": "服务端处理失败"})


def main():
    global TOKEN
    init_db()
    TOKEN = load_token()
    server = ThreadingHTTPServer((HOST, PORT), SyncHandler)
    server.daemon_threads = True
    log("Read World 同步服务已启动：http://%s:%d" % (HOST, PORT))
    log("数据文件：%s" % DB_PATH)
    log("令牌文件：%s" % (TOKEN_PATH if not os.environ.get("READWORLD_SYNC_TOKEN") else "环境变量"))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
