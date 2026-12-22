"""SQLite ヘルパー：同じコードでブラウザ（PyScript の MicroPython）とサーバー（CPython）の両方で動く。

- ブラウザ（MicroPython）: 公式の sqlite-wasm を使い、OPFS に保存する
    PyScript の config で worker に読み込んでおく:
    "js_modules": {"worker": {
        "https://cdn.jsdelivr.net/npm/@sqlite.org/sqlite-wasm@3.55.0-build1/dist/index.mjs": "sqlite_wasm"
    }}
- それ以外（CPython / Pyodide）: 標準ライブラリの sqlite3 を使う

使い方:

    from sqlite_helper import Database, DatabaseBusy

    def setup(db):                       # 最初に開いたとき1回だけ呼ばれる（同期関数）
        db.execute("CREATE TABLE IF NOT EXISTS todos (id INTEGER PRIMARY KEY, title TEXT)")

    db = Database("todos.db", setup=setup)

    async def handler(request):
        await db.open()                  # 2回目以降は何もしない
        rows = db.fetchall("SELECT * FROM todos WHERE id > ?", (0,))   # list[dict]

注意（ブラウザ）: OPFS の SAH プールは1つのタブが独占する。
別のタブで開いていると open() が DatabaseBusy を投げる。
"""
import asyncio
import sys

BROWSER = sys.platform == "webassembly"   # PyScript の MicroPython


class DatabaseBusy(Exception):
    """ブラウザで、別のタブがデータベースを使用中のとき"""


if BROWSER:
    import json

    import js
    from pyscript.ffi import to_js

    class _Connection:
        """sqlite-wasm（OPFS の SAH プール VFS）を sqlite3 風に包む"""

        @classmethod
        async def open(cls, filename, pool_name):
            from pyscript.js_modules import sqlite_wasm
            sqlite3 = await sqlite_wasm.default()
            try:
                pool = await sqlite3.installOpfsSAHPoolVfs(to_js({"name": pool_name}))
            except Exception as e:
                raise DatabaseBusy(str(e))
            self = cls()
            self._db = pool.OpfsSAHPoolDb.new("/" + filename.lstrip("/"))
            return self

        @staticmethod
        def _opts(sql, params, **extra):
            opts = {"sql": sql}
            if params:
                opts["bind"] = list(params)
            opts.update(extra)
            return to_js(opts)

        def execute(self, sql, params=()):
            self._db.exec(self._opts(sql, params))
            return self._db.changes()

        def executescript(self, sql):
            self._db.exec(sql)

        def fetchall(self, sql, params=()):
            rows = self._db.exec(self._opts(sql, params, rowMode="object", returnValue="resultRows"))
            return json.loads(js.JSON.stringify(rows))   # JS の配列 → list[dict]

        def last_insert_id(self):
            return self._db.selectValue("SELECT last_insert_rowid()")

        def close(self):
            self._db.close()

else:
    import sqlite3

    class _Connection:
        @classmethod
        async def open(cls, filename, pool_name):
            self = cls()
            self._db = sqlite3.connect(filename)
            self._db.row_factory = sqlite3.Row
            return self

        def execute(self, sql, params=()):
            with self._db:              # 1文ごとに commit（sqlite-wasm の自動コミットと揃える）
                cur = self._db.execute(sql, params)
            self._last_id = cur.lastrowid
            return cur.rowcount

        def executescript(self, sql):
            with self._db:
                self._db.executescript(sql)

        def fetchall(self, sql, params=()):
            return [dict(r) for r in self._db.execute(sql, params).fetchall()]

        def last_insert_id(self):
            return self._last_id

        def close(self):
            self._db.close()


class Database:
    """遅延して開く SQLite データベース。

    トップレベルで await できない環境（CPython のモジュールなど）でも使えるよう、
    最初に open() したときに開いて setup(db) を1回だけ実行する。
    """

    def __init__(self, filename, setup=None, pool_name="sqlite-helper"):
        self.filename = filename
        self.setup = setup
        self.pool_name = pool_name
        self._conn = None
        self._lock = asyncio.Lock()

    async def open(self):
        async with self._lock:
            if self._conn is None:
                conn = await _Connection.open(self.filename, self.pool_name)
                self._conn = conn
                if self.setup:
                    self.setup(self)
        return self

    def _c(self):
        if self._conn is None:
            raise RuntimeError("Database is not open: call 'await db.open()' first")
        return self._conn

    # --- クエリ（すべて同期。sqlite-wasm も sqlite3 も同期 API のため） ---
    def execute(self, sql, params=()):
        """書き込み系。変更された行数を返す"""
        return self._c().execute(sql, params)

    def executescript(self, sql):
        """複数の文をまとめて実行（パラメーターなし）"""
        self._c().executescript(sql)

    def fetchall(self, sql, params=()):
        """読み取り。list[dict] を返す"""
        return self._c().fetchall(sql, params)

    def fetchone(self, sql, params=()):
        rows = self.fetchall(sql, params)
        return rows[0] if rows else None

    def scalar(self, sql, params=()):
        """1列だけを返すクエリの、1行目の値（COUNT(*) など）。
        MicroPython の dict は列の順序を保たないので、列が複数あるクエリには使わない"""
        row = self.fetchone(sql, params)
        return next(iter(row.values())) if row else None

    def last_insert_id(self):
        return self._c().last_insert_id()

    def close(self):
        if self._conn is not None:
            self._conn.close()
            self._conn = None
