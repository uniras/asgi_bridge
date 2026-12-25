/*
 * in-browser-backend.js — ブラウザ内バックエンドの共通部分
 *
 * 担当: htmx の読み込み / SQLite と保存先 / fetch の差し替え / 開発用の簡易認証
 *
 * 使い方: HTML に次の 3 種類の script タグを書く（JavaScript からの呼び出しは不要）
 *   src="in-browser-backend.js" data-name="my-app"  … <head> に置く。data-name は保存データの名前
 *   type="text/sql"              … マイグレーション。書いた順に 1 回ずつ実行する
 *   type="module" data-backend  … バックエンド本体。最後に export default app; と書く
 *   下の 2 つは、中身を書く代わりに src で外部ファイルを指定できる（Chrome などの file:// では不可。ローカルサーバーで開く）
 *
 * バックエンドは Cloudflare Workers などと同じ形で、fetch(request, env, ctx) を持つものを
 * export default する。Hono の app はそのまま渡せる。env の中身は次の 2 つ
 *   env.DB    … Cloudflare D1 と同じ形（prepare / bind / all / first / run / batch）
 *   env.AUTH  … getUser(request) → { id, name } または null
 */
(() => {
  'use strict';

  const APP_NAME = document.currentScript.dataset.name ?? 'in-browser-backend';

  // ==========================================
  // 1. ライブラリ（ここは移植しない部分なので URL を直接書く）
  // ==========================================
  // Hono はアプリ側が使うものなので、HTML の importmap に書く
  const CDN = 'https://cdn.jsdelivr.net/npm';
  const SQL_JS = `${CDN}/sql.js@1.17.0/dist/sql-wasm-inline.js`; // wasm 同梱版
  const HTMX = `${CDN}/htmx.org@4.0.2/dist/htmx.esm.min.js`;

  const loadScript = (src) => new Promise((ok, ng) => {
    const el = document.createElement('script');
    el.src = src;
    el.onload = ok;
    el.onerror = () => ng(new Error(`読み込めません: ${src}`));
    document.head.append(el);
  });

  // 時間がかかるので、HTML の解析を待たずに読み込み始める
  const sqlJsLoading = loadScript(SQL_JS);
  sqlJsLoading.catch(() => {}); // 失敗は起動時に報告する

  // ==========================================
  // 2. 保存先：上から順に試し、最初に使えたものを使う
  // ==========================================
  // どれも { name, open(dbName) } の形。使えなければ例外を投げ、使えれば { load, save } を返す
  const opfsStore = {
    name: 'OPFS',
    async open(dbName) {
      const dir = await navigator.storage.getDirectory(); // Chrome の file:// ではここで失敗する
      const file = await dir.getFileHandle(`${dbName}.sqlite3`, { create: true });
      if (!file.createWritable) throw new Error('createWritable 非対応');
      return {
        load: async () => new Uint8Array(await (await file.getFile()).arrayBuffer()),
        save: async (bytes) => {
          const w = await file.createWritable(); // close() で一括して置き換わる
          await w.write(bytes);
          await w.close();
        },
      };
    },
  };

  const indexedDbStore = {
    name: 'IndexedDB',
    async open(dbName) {
      const wait = (req) => new Promise((ok, ng) => {
        req.onsuccess = () => ok(req.result);
        req.onerror = () => ng(req.error);
      });
      const req = indexedDB.open(dbName, 1);
      req.onupgradeneeded = () => req.result.createObjectStore('files');
      const idb = await wait(req);
      return {
        load: () => wait(idb.transaction('files').objectStore('files').get('db')),
        save: (bytes) => new Promise((ok, ng) => {
          const tx = idb.transaction('files', 'readwrite');
          tx.objectStore('files').put(bytes, 'db');
          tx.oncomplete = () => ok();
          tx.onabort = () => ng(tx.error);
        }),
      };
    },
  };

  const localStorageStore = {
    name: 'localStorage',
    async open(dbName) {
      localStorage.setItem(`${dbName}:test`, '1');
      localStorage.removeItem(`${dbName}:test`);
      return {
        load: async () => {
          const saved = localStorage.getItem(dbName);
          return saved && Uint8Array.from(atob(saved), (c) => c.charCodeAt(0));
        },
        save: async (bytes) => {
          // スプレッド展開は DB が大きくなると引数上限で落ちるため 1 バイトずつ連結
          let bin = '';
          for (const b of bytes) bin += String.fromCharCode(b);
          localStorage.setItem(dbName, btoa(bin));
        },
      };
    },
  };

  const memoryStore = {
    name: 'メモリ（再読み込みで消えます）',
    open: async () => ({ load: async () => null, save: async () => {} }),
  };

  const STORES = [opfsStore, indexedDbStore, localStorageStore, memoryStore];

  async function openStores(dbName) {
    const opened = [];
    for (const store of STORES) {
      try {
        opened.push({ name: store.name, ...(await store.open(dbName)) });
      } catch (e) {
        console.info(`${store.name} は使えません: ${e.name}`);
      }
    }
    return opened;
  }

  // ==========================================
  // 3. DB：SQLite を Cloudflare D1 と同じ形で使えるようにする
  // ==========================================
  let sqlite;
  let storage;
  let dirty = false;
  let saveFailed = false;
  let saving = Promise.resolve();

  function execute(sql, params) {
    const stmt = sqlite.prepare(sql);
    try {
      stmt.bind(params);
      const results = [];
      while (stmt.step()) results.push(stmt.getAsObject());
      const meta = { changes: 0, last_row_id: 0 };
      if (!/^\s*(select|explain)\b/i.test(sql)) {
        dirty = true;
        meta.changes = sqlite.getRowsModified();
        meta.last_row_id = sqlite.exec('SELECT last_insert_rowid()')[0].values[0][0];
      }
      return { success: true, results, meta };
    } finally {
      stmt.free();
    }
  }

  const prepare = (sql, params = []) => ({
    sql,
    params,
    bind: (...values) => prepare(sql, values),
    all: async () => execute(sql, params),
    run: async () => execute(sql, params),
    first: async (column) => {
      const row = execute(sql, params).results[0] ?? null;
      return row && column ? row[column] : row;
    },
  });

  // 途中で失敗したら全部取り消す
  function transaction(fn) {
    sqlite.run('BEGIN');
    try {
      const result = fn();
      sqlite.run('COMMIT');
      return result;
    } catch (e) {
      sqlite.run('ROLLBACK');
      throw e;
    }
  }

  const DB = {
    prepare: (sql) => prepare(sql),
    batch: async (statements) => transaction(() => statements.map((s) => execute(s.sql, s.params))),
  };

  // 変更があったときだけ保存する。1 件ずつ順番に行い、古い内容での上書きを防ぐ
  const flush = () => (saving = saving.then(async () => {
    if (!dirty) return;
    dirty = false;
    try {
      await storage.save(sqlite.export());
      saveFailed = false;
    } catch (e) {
      dirty = true; // 次のリクエストでもう一度試す
      saveFailed = true;
      console.error(`${storage.name} への保存に失敗しました`, e);
    }
    notifyToolbar();
  }));

  async function openDb(name, migrations) {
    const [stores] = await Promise.all([openStores(name), sqlJsLoading]);
    const SQL = await window.initSqlJs();
    storage = stores[0];

    let saved = null;
    for (const store of stores) {
      saved = await store.load();
      if (saved?.length) break; // OPFS の新規ファイルは 0 バイト
    }
    sqlite = saved?.length ? new SQL.Database(saved) : new SQL.Database();

    transaction(() => {
      sqlite.run(`
        CREATE TABLE IF NOT EXISTS users (
          id TEXT PRIMARY KEY,
          name TEXT NOT NULL,
          created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS identities (
          provider TEXT NOT NULL,
          subject TEXT NOT NULL,
          user_id TEXT NOT NULL REFERENCES users(id),
          PRIMARY KEY (provider, subject)
        );
      `);
      // migrations は配列の順に 1 回ずつ実行する（どこまで済んだかは user_version に記録）
      const done = sqlite.exec('PRAGMA user_version')[0].values[0][0];
      migrations.slice(done).forEach((sql) => sqlite.run(sql));
      sqlite.run(`PRAGMA user_version = ${Math.max(done, migrations.length)}`);
    });
    dirty = true;
  }

  // ==========================================
  // 4. 認証（サーバー側の役割）
  // ==========================================
  // 開発用の簡易版。誰でも誰にでもなれるので、守りにはならない
  const TOKEN_PREFIX = 'local.';
  const randomId = () => Array.from(crypto.getRandomValues(new Uint8Array(16)),
    (b) => b.toString(16).padStart(2, '0')).join('');

  // 移植時は、ここを外部サービスのトークン検証に差し替える
  async function verifyToken(token) {
    if (!token.startsWith(TOKEN_PREFIX) || token === TOKEN_PREFIX) return null;
    return { provider: 'local', subject: token.slice(TOKEN_PREFIX.length) };
  }

  // 外部の ID（provider + subject）を自前のユーザー ID に対応させる。await を挟まず二重登録を防ぐ
  function findOrCreateUser({ provider, subject }) {
    const [found] = execute(
      `SELECT users.id, users.name FROM identities JOIN users ON users.id = identities.user_id
       WHERE provider = ? AND subject = ?`, [provider, subject]).results;
    if (found) return found;

    const { n } = execute('SELECT COUNT(*) AS n FROM users', []).results[0];
    const user = { id: randomId(), name: `ゲスト${n + 1}` };
    transaction(() => {
      execute('INSERT INTO users (id, name) VALUES (?, ?)', [user.id, user.name]);
      execute('INSERT INTO identities (provider, subject, user_id) VALUES (?, ?, ?)',
        [provider, subject, user.id]);
    });
    return user;
  }

  const AUTH = {
    async getUser(request) {
      const [, token] = (request.headers.get('Authorization') ?? '').match(/^Bearer (.+)$/) ?? [];
      const identity = token ? await verifyToken(token) : null;
      return identity && findOrCreateUser(identity);
    },
  };

  // ==========================================
  // 5. ログイン状態（ブラウザ側の役割）
  // ==========================================
  let tokenKey;
  let currentToken;

  function setToken(token) {
    currentToken = token;
    try { localStorage.setItem(tokenKey, token); } catch { /* 保存できない環境 */ }
  }

  function restoreToken(name) {
    tokenKey = `${name}:token`;
    let saved = null;
    try { saved = localStorage.getItem(tokenKey); } catch { /* 読めない環境 */ }
    // 初回（または保存内容が壊れているとき）は自動でゲストになる
    setToken(saved?.startsWith(TOKEN_PREFIX) && saved !== TOKEN_PREFIX ? saved : TOKEN_PREFIX + randomId());
  }

  // 切り替えたら user-changed を流し、画面側に読み直してもらう
  async function switchUser(token) {
    setToken(token);
    findOrCreateUser(await verifyToken(token));
    await flush();
    notifyToolbar();
    document.body.dispatchEvent(new CustomEvent('user-changed'));
  }

  // ==========================================
  // 6. fetch の差し替え："/api/..." を Hono に渡す（htmx 4 も自分で書いた fetch も通る）
  // ==========================================
  // ダミーのホストに揃え、開き方（http / file / プレビュー）の違いをなくす
  const API_ORIGIN = 'http://app.invalid';
  let backend;
  let startFailed = false;
  let markReady;
  let markFailed;
  const ready = new Promise((ok, ng) => { markReady = ok; markFailed = ng; });
  ready.catch(() => {}); // 失敗は起動時と各リクエストで報告する

  document.addEventListener('htmx:config:request', (e) => {
    const req = e.detail.ctx.request;
    if (req.action.startsWith('/api/')) req.action = API_ORIGIN + req.action;
  });

  // Workers の ctx に相当。waitUntil に渡した処理は、応答を返した後に終わり次第保存する
  const executionContext = {
    waitUntil: (promise) => { Promise.resolve(promise).catch(console.error).finally(flush); },
    passThroughOnException: () => {},
  };

  const originalFetch = window.fetch.bind(window);
  window.fetch = async (input, init) => {
    let url = input instanceof Request ? '' : String(input);
    if (url.startsWith('/api/')) url = API_ORIGIN + url;
    if (!url.startsWith(`${API_ORIGIN}/api/`)) return originalFetch(input, init);

    await ready;
    const request = new Request(url, init);
    if (!request.headers.has('Authorization')) {
      request.headers.set('Authorization', `Bearer ${currentToken}`);
    }
    const response = await backend.fetch(request, { DB, AUTH }, executionContext);
    await flush();
    return response;
  };

  // ==========================================
  // 7. <dev-toolbar>：ユーザー切り替えと保存先の表示（公開時はタグを消すだけ）
  // ==========================================
  const notifyToolbar = () => document.dispatchEvent(new CustomEvent('dev-toolbar:update'));

  customElements.define('dev-toolbar', class extends HTMLElement {
    connectedCallback() {
      this.innerHTML = `
        <style>
          dev-toolbar { display: flex; align-items: center; gap: 0.75rem; font-size: 0.8rem; }
          dev-toolbar select { width: auto; margin: 0; font-size: inherit; padding-block: 0.3rem; height: auto; }
        </style>
        <span>準備中...</span>
        <select aria-label="開発用ユーザー切り替え" hidden></select>`;
      this.select = this.querySelector('select');
      this.select.addEventListener('change', () => {
        switchUser(this.select.value || TOKEN_PREFIX + randomId());
      });
      this.update = () => this.render();
      document.addEventListener('dev-toolbar:update', this.update);
      this.render();
    }

    disconnectedCallback() {
      document.removeEventListener('dev-toolbar:update', this.update);
    }

    render() {
      if (startFailed) {
        this.querySelector('span').textContent = '起動に失敗しました（詳細はコンソール）';
        return;
      }
      if (!sqlite || !currentToken) return;
      const users = execute(
        `SELECT name, subject FROM identities JOIN users ON users.id = identities.user_id
         WHERE provider = 'local' ORDER BY users.rowid`, []).results;
      this.select.replaceChildren(
        ...users.map((u) => new Option(u.name, TOKEN_PREFIX + u.subject)),
        new Option('＋ 新しいゲスト', ''),
      );
      this.select.value = currentToken;
      this.select.hidden = false;
      this.querySelector('span').textContent =
        saveFailed ? '保存に失敗しました' : `保存先: ${storage.name}`;
    }
  });

  // ==========================================
  // 8. バックエンドの読み込み：export default されたものを受け取る
  // ==========================================
  // HTML に直接書いたモジュールの export は外から受け取れないため、代入に書き換えたものを実行する。
  // Blob URL を import する方法もあるが、プレビューなどの CSP で止められやすい
  let backendScript = null;

  // 元のタグは、そのままだとブラウザも実行してしまう。モジュールは HTML を読み終えてから実行され、
  // その時点で別のドキュメントに移っていれば実行されない（HTML 仕様の動作）ので、直前に移しておく
  document.addEventListener('readystatechange', () => {
    if (document.readyState !== 'interactive') return;
    backendScript = document.querySelector('script[data-backend]');
    // src で外部ファイルを指定した場合は、同じ URL のモジュールが 2 回実行されることはないので、そのままでよい
    if (backendScript && !backendScript.src) document.implementation.createHTMLDocument().adoptNode(backendScript);
  });

  const checkBackend = (value) => {
    if (typeof value?.fetch === 'function') return value;
    throw new Error('バックエンドに fetch を持つものの export default がありません');
  };

  const loadBackend = async () => checkBackend(
    backendScript?.src ? (await import(backendScript.src)).default : await loadInlineBackend());

  const loadInlineBackend = () => new Promise((ok, ng) => {
    const source = backendScript?.textContent ?? '';
    const pattern = /^([ \t]*)export\s+default\s+/m;
    if (!pattern.test(source)) {
      return ng(new Error('data-backend を付けた script に export default がありません'));
    }

    const receiver = `__backend_${randomId()}`;
    Object.defineProperty(window, receiver, {
      configurable: true,
      set(value) {
        delete window[receiver];
        ok(value);
      },
    });

    const el = document.createElement('script');
    el.type = 'module';
    el.textContent = `${source.replace(pattern, `$1window.${receiver} = `)}\n//# sourceURL=backend.js`;
    el.onerror = () => ng(new Error('バックエンドの import に失敗しました'));
    document.head.append(el);
  });

  // ==========================================
  // 9. 起動：HTML を読み終えたら自動で始める
  // ==========================================
  const readSql = async (el) => {
    if (!el.src) return el.textContent;
    const res = await originalFetch(el.src);
    if (!res.ok) throw new Error(`SQL を読み込めません: ${el.src}（HTTP ${res.status}）`);
    return res.text();
  };

  async function start() {
    // 先に htmx を読み込んでも、リクエストは ready まで待つ
    import(HTMX);
    const sqlScripts = [...document.querySelectorAll('script[type="text/sql"]')];
    try {
      [backend] = await Promise.all([
        loadBackend(),
        Promise.all(sqlScripts.map(readSql)).then((migrations) => openDb(APP_NAME, migrations)),
      ]);
      restoreToken(APP_NAME);
      findOrCreateUser(await verifyToken(currentToken));
      await flush();
      markReady();
      notifyToolbar();
    } catch (e) {
      startFailed = true;
      if (location.protocol === 'file:' && (backendScript?.src || sqlScripts.some((el) => el.src))) {
        console.error('file:// では外部ファイルのバックエンドを読み込めないことがあります。ローカルサーバーで開いてください');
      }
      notifyToolbar();
      markFailed(e);
      throw e;
    }
  }

  document.addEventListener('DOMContentLoaded', start, { once: true });
})();
