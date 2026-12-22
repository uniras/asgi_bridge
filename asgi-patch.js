// asgi-patch.js — window.fetch をモンキーパッチして、指定プレフィックス宛てのリクエストを
// ブラウザ内の ASGI アプリ（PyScript の py worker）へ回す。
//
// 使い方: PyScript の core.js より「前」に読み込む。
//   <script type="module" src="asgi-patch.js"></script>
//   <script type="module" src="https://pyscript.net/releases/…/core.js"></script>
//   <script type="py" worker name="backend" data-asgi-prefix="api/" config='…'>…</script>
//   （MicroPython の worker なら type="mpy"。worker 側は microdot_bridge.py）
//
// data-asgi-prefix の付いた worker タグがバックエンドになる。プレフィックス以外の URL は素通し。
// window.asgiReady は、バックエンドの lifespan startup が終わったら解決する Promise。

const NULL_BODY = new Set([101, 103, 204, 205, 304]);
const SELECTOR = 'script[worker][data-asgi-prefix]';   // type="py"（Pyodide）でも type="mpy"（MicroPython）でも
const realFetch = window.fetch.bind(window);

let backend = null;          // { xw, prefixPath, rootPath }
let resolveReady, rejectReady;
window.asgiReady = new Promise((res, rej) => { resolveReady = res; rejectReady = rej; });

// ---- 1. worker タグの xworker を、Python が動き出す前につかむ -------------------------
// worker 側は起動完了時に {type: "ready"} を一度だけ送る。それを取りこぼさないよう早めに onmessage を付ける。
const started = performance.now();
const poll = setInterval(() => {
  const el = document.querySelector(SELECTOR);
  if (el && el.xworker) {
    clearInterval(poll);
    const prefixPath = new URL(el.dataset.asgiPrefix, document.baseURI).pathname;
    const rootPath = new URL('./', document.baseURI).pathname.replace(/\/$/, '');
    el.xworker.onmessage = (e) => {
      if (e.data && e.data.type === 'ready') {
        backend = { xw: el.xworker, prefixPath, rootPath };
        resolveReady();
      } else if (e.data && e.data.type === 'failed') {
        rejectReady(new Error(e.data.message));
      }
    };
  } else if (performance.now() - started > 60_000) {
    clearInterval(poll);
    rejectReady(new Error(`asgi-patch: ${SELECTOR} が見つかりません`));
  }
}, 5);

// ---- 2. fetch のパッチ ------------------------------------------------------------
function targetUrl(input) {
  const raw = input instanceof Request ? input.url : String(input);
  return new URL(raw, document.baseURI);
}

window.fetch = async function (input, init) {
  const url = targetUrl(input);
  const prefix = backend ? backend.prefixPath
    : new URL(document.querySelector(SELECTOR)?.dataset.asgiPrefix ?? '\0', document.baseURI).pathname;
  if (url.origin !== location.origin || !url.pathname.startsWith(prefix)) {
    return realFetch(input, init);                 // 対象外はそのまま本物のネットワークへ
  }
  await window.asgiReady;                          // 起動前に呼ばれたら待たせる
  return forward(new Request(input, init));
};

// Request → (MessagePort) → worker の ASGI → start / body メッセージ → Response
async function forward(req) {
  const body = req.method === 'GET' || req.method === 'HEAD' ? null : await req.arrayBuffer();
  const { port1, port2 } = new MessageChannel();
  const payload = {
    method: req.method,
    url: req.url,
    headers: [...req.headers],
    body,
    rootPath: backend.rootPath,
  };
  backend.xw.postMessage({ type: 'asgi-request', payload }, body ? [port2, body] : [port2]);

  return new Promise((resolve, reject) => {
    let controller;
    let started = false;
    const disconnect = () => { port1.postMessage({ type: 'disconnect' }); port1.close(); };
    const stream = new ReadableStream({
      start(c) { controller = c; },
      cancel: disconnect,                          // 読み手がやめた → ASGI の http.disconnect
    });
    req.signal?.addEventListener('abort', () => {  // AbortController で中断された
      disconnect();
      if (!started) reject(req.signal.reason ?? new DOMException('Aborted', 'AbortError'));
      else controller.error(req.signal.reason);
    });

    port1.onmessage = ({ data }) => {
      if (data.type === 'start') {                 // ← http.response.start
        started = true;
        const noBody = NULL_BODY.has(data.status) || req.method === 'HEAD';
        resolve(new Response(noBody ? null : stream, { status: data.status, headers: data.headers }));
      } else if (data.type === 'body') {           // ← http.response.body
        if (data.chunk && data.chunk.byteLength) controller.enqueue(data.chunk);
        if (!data.more) { controller.close(); port1.close(); }
      }
    };
  });
}
