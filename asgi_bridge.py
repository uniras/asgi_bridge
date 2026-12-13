"""fetch 由来のリクエスト ⇄ ASGI (scope / receive / send) の変換。

PyScript の worker (type="py") の中で動く。アプリには依存しない。
ホストページ側は asgi-patch.js（window.fetch のモンキーパッチ）。

    from polyscript import xworker   # worker タグのスクリプト本体で import して渡す
    import asgi_bridge
    asgi_bridge.serve(app, xworker)  # lifespan の startup が終わるとホストへ ready を送る
"""
import asyncio
from urllib.parse import urlsplit, unquote

from js import Object
from pyodide.ffi import create_proxy, to_js

APP_STATE = {}   # lifespan で作られ、各リクエストの scope["state"] に浅いコピーで渡る
_proxies = []    # JS 側に渡したコールバックが GC されないように保持


def _post(port, msg):
    port.postMessage(to_js(msg, dict_converter=Object.fromEntries))


async def lifespan_startup(app):
    """lifespan.startup を1回だけ送る。shutdown は来ない（タブを閉じたら終わり）。"""
    inbox = asyncio.Queue()
    await inbox.put({"type": "lifespan.startup"})
    result = asyncio.get_running_loop().create_future()

    async def receive():
        return await inbox.get()

    async def send(m):
        if m["type"].startswith("lifespan.startup.") and not result.done():
            result.set_result(m)

    scope = {"type": "lifespan", "asgi": {"version": "3.0", "spec_version": "2.0"}, "state": APP_STATE}
    task = asyncio.ensure_future(app(scope, receive, send))
    await asyncio.wait([task, result], return_when=asyncio.FIRST_COMPLETED)
    if result.done() and result.result()["type"] == "lifespan.startup.failed":
        raise RuntimeError(result.result().get("message", "lifespan startup failed"))
    # task が先に終わった＝lifespan 非対応のアプリ。仕様どおり無視して続行


def _build_scope(req):
    u = urlsplit(req.url)
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": req.method,
        "scheme": u.scheme,
        "path": unquote(u.path),
        "raw_path": u.path.encode(),
        "query_string": u.query.encode(),
        "root_path": req.rootPath,
        "headers": [(k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in req.headers.to_py()],
        "client": ("127.0.0.1", 0),
        "server": (u.hostname, u.port or (443 if u.scheme == "https" else 80)),
        "state": dict(APP_STATE),
    }


async def handle(app, req, port):
    """1リクエスト分。port は SW と直結した MessagePort。"""
    scope = _build_scope(req)
    body = req.body.to_bytes() if req.body else b""
    body_sent = False
    finished = asyncio.Event()
    disconnected = asyncio.Event()
    started = False

    def on_port_message(ev):
        if ev.data and ev.data.type == "disconnect":
            disconnected.set()
    port.onmessage = create_proxy(on_port_message)

    async def receive():
        nonlocal body_sent
        if not body_sent:   # 1回目: リクエストボディを丸ごと渡す
            body_sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        # 2回目以降: 「レスポンス完了」か「クライアント切断」まで待ってから disconnect
        await asyncio.wait([asyncio.ensure_future(finished.wait()),
                            asyncio.ensure_future(disconnected.wait())],
                           return_when=asyncio.FIRST_COMPLETED)
        return {"type": "http.disconnect"}

    async def send(msg):
        nonlocal started
        if disconnected.is_set():
            return
        if msg["type"] == "http.response.start":
            started = True
            headers = [[k.decode("latin-1"), v.decode("latin-1")] for k, v in msg.get("headers", [])]
            _post(port, {"type": "start", "status": msg["status"], "headers": headers})
        elif msg["type"] == "http.response.body":
            more = msg.get("more_body", False)
            _post(port, {"type": "body", "chunk": msg.get("body", b""), "more": more})
            if not more:
                finished.set()

    try:
        await app(scope, receive, send)
    except Exception:
        import traceback
        tb = traceback.format_exc()
        print(tb)
        if not started:
            _post(port, {"type": "start", "status": 500,
                         "headers": [["content-type", "text/plain; charset=utf-8"]]})
        _post(port, {"type": "body", "chunk": tb.encode(), "more": False})


def serve(app, xworker):
    """ホストページからのメッセージを受けて handle() に回す。

    onmessage はここで同期的に登録し、lifespan の startup が終わったら ready を1回送る。
    asgi-patch.js は Python が動き出す前に xworker.onmessage を付けているので取りこぼさない。
    """
    def post(msg):
        xworker.postMessage(to_js(msg, dict_converter=Object.fromEntries))

    async def startup():
        try:
            await lifespan_startup(app)
        except Exception as e:
            post({"type": "failed", "message": repr(e)})
            raise
        post({"type": "ready"})

    started = asyncio.ensure_future(startup())

    async def on_request(payload, port):
        await started
        await handle(app, payload, port)

    def on_message(e):
        data = e.data
        if data and data.type == "asgi-request":
            asyncio.ensure_future(on_request(data.payload, e.ports[0]))

    proxy = create_proxy(on_message)
    _proxies.append(proxy)
    xworker.onmessage = proxy
