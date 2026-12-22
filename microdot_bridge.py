"""Microdot アプリを PyScript の MicroPython worker (type="mpy") で動かすブリッジ。

ホストページ側は asgi-patch.js（window.fetch のモンキーパッチ）。
fetch 由来のリクエストを HTTP/1.1 のバイト列に組み立てて Microdot に処理させ、
レスポンスのボディを1チャンクずつ MessagePort へ流す（Microdot の TestClient と同じ入口）。

    from polyscript import xworker   # worker タグのスクリプト本体で import して渡す
    import microdot_bridge
    microdot_bridge.serve(app, xworker)
"""
import asyncio

import js
from pyscript.ffi import create_proxy, to_js
import microdot.microdot as _md
from microdot.microdot import AsyncBytesIO, Request

_proxies = []   # JS に渡したコールバックが GC されないように保持


# Microdot は inspect と functools を import できるかで CPython / MicroPython を判定する。
# PyScript の MicroPython にはどちらもあるため CPython 向けの経路に入り、
# 同期ハンドラ（@with_sse の内部など）で asyncio.get_running_loop() を呼んで落ちる。
# MicroPython 向けの実装に差し替える。
async def _invoke_handler(handler, *args, **kwargs):
    ret = handler(*args, **kwargs)
    if _md.iscoroutine(ret):
        ret = await ret
    return ret


_md.invoke_handler = _invoke_handler


def _post(target, msg):
    target.postMessage(to_js(msg))


def _to_bytes(buf):
    """JS の ArrayBuffer / null → bytes"""
    if buf is None:
        return b""
    u8 = js.Uint8Array.new(buf)
    try:
        return bytes(u8)
    except Exception:
        return bytes([u8[i] for i in range(u8.length)])


def _render_request(payload):
    """fetch のリクエスト情報 → HTTP/1.1 リクエストのバイト列"""
    url = payload.url
    rest = url.split("://", 1)[1]
    slash = rest.find("/")
    target = rest[slash:] if slash >= 0 else "/"
    host = rest[:slash] if slash >= 0 else rest

    # ページがサブディレクトリにあるとき（例: https://example.github.io/repo/）、
    # パスは /repo/api/... になる。Microdot には root_path の仕組みがないので、
    # ページの位置（rootPath）を取り除いて /api/... として渡す
    root = payload.rootPath or ""
    if root and (target == root or target.startswith(root + "/") or target.startswith(root + "?")):
        target = target[len(root):] or "/"

    body = _to_bytes(payload.body)
    lines = ["{} {} HTTP/1.1".format(payload.method, target)]
    names = set()
    headers = payload.headers
    for i in range(headers.length):
        name, value = headers[i][0], headers[i][1]
        names.add(name.lower())
        lines.append("{}: {}".format(name, value))
    if "host" not in names:
        lines.append("Host: " + host)
    if body and "content-length" not in names:
        lines.append("Content-Length: " + str(len(body)))
    return ("\r\n".join(lines) + "\r\n\r\n").encode() + body


async def handle(app, payload, port):
    """1リクエスト分。port は fetch のパッチと直結した MessagePort。"""
    disconnected = [False]

    def on_port_message(ev):
        if ev.data and ev.data.type == "disconnect":
            disconnected[0] = True
    port.onmessage = create_proxy(on_port_message)

    started = False
    try:
        reader = AsyncBytesIO(_render_request(payload))
        writer = AsyncBytesIO(b"")
        req = await Request.create(app, reader, writer, ("127.0.0.1", 0),
                                   scheme=payload.url.split(":", 1)[0])
        res = await app.dispatch_request(req)

        headers = []
        for name, value in res.headers.items():
            for v in (value if isinstance(value, list) else [value]):
                headers.append([name, str(v)])
        _post(port, {"type": "start", "status": res.status_code, "headers": headers})
        started = True

        body = res.body_iter()
        try:
            async for chunk in body:
                if disconnected[0]:
                    break
                if isinstance(chunk, str):
                    chunk = chunk.encode()
                if chunk:
                    _post(port, {"type": "body", "chunk": js.Uint8Array.new(chunk), "more": True})
        finally:
            if hasattr(body, "aclose"):
                await body.aclose()
        if not disconnected[0]:
            _post(port, {"type": "body", "chunk": None, "more": False})
    except Exception as e:
        import sys
        sys.print_exception(e)
        if not started:
            _post(port, {"type": "start", "status": 500,
                         "headers": [["Content-Type", "text/plain; charset=UTF-8"]]})
        _post(port, {"type": "body", "chunk": js.Uint8Array.new(repr(e).encode()), "more": False})


def serve(app, xworker):
    """ホストページからのリクエストを受けて handle() に回し、準備完了を知らせる。"""
    def on_message(e):
        data = e.data
        if data and data.type == "asgi-request":
            asyncio.create_task(handle(app, data.payload, e.ports[0]))

    proxy = create_proxy(on_message)
    _proxies.append(proxy)
    xworker.onmessage = proxy
    _post(xworker, {"type": "ready"})
