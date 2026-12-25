"""pytest 配置：能导入 plugin 与 feed_child、本机上的假订阅源、按宿主真实回答形状造的假宿主。"""

from __future__ import annotations

import sys
import threading
from collections.abc import Callable, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

_ROOT = Path(__file__).resolve().parents[1]
_SDK_ROOT = _ROOT.parent / "maibot-plugin-sdk"

for path in (_ROOT, _SDK_ROOT):
    normalized = str(path)
    if path.is_dir() and normalized not in sys.path:
        sys.path.insert(0, normalized)

from maibot_sdk.context import PluginContext, PluginPaths  # noqa: E402

from plugin import RssReaderPlugin  # noqa: E402

CHAT_A = "a" * 32
CHAT_B = "b" * 32


def rss(*items: str, title: str = "测试源") -> bytes:
    body = "".join(items)
    return (
        '<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel>'
        f"<title>{title}</title>{body}</channel></rss>"
    ).encode()


def item(number: int | str, date: str = "", summary: str = "摘要") -> str:
    published = f"<pubDate>{date}</pubDate>" if date else ""
    return (
        f"<item><title>条目{number}</title><guid>id-{number}</guid>"
        f"<link>https://example.com/{number}</link>{published}"
        f"<description><![CDATA[<p>{summary}</p>]]></description></item>"
    )


class FeedServer:
    """127.0.0.1 上的假订阅源：``pages[路径]`` 是正文，或自己写回答的函数。"""

    def __init__(self) -> None:
        self.pages: dict[str, bytes | Callable[[BaseHTTPRequestHandler], None]] = {}
        self.requests: list[str] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                outer.requests.append(self.path)
                page = outer.pages.get(self.path)
                if callable(page):
                    page(self)
                    return
                self.send_response(200 if page is not None else 404)
                self.send_header("Content-Length", str(len(page or b"")))
                self.end_headers()
                self.wfile.write(page or b"")

            def log_message(self, *args: Any) -> None:
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._server.server_address[1]
        threading.Thread(target=self._server.serve_forever, args=(0.02,), daemon=True).start()

    def url(self, path: str) -> str:
        return f"http://127.0.0.1:{self.port}{path}"

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()


@pytest.fixture
def server() -> Iterator[FeedServer]:
    feed_server = FeedServer()
    yield feed_server
    feed_server.close()


class FakeHost:
    """SDK 是真的，只有 RPC 是假的。

    回答的形状照宿主 v1.4.11 / v1.5.0 的 ``capabilities/core.py``：做不到时不抛异常，而是回答
    ``{"success": False, "error": …}``。
    """

    def __init__(self) -> None:
        self.appended: list[tuple[str, str]] = []
        self.triggered: list[str] = []
        # 一个回答，或一串：每次注入用掉一个，用完之后成功
        self.append_errors: dict[str, str | Exception | list[str | Exception]] = {}
        self.trigger_error = ""

    async def rpc(self, method: str, plugin_id: str = "", payload: Any = None, **_: Any) -> Any:
        assert method == "cap.call"
        args = payload["args"]
        if payload["capability"] == "config.get":
            return {"success": True, "value": "麦麦"}
        stream_id = args["stream_id"]
        if payload["capability"] == "maisaka.context.append":
            error = self.append_errors.get(stream_id)
            if isinstance(error, list):
                error = error.pop(0) if error else ""
            if isinstance(error, Exception):
                raise error
            if error:
                return {"success": False, "error": error}
            self.appended.append((stream_id, args["segments"][0]["content"]))
            return {"success": True, "index": 0, "stream_id": stream_id, "visible_text": args["visible_text"]}
        assert payload["capability"] == "maisaka.proactive.trigger"
        self.triggered.append(stream_id)
        if self.trigger_error:
            return {"success": False, "error": self.trigger_error}
        return {"success": True, "stream_id": stream_id, "task_id": "proactive:1", "queued": True}

    def texts(self, stream_id: str) -> str:
        return "\n".join(text for stream, text in self.appended if stream == stream_id)


class Bench:
    """一个装好的插件：代码目录与数据目录都在 tmp_path，轮询由测试一次一次地叫。"""

    def __init__(self, tmp_path: Path, feeds: list[tuple[str, str]], **rss_config: Any) -> None:
        self.code = tmp_path / "code"
        self.data = tmp_path / "data"
        self.code.mkdir(exist_ok=True)
        self.host = FakeHost()
        self.config = {
            "plugin": {"enabled": True, "config_version": "1.3.0"},
            "rss": {
                "allow_http": True,
                "allow_private_networks": True,
                **rss_config,
                "streams": [{"stream_id": stream} for stream in dict.fromkeys(stream for stream, _ in feeds)],
                "feeds": [{"stream_id": stream, "url": url} for stream, url in feeds],
            },
        }

    async def start(self) -> RssReaderPlugin:
        """相当于（重新）启动一次插件进程。"""
        plugin = RssReaderPlugin()
        plugin._plugin_dir = self.code
        paths = PluginPaths(data_dir=self.data, runtime_dir=self.data)
        plugin._set_context(PluginContext("com.0-hz.rss-reader", rpc_call=self.host.rpc, paths=paths))
        plugin.set_plugin_config(self.config)
        await plugin.on_load()
        plugin._stop_poll_loop()
        return plugin
