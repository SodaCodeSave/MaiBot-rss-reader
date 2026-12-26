"""``fetch_feed``：真的子进程对着本机上的假源。"""

import asyncio
import gzip
import json
import signal
import subprocess
import sys
import threading
import time
import zlib

import httpx
import pytest

import feed_child
import plugin
from conftest import item, rss
from plugin import FeedError, RssSectionConfig, fetch_feed, resolve_effective_rss_config

MIB = 1024 * 1024


def _config(**overrides):
    return resolve_effective_rss_config(
        RssSectionConfig(**{"allow_http": True, "allow_private_networks": True, **overrides})
    )


def _fetch(url: str, **overrides):
    return asyncio.run(fetch_feed(url, _config(**overrides)))


@pytest.fixture
def limits(monkeypatch):
    def change(**values):
        monkeypatch.setattr(plugin, "_CHILD_LIMITS", {**plugin._CHILD_LIMITS, **values})

    return change


def test_a_feed(server):
    server.pages["/feed"] = rss(item(1), item(2))
    title, items, ids = _fetch(server.url("/feed"), max_items_per_feed=1)
    assert title == "测试源"
    assert ids == ["id-1", "id-2"]
    assert [entry.id for entry in items] == ["id-1"]
    assert items[0].feed_url == server.url("/feed")


def test_the_child_is_asked_for_as_many_ids_as_the_plugin_keeps(server):
    server.pages["/feed"] = rss(*(item(n) for n in range(60)))
    assert len(_fetch(server.url("/feed"), max_seen_ids_per_feed=50)[2]) == 50


def test_a_gzipped_feed_behind_a_redirect(server):
    def moved(request):
        request.send_response(301)
        request.send_header("Location", "/real")
        request.send_header("Content-Length", "0")
        request.end_headers()

    def zipped(request):
        body = gzip.compress(rss(item(1)))
        request.send_response(200)
        request.send_header("Content-Encoding", "gzip")
        request.send_header("Content-Length", str(len(body)))
        request.end_headers()
        request.wfile.write(body)

    server.pages.update({"/feed": moved, "/real": zipped})
    assert len(_fetch(server.url("/feed"))[1]) == 1


def test_a_small_answer_that_unpacks_to_200_mib(server):
    def bomb(request):
        body = gzip.compress(b"<rss>" + b" " * (200 * MIB), 1)
        request.send_response(200)
        request.send_header("Content-Encoding", "gzip")
        request.send_header("Content-Length", str(len(body)))
        request.end_headers()
        request.wfile.write(body)

    server.pages["/feed"] = bomb
    with pytest.raises(FeedError, match="超过 32 MiB"):
        _fetch(server.url("/feed"))


def _answer(status: int, headers: dict[str, str], body: bytes):
    """一个自己写状态行、头和正文的页面。"""

    def page(request):
        request.send_response(status)
        for name, value in {"Content-Length": str(len(body)), **headers}.items():
            request.send_header(name, value)
        request.end_headers()
        request.wfile.write(body)

    return page


def test_the_body_of_a_redirect_is_dropped_unread(server):
    """httpx 本来会把它整个读进内存解压，不受大小上限管；这里给一段解不开的，读了就会出错。"""
    server.pages["/feed"] = _answer(302, {"Location": "/real", "Content-Encoding": "gzip"}, b"not gzip at all")
    server.pages["/real"] = rss(item(1))
    assert len(_fetch(server.url("/feed"))[1]) == 1


@pytest.mark.parametrize("coding", ["gzip,aws-chunked", "gzip,", "gzip, identity"])
def test_one_gzip_with_another_name_beside_it_is_read(server, coding):
    """有的对象存储这样写；httpx 只认 gzip，其余的名字当作没有压缩。"""
    server.pages["/feed"] = _answer(200, {"Content-Encoding": coding}, gzip.compress(rss(item(1))))
    assert [entry.id for entry in _fetch(server.url("/feed"))[1]] == ["id-1"]


@pytest.mark.parametrize(
    ("coding", "body"),
    [
        ("gzip, gzip", gzip.compress(gzip.compress(rss(item(1))))),
        ("deflate, gzip", gzip.compress(zlib.compress(rss(item(1))))),
        ("br", rss(item(1))),
        ("zstd", rss(item(1))),
    ],
    ids=["gzip twice", "two kinds", "br", "zstd"],
)
def test_content_codings_that_can_balloon_are_refused(server, coding, body):
    server.pages["/feed"] = _answer(200, {"Content-Encoding": coding}, body)
    with pytest.raises(FeedError, match="不接受的内容编码"):
        _fetch(server.url("/feed"))


def test_only_gzip_and_deflate_are_asked_for(server, monkeypatch):
    # 装了 brotli 或 zstandard 的环境里 httpx 自己会多要这两种
    monkeypatch.setattr(httpx._client, "ACCEPT_ENCODING", "gzip, deflate, br, zstd")
    asked = []

    def page(request):
        asked.append(request.headers["Accept-Encoding"])
        _answer(200, {"Content-Encoding": "deflate"}, zlib.compress(rss(item(1))))(request)

    server.pages["/feed"] = page
    body = feed_child.download(
        server.url("/feed"), allow_http=True, allow_private_networks=True, timeout=5, max_bytes=100_000
    )
    assert b"<rss" in body and asked == ["gzip, deflate"]


# 插件进程：拉一个源，总时长 2 × 1.5 - 1 = 2 秒
_PARENT = """
import asyncio, json, sys
sys.path[:0] = json.loads(sys.argv[2])
import plugin
plugin._CHILD_LIMITS["cpu_seconds"] = -1
section = plugin.RssSectionConfig(allow_http=True, allow_private_networks=True, request_timeout_seconds=1.5)
asyncio.run(plugin.fetch_feed(sys.argv[1], plugin.resolve_effective_rss_config(section)))
"""


def test_the_child_of_a_killed_parent_ends_by_itself(server):
    """插件进程被强行杀掉时没有人来收子进程，它自己到点结束。"""
    gone = threading.Event()

    def drip(request):
        request.send_response(200)
        request.end_headers()
        try:
            for _ in range(200):  # 最多 10 秒，不让没结束的子进程一直留着
                request.wfile.write(b" ")
                time.sleep(0.05)
        except OSError:
            gone.set()

    server.pages["/feed"] = drip
    paths = json.dumps([path for path in sys.path if path])
    parent = subprocess.Popen([sys.executable, "-B", "-c", _PARENT, server.url("/feed"), paths])
    try:
        for _ in range(500):
            if server.requests:
                break
            time.sleep(0.02)
        assert server.requests
    finally:
        parent.kill()
        parent.wait()
    assert gone.wait(8)


def test_a_server_that_never_finishes(server, limits):
    """一个字节一个字节地发：每次读都不超时，总时长到了就结束。"""
    gone = []

    def drip(request):
        request.send_response(200)
        request.end_headers()
        try:
            while True:
                request.wfile.write(b" ")
                time.sleep(0.05)
        except OSError:
            gone.append(True)

    server.pages["/feed"] = drip
    limits(cpu_seconds=-1)  # 总时长 = 2 × 1 秒 - 1 秒
    with pytest.raises(FeedError, match="1 秒内没有取回"):
        _fetch(server.url("/feed"), request_timeout_seconds=1)
    for _ in range(100):  # 子进程死了，连接也就断了
        if gone:
            break
        time.sleep(0.02)
    assert gone


def test_a_feed_that_takes_for_ever_to_parse(server, limits):
    """1 MiB 的 “<” 要解析半分钟以上（实测）：由 CPU 时间上限结束。"""
    server.pages["/feed"] = rss(item(1, summary="<" * MIB))
    limits(cpu_seconds=1)
    with pytest.raises(FeedError, match="中途结束"):
        _fetch(server.url("/feed"))


def test_a_feed_that_takes_too_much_memory(server, limits):
    server.pages["/feed"] = rss("<item><guid>%d</guid></item>" * 100_000)
    limits(memory_bytes=80 * MIB)
    with pytest.raises(FeedError, match="内存超过上限"):
        _fetch(server.url("/feed"))


@pytest.mark.parametrize(
    ("path", "reason"), [("/missing", "HTTP 404"), ("/page", "不是有效的 RSS/Atom")]
)
def test_answers_that_are_no_feed(server, path, reason):
    server.pages["/page"] = b"<html><title>login</title></html>"
    with pytest.raises(FeedError, match=reason):
        _fetch(server.url(path))


def test_internal_addresses_and_http_are_refused_unless_allowed(server):
    server.pages["/feed"] = rss(item(1))
    with pytest.raises(FeedError, match="内网/保留地址"):
        _fetch(server.url("/feed"), allow_private_networks=False)
    with pytest.raises(FeedError, match="仅允许 https"):
        _fetch(server.url("/feed"), allow_http=False)
    assert server.requests == []


def test_dependencies_only_the_parent_can_see(server, monkeypatch):
    """子进程自己的 site-packages 里没有依赖（-S）：从父进程的 sys.path 找；哪里都没有就点名。"""
    server.pages["/feed"] = rss(item(1))
    real = asyncio.create_subprocess_exec

    async def without_site(executable, *args, **kwargs):
        return await real(executable, "-S", *args, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", without_site)
    assert len(_fetch(server.url("/feed"))[1]) == 1
    monkeypatch.setattr(sys, "path", [path for path in sys.path if "site-packages" not in path])
    with pytest.raises(FeedError, match="缺少依赖 feedparser"):
        _fetch(server.url("/feed"))


def test_cancelling_kills_the_child(server, monkeypatch):
    children = []
    real = asyncio.create_subprocess_exec

    async def spy(*args, **kwargs):
        children.append(await real(*args, **kwargs))
        return children[0]

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spy)

    async def main():
        arrived = asyncio.Event()
        loop = asyncio.get_running_loop()

        def hang(request):
            loop.call_soon_threadsafe(arrived.set)
            time.sleep(0.5)

        server.pages["/feed"] = hang
        task = asyncio.create_task(fetch_feed(server.url("/feed"), _config()))
        await arrived.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert children[0].returncode == -signal.SIGKILL  # 是被杀的，不是自己跑完的

    asyncio.run(main())
