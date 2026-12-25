"""``fetch_feed``：真的子进程对着本机上的假源。"""

import asyncio
import gzip
import sys
import time

import pytest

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
    title, items = _fetch(server.url("/feed"))
    assert title == "测试源"
    assert [entry.id for entry in items] == ["id-1", "id-2"]
    assert items[0].feed_url == server.url("/feed")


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
        assert children[0].returncode is not None

    asyncio.run(main())
