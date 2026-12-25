"""rss_state.json 与 rss_bot_feeds.json：在哪里、读不出来时、与 0.4.3 互换。"""

import asyncio
import json
import os
import shutil
import threading
from pathlib import Path

import pytest

from conftest import CHAT_A, CHAT_B, Bench, item, rss
from plugin import RssItem, RssState

STATE, BOT_FEEDS = "rss_state.json", "rss_bot_feeds.json"


def _files_of_0_4_3(folder, url: str) -> None:
    """0.4.3 写下的两个文件。"""
    cached = {
        "id": "id-1", "title": "条目1", "link": "https://example.com/1", "summary": "摘要",
        "published": "", "feed_name": "旧名字", "feed_url": url,
    }
    state = {"seen_ids": ["id-1"], "items": [cached], "last_fetch": "2026-12-24T00:00:00+00:00", "initialized": True}
    feed = {"url": url, "name": "旧名字", "added_at": "2026-12-01T00:00:00+00:00"}
    (folder / STATE).write_text(json.dumps({"feeds": {url: state}}, indent=2))
    (folder / BOT_FEEDS).write_text(json.dumps({"version": 1, "streams": {CHAT_A: {"feeds": [feed]}}}, indent=2))


def test_the_files_of_0_4_3_move_to_the_data_folder(tmp_path, server):
    url = server.url("/feed")
    server.pages["/feed"] = rss(item(2), item(1))

    async def main():
        bench = Bench(tmp_path, [])
        _files_of_0_4_3(bench.code, url)
        for _ in range(2):  # 第二次启动时已经搬完
            plugin = await bench.start()
            assert list(bench.code.iterdir()) == []
            assert plugin._feeds_from_bot(CHAT_A) == [(url, "旧名字")]
            await plugin._poll_once()
        # 旧条目不再来，更新期间出现的来了一次
        assert len(bench.host.appended) == 1
        assert "条目2" in bench.host.texts(CHAT_A) and "条目1" not in bench.host.texts(CHAT_A)

    asyncio.run(main())


def test_a_file_already_in_the_data_folder_wins(tmp_path):
    async def main():
        bench = Bench(tmp_path, [])
        bench.data.mkdir()
        _files_of_0_4_3(bench.data, "https://new.example/feed")
        _files_of_0_4_3(bench.code, "https://old.example/feed")
        plugin = await bench.start()
        assert plugin._feeds_from_bot(CHAT_A) == [("https://new.example/feed", "旧名字")]
        assert (bench.code / BOT_FEEDS).exists()

    asyncio.run(main())


@pytest.mark.parametrize("broken", [b"", b'{"version": 1, "streams"', b"\xff\xfe", b"[]", b'{"streams": []}'])
def test_a_file_that_cannot_be_read_is_kept_aside(tmp_path, server, broken, caplog):
    """空文件（断电）、半个文件、手工改坏的形状。"""
    server.pages["/feed"] = rss(item(1))

    async def main():
        bench = Bench(tmp_path, [])
        bench.data.mkdir()
        for name in (STATE, BOT_FEEDS):
            (bench.data / name).write_bytes(broken)
        plugin = await bench.start()
        await plugin.handle_add_rss_feed(server.url("/feed"), stream_id=CHAT_A)
        for name in (STATE, BOT_FEEDS):
            [aside] = bench.data.glob(f"{name}.broken-*")
            assert aside.read_bytes() == broken
            assert aside.name in caplog.text
            json.loads((bench.data / name).read_text())

    asyncio.run(main())


def test_a_save_that_fails_half_way_leaves_the_old_file(tmp_path, monkeypatch):
    path = tmp_path / STATE
    state = RssState(path)
    asyncio.run(state.save())
    before = path.read_bytes()
    real = Path.open

    def full_disk(self, mode="r", *args, **kwargs):
        file = real(self, mode, *args, **kwargs)
        if "w" in mode:
            write = file.write

            def half(text):
                write(text[: len(text) // 2])
                raise OSError(28, "No space left on device")

            file.write = half
        return file

    monkeypatch.setattr(Path, "open", full_disk)
    with pytest.raises(OSError):
        asyncio.run(state.save())
    assert path.read_bytes() == before


def test_a_move_that_was_interrupted_is_done_again(tmp_path, monkeypatch):
    """从插件目录搬到数据目录的途中盘满或被杀：不能留下半个文件当成搬好了的。"""

    async def main():
        bench = Bench(tmp_path, [])
        _files_of_0_4_3(bench.code, "https://old.example/feed")
        real = shutil.copyfile

        def killed(source, target):
            if "bot_feeds" not in str(source):
                return real(source, target)
            Path(target).write_bytes(Path(source).read_bytes()[:20])
            raise OSError(28, "No space left on device")

        monkeypatch.setattr(shutil, "copyfile", killed)
        with pytest.raises(OSError):
            await bench.start()
        monkeypatch.setattr(shutil, "copyfile", real)
        plugin = await bench.start()
        assert plugin._feeds_from_bot(CHAT_A) == [("https://old.example/feed", "旧名字")]

    asyncio.run(main())


def test_the_moved_file_is_on_disk_before_the_original_goes(tmp_path, monkeypatch):
    async def main():
        bench = Bench(tmp_path, [])
        _files_of_0_4_3(bench.code, "https://old.example/feed")
        real = os.fsync
        synced = {}  # 文件的 inode → 它落盘时插件目录里还有什么

        def fsync(fd):
            synced[os.fstat(fd).st_ino] = [path.name for path in bench.code.iterdir()]
            real(fd)

        monkeypatch.setattr(os, "fsync", fsync)
        await bench.start()
        for name in (STATE, BOT_FEEDS):
            assert name in synced[(bench.data / name).stat().st_ino]

    asyncio.run(main())


def test_an_odd_entry_in_a_hand_edited_file_costs_only_itself(tmp_path, server, caplog):
    """该是对象的地方写成了字符串、数字或 null：其余的订阅、已见列表与等着的条目照读。"""
    url = server.url("/feed")
    server.pages["/feed"] = rss(item(2), item(1))

    async def main():
        bench = Bench(tmp_path, [])
        bench.data.mkdir()
        feed = {"url": url, "name": "源", "added_at": ""}
        waiting = {"id": "id-0", "title": "条目0", "feed_name": "源", "feed_url": url}
        seen = {"seen_ids": ["id-1"], "items": [None, "手写的"], "initialized": True}
        state = {"feeds": {url: seen, "https://typed.example/": "手写的"}, "pending": {CHAT_A: [7, waiting]}}
        streams = {CHAT_A: {"feeds": ["https://typed.example/", feed]}, CHAT_B: None}
        (bench.data / STATE).write_text(json.dumps(state))
        (bench.data / BOT_FEEDS).write_text(json.dumps({"version": 1, "streams": streams}))
        plugin = await bench.start()
        assert plugin._feeds_from_bot(CHAT_A) == [(url, "源")]
        assert "当前没有" in (await plugin.handle_query_rss_feeds(stream_id=CHAT_A))["content"]
        await plugin._poll_once()
        text = bench.host.texts(CHAT_A)
        assert "条目0" in text and "条目2" in text and "条目1" not in text
        assert not list(bench.data.glob("*.broken-*")) and "不是对象" in caplog.text

    asyncio.run(main())


def test_the_state_file_keeps_the_shape_0_4_3_reads(tmp_path, server):
    server.pages["/feed"] = rss(item(1))
    url = server.url("/feed")

    async def main():
        bench = Bench(tmp_path, [(CHAT_A, url)])
        await (await bench.start())._poll_once()
        state = json.loads((bench.data / STATE).read_text())["feeds"][url]
        assert state["initialized"] is True and state["seen_ids"] == ["id-1"]
        assert set(state["items"][0]) == {
            "id", "title", "link", "summary", "published", "feed_name", "feed_url",
            "timestamp",  # 0.4.3 按名字读，多出的不看
        }
        assert state["last_fetch"].endswith("+00:00")

    asyncio.run(main())


def test_a_long_id_of_0_4_3_is_stored_short_and_does_not_come_again(tmp_path, server):
    """Google 新闻的 ID 有 914 字。0.4.3 照原样记下，现在换成摘要值：记过的不能因此再来一遍。"""
    url = server.url("/feed")
    old, new = ("CBMi" + letter * 910 for letter in "ab")
    server.pages["/feed"] = rss(*(f"<item><title>{ident[4]}</title><guid>{ident}</guid></item>" for ident in (new, old)))

    async def main():
        bench = Bench(tmp_path, [(CHAT_A, url)])
        bench.data.mkdir()
        state = {"seen_ids": [old], "items": [], "last_fetch": "", "initialized": True}
        (bench.data / STATE).write_text(json.dumps({"feeds": {url: state}}))
        for _ in range(2):
            await (await bench.start())._poll_once()
        [(_, text)] = bench.host.appended
        assert "### b" in text and "### a" not in text
        stored = json.loads((bench.data / STATE).read_text())["feeds"][url]
        ids = stored["seen_ids"] + [entry["id"] for entry in stored["items"]]
        assert len(set(ids)) == 2 and max(map(len, ids)) < 100

    asyncio.run(main())


def test_the_state_file_is_written_beside_the_loop_and_in_order(tmp_path, monkeypatch):
    """第一次写盘卡在 fsync 上：循环照样转，后一次等它写完再写，卸载插件也等。"""
    release = threading.Event()
    calls = []
    real = os.fsync

    def slow(fd):
        calls.append(fd)
        if len(calls) == 1:
            release.wait(5)
        real(fd)

    async def main():
        bench = Bench(tmp_path, [])
        plugin = await bench.start()
        monkeypatch.setattr(os, "fsync", slow)
        first = asyncio.create_task(plugin._state.save())
        await asyncio.sleep(0)
        plugin._state.queue(CHAT_A, [RssItem("1", "t", "l", "s", "d", "n", "u")], max_per_feed=5)
        second = asyncio.create_task(plugin._state.save())
        unload = asyncio.create_task(plugin.on_unload())
        await asyncio.sleep(0.2)
        assert not first.done() and not second.done() and not unload.done()
        second.cancel()  # 还在排队就被取消的那一次也照样写完：里面是投递过的记录
        await asyncio.sleep(0)
        release.set()
        await asyncio.wait([first, second, unload])
        assert [item.id for item in RssState(bench.data / STATE).pending(CHAT_A)] == ["1"] and len(calls) == 2

    asyncio.run(main())
