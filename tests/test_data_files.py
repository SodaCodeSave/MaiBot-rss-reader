"""rss_state.json 与 rss_bot_feeds.json：在哪里、读不出来时、与 0.4.3 互换。"""

import asyncio
import json
import shutil
from pathlib import Path

import pytest

from conftest import CHAT_A, Bench, item, rss
from plugin import RssState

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
    state.save()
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
        state.save()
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
