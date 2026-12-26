import asyncio
from pathlib import Path

from plugin import RssItem, RssState

FEED = "http://example/feed"


def _items(*numbers: int) -> list[RssItem]:
    return [RssItem(f"id-{n}", "t", f"http://example/{n}", "s", "2025-01-01", "测试源", FEED) for n in numbers]


def _update(state: RssState, *numbers: int, max_seen_ids: int = 500) -> list[str]:
    items = _items(*numbers)
    return [item.id for item in state.update_feed(FEED, items, [item.id for item in items], max_seen_ids=max_seen_ids)]


def test_first_poll_establishes_baseline_without_new_items(tmp_path: Path):
    state = RssState(tmp_path / "rss_state.json")
    assert _update(state, 1, 2) == []
    assert _update(state, 1, 2, 3) == ["id-3"]
    assert _update(state, 1, 2, 3) == []


def test_state_persists(tmp_path: Path):
    path = tmp_path / "rss_state.json"
    state = RssState(path)
    _update(state, 1)
    asyncio.run(state.save())
    again = RssState(path)
    assert again.get_cached_items(FEED) == _items(1)
    assert _update(again, 1, 2) == ["id-2"]


def test_the_ids_forgotten_first_are_those_gone_the_longest(tmp_path: Path):
    """0.4.3 忘掉的是哪些全看运气：刚离开的条目回到源里，就再来一遍。"""
    state = RssState(tmp_path / "rss_state.json")
    for number in range(200):
        _update(state, number, number + 1, max_seen_ids=50)
    seen = state.get_feed_state(FEED).seen_ids
    assert len(seen) == 50
    assert _update(state, *range(151, 201), max_seen_ids=50) == []


def test_an_item_that_stays_is_not_forgotten(tmp_path: Path):
    """置顶的条目一直在源里：后面来的再多，它也不算新的。"""
    state = RssState(tmp_path / "rss_state.json")
    _update(state, 0, 1, max_seen_ids=50)
    for number in range(2, 200):
        assert _update(state, 0, number, max_seen_ids=50) == [f"id-{number}"]


def test_the_baseline_keeps_the_newest_ids_and_all_that_are_shown(tmp_path: Path):
    """源比上限还长：忘掉的是最旧的，拉到的条目（热榜的前几名可以比谁都旧）一个也不忘。"""
    state = RssState(tmp_path / "rss_state.json")
    ids = [f"id-{n}" for n in range(60)]
    assert state.update_feed(FEED, _items(0, 1, 99), ids[:50], max_seen_ids=50) == []
    assert sorted(state.get_feed_state(FEED).seen_ids) == sorted([*ids[:49], "id-99"])


def test_only_the_first_poll_marks_the_whole_feed_as_seen(tmp_path: Path):
    """热榜：后来才上榜的先排在没拉到的地方，爬进前几名时照样算新的。"""
    state = RssState(tmp_path / "rss_state.json")
    assert state.update_feed(FEED, _items(0), ["id-0", "id-1"], max_seen_ids=50) == []
    assert state.update_feed(FEED, _items(0), ["id-0", "id-1", "id-2"], max_seen_ids=50) == []
    assert state.update_feed(FEED, _items(2, 1, 0), ["id-2", "id-1", "id-0"], max_seen_ids=50) == _items(2)


def test_the_seen_list_is_bounded_even_when_a_feed_shows_as_many(tmp_path: Path):
    state = RssState(tmp_path / "rss_state.json")
    for start in range(0, 500, 100):
        _update(state, *range(start, start + 100), max_seen_ids=50)
    assert len(state.get_feed_state(FEED).seen_ids) == 100
