import asyncio
from pathlib import Path

from plugin import RssItem, RssState

FEED = "http://example/feed"


def _items(*numbers: int) -> list[RssItem]:
    return [RssItem(f"id-{n}", "t", f"http://example/{n}", "s", "2025-01-01", "测试源", FEED) for n in numbers]


def _update(state: RssState, *numbers: int, max_seen_ids: int = 500) -> list[str]:
    return [item.id for item in state.update_feed(FEED, _items(*numbers), max_seen_ids=max_seen_ids)]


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


def test_the_seen_list_is_bounded_even_when_a_feed_shows_as_many(tmp_path: Path):
    state = RssState(tmp_path / "rss_state.json")
    for start in range(0, 500, 100):
        _update(state, *range(start, start + 100), max_seen_ids=50)
    assert len(state.get_feed_state(FEED).seen_ids) == 100
