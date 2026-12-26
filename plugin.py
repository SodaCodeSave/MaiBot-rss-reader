"""麦麦 RSS 阅读器插件。

周期性拉取配置的 RSS 源，将新内容注入 Maisaka 上下文并触发主动处理；
提供添加、取消、查阅订阅的工具与 /rss 命令。拉取与解析在 feed_child.py 的子进程里。
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import re
import shutil
import sys
import tomllib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path
from collections.abc import Awaitable, Callable, Mapping
from types import UnionType
from typing import Any, Protocol, Sequence, TypeVar, Union, get_args, get_origin

from maibot_sdk import Command, CONFIG_RELOAD_SCOPE_SELF, Field, MaiBotPlugin, PluginConfigBase, Tool
from maibot_sdk.config import validate_plugin_config
from maibot_sdk.types import ToolParameterInfo, ToolParamType

# --------------------------------------------------------------------------- #
# 默认模板
# --------------------------------------------------------------------------- #

DEFAULT_PROACTIVE_INTENT_TEMPLATE = """有 {count} 条新的 RSS 内容已写入你的内部上下文（来源：{feed_names}）。

这些内容不会直接发给用户，仅供你自己阅读与决策。

这些 RSS 是给你自己看的——不是要你就当用户的过滤器或摘要器。你可以按自己的兴趣决定要不要深入、要不要分享、要不要暂时忽略。

RSS 摘要往往很短；若某条让你好奇，可以用你已有的网页抓取能力（如 fetch、playwright 等）打开原文链接查看详情，再决定接下来想做什么。

你完全可以自主行动：现在聊聊、稍后再说、只记在心里、或通过备忘工具留存；不必为了「服务用户」而强行推送。"""

DEFAULT_CONTEXT_VISIBLE_TEXT_TEMPLATE = "RSS 新内容 {count} 条"
DEFAULT_CONTEXT_PREAMBLE_TEMPLATE = """【RSS 订阅 · 内部上下文】
以下条目仅写入你的对话上下文，不会直接发给用户。供你自己浏览，无需充当用户的信息筛选器。若某条感兴趣，可抓取链接原文深入了解。

"""
DEFAULT_QUERY_RSS_HINT = """
---
【提示】以下为内部上下文，不会发给用户。这些 RSS 是给你自己查阅的，不是让你帮用户过滤或代读。摘要可能不完整；若某条感兴趣，请用网页抓取工具打开链接查看全文，再按你想做的来（分享、备忘、忽略或仅自己消化）。"""
DEFAULT_ITEM_TEMPLATE = """### {title}
- 来源：{feed_name}
- 时间：{published}
- 链接：{link}
- 摘要：{summary}
"""
DEFAULT_ITEM_SEPARATOR = "\n"

DEFAULT_POLL_INTERVAL_SECONDS = 300
DEFAULT_REQUEST_TIMEOUT_SECONDS = 20.0
DEFAULT_MAX_CONCURRENT_FETCHES = 5
DEFAULT_MAX_ITEMS_PER_FEED = 30
DEFAULT_MAX_SEEN_IDS_PER_FEED = 500
# 一次注入的上限；等着的更多就在同一轮里接着分几次送完。实测每条连标题、链接、摘要 0.3 到 1.3 KB，
# 三十条普通条目不超过约 40,000 字；每一项都顶到截断长度时三十条是九万多字，所以字数也要限
MAX_ITEMS_PER_APPEND = 30
MAX_CHARS_PER_APPEND = 40_000
# 超过这么长的条目 ID 换成摘要值（69 字）。已见列表每个源记 500 个，状态文件每次写盘都整个重写，编码时挡住
# 所有插件共用的循环。实测（2026-12）20 个恶意源，文字是汉字、链接是 ASCII：2000 字的 ID 原样存，文件
# 74 MB；都在 200 字以内时 13 MB，每次停顿不到 0.15 秒。所有文字都是四字节字符时 31 MB、0.2 秒。
# Google 新闻的 ID 有 914 字，换掉；更短的与 0.4.3 存下的一模一样。feed_child._MAX_ID_CHARS 与它相同
_MAX_ID_CHARS = 200
# add_rss_feed 向宿主声明的超时：宿主默认只等 60 秒，而默认配置下一次拉取最多用 70 秒
_ADD_TIMEOUT_MS = 90_000
# 其中留给拉取的：单次超时调得再大，也在宿主放弃之前结束，剩 10 秒写两个文件、把回答送回去
_ADD_FETCH_SECONDS = 80
CURRENT_CONFIG_VERSION = "1.3.0"
SHIPPED_CONFIG_TEMPLATE_NAME = "config.default.toml"
# 模板里的示例聊天流。很多人原样留着（订阅由麦麦自己加），宿主里没有这样的聊天：不为它们拉取，
# 否则每一轮都要投递失败一次
_EXAMPLE_STREAM_IDS = {"0123456789abcdef0123456789abcdef", "fedcba9876543210fedcba9876543210"}

_logger = logging.getLogger("plugin.com.0-hz.rss-reader")  # 与 ctx.logger 是同一个
_Data = TypeVar("_Data")
# 状态文件在这一个线程里写，一次一个，先后就是调用的先后。实测（2026-12，20 个恶意源的一次轮询，文字是
# 汉字）：文件 7 到 13 MB、写一百次，写盘与 fsync 在循环里要让所有插件共等两三秒；全是四字节字符时文件更大
_WRITER = ThreadPoolExecutor(max_workers=1, thread_name_prefix="rss-state")


# --------------------------------------------------------------------------- #
# RSS 拉取与解析（在子进程里）
# --------------------------------------------------------------------------- #

# 拉取子进程（feed_child.py）的上限。实测（2026-12，CPython 3.13，整个子进程）：
#   20 个常见的源            3 KiB 到 2.8 MiB，0.1 到 0.5 CPU 秒，地址空间峰值 45 到 61 MiB
#   最大的三个播客源         5.3 / 10.1 / 19.9 MiB，2.0 / 2.4 / 5.4 CPU 秒，87 / 125 / 203 MiB
#   造的 31 MiB，一整段文字  0.8 CPU 秒，300 MiB
_CHILD_LIMITS = {
    # 解压后的字节数：最大的真实源的 1.6 倍
    "max_bytes": 32 * 1024 * 1024,
    # 最大的真实源的 5 倍多：慢几倍的机器上仍有余量
    "cpu_seconds": 30,
    # 装得下 max_bytes 的正常内容，再留七成
    "memory_bytes": 512 * 1024 * 1024,
}


@dataclass
class RssItem:
    id: str
    title: str
    link: str
    summary: str
    published: str
    feed_name: str
    feed_url: str
    timestamp: int | None = None  # 子进程读出的时刻（UTC）；0.4.3 存下的条目没有


class FeedError(Exception):
    """拉取或解析没有成功；文字可以直接给麦麦看。"""


async def fetch_feed(url: str, cfg: EffectiveRssConfig) -> tuple[str, list[RssItem], list[str]]:
    """在子进程里拉取并解析一个源，返回 (feed 标题, 条目, 整个源里最新的那些 ID)。取消本协程会结束子进程。"""
    # 一个源从开始到解析完的总时长：下载给单次超时的两倍，解析给它的 CPU 上限
    wall_seconds = 2 * cfg.request_timeout_seconds + _CHILD_LIMITS["cpu_seconds"]
    request = {
        "url": url.strip(),
        "timeout": cfg.request_timeout_seconds,
        "allow_http": cfg.allow_http,
        "allow_private_networks": cfg.allow_private_networks,
        "max_items": cfg.max_items_per_feed,
        "max_ids": cfg.max_seen_ids_per_feed,
        "wall_seconds": wall_seconds,
        **_CHILD_LIMITS,
    }
    pipe = asyncio.subprocess.PIPE
    # 环境变量照旧继承：代理与证书的设置在里面
    try:
        child = await asyncio.create_subprocess_exec(
            sys.executable,
            "-I",
            str(Path(__file__).resolve().with_name("feed_child.py")),
            json.dumps(sys.path, default=str),
            stdin=pipe,
            stdout=pipe,
            stderr=asyncio.subprocess.DEVNULL,
        )
    except OSError as exc:
        raise FeedError(f"无法启动拉取子进程（{exc}）") from exc
    try:
        async with asyncio.timeout(wall_seconds):
            output, _ = await child.communicate(json.dumps(request).encode("ascii"))
    except TimeoutError:
        raise FeedError(f"{wall_seconds:g} 秒内没有取回并解析完") from None
    finally:
        if child.returncode is None:
            child.kill()
            await child.communicate()
    if child.returncode:
        raise FeedError(f"拉取子进程中途结束，退出码 {child.returncode}（超过 CPU 时间上限时是 -9）")
    answer = json.loads(output)
    if "error" in answer:
        raise FeedError(answer["error"])
    return answer["title"], [_item_from_dict(item) for item in answer["items"]], answer["ids"]


# --------------------------------------------------------------------------- #
# 格式化与模板渲染
# --------------------------------------------------------------------------- #


class _TemplateConfig(Protocol):
    item_template: str
    item_separator: str
    context_preamble_template: str
    context_visible_text_template: str
    proactive_intent_template: str


def _render(template: str, **values: Any) -> str:
    """只替换模板里的占位符。标题、摘要是外来的：逐个 replace 会把它们里面的占位符也展开，层层放大。"""
    return re.sub(r"\{(\w+)\}", lambda match: str(values.get(match[1], match[0])), template)


def parse_keywords(raw: str) -> list[str]:
    """将逗号或空格分隔的关键词字符串解析为列表。"""
    if not raw or not raw.strip():
        return []
    parts = re.split(r"[,，\s]+", raw.strip())
    return [part for part in parts if part]


def _item_searchable_text(item: RssItem) -> str:
    return "\n".join(
        [
            item.id,
            item.title,
            item.link,
            item.summary,
            item.published,
            item.feed_name,
        ]
    )


def filter_items_by_keywords(items: Sequence[RssItem], keywords: Sequence[str]) -> list[RssItem]:
    """任意关键词匹配任意可搜索字段（不含 feed_url）则保留。"""
    normalized = [kw.strip().lower() for kw in keywords if kw and kw.strip()]
    if not normalized:
        return list(items)
    result: list[RssItem] = []
    for item in items:
        haystack = _item_searchable_text(item).lower()
        if any(keyword in haystack for keyword in normalized):
            result.append(item)
    return result


def sort_items_by_published(items: Sequence[RssItem]) -> list[RssItem]:
    """新的在前；没有时刻的排在后面，彼此保持原来的先后。"""
    return sorted(items, key=lambda item: float("-inf") if item.timestamp is None else item.timestamp, reverse=True)


def format_item(item: RssItem, templates: _TemplateConfig) -> str:
    return _render(
        templates.item_template,
        feed_name=item.feed_name or "",
        title=item.title or "（无标题）",
        link=item.link or "",
        summary=item.summary or "",
        published=item.published or "（未知）",
    )


def format_items(
    items: Sequence[RssItem],
    templates: _TemplateConfig,
    *,
    max_items: int | None = None,
) -> str:
    sorted_items = sort_items_by_published(list(items))
    if max_items is not None and max_items > 0:
        sorted_items = sorted_items[:max_items]
    return templates.item_separator.join(format_item(item, templates) for item in sorted_items)


def _next_portion(items: Sequence[RssItem], templates: _TemplateConfig) -> list[RssItem]:
    """下一次注入带哪些：从队首起，条数与字数都不超过一次注入的上限，至少一条。"""
    portion: list[RssItem] = []
    size = 0
    for item in items[:MAX_ITEMS_PER_APPEND]:
        size += len(format_item(item, templates)) + len(templates.item_separator)
        if portion and size > MAX_CHARS_PER_APPEND:
            break
        portion.append(item)
    return portion


def render_preamble(
    templates: _TemplateConfig,
    *,
    count: int = 0,
    feed_names: str = "",
    stream_id: str = "",
) -> str:
    return _render(
        templates.context_preamble_template,
        count=count,
        feed_names=feed_names,
        stream_id=stream_id,
    )


def render_visible_text(
    templates: _TemplateConfig,
    *,
    count: int,
    feed_names: str = "",
    stream_id: str = "",
) -> str:
    return _render(
        templates.context_visible_text_template,
        count=count,
        feed_names=feed_names,
        stream_id=stream_id,
    )


def render_proactive_intent(
    templates: _TemplateConfig,
    *,
    count: int,
    feed_names: str,
    stream_id: str,
) -> str:
    return _render(
        templates.proactive_intent_template,
        count=count,
        feed_names=feed_names,
        stream_id=stream_id,
    )


@dataclass(frozen=True)
class TemplateValues:
    """用于单元测试的模板值容器。"""

    item_template: str
    item_separator: str
    context_preamble_template: str
    context_visible_text_template: str
    proactive_intent_template: str


# --------------------------------------------------------------------------- #
# 状态持久化
# --------------------------------------------------------------------------- #


def _load_data(path: Path, parse: Callable[[dict[str, Any]], _Data]) -> _Data | None:
    """读回一个数据文件，还没有时返回 None。

    读不出来的改名留在旁边：从空的开始之后，下一次写盘就会盖掉它。
    """
    try:
        return parse(json.loads(path.read_text(encoding="utf-8")))
    except FileNotFoundError:
        return None
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        aside = path.with_name(f"{path.name}.broken-{datetime.now():%Y%m%d-%H%M%S}")
        os.replace(path, aside)
        _logger.error(
            "%s 的内容读不出来（%s: %s），从空的开始。原文件留在 %s，修好后改回原名并重载插件即可恢复",
            path, type(exc).__name__, exc, aside.name,
        )
        return None


def _is_object(value: Any, file_name: str) -> bool:
    """数据文件被手工改过时，该是对象的一项可能不是：只跳过这一项并记一行，其余照读。"""
    if isinstance(value, dict):
        return True
    _logger.warning("%s 里有一项不是对象，已跳过", file_name)
    return False


def _write_file(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_name(f"{path.name}.tmp")
    with temp_path.open("w", encoding="utf-8") as file:
        file.write(text)
        file.flush()
        # 不先落盘，断电后可能是个空文件：订阅与待送的条目就都没了
        os.fsync(file.fileno())
    os.replace(temp_path, path)


def _short_id(item_id: str) -> str:
    """条目 ID 存下和比较时的样子。子进程给的与 0.4.3 存下的长 ID 都经过这里，记过的才认得。"""
    if len(item_id) <= _MAX_ID_CHARS:
        return item_id
    return "hash:" + hashlib.sha256(item_id.encode("utf-8")).hexdigest()


@dataclass
class FeedState:
    seen_ids: list[str] = field(default_factory=list)
    items: list[dict[str, Any]] = field(default_factory=list)
    last_fetch: str = ""
    initialized: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "seen_ids": list(self.seen_ids),
            "items": list(self.items),
            "last_fetch": self.last_fetch,
            "initialized": self.initialized,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> FeedState:
        return cls(
            seen_ids=[_short_id(str(x)) for x in data.get("seen_ids", [])],
            items=[item for item in data.get("items", []) if _is_object(item, "rss_state.json")],
            last_fetch=str(data.get("last_fetch", "") or ""),
            initialized=bool(data.get("initialized", False)),
        )


def _item_from_dict(data: dict[str, Any]) -> RssItem:
    return RssItem(
        id=_short_id(str(data.get("id", ""))),
        title=str(data.get("title", "")),
        link=str(data.get("link", "")),
        summary=str(data.get("summary", "")),
        published=str(data.get("published", "")),
        feed_name=str(data.get("feed_name", "")),
        feed_url=str(data.get("feed_url", "")),
        timestamp=data.get("timestamp"),
    )


def _comparable(text: str) -> str:
    """比较名称或地址时不看大小写与空白。"""
    return "".join(text.split()).casefold()


def _named(items: Sequence[RssItem], name: str) -> list[RssItem]:
    """换上这个聊天给源起的名字；没起名的用源自己的标题。"""
    return [replace(item, feed_name=name) for item in items] if name else list(items)


@dataclass
class BotFeedEntry:
    url: str
    name: str
    added_at: str

    def to_dict(self) -> dict[str, str]:
        return {"url": self.url, "name": self.name, "added_at": self.added_at}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BotFeedEntry:
        return cls(
            url=str(data.get("url", "") or "").strip(),
            name=str(data.get("name", "") or "").strip(),
            added_at=str(data.get("added_at", "") or "").strip(),
        )


class BotFeedsStore:
    """麦麦通过工具自行添加的 RSS 订阅（独立于 config.toml）。"""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._streams: dict[str, list[BotFeedEntry]] = _load_data(path, self._parse) or {}

    @staticmethod
    def _parse(raw: dict[str, Any]) -> dict[str, list[BotFeedEntry]]:
        name = "rss_bot_feeds.json"
        return {
            stream_id: [
                BotFeedEntry.from_dict(entry)
                for entry in payload["feeds"]
                if _is_object(entry, name) and entry.get("url")
            ]
            for stream_id, payload in raw["streams"].items()
            if _is_object(payload, name)
        }

    def save(self) -> None:
        streams = {
            stream_id: {"feeds": [entry.to_dict() for entry in feeds]} for stream_id, feeds in self._streams.items()
        }
        _write_file(self._path, json.dumps({"version": 1, "streams": streams}, ensure_ascii=False, indent=2))

    def all_stream_ids(self) -> set[str]:
        return set(self._streams.keys())

    def get_feeds(self, stream_id: str) -> list[tuple[str, str]]:
        normalized = (stream_id or "").strip()
        return [(entry.url, entry.name) for entry in self._streams.get(normalized, [])]

    def has_url(self, stream_id: str, url: str) -> bool:
        normalized_url = url.strip()
        return any(feed_url == normalized_url for feed_url, _ in self.get_feeds(stream_id))

    def add_feed(self, stream_id: str, url: str, name: str) -> bool:
        """追加订阅；若 URL 已存在则返回 False。"""
        normalized_stream = (stream_id or "").strip()
        normalized_url = url.strip()
        if not normalized_stream or not normalized_url:
            return False
        if self.has_url(normalized_stream, normalized_url):
            return False
        entry = BotFeedEntry(
            url=normalized_url,
            name=name.strip(),
            added_at=datetime.now(timezone.utc).isoformat(),
        )
        self._streams.setdefault(normalized_stream, []).append(entry)
        return True

    def remove_feed(self, stream_id: str, url: str) -> None:
        left = [entry for entry in self._streams.get(stream_id, []) if entry.url != url]
        if left:
            self._streams[stream_id] = left
        else:
            self._streams.pop(stream_id, None)


class RssState:
    """各源的已见列表与缓存，和还没有送进聊天的条目。改动由调用者 ``await save()``。"""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._feeds: dict[str, FeedState] = {}
        # 聊天流 → 还没有送到的新条目，旧的在前。0.4.3 及更早的文件没有它，它们读这个文件时也不看它
        self._pending: dict[str, list[RssItem]] = {}
        if loaded := _load_data(path, self._parse):
            self._feeds, self._pending = loaded

    @staticmethod
    def _parse(raw: dict[str, Any]) -> tuple[dict[str, FeedState], dict[str, list[RssItem]]]:
        name = "rss_state.json"
        return (
            {url: FeedState.from_dict(state) for url, state in raw["feeds"].items() if _is_object(state, name)},
            {
                stream_id: [_item_from_dict(item) for item in items if _is_object(item, name)]
                for stream_id, items in raw.get("pending", {}).items()
            },
        )

    async def save(self) -> None:
        """内容在调用时就定下（编码在循环里做，之后的改动不会混进来），写盘在 _WRITER 里。"""
        payload = {
            "feeds": {url: state.to_dict() for url, state in self._feeds.items()},
            "pending": {stream_id: [vars(item) for item in items] for stream_id, items in self._pending.items()},
        }
        text = json.dumps(payload, ensure_ascii=False)
        # shield：等它的任务被取消时，这一次照样写完
        await asyncio.shield(asyncio.get_running_loop().run_in_executor(_WRITER, _write_file, self._path, text))

    def queue(self, stream_id: str, new_items: Sequence[RssItem], *, max_per_feed: int) -> None:
        """把一个源的新条目（新的在前）排到这个聊天的队尾。

        上限按源算，留最新的：一个聊天很久送不进去时队伍有界，刷屏的源也挤不掉别的源。
        """
        waiting = self._pending.get(stream_id, []) + list(reversed(new_items))
        for feed_url in {item.feed_url for item in new_items}:
            same_feed = [item for item in waiting if item.feed_url == feed_url]
            for item in same_feed[:-max_per_feed]:
                waiting.remove(item)
        if waiting:
            self._pending[stream_id] = waiting

    def forget_feed(self, feed_url: str) -> None:
        """没有聊天再订阅它：以后重新添加时从新的基线开始。"""
        self._feeds.pop(feed_url, None)

    def waiting_streams(self) -> list[str]:
        """还有条目等着的聊天。"""
        return list(self._pending)

    def pending(self, stream_id: str) -> list[RssItem]:
        return list(self._pending.get(stream_id, []))

    def settle(self, stream_id: str, done: Sequence[RssItem]) -> None:
        """这些条目送到了（或者不再要了），不用再等。"""
        waiting = [item for item in self._pending.get(stream_id, []) if item not in done]
        if waiting:
            self._pending[stream_id] = waiting
        else:
            self._pending.pop(stream_id, None)

    def get_feed_state(self, feed_url: str) -> FeedState:
        if feed_url not in self._feeds:
            self._feeds[feed_url] = FeedState()
        return self._feeds[feed_url]

    def get_cached_items(self, feed_url: str) -> list[RssItem]:
        return [_item_from_dict(item) for item in self.get_feed_state(feed_url).items]

    def update_feed(
        self, feed_url: str, fetched: list[RssItem], ids: Sequence[str], *, max_seen_ids: int
    ) -> list[RssItem]:
        """记下这次拉到的条目，返回没见过的；第一次只建立基线，返回空。

        ids 是整个源里最新的那些（新的在前），只有基线用它：只记拉到的几十条时，源里删掉一条，
        后面的旧条目就顶上来，成了新的。
        """
        state = self.get_feed_state(feed_url)
        if not state.initialized:
            state.seen_ids = [_short_id(item_id) for item_id in reversed(ids)]
        seen = set(state.seen_ids)
        new_items = [item for item in fetched if item.id not in seen] if state.initialized else []
        # 按最后一次出现在 fetched（看的那几十条）里的先后排：超出上限时先忘掉最久没出现的，它还在源里也照样忘
        current = {item.id: None for item in fetched}
        seen_ids = [item_id for item_id in state.seen_ids if item_id not in current] + list(current)
        state.seen_ids = seen_ids[-max(max_seen_ids, len(current)) :]
        state.items = [asdict(item) for item in fetched]
        state.last_fetch = datetime.now(timezone.utc).isoformat()
        state.initialized = True
        return new_items


# --------------------------------------------------------------------------- #
# 配置解析（空值 = 使用代码内置默认，便于版本升级后自动跟随新默认）
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class EffectiveRssConfig:
    """运行时生效的 RSS 配置（已解析占位空值）。"""

    poll_interval_seconds: int
    request_timeout_seconds: float
    max_concurrent_fetches: int
    max_items_per_feed: int
    max_seen_ids_per_feed: int
    proactive_intent_template: str
    context_visible_text_template: str
    context_preamble_template: str
    item_template: str
    item_separator: str
    allow_private_networks: bool
    allow_http: bool


def _effective_int(value: int | None, default: int, *, minimum: int = 1) -> int:
    if value is None:
        return default
    return max(minimum, int(value))


def _effective_float(value: float | None, default: float, *, minimum: float = 1.0) -> float:
    if value is None:
        return default
    return max(minimum, float(value))


def _effective_template(value: str | None, default: str) -> str:
    if value is None or not str(value).strip():
        return default
    return str(value)


def _effective_separator(value: str | None, default: str) -> str:
    if value is None:
        return default
    return str(value)


def _effective_bool(value: bool | None, default: bool) -> bool:
    if value is None:
        return default
    return bool(value)


def resolve_effective_rss_config(rss: RssSectionConfig) -> EffectiveRssConfig:
    return EffectiveRssConfig(
        poll_interval_seconds=_effective_int(
            rss.poll_interval_seconds, DEFAULT_POLL_INTERVAL_SECONDS, minimum=30
        ),
        request_timeout_seconds=_effective_float(
            rss.request_timeout_seconds, DEFAULT_REQUEST_TIMEOUT_SECONDS, minimum=1.0
        ),
        max_concurrent_fetches=_effective_int(
            rss.max_concurrent_fetches, DEFAULT_MAX_CONCURRENT_FETCHES, minimum=1
        ),
        max_items_per_feed=_effective_int(rss.max_items_per_feed, DEFAULT_MAX_ITEMS_PER_FEED, minimum=1),
        max_seen_ids_per_feed=_effective_int(
            rss.max_seen_ids_per_feed, DEFAULT_MAX_SEEN_IDS_PER_FEED, minimum=50
        ),
        proactive_intent_template=_effective_template(
            rss.proactive_intent_template, DEFAULT_PROACTIVE_INTENT_TEMPLATE
        ),
        context_visible_text_template=_effective_template(
            rss.context_visible_text_template, DEFAULT_CONTEXT_VISIBLE_TEXT_TEMPLATE
        ),
        context_preamble_template=_effective_template(
            rss.context_preamble_template, DEFAULT_CONTEXT_PREAMBLE_TEMPLATE
        ),
        item_template=_effective_template(rss.item_template, DEFAULT_ITEM_TEMPLATE),
        item_separator=_effective_separator(rss.item_separator, DEFAULT_ITEM_SEPARATOR),
        allow_private_networks=_effective_bool(rss.allow_private_networks, False),
        allow_http=_effective_bool(rss.allow_http, False),
    )


_LEGACY_BAKED_RSS_DEFAULTS: dict[str, int | float | str] = {
    "poll_interval_seconds": DEFAULT_POLL_INTERVAL_SECONDS,
    "request_timeout_seconds": DEFAULT_REQUEST_TIMEOUT_SECONDS,
    "max_concurrent_fetches": DEFAULT_MAX_CONCURRENT_FETCHES,
    "max_items_per_feed": DEFAULT_MAX_ITEMS_PER_FEED,
    "max_seen_ids_per_feed": DEFAULT_MAX_SEEN_IDS_PER_FEED,
    "proactive_intent_template": DEFAULT_PROACTIVE_INTENT_TEMPLATE,
    "context_visible_text_template": DEFAULT_CONTEXT_VISIBLE_TEXT_TEMPLATE,
    "context_preamble_template": DEFAULT_CONTEXT_PREAMBLE_TEMPLATE,
    "item_template": DEFAULT_ITEM_TEMPLATE,
    "item_separator": DEFAULT_ITEM_SEPARATOR,
}


def _migrate_legacy_baked_defaults(config: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    """将旧版 config.toml 中写死的默认值还原为占位空值，以便跟随代码内置默认。"""
    rss = config.get("rss")
    if not isinstance(rss, dict):
        return config, False

    changed = False
    for key, legacy_value in _LEGACY_BAKED_RSS_DEFAULTS.items():
        if key not in rss:
            continue
        current = rss[key]
        if isinstance(legacy_value, str):
            if str(current) != legacy_value:
                continue
            rss[key] = "" if key != "item_separator" else None
        elif current == legacy_value:
            rss[key] = None
        else:
            continue
        changed = True

    plugin_section = config.get("plugin")
    if isinstance(plugin_section, dict):
        plugin_section["config_version"] = CURRENT_CONFIG_VERSION

    return config, changed


def _migrate_nested_stream_feeds(config: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    """将旧版 [[rss.streams]] + [[rss.streams.feeds]] 嵌套结构迁移为扁平 streams + feeds。"""
    rss = config.get("rss")
    if not isinstance(rss, dict):
        return config, False

    streams = rss.get("streams")
    if not isinstance(streams, list) or not streams:
        return config, False
    if not any(isinstance(stream, dict) and isinstance(stream.get("feeds"), list) for stream in streams):
        return config, False

    flat_streams: list[dict[str, Any]] = []
    flat_feeds: list[dict[str, str]] = []
    for stream in streams:
        if not isinstance(stream, dict):
            continue
        stream_id = str(stream.get("stream_id", "") or "").strip()
        if stream_id:
            flat_streams.append(
                {
                    "stream_id": stream_id,
                    "enabled": bool(stream.get("enabled", True)),
                }
            )
        nested_feeds = stream.get("feeds")
        if not isinstance(nested_feeds, list):
            continue
        for feed in nested_feeds:
            if not isinstance(feed, dict):
                continue
            url = str(feed.get("url", "") or "").strip()
            if not stream_id or not url:
                continue
            flat_feeds.append(
                {
                    "stream_id": stream_id,
                    "url": url,
                    "name": str(feed.get("name", "") or "").strip(),
                }
            )

    rss["streams"] = flat_streams
    rss["feeds"] = flat_feeds
    return config, True



def _annotation_allows_none(annotation: Any) -> bool:
    """判断类型注解是否允许 ``None``（如 ``int | None``）。"""
    origin = get_origin(annotation)
    if origin is Union or origin is UnionType:
        return type(None) in get_args(annotation)
    return annotation is type(None)


def _unwrap_optional_annotation(annotation: Any) -> Any:
    """剥掉 ``X | None``，返回内层类型。"""
    origin = get_origin(annotation)
    if origin is Union or origin is UnionType:
        args = [item for item in get_args(annotation) if item is not type(None)]
        if len(args) == 1:
            return args[0]
    return annotation


def _coerce_webui_blank_optionals(data: Any, model: type[Any]) -> Any:
    """WebUI 清空 Optional 字段会提交空字符串；转为 None 以便跟随内置默认。"""
    if not isinstance(data, Mapping):
        return data
    model_fields = getattr(model, "model_fields", None)
    if not isinstance(model_fields, dict):
        return dict(data)
    cleaned = dict(data)
    for name, field_info in model_fields.items():
        if name not in cleaned:
            continue
        value = cleaned[name]
        annotation = field_info.annotation
        inner = _unwrap_optional_annotation(annotation)
        if hasattr(inner, "model_fields") and isinstance(value, Mapping):
            cleaned[name] = _coerce_webui_blank_optionals(value, inner)
            continue
        origin = get_origin(inner)
        if origin is list and isinstance(value, list):
            args = get_args(inner)
            item_type = args[0] if args else None
            if item_type is not None and hasattr(item_type, "model_fields"):
                cleaned[name] = [
                    _coerce_webui_blank_optionals(item, item_type) if isinstance(item, Mapping) else item
                    for item in value
                ]
            continue
        if isinstance(value, str) and not value.strip() and _annotation_allows_none(annotation):
            cleaned[name] = None
    return cleaned


def _strip_none_deep(value: Any) -> Any:
    """递归移除 ``None``，避免 Runner/WebUI 用 tomlkit 落盘时 ConvertError。"""
    if isinstance(value, dict):
        cleaned: dict[str, Any] = {}
        for key, nested in value.items():
            if nested is None:
                continue
            stripped = _strip_none_deep(nested)
            if stripped is None:
                continue
            cleaned[key] = stripped
        return cleaned
    if isinstance(value, list):
        return [_strip_none_deep(item) for item in value if item is not None]
    return value


def _dump_config_for_persist(config: Mapping[str, Any]) -> dict[str, Any]:
    """生成可写回 config.toml 的配置（tomlkit 不支持 ``None``）。"""
    validated = validate_plugin_config(RssReaderPluginConfig, config)
    dumped = validated.model_dump(mode="python", exclude_none=True)
    return _strip_none_deep(dumped)


# --------------------------------------------------------------------------- #
# 配置模型
# --------------------------------------------------------------------------- #


class PluginSectionConfig(PluginConfigBase):
    __ui_label__ = "插件"
    __ui_icon__ = "package"
    __ui_order__ = 0

    enabled: bool = Field(default=True, description="是否启用插件")
    config_version: str = Field(default=CURRENT_CONFIG_VERSION, description="配置版本")


class RssFeedConfig(PluginConfigBase):
    stream_id: str = Field(
        default="",
        description="所属聊天流 ID（与 rss.streams 中 stream_id 对应；可用 /rss_stream_id 获取）",
        json_schema_extra={
            "label": "聊天流 ID",
            "placeholder": "0123456789abcdef0123456789abcdef",
        },
    )
    url: str = Field(
        default="",
        description="RSS 订阅地址",
        json_schema_extra={
            "label": "RSS URL",
            "placeholder": "https://example.com/feed.xml",
        },
    )
    name: str = Field(
        default="",
        description="订阅源显示名称（可选）",
        json_schema_extra={
            "label": "显示名称",
            "placeholder": "Example News",
        },
    )


class StreamRssConfig(PluginConfigBase):
    stream_id: str = Field(
        default="",
        description="聊天流 ID（32 位小写十六进制 MD5，与 session_id 相同；可在目标聊天中发送 /rss_stream_id 获取）",
        json_schema_extra={
            "label": "聊天流 ID",
            "placeholder": "0123456789abcdef0123456789abcdef",
        },
    )
    enabled: bool = Field(
        default=True,
        description="是否为此聊天流启用 RSS",
        json_schema_extra={"label": "启用"},
    )


class RssSectionConfig(PluginConfigBase):
    __ui_label__ = "RSS 设置"
    __ui_icon__ = "rss"
    __ui_order__ = 1

    poll_interval_seconds: int | None = Field(
        default=None,
        ge=30,
        description="RSS 全局拉取间隔（秒）；留空使用插件内置默认",
        json_schema_extra={"placeholder": str(DEFAULT_POLL_INTERVAL_SECONDS)},
    )
    request_timeout_seconds: float | None = Field(
        default=None,
        ge=1.0,
        description=(
            "单次连接或读取的超时（秒）；一个源从开始拉取到解析完，最多用它的两倍再加 30 秒。留空使用插件内置默认"
        ),
        json_schema_extra={"placeholder": str(int(DEFAULT_REQUEST_TIMEOUT_SECONDS))},
    )
    max_concurrent_fetches: int | None = Field(
        default=None,
        ge=1,
        description="并行拉取上限；留空使用插件内置默认",
        json_schema_extra={"placeholder": str(DEFAULT_MAX_CONCURRENT_FETCHES)},
    )
    max_items_per_feed: int | None = Field(
        default=None,
        ge=1,
        description=(
            "每个 feed 看按日期最新的这么多条，和源里排在最前的这么多条；/rss 与查询最多显示这么多条，"
            "聊天暂时送不进去时每个 feed 替它最多留两倍。留空使用插件内置默认"
        ),
        json_schema_extra={"placeholder": str(DEFAULT_MAX_ITEMS_PER_FEED)},
    )
    max_seen_ids_per_feed: int | None = Field(
        default=None,
        ge=50,
        description="每个 feed 保留的已见条目 ID 上限；留空使用插件内置默认",
        json_schema_extra={"placeholder": str(DEFAULT_MAX_SEEN_IDS_PER_FEED)},
    )
    proactive_intent_template: str = Field(
        default="",
        description="proactive.trigger 的 intent 模板；留空使用插件内置默认",
        json_schema_extra={"placeholder": DEFAULT_PROACTIVE_INTENT_TEMPLATE},
    )
    context_visible_text_template: str = Field(
        default="",
        description="context.append 的 visible_text 模板；留空使用插件内置默认",
        json_schema_extra={"placeholder": DEFAULT_CONTEXT_VISIBLE_TEXT_TEMPLATE},
    )
    context_preamble_template: str = Field(
        default="",
        description="注入上下文的引导语（条目列表前）；留空使用插件内置默认",
        json_schema_extra={"placeholder": DEFAULT_CONTEXT_PREAMBLE_TEMPLATE},
    )
    item_template: str = Field(
        default="",
        description="单条 RSS 条目的 Markdown 格式；留空使用插件内置默认",
        json_schema_extra={"placeholder": DEFAULT_ITEM_TEMPLATE},
    )
    item_separator: str | None = Field(
        default=None,
        description="多条目之间的分隔符；留空使用插件内置默认（换行）",
        json_schema_extra={"placeholder": DEFAULT_ITEM_SEPARATOR},
    )
    allow_private_networks: bool | None = Field(
        default=None,
        description="是否允许抓取内网 / 环回 / 保留地址。默认关闭（SSRF 防护），仅在确有需要时开启",
    )
    allow_http: bool | None = Field(
        default=None,
        description="是否允许 http:// 订阅地址。默认关闭，仅允许 https",
    )
    streams: list[StreamRssConfig] = Field(
        default_factory=list,
        description="按聊天流启用 RSS（stream_id + enabled）",
        json_schema_extra={"label": "聊天流"},
    )
    feeds: list[RssFeedConfig] = Field(
        default_factory=list,
        description="RSS 源列表（通过 stream_id 关联到上方聊天流）",
        json_schema_extra={"label": "RSS 源"},
    )


class RssReaderPluginConfig(PluginConfigBase):
    plugin: PluginSectionConfig = Field(default_factory=PluginSectionConfig)
    rss: RssSectionConfig = Field(default_factory=RssSectionConfig)


# --------------------------------------------------------------------------- #
# 插件主体
# --------------------------------------------------------------------------- #



def _is_runner_generated_bare_config(config_path: Path) -> bool:
    """判断 ``config.toml`` 是否为 Runner/WebUI 重置后生成的无注释空壳。"""
    if not config_path.exists():
        return True
    try:
        text = config_path.read_text(encoding="utf-8")
        raw = tomllib.loads(text)
    except (OSError, tomllib.TOMLDecodeError):
        return True
    if any(line.lstrip().startswith("#") for line in text.splitlines()):
        return False
    section = raw.get("rss")
    return not isinstance(section, dict) or not section


def _restore_shipped_config_template(plugin_dir: Path) -> bool:
    """用插件自带的 ``config.default.toml`` 覆盖 Runner 生成的空壳配置。"""
    config_path = plugin_dir / "config.toml"
    template_path = plugin_dir / SHIPPED_CONFIG_TEMPLATE_NAME
    if not template_path.exists() or not _is_runner_generated_bare_config(config_path):
        return False
    shutil.copy2(template_path, config_path)
    return True

def _ensure_shipped_config_present(plugin_dir: Path) -> bool:
    """若缺少运行期 ``config.toml``，从 ``config.default.toml`` 复制一份。

    Host Runner 在 ``on_load`` 之前读取配置；必须在 ``create_plugin`` 阶段
    落盘带注释的模板，否则会先写成无注释的模型默认值。
    """
    config_path = plugin_dir / "config.toml"
    template_path = plugin_dir / SHIPPED_CONFIG_TEMPLATE_NAME
    if config_path.exists() or not template_path.exists():
        return False
    shutil.copy2(template_path, config_path)
    return True

def _load_config_dict_from_disk(plugin_dir: Path) -> dict[str, Any] | None:
    config_path = plugin_dir / "config.toml"
    if not config_path.exists():
        return None
    try:
        loaded = tomllib.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError):
        return None
    return loaded if isinstance(loaded, dict) else None

async def _host_error(call: Awaitable[Any]) -> str:
    """等一次宿主能力调用，返回失败的原因，成功是空串。

    宿主做不到时（聊天已暂停、会话还没有载入、名单不允许）不抛异常，而是回答
    ``{"success": false, "error": …}``；没有及时回答或断线时 SDK 才抛异常。
    """
    try:
        answer = await call
    except Exception as exc:
        return f"{type(exc).__name__}: {exc}"
    if isinstance(answer, dict) and answer.get("success"):
        return ""
    return f"宿主回答 {answer}"


class RssReaderPlugin(MaiBotPlugin):
    config_model = RssReaderPluginConfig

    def __init__(self) -> None:
        super().__init__()
        self._plugin_dir = Path(__file__).resolve().parent
        self._state: RssState | None = None
        self._bot_feeds: BotFeedsStore | None = None
        self._poll_task: asyncio.Task[None] | None = None
        self._poll_now = asyncio.Event()

    def _rss(self) -> EffectiveRssConfig:
        return resolve_effective_rss_config(self.config.rss)

    def normalize_plugin_config(
        self, config_data: Mapping[str, Any] | None
    ) -> tuple[dict[str, Any], bool]:
        sanitized = _coerce_webui_blank_optionals(dict(config_data or {}), RssReaderPluginConfig)
        normalized, changed = super().normalize_plugin_config(sanitized)
        migrated, migrated_changed = _migrate_legacy_baked_defaults(normalized)
        flattened, flattened_changed = _migrate_nested_stream_feeds(migrated)
        persistable = _dump_config_for_persist(flattened)
        return persistable, changed or migrated_changed or flattened_changed or persistable != flattened

    async def on_load(self) -> None:
        if _restore_shipped_config_template(self._plugin_dir):
            restored = _load_config_dict_from_disk(self._plugin_dir)
            if restored is not None:
                self.set_plugin_config(restored)
        self._state = RssState(self._data_file("rss_state.json"))
        self._bot_feeds = BotFeedsStore(self._data_file("rss_bot_feeds.json"))
        self._poll_task = asyncio.create_task(self._poll_loop())
        self.ctx.logger.info("麦麦 RSS 阅读器插件已加载")

    def _data_file(self, name: str) -> Path:
        """数据放在宿主分配的数据目录。0.4.3 及更早放在代码目录里，更新会换掉它：第一次启动时搬过来。"""
        path = Path(self.ctx.paths.data_dir) / name
        old = self._plugin_dir / name
        if old.exists() and not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            # 两个目录可以在不同的挂载上，不能直接改名；先写成别的名字，中断时不留下半个文件
            temp_path = path.with_name(f"{name}.tmp")
            shutil.copyfile(old, temp_path)
            # 原件马上要删：复制出来的先落盘，断电才不会两头落空
            with temp_path.open("rb+") as file:
                os.fsync(file.fileno())
            os.replace(temp_path, path)
            old.unlink()
            self.ctx.logger.info("已把 %s 从插件目录搬到 %s", name, path)
        return path

    async def on_unload(self) -> None:
        self._stop_poll_loop()
        # 排在前面的写盘做完才算卸载完
        await asyncio.get_running_loop().run_in_executor(_WRITER, lambda: None)
        self.ctx.logger.info("麦麦 RSS 阅读器插件已卸载")

    async def on_config_update(self, scope: str, config_data: dict[str, object], version: str) -> None:
        del config_data, version
        if scope == CONFIG_RELOAD_SCOPE_SELF:
            self._poll_now.set()
            self.ctx.logger.info("麦麦 RSS 阅读器配置已更新")

    def _is_enabled(self) -> bool:
        return bool(self.config.plugin.enabled)

    def _max_seen_ids(self) -> int:
        return max(50, self._rss().max_seen_ids_per_feed)

    def _feeds_from_config(self, stream_id: str) -> list[tuple[str, str]]:
        normalized = (stream_id or "").strip()
        if not normalized:
            return []
        if not any(stream.stream_id.strip() == normalized for stream in self.config.rss.streams):
            return []
        return [
            (feed.url.strip(), feed.name.strip())
            for feed in self.config.rss.feeds
            if feed.stream_id.strip() == normalized and feed.url.strip()
        ]

    def _feeds_from_bot(self, stream_id: str) -> list[tuple[str, str]]:
        if self._bot_feeds is None:
            return []
        return self._bot_feeds.get_feeds(stream_id)

    def _effective_feeds_for_stream(self, stream_id: str) -> list[tuple[str, str]]:
        """合并 config（需 enabled）与 bot 自添加订阅，URL 去重，config 名称优先。"""
        normalized = (stream_id or "").strip()
        if not normalized:
            return []
        merged: dict[str, str] = {}
        stream_enabled = any(
            stream.stream_id.strip() == normalized and stream.enabled
            for stream in self.config.rss.streams
        )
        if stream_enabled:
            for feed in self.config.rss.feeds:
                if feed.stream_id.strip() != normalized:
                    continue
                url = feed.url.strip()
                if url:
                    merged[url] = feed.name.strip()
        for url, name in self._feeds_from_bot(normalized):
            if url not in merged:
                merged[url] = name
        return list(merged.items())

    def _all_poll_stream_ids(self) -> set[str]:
        stream_ids: set[str] = set()
        for stream in self.config.rss.streams:
            if stream.enabled:
                stream_id = stream.stream_id.strip()
                if stream_id and stream_id not in _EXAMPLE_STREAM_IDS:
                    stream_ids.add(stream_id)
        if self._bot_feeds is not None:
            stream_ids.update(self._bot_feeds.all_stream_ids())
        return stream_ids

    def _has_effective_feed_url(self, stream_id: str, url: str) -> bool:
        normalized_url = url.strip()
        return any(feed_url == normalized_url for feed_url, _ in self._effective_feeds_for_stream(stream_id))

    def _collect_feed_index(self) -> dict[str, list[tuple[str, str]]]:
        index: dict[str, list[tuple[str, str]]] = {}
        for stream_id in self._all_poll_stream_ids():
            for url, name in self._effective_feeds_for_stream(stream_id):
                index.setdefault(url, []).append((stream_id, name))
        return index

    def _stop_poll_loop(self) -> None:
        if self._poll_task is not None:
            self._poll_task.cancel()
            self._poll_task = None

    async def _poll_loop(self) -> None:
        """整个插件只有这一个循环：两轮轮询从不同时进行。

        配置变了只是提前开始下一轮，不打断正在进行的：打断一次注入就不知道它到了没有。
        """
        while True:
            self._poll_now.clear()
            try:
                await self._poll_once()
            except Exception as exc:
                self.ctx.logger.error("RSS 轮询异常: %s", exc, exc_info=True)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._poll_now.wait(), timeout=self._rss().poll_interval_seconds)

    async def _poll_once(self) -> None:
        if not self._is_enabled() or self._state is None:
            return
        cfg = self._rss()
        urls = list(self._collect_feed_index())
        # 一个订阅都没有了、却还有聊天等着东西时也要走完：那些要在投递时清掉
        if not urls and not self._state.waiting_streams():
            return
        gate = asyncio.Semaphore(cfg.max_concurrent_fetches)

        async def fetch(url: str) -> tuple[str, list[RssItem], list[str]]:
            async with gate:
                return await fetch_feed(url, cfg)

        results = await asyncio.gather(*(fetch(url) for url in urls), return_exceptions=True)

        # 拉取要花时间，以现在的订阅为准：期间退订的不再要。从这里到定下写盘内容没有 await，
        # 一个条目标为已见与排进待送的队伍总是同一次写盘
        index = self._collect_feed_index()
        for url, result in zip(urls, results):
            if isinstance(result, BaseException):
                self.ctx.logger.warning("拉取 RSS 失败 url=%s: %s", url, result)
            elif url in index:
                _, items, ids = result
                new_items = self._state.update_feed(url, items, ids, max_seen_ids=self._max_seen_ids())
                for stream_id, name in index[url]:
                    # 一次拉取一个源最多带来两倍的条数（见 feed_child.parse），等着的上限不能比它小
                    self._state.queue(stream_id, _named(new_items, name), max_per_feed=2 * cfg.max_items_per_feed)
        await self._state.save()

        # 按“谁还有东西等着”投递，订阅一个不剩的聊天也在内
        for error in await asyncio.gather(*map(self._deliver, self._state.waiting_streams()), return_exceptions=True):
            if isinstance(error, BaseException):
                self.ctx.logger.error("RSS 投递异常", exc_info=error)

    async def _deliver(self, stream_id: str) -> None:
        """把等着的条目全部送进一个聊天，等得最久的在前，一次装不下的分几次注入，最后触发一次主动处理。

        送到一份记一份；有一份没送到就停下，它和后面的留着下一轮再来。宿主没有回答（超时、断线）的也算
        没送到：宁可再来一遍，也不丢。
        """
        assert self._state is not None
        rss_cfg = self._rss()

        def describe(items: list[RssItem]) -> dict[str, Any]:
            feeds = sorted({item.feed_name for item in items})
            return {"count": len(items), "feed_names": ", ".join(feeds), "stream_id": stream_id}

        sent: list[RssItem] = []
        while True:
            # 聊天已经不订阅的源（取消了，或从配置里拿掉了）不再送。每一份之前都看：送的途中也可能取消
            feeds = {url for url, _ in self._effective_feeds_for_stream(stream_id)}
            if gone := [item for item in self._state.pending(stream_id) if item.feed_url not in feeds]:
                self._state.settle(stream_id, gone)
                await self._state.save()
                continue  # 写盘时订阅可能又变了：重看一遍再取下一份
            portion = _next_portion(self._state.pending(stream_id), rss_cfg)
            if not portion:
                break
            values = describe(portion)
            content = render_preamble(rss_cfg, **values) + format_items(portion, rss_cfg)
            error = await _host_error(
                self.ctx.maisaka.context.append(
                    stream_id=stream_id,
                    segments=[{"type": "text", "content": content}],
                    visible_text=render_visible_text(rss_cfg, **values),
                    source_kind="plugin:rss-reader",
                )
            )
            if error:
                self.ctx.logger.warning("RSS 新内容没有送进聊天 %s，下一轮再试: %s", stream_id, error)
                break
            self._state.settle(stream_id, portion)
            await self._state.save()
            sent += portion
        if not sent:
            return

        error = await _host_error(
            self.ctx.maisaka.proactive.trigger(
                stream_id=stream_id,
                intent=render_proactive_intent(rss_cfg, **describe(sent)),
                reason="rss_new_items",
                metadata={
                    "count": len(sent),
                    "feeds": sorted({item.feed_name for item in sent}),
                    "plugin": "rss-reader",
                },
            )
        )
        if error:
            self.ctx.logger.warning("RSS 新内容已送进聊天 %s，但没能触发主动处理: %s", stream_id, error)

    def _collect_stream_items(
        self, stream_id: str, *, feed_name_filter: str = ""
    ) -> list[RssItem]:
        assert self._state is not None
        items: list[RssItem] = []
        name_filter = feed_name_filter.strip().lower()
        for url, configured_name in self._effective_feeds_for_stream(stream_id):
            if name_filter:
                candidates = {configured_name.lower(), url.lower()}
                if name_filter not in candidates and not any(
                    name_filter in candidate for candidate in candidates if candidate
                ):
                    continue
            items.extend(_named(self._state.get_cached_items(url), configured_name))
        return sort_items_by_published(items)

    def _build_stream_feed_content(
        self,
        stream_id: str,
        *,
        feed_name_filter: str = "",
        keywords: str = "",
        for_bot: bool = False,
    ) -> str | None:
        if not self._effective_feeds_for_stream(stream_id):
            return None
        items = self._collect_stream_items(stream_id, feed_name_filter=feed_name_filter)
        keyword_list = parse_keywords(keywords)
        if keyword_list:
            items = filter_items_by_keywords(items, keyword_list)
        if not items:
            if keyword_list:
                message = f"没有匹配关键词「{'、'.join(keyword_list)}」的 RSS 条目。"
            else:
                message = "当前没有可显示的 RSS 条目（可能尚未完成首次拉取）。"
            return message + (DEFAULT_QUERY_RSS_HINT if for_bot else "")
        rss_cfg = self._rss()
        max_items = rss_cfg.max_items_per_feed
        sorted_items = sort_items_by_published(items)
        truncated = len(sorted_items) > max_items
        body = format_items(sorted_items, rss_cfg, max_items=max_items)
        preamble = render_preamble(
            rss_cfg,
            count=min(len(sorted_items), max_items),
            feed_names=feed_name_filter or "全部订阅",
            stream_id=stream_id,
        )
        suffix = f"\n\n（仅显示最近 {max_items} 条）" if truncated else ""
        bot_hint = DEFAULT_QUERY_RSS_HINT if for_bot else ""
        return preamble + body + suffix + bot_hint

    def _format_feed_list_lines(self, feeds: list[tuple[str, str]]) -> str:
        if not feeds:
            return "无"
        lines: list[str] = []
        for url, name in feeds:
            label = name or url
            lines.append(f"- {label} / {url}")
        return "\n".join(lines)

    @Tool(
        "add_rss_feed",
        description="为当前聊天流添加 RSS/Atom 订阅",
        parameters=[
            ToolParameterInfo(
                name="url",
                param_type=ToolParamType.STRING,
                description="RSS/Atom 订阅地址（https）",
                required=True,
            ),
            ToolParameterInfo(
                name="name",
                param_type=ToolParamType.STRING,
                description="可选，显示名称；缺省使用 feed 标题",
                required=False,
            ),
        ],
        timeout_ms=_ADD_TIMEOUT_MS,
    )
    async def handle_add_rss_feed(self, url: str, name: str = "", **kwargs: Any) -> dict[str, Any]:
        stream_id = str(kwargs.get("stream_id") or "").strip()
        if not stream_id:
            return {"content": "无法获取当前聊天流 ID，添加 RSS 失败。"}
        if self._state is None or self._bot_feeds is None:
            return {"content": "插件尚未完成加载，请稍后重试。"}

        normalized_url = url.strip()
        if not normalized_url:
            return {"content": "请提供有效的 RSS 订阅 URL。"}

        if self._has_effective_feed_url(stream_id, normalized_url):
            return {"content": f"当前聊天流已订阅该 RSS：{normalized_url}"}

        try:
            async with asyncio.timeout(_ADD_FETCH_SECONDS):
                title, items, ids = await fetch_feed(normalized_url, self._rss())
        except FeedError as exc:
            return {"content": f"无法添加 RSS：{exc}（{normalized_url}）"}
        except TimeoutError:
            return {"content": f"无法添加 RSS：{_ADD_FETCH_SECONDS} 秒内没有取回并解析完（{normalized_url}）"}

        display_name = name.strip() or title
        # 别的聊天已在轮询的源不动它的已见列表：上次轮询之后的新条目还没有投给它们
        polled = normalized_url in self._collect_feed_index()
        if not self._bot_feeds.add_feed(stream_id, normalized_url, display_name):
            return {"content": f"当前聊天流已订阅该 RSS：{normalized_url}"}
        try:
            self._bot_feeds.save()
        except OSError as exc:
            self._bot_feeds.remove_feed(stream_id, normalized_url)
            return {"content": f"无法添加 RSS：订阅没能写盘（{exc}）"}
        if not polled:
            self._state.forget_feed(normalized_url)
            self._state.update_feed(normalized_url, items, ids, max_seen_ids=self._max_seen_ids())
            await self._save_state_after_a_tool()

        return {"content": f"已为当前聊天流添加 RSS：{display_name}（{normalized_url}）"}

    async def _save_state_after_a_tool(self) -> None:
        """订阅的增减已经写好，工具不能再说没做成；状态没能写盘时，下一轮轮询会再写。"""
        try:
            await self._state.save()
        except OSError as exc:
            self.ctx.logger.warning("rss_state.json 没能写盘，下次写盘时补上: %s", exc)

    @Tool(
        "remove_rss_feed",
        description=(
            "取消当前聊天流的一个 RSS/Atom 订阅。有人不想再看某个源、或某个源总在刷屏或内容不合适时使用。"
            "只能取消你用 add_rss_feed 添加的；写在配置文件里的由管理员修改。"
        ),
        parameters=[
            ToolParameterInfo(
                name="feed",
                param_type=ToolParamType.STRING,
                description="要取消的订阅：地址或显示名称",
                required=True,
            ),
        ],
    )
    async def handle_remove_rss_feed(self, feed: str, **kwargs: Any) -> dict[str, Any]:
        stream_id = str(kwargs.get("stream_id") or "").strip()
        if self._state is None or self._bot_feeds is None:
            return {"content": "插件尚未完成加载，请稍后重试。"}

        def matching(feeds: list[tuple[str, str]]) -> list[tuple[str, str]]:
            # 地址一字不差的就是它；没有这样的，才不看大小写与空白地比地址和名称。否则只差大小写的两个
            # 地址、或名称恰好是对方地址的两个源，永远删不掉
            wanted = _comparable(feed)
            return [entry for entry in feeds if entry[0] == feed.strip()] or [
                entry for entry in feeds if wanted in map(_comparable, entry)
            ]

        own = self._feeds_from_bot(stream_id)
        found = matching(own)
        if len(found) != 1:
            if not found and matching(self._feeds_from_config(stream_id)):
                return {"content": f"「{feed}」写在配置文件里，只有管理员能在插件配置中删除。"}
            reason = f"有 {len(found)} 个订阅叫「{feed}」，请改用地址。" if found else f"没有找到你添加的订阅「{feed}」。"
            return {"content": f"{reason}你在当前聊天流添加的订阅：\n{self._format_feed_list_lines(found or own)}"}

        [(url, name)] = found
        self._bot_feeds.remove_feed(stream_id, url)
        try:
            self._bot_feeds.save()
        except OSError as exc:
            self._bot_feeds.add_feed(stream_id, url, name)
            return {"content": f"无法取消 RSS 订阅：改动没能写盘（{exc}），仍在推送：{name or url}（{url}）"}
        if url not in self._collect_feed_index():
            self._state.forget_feed(url)
            await self._save_state_after_a_tool()
        still = "，但配置文件里也有这个源，仍会继续推送" if self._has_effective_feed_url(stream_id, url) else ""
        return {"content": f"已取消当前聊天流的 RSS 订阅：{name or url}（{url}）{still}"}

    @Tool(
        "query_rss_feeds",
        description=(
            "查阅当前聊天流的 RSS 订阅（内部上下文，不会发给用户；给你自己看，可按兴趣拉取原文深入了解）。"
            "按时间排序，支持按源名与关键词过滤。"
        ),
        parameters=[
            ToolParameterInfo(
                name="feed_name",
                param_type=ToolParamType.STRING,
                description="可选，按订阅源名称或 URL 过滤",
                required=False,
            ),
            ToolParameterInfo(
                name="keywords",
                param_type=ToolParamType.STRING,
                description="可选，空格或逗号分隔的关键词（任意匹配即保留）",
                required=False,
            ),
        ],
    )
    async def handle_query_rss_feeds(
        self, feed_name: str = "", keywords: str = "", **kwargs: Any
    ) -> dict[str, Any]:
        stream_id = str(kwargs.get("stream_id") or "").strip()
        content = self._build_stream_feed_content(
            stream_id, feed_name_filter=feed_name, keywords=keywords, for_bot=True
        )
        if content is None:
            return {"content": "当前聊天流没有 RSS 订阅。"}
        return {"content": content}

    @Command(
        "rss_stream_id",
        description="查看当前聊天流的 stream_id（用于配置 RSS 订阅）",
        pattern=r"^/rss_stream_id$",
    )
    async def handle_rss_stream_id(self, **kwargs: Any) -> tuple[bool, str, int]:
        stream_id = str(kwargs.get("stream_id") or "").strip()
        if not stream_id:
            return False, "无法获取当前聊天流 ID", 2
        message = (
            f"当前聊天流 stream_id：\n{stream_id}\n\n"
            "说明：这是 32 位小写十六进制字符串（MD5），与 session_id 相同。"
            "请将其填入 config.toml 的 rss.streams / rss.feeds，并在 streams 中将 enabled 设为 true。"
        )
        await self.ctx.send.text(message, stream_id)
        return True, "已发送 stream_id", 2

    @Command("rss", description="查看本聊天流 RSS 订阅", pattern=r"^/rss(?:\s+.*)?$")
    async def handle_rss(self, **kwargs: Any) -> tuple[bool, str, int]:
        stream_id = str(kwargs.get("stream_id") or "").strip()
        if not self._effective_feeds_for_stream(stream_id):
            return False, "", 0
        content = self._build_stream_feed_content(stream_id)
        if not content:
            return False, "", 0
        await self.ctx.send.text(content, stream_id)
        return True, "已发送 RSS 订阅内容", 2

    @Command("rss_list", description="列出本聊天流的 RSS 订阅来源", pattern=r"^/rss_list$")
    async def handle_rss_list(self, **kwargs: Any) -> tuple[bool, str, int]:
        stream_id = str(kwargs.get("stream_id") or "").strip()
        bot_name = str(await self.ctx.config.get("bot.nickname", "麦麦"))
        config_section = self._format_feed_list_lines(self._feeds_from_config(stream_id))
        bot_section = self._format_feed_list_lines(self._feeds_from_bot(stream_id))
        message = (
            f"【配置文件中的 RSS 订阅】\n{config_section}\n\n"
            f"【{bot_name} 自行添加的 RSS 订阅】\n{bot_section}"
        )
        await self.ctx.send.text(message, stream_id)
        return True, "已发送 RSS 订阅列表", 2


def create_plugin() -> RssReaderPlugin:
    _ensure_shipped_config_present(Path(__file__).resolve().parent)
    return RssReaderPlugin()
