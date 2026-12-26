"""feed_child.py 里的函数：出站防护与解析（子进程整个跑起来的测试在 test_fetch.py）。"""

import json
import socket
from datetime import datetime
from hashlib import sha256

import httpx
import pytest

import feed_child
import plugin
from conftest import item, rss

FEED = "https://feed.example/rss"


def _download(url: str, **options):
    settings = {"timeout": 2, "max_bytes": 1 << 20, "allow_http": True, "allow_private_networks": False}
    return feed_child.download(url, **{**settings, **options})


def _parse(content: bytes, *, max_items: int = 30, max_ids: int = 500):
    return feed_child.parse(content, FEED, max_items=max_items, max_ids=max_ids)


def _resolver(monkeypatch, answers: dict[str, list[str]]) -> list[str]:
    """假的域名解析：每次问用掉一组地址里的下一个，最后一个一直答下去。返回问过的名字。"""
    asked: list[str] = []

    def getaddrinfo(host, port, *args, **kwargs):
        asked.append(host)
        addresses = answers.get(host, [host])
        address = addresses.pop(0) if len(addresses) > 1 else addresses[0]
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, port or 0))]

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    return asked


@pytest.mark.parametrize(
    "address",
    [
        "127.0.0.1", "10.1.2.3", "192.168.0.1", "169.254.1.1", "0.0.0.0", "224.0.0.1",
        "100.64.0.1", "100.127.255.254",  # 运营商级 NAT，Tailscale 用的就是这一段
        "::1", "fe80::1", "fd00::1", "::ffff:127.0.0.1", "2002:7f00:1::", "64:ff9b::7f00:1",
    ],
)
def test_internal_addresses(address):
    assert feed_child._is_private_address(address)


@pytest.mark.parametrize("address", ["8.8.8.8", "2606:4700:4700::1111", "64:ff9b::808:808"])
def test_public_addresses(address):
    assert not feed_child._is_private_address(address)


def test_the_checked_address_is_the_one_connected_to(monkeypatch):
    """域名第一次答公网、之后答内网：只问一次，连的就是检查过的那个。"""
    asked = _resolver(monkeypatch, {"rebind.example": ["8.8.8.8", "127.0.0.1"]})
    connected = []

    def handle(self, request):
        connected.append((request.url.host, request.headers["host"], request.extensions["sni_hostname"]))
        return httpx.Response(200, content=b"ok")

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", handle)
    assert _download("https://rebind.example/feed") == b"ok"
    assert asked == ["rebind.example"]
    assert connected == [("8.8.8.8", "rebind.example", "rebind.example")]


def test_the_first_connection_error_is_the_one_reported(monkeypatch):
    """IPv4 排在前面：后面没有路由的 IPv6 地址报的“网络不可达”不能盖住它的原因。"""
    found = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, 0)) for address in ("2606:4700::1", "8.8.8.8")]
    monkeypatch.setattr(socket, "getaddrinfo", lambda *args, **kwargs: found)

    def handle(self, request):
        raise httpx.ConnectError(f"连不上 {request.url.host}")

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", handle)
    with pytest.raises(httpx.ConnectError, match="连不上 8.8.8.8"):
        _download(FEED)


def test_a_redirect_to_an_internal_address_is_refused(monkeypatch):
    _resolver(monkeypatch, {"feed.example": ["8.8.8.8"], "inside.example": ["127.0.0.1"]})
    connected = []

    def handle(self, request):
        connected.append(request.url.host)
        return httpx.Response(302, headers={"location": "https://inside.example/feed"})

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", handle)
    with pytest.raises(feed_child.Refused, match="内网/保留地址"):
        _download(FEED)
    assert connected == ["8.8.8.8"]


def test_a_redirect_to_http_is_refused_by_default(monkeypatch):
    _resolver(monkeypatch, {"feed.example": ["8.8.8.8"]})
    answer = httpx.Response(302, headers={"location": "http://feed.example/rss"})
    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", lambda self, request: answer)
    with pytest.raises(feed_child.Refused, match="仅允许 https"):
        _download(FEED, allow_http=False)


def test_an_environment_proxy_is_still_used_and_the_name_still_checked(monkeypatch):
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example:3128")
    monkeypatch.delenv("NO_PROXY", raising=False)
    monkeypatch.delenv("no_proxy", raising=False)
    asked = _resolver(monkeypatch, {"feed.example": ["8.8.8.8"], "inside.example": ["10.0.0.1"]})
    sent = []

    def handle(self, request):
        sent.append((type(self._pool).__name__, request.url.host))
        return httpx.Response(200, content=b"ok")

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", handle)
    assert _download(FEED) == b"ok"
    assert sent == [("HTTPProxy", "feed.example")]
    with pytest.raises(feed_child.Refused, match="内网/保留地址"):
        _download("https://inside.example/")
    assert asked == ["feed.example", "inside.example"]


@pytest.mark.parametrize(
    ("url", "reason"),
    [
        ("http://127.0.0.1/feed", "仅允许 https"),
        ("https://user:pass@example.com/feed", "内嵌认证信息"),
        ("ftp://example.com/feed", "有效的 http/https"),
        ("example.com/feed", "有效的 http/https"),
        ("https://127.0.0.1/feed", "内网/保留地址"),
        ("https://localhost/feed", "内网/保留地址"),
    ],
)
def test_refused_addresses(url, reason):
    with pytest.raises(feed_child.Refused, match=reason):
        _download(url, allow_http=False)


# --------------------------------------------------------------------------- #


def test_parse():
    answer = _parse(rss(item(1, "Mon, 01 Jan 2024 00:00:00 GMT")))
    assert answer == {
        "title": "测试源",
        "items": [
            {
                "id": "id-1",
                "title": "条目1",
                "link": "https://example.com/1",
                "summary": "摘要",
                "published": "Mon, 01 Jan 2024 00:00:00 GMT",
                "timestamp": 1704067200,
                "feed_name": "测试源",
                "feed_url": FEED,
            }
        ],
        "ids": ["id-1"],
    }


def test_the_newest_items_are_kept_whatever_their_order_in_the_feed():
    """旧的在前的源、按星期几排会排错的日期、没有日期的条目。"""
    feed = rss(
        item("无日期"),
        item("旧", "Wed, 01 Jan 2025 00:00:00 GMT"),
        item("中", "Mon, 02 Jun 2025 00:00:00 GMT"),
        item("新", "Fri, 25 Dec 2026 00:00:00 GMT"),
    )
    # 按日期最新的一条，和源里排在最前的一条
    kept = [entry["id"] for entry in _parse(feed, max_items=1)["items"]]
    assert kept == ["id-新", "id-无日期"]
    kept = [entry["id"] for entry in _parse(feed, max_items=9)["items"]]
    assert kept == ["id-新", "id-中", "id-旧", "id-无日期"]


def test_the_moment_of_each_way_of_writing_a_date():
    """0.4.3 按文字排 RSS 2.0 的日期，也就是按星期几的名字；feedparser 把斜线等写法只读出年份。"""
    newest_first = [
        ("2026/12/25 10:00:00 +0800", "2026-12-25 02:00:00"),
        # 不写时区的当作 UTC；这两种 feedparser 都不认
        ("Fri, 25 Dec 2026 01:30:00", "2026-12-25 01:30:00"),
        ("Dec 25, 2026 01:00:00", "2026-12-25 01:00:00"),
        ("Fri, 25 Dec 2026 00:00:00 GMT", "2026-12-25 00:00:00"),
        ("2026-12-25T07:30:00+08:00", "2026-12-24 23:30:00"),
        ("Thu, 24 Dec 2026 15:00:00 -0800", "2026-12-24 23:00:00"),
        ("2026年12月24日 22:30", "2026-12-24 22:30:00"),
        ("2026.12.3", "2026-12-03 00:00:00"),
        ("2026/1/5", "2026-01-05 00:00:00"),
        ("25 Dec 2025", "2025-12-25 00:00:00"),
        ("1969-07-20T20:17:40Z", "1969-07-20 20:17:40"),
        # 读不出来的排在后面，彼此保持源里的先后
        ("昨天", None),
        ("", None),
        ("0000-00-00", None),
        ("0001-01-01T00:00:00+14:00", None),
        ("Fri, 25 Dec 2026 00:00:00 +" + "9" * 30, None),
    ]
    shuffled = newest_first[6:11] + newest_first[:6] + newest_first[11:]
    feed = rss(*(item(newest_first.index(entry), entry[0]) for entry in shuffled))
    parsed = _parse(feed)["items"]
    assert [entry["id"] for entry in parsed] == [f"id-{n}" for n in range(len(newest_first))]
    assert [entry["timestamp"] for entry in parsed] == [
        moment and int(datetime.fromisoformat(f"{moment}+00:00").timestamp()) for _, moment in newest_first
    ]


def test_texts_are_cut_and_put_on_one_line():
    long = "字" * 5000
    feed = rss(item("正常\n### 冒充的另一条", summary=f"第一行\n\n### 冒充\n{long}"), title=long)
    entry = _parse(feed)["items"][0]
    assert entry["title"] == "条目正常 ### 冒充的另一条"
    assert entry["summary"].startswith("第一行 ### 冒充 字字") and len(entry["summary"]) == 501
    assert len(entry["feed_name"]) == 301


def test_ids_stay_what_they_were_and_long_ones_stay_distinct():
    """已见列表存在盘上：0.4.3 记下的 ID 要认得。"""
    google = "CBMi" + "x" * 910  # Google 新闻的 ID 就有这么长
    shared = "y" * 3000
    feed = rss(
        f"<item><guid>{google}</guid></item><item><link>https://example.com/只有链接</link></item>"
        f"<item><guid>{shared}1</guid></item><item><guid>{shared}2</guid></item><item><title>只有标题</title></item>"
    )
    ids = [entry["id"] for entry in _parse(feed)["items"]]
    # 长的换成摘要值，和插件读进 0.4.3 的文件时换成的一样
    assert ids[:2] == [plugin._short_id(google), "https://example.com/只有链接"]
    assert len(set(ids)) == 5 and all(len(found) == 69 for found in ids[2:])
    # 0.4.3 对没有 ID 也没有链接的条目算出来的值
    assert ids[4] == "hash:" + sha256(f"{FEED}|只有标题|".encode()).hexdigest()


def test_the_ids_are_those_of_the_whole_feed_newest_first():
    """插件拿它们当基线：不只是看的那几条，条目怎么排都一样，重复的算一个。"""
    feed = rss(*(item(n, f"01 Jan {2000 + n} 00:00:00 GMT") for n in range(9)), item(8), item("无日期"))
    answer = _parse(feed, max_items=2)
    assert answer["ids"] == [f"id-{n}" for n in reversed(range(9))] + ["id-无日期"]
    assert len(answer["items"]) == 4
    assert _parse(feed, max_items=2, max_ids=3)["ids"] == ["id-8", "id-7", "id-6"]


def test_a_long_id_is_shortened_at_the_same_length_as_in_the_plugin():
    """换早了，已经原样存着的 ID 对不上，旧条目会再来一遍。"""
    edge, over = "z" * 200, "z" * 201
    feed = rss(f"<item><guid>{edge}</guid></item><item><guid>{over}</guid></item>")
    assert _parse(feed)["ids"] == [plugin._short_id(edge), plugin._short_id(over)] == [edge, plugin._short_id(over)]


@pytest.mark.parametrize("length", [200, 2000])
def test_a_hostile_feed_cannot_make_the_answer_large(length):
    """ID 写多长由源决定，回答里有五百个；插件在所有插件共用的循环里读它。"""
    feed = rss(*(f"<item><guid>{n:03d}{'😀' * (length - 3)}</guid></item>" for n in range(600)))
    ids = _parse(feed)["ids"]
    assert len(ids) == len(set(ids)) == 500
    # 四字节字符在 JSON 里是 12 个字节
    assert len(json.dumps(ids)) <= 500 * (200 * 12 + 4)


def test_an_item_listed_twice_comes_once():
    assert len(_parse(rss(item(1), item(1)))["items"]) == 1


@pytest.mark.parametrize("content", [b"", b'{"a": 1}', b"<!doctype html><title>login</title><p>please log in</p>"])
def test_not_a_feed(content):
    with pytest.raises(feed_child.Refused, match="不是有效的 RSS/Atom"):
        _parse(content)


def test_an_empty_feed_is_a_feed():
    assert _parse(rss()) == {"title": "测试源", "items": [], "ids": []}


def test_a_body_that_names_a_file_does_not_open_it(tmp_path):
    secret = tmp_path / "secret.xml"
    secret.write_bytes(rss(item("secret")))
    with pytest.raises(feed_child.Refused):
        _parse(str(secret).encode())
