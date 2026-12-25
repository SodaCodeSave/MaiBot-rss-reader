"""feed_child.py 里的函数：出站防护与解析（子进程整个跑起来的测试在 test_fetch.py）。"""

import socket
from hashlib import sha256

import httpx
import pytest

import feed_child
from conftest import item, rss

FEED = "https://feed.example/rss"


def _download(url: str, **options):
    settings = {"timeout": 2, "max_bytes": 1 << 20, "allow_http": True, "allow_private_networks": False}
    return feed_child.download(url, **{**settings, **options})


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
    answer = feed_child.parse(rss(item(1, "Mon, 01 Jan 2024 00:00:00 GMT")), FEED, max_items=30)
    assert answer == {
        "title": "测试源",
        "items": [
            {
                "id": "id-1",
                "title": "条目1",
                "link": "https://example.com/1",
                "summary": "摘要",
                "published": "Mon, 01 Jan 2024 00:00:00 GMT",
                "feed_name": "测试源",
                "feed_url": FEED,
            }
        ],
    }


def test_the_newest_items_are_kept_whatever_their_order_in_the_feed():
    """旧的在前的源、按星期几排会排错的日期、没有日期的条目。"""
    feed = rss(
        item("无日期"),
        item("旧", "Wed, 01 Jan 2025 00:00:00 GMT"),
        item("中", "Mon, 02 Jun 2025 00:00:00 GMT"),
        item("新", "Fri, 25 Dec 2026 00:00:00 GMT"),
    )
    kept = [entry["id"] for entry in feed_child.parse(feed, FEED, max_items=2)["items"]]
    assert kept == ["id-新", "id-中"]
    kept = [entry["id"] for entry in feed_child.parse(feed, FEED, max_items=9)["items"]]
    assert kept == ["id-新", "id-中", "id-旧", "id-无日期"]


def test_texts_are_cut_and_put_on_one_line():
    long = "字" * 5000
    feed = rss(item("正常\n### 冒充的另一条", summary=f"第一行\n\n### 冒充\n{long}"), title=long)
    entry = feed_child.parse(feed, FEED, max_items=30)["items"][0]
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
    ids = [entry["id"] for entry in feed_child.parse(feed, FEED, max_items=30)["items"]]
    assert ids[:2] == [google, "https://example.com/只有链接"]
    assert len(set(ids)) == 5 and all(len(found) == 69 for found in ids[2:])
    # 0.4.3 对没有 ID 也没有链接的条目算出来的值
    assert ids[4] == "hash:" + sha256(f"{FEED}|只有标题|".encode()).hexdigest()


def test_an_item_listed_twice_comes_once():
    assert len(feed_child.parse(rss(item(1), item(1)), FEED, max_items=30)["items"]) == 1


@pytest.mark.parametrize("content", [b"", b'{"a": 1}', b"<!doctype html><title>login</title><p>please log in</p>"])
def test_not_a_feed(content):
    with pytest.raises(feed_child.Refused, match="不是有效的 RSS/Atom"):
        feed_child.parse(content, FEED, max_items=30)


def test_an_empty_feed_is_a_feed():
    assert feed_child.parse(rss(), FEED, max_items=30) == {"title": "测试源", "items": []}


def test_a_body_that_names_a_file_does_not_open_it(tmp_path):
    secret = tmp_path / "secret.xml"
    secret.write_bytes(rss(item("secret")))
    with pytest.raises(feed_child.Refused):
        feed_child.parse(str(secret).encode(), FEED, max_items=30)
