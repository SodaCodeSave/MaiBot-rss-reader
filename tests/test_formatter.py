from plugin import (
    RssItem,
    TemplateValues,
    format_items,
    render_proactive_intent,
    render_visible_text,
    sort_items_by_published,
)


def _templates() -> TemplateValues:
    return TemplateValues(
        item_template="[{title}]({link})",
        item_separator="\n---\n",
        context_preamble_template="Preamble {count}\n",
        context_visible_text_template="可见 {count} 条",
        proactive_intent_template="新内容 {count} 条，来自 {feed_names}",
    )


def test_sort_items_by_published_desc():
    """只按子进程给的时刻排，日期文字不看；没有时刻的在后面，彼此保持原来的先后。"""
    moments = [None, 100, -5, None, 200]
    items = [RssItem(str(n), "t", "", "", "2099-01-01", "a", "u", moment) for n, moment in enumerate(moments)]
    assert [item.id for item in sort_items_by_published(items)] == ["4", "1", "2", "0", "3"]


def test_format_items():
    items = [RssItem("1", "标题A", "http://a", "摘要", "2025-01-01", "源", "u")]
    assert "[标题A](http://a)" in format_items(items, _templates())


def test_render_templates_replace_placeholders():
    tpl = _templates()
    assert render_visible_text(tpl, count=3, feed_names="科技", stream_id="s1") == "可见 3 条"
    assert "新内容 3 条" in render_proactive_intent(tpl, count=3, feed_names="科技", stream_id="s1")


def test_render_does_not_use_format_braces_in_content():
    tpl = TemplateValues(
        item_template="{title}",
        item_separator="",
        context_preamble_template="",
        context_visible_text_template="{count}",
        proactive_intent_template="{feed_names}",
    )
    items = [RssItem("1", "含{花括号}标题", "", "", "", "", "")]
    assert format_items(items, tpl) == "含{花括号}标题"


def test_placeholders_inside_a_feeds_own_text_stay_as_they_are():
    """标题、链接、摘要都是源的主人写的：逐层展开的话，一个条目就能变成几 GB。"""
    tpl = TemplateValues(
        item_template="{title}|{link}|{unknown}",
        item_separator="",
        context_preamble_template="",
        context_visible_text_template="",
        proactive_intent_template="{feed_names}",
    )
    items = [RssItem("1", "{link}{link}", "{summary}" * 3, "S", "", "", "")]
    assert format_items(items, tpl) == "{link}{link}|{summary}{summary}{summary}|{unknown}"
    assert render_proactive_intent(tpl, count=1, feed_names="{stream_id}", stream_id="s") == "{stream_id}"
