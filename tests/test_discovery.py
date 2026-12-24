"""SYNTHETIC search response."""
import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import discovery  # noqa: E402
from hotlist import HotList, Pacer  # noqa: E402
from stats import Stats  # noqa: E402


class _Pool:
    def pick(self):
        return "socks5h://x:1"

    def report(self, *a):
        pass


class _Session:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        pass


def test_search_adds_young_videos_first(monkeypatch):
    def video(vid, age):
        return {"videoRenderer": {"videoId": vid, "publishedTimeText": {"simpleText": age}}}

    async def fake(session, payload, gl):
        return json.dumps({"c": [video("aaaaaaaaaaa", "5 hours ago"), video("bbbbbbbbbbb", "3 days ago")]}), 100

    monkeypatch.setattr(discovery, "post_search", fake)
    monkeypatch.setattr(discovery, "new_session", lambda p: _Session())
    hot, st = HotList({}, Pacer(30)), Stats()
    hot.add("ccccccccccc", fresh=True)
    d = discovery.Discovery({"youtube": {}}, _Pool(), hot, None, st)
    assert asyncio.run(d.search_once()) == 1 and st.c["search_added"] == 1
    assert hot.pick()[0].vid == "aaaaaaaaaaa"


def test_queries_and_english_share():
    d = discovery.Discovery({"youtube": {"search_en_share": 1}}, None, None, None, Stats())
    assert d.pick_language() == "en" and "no" in d.queries and len(d.queries) == 46
    assert all(e["gl"] and e["queries"] for e in d.queries.values())
