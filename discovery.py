"""Finds today's videos through youtubei/v1/search, queries per language from queries.yaml (English first)."""
from __future__ import annotations

import asyncio
import logging
import random
from pathlib import Path

import yaml

from client import YtError, new_session, post_search
from parse import NEXT_RE, related_videos

log = logging.getLogger("discovery")

# search filters (protobuf, base64): videos uploaded today, by popularity / by relevance
DEFAULT_PARAMS = ["CAMSBAgCEAE=", "EgQIAhAB"]


def load_queries(path: Path = Path(__file__).with_name("queries.yaml")) -> dict[str, dict]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


class Discovery:
    def __init__(self, cfg: dict, pool, hot, pipeline, stats) -> None:
        self.yt, self.pool, self.hot, self.pipe, self.stats = cfg["youtube"], pool, hot, pipeline, stats
        self.queries = load_queries()
        self.reload()

    def reload(self) -> None:
        self.interval = float(self.yt.get("search_interval", 2))  # seconds between searches, 0 = off
        self.en_share = float(self.yt.get("search_en_share", 0.6))
        self.pages = int(self.yt.get("search_pages", 3))
        self.params = list(self.yt.get("search_params") or DEFAULT_PARAMS)
        self.max_age_s = float(self.yt.get("related_max_age_hours", 36)) * 3600

    def pick_language(self) -> str:
        """English with probability en_share; the others by their order in queries.yaml (weight 1/rank)."""
        others = [k for k in self.queries if k != "en"]
        if not others or random.random() < self.en_share:
            return "en"
        return random.choices(others, weights=[1 / (i + 1) for i in range(len(others))])[0]

    async def search_once(self) -> int:
        """One query with up to `pages` result pages; returns the number of videos added."""
        proxy = self.pool.pick()
        if proxy is None:
            return 0
        entry = self.queries[self.pick_language()]
        payload = {"query": random.choice(entry["queries"]), "params": random.choice(self.params)}
        added = 0
        try:
            async with new_session(proxy) as session:
                for _ in range(max(1, self.pages)):
                    text, size = await post_search(session, payload, entry["gl"])
                    self.stats.inc("search_req")
                    self.stats.inc("bytes", size)
                    for vid, age in related_videos(text).items():
                        if age <= self.max_age_s and self.hot.add(vid, search=True):
                            added += 1
                    nxt = NEXT_RE.findall(text)
                    if not nxt:
                        break
                    payload = {"continuation": nxt[-1]}
            self.pool.report(proxy, True)
        except YtError as exc:
            self.stats.inc("search_err")
            self.pool.report(proxy, False, exc.status)
        except Exception as exc:  # noqa: BLE001
            self.stats.inc("search_err")
            self.pool.report(proxy, False)
            log.debug("search error: %s", str(exc)[:80])
        self.stats.inc("search_added", added)
        return added

    async def run(self) -> None:
        running: set[asyncio.Task] = set()
        while True:
            await asyncio.sleep(self.interval if self.interval > 0 else 5)
            # no new searches when off, when polling is throttled or while found videos are still waiting
            if self.interval <= 0 or not self.pipe.wants_more() or len(self.hot.explore_search) > 500 or len(running) >= 10:
                continue
            task = asyncio.create_task(self.search_once())
            running.add(task)
            task.add_done_callback(running.discard)
