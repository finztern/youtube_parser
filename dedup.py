"""SeenCache (comment id, TTL) + url-check stage in `closed` mode (unverified items are dropped)."""
from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime

from curl_cffi.requests import AsyncSession

log = logging.getLogger("dedup")


class SeenCache:
    def __init__(self, ttl_s: float) -> None:
        self.ttl, self.d = ttl_s, {}

    def add(self, key: str) -> bool:
        """True if the key is new."""
        if key in self.d:
            return False
        self.d[key] = time.monotonic()
        return True

    def purge(self) -> None:
        limit = time.monotonic() - self.ttl
        for k in [k for k, t in self.d.items() if t < limit]:  # insertion order == time order, but keep it simple
            del self.d[k]

    def __len__(self) -> int:
        return len(self.d)


AGE_BUCKETS = (("5m", 300), ("30m", 1800), ("2h", 7200), ("6h", 21600), ("23h", 1 << 30))


def age_bucket(item: dict) -> str:
    """Age of the comment at collection time, as a bucket label (stats only)."""
    f = "%Y-%m-%dT%H:%M:%SZ"
    age = (datetime.strptime(item["collected_at"], f) - datetime.strptime(item["created_at"], f)).total_seconds()
    return next(b for b, lim in AGE_BUCKETS if age <= lim)


class Pipeline:
    """offer(item) -> url-check batches -> sender. Known urls are dropped; a failed check drops the batch."""

    def __init__(self, cfg: dict, stats, sender, pool=None, hot=None) -> None:
        yt = cfg["youtube"]
        self.stats, self.sender, self.pool, self.hot = stats, sender, pool, hot
        self.endpoint, self.proxy = cfg["env"]["url_check_endpoint"], cfg["env"]["url_check_proxy"]
        self.yt = yt
        self.workers = int(yt.get("url_check_workers", 2))
        self.seen = SeenCache(float(yt.get("seen_ttl_hours", 72)) * 3600)
        self.q: asyncio.Queue = asyncio.Queue(maxsize=50_000)
        self._k = 0
        self.reload()

    def reload(self) -> None:
        self.batch = int(self.yt.get("url_check_batch", 150))
        self.attempts = max(1, int(self.yt.get("url_check_attempts", 1)))
        self.spread = max(2, int(self.yt.get("url_check_nodes", 8)))  # url-check is spread over this many fastest nodes
        self.seen.ttl = float(self.yt.get("seen_ttl_hours", 72)) * 3600

    def wants_more(self) -> bool:
        """Backpressure for the explorers: enough verified+pending items are already buffered."""
        return self.sender.need(self.q.qsize())

    def offer(self, item: dict) -> bool:
        """True if the comment was not seen before and went to the url-check queue."""
        if not self.seen.add(item["external_id"]):
            self.stats.inc("repeat")
            return False
        try:
            self.q.put_nowait(item)
        except asyncio.QueueFull:
            self.stats.inc("queue_drop")
        return True

    async def _check(self, urls: list[str]) -> set[str] | None:
        """One batch, up to `attempts` tries, each through a different one of the fastest nodes (failover)."""
        if self.proxy == "pool":
            proxies = self.pool.fastest(self.spread) if self.pool else []
            if not proxies:
                return None
            self._k += 1
            proxies = proxies[self._k % len(proxies):] + proxies[:self._k % len(proxies)]  # rotate: spread load, failover on the next node
        else:
            proxies = [self.proxy or None]
        for i in range(self.attempts):
            proxy = proxies[i % len(proxies)]
            try:
                async with AsyncSession(impersonate="chrome", timeout=15, proxies={"http": proxy, "https": proxy} if proxy else None) as session:
                    r = await session.post(self.endpoint, json={"urls": urls})
                data = r.json() if r.status_code == 200 else None
            except Exception:  # noqa: BLE001
                data = None
            if isinstance(data, list):
                return {u for u in data if isinstance(u, str)}
        return None

    async def _worker(self) -> None:
        while True:
            batch = [await self.q.get()]
            await asyncio.sleep(0.5)  # let a batch accumulate
            while len(batch) < self.batch and not self.q.empty():
                batch.append(self.q.get_nowait())
            known = await self._check([i["url"] for i in batch])
            if known is None:  # closed mode: unverified is not sent
                self.stats.inc("url_unverified", len(batch))
                self.stats.inc("url_check_fail")
                for item in batch:  # forget them, so that a later poll can collect and check them again
                    self.seen.d.pop(item["external_id"], None)
                continue
            per: dict[str, list[int]] = {}
            for item in batch:
                is_new = item["url"] not in known
                bk = age_bucket(item)
                self.stats.inc(f"age_all_{bk}")
                if is_new:
                    self.stats.inc(f"age_new_{bk}")
                c = per.setdefault(item["url"].partition("v=")[2].partition("&")[0], [0, 0])
                c[0] += is_new
                c[1] += 1
                if is_new:
                    self.stats.inc("new")
                    await self.sender.put(item)
                else:
                    self.stats.inc("known")
            if self.hot is not None:
                for vid, (n, t) in per.items():
                    self.hot.feedback(vid, n, t)

    async def run(self) -> None:
        async def purge_loop() -> None:
            while True:
                await asyncio.sleep(300)
                self.seen.purge()
        await asyncio.gather(purge_loop(), *(self._worker() for _ in range(self.workers)))
