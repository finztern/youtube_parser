"""youtubei/v1/next client (curl_cffi through a local SOCKS port)."""
from __future__ import annotations

from curl_cffi.requests import AsyncSession

HEADERS = {"Accept-Language": "en-US,en;q=0.9", "Cookie": "SOCS=CAI; CONSENT=PENDING+987"}
WEB_KEY = "AIzaSyAO_FJ2SlqU8Q4STEHLGCilw_Y9_11qcW8"  # public key of the web client
WEB_VERSION = "2.20241120.01.00"
NEXT_URL = f"https://www.youtube.com/youtubei/v1/next?key={WEB_KEY}&prettyPrint=false"
POST_HEADERS = {**HEADERS, "Origin": "https://www.youtube.com", "X-Youtube-Client-Name": "1", "X-Youtube-Client-Version": WEB_VERSION}
CLIENT = {"clientName": "WEB", "clientVersion": WEB_VERSION, "hl": "en", "gl": "US"}

# X-Goog-FieldMask: only what parse.py reads (checked with tools/yt_mask_probe.py)
_W = "contents.twoColumnWatchNextResults"
_ENT = "frameworkUpdates.entityBatchUpdate.mutations.payload.commentEntityPayload"
_CONT = "continuationItemRenderer.continuationEndpoint.continuationCommand.token"
_ITEMS = f"continuationItems({_CONT},commentsHeaderRenderer.sortMenu.sortFilterSubMenuRenderer.subMenuItems(title,serviceEndpoint.continuationCommand.token))"

WATCH_MASK = (
    f"{_W}.results.results.contents.itemSectionRenderer(contents.{_CONT},sectionIdentifier),"
    f"{_W}.secondaryResults.secondaryResults.results(compactVideoRenderer(videoId,publishedTimeText),lockupViewModel(contentId,metadata),"
    f"itemSectionRenderer.contents(compactVideoRenderer(videoId,publishedTimeText),lockupViewModel(contentId,metadata)))"
)
PAGE_MASK = (
    f"{_ENT}(properties,author(channelId,displayName,isVerified,isCreator),toolbar(likeCountNotliked,replyCount)),"
        f"onResponseReceivedEndpoints(reloadContinuationItemsCommand.{_ITEMS},appendContinuationItemsAction.{_ITEMS})"
)


class YtError(Exception):
    def __init__(self, status: int) -> None:
        super().__init__(f"http {status}")
        self.status = status


def new_session(proxy: str | None, timeout: float = 20) -> AsyncSession:
    proxies = {"http": proxy, "https": proxy} if proxy else None
    return AsyncSession(impersonate="chrome", timeout=timeout, proxies=proxies)


def wire_size(r) -> int:
    """Bytes received for a response body as sent over the network (compressed); decoded length as a fallback."""
    return int(getattr(r, "download_size", 0) or 0) or len(r.content)


SEARCH_URL = f"https://www.youtube.com/youtubei/v1/search?key={WEB_KEY}&prettyPrint=false"


async def post_search(session: AsyncSession, payload: dict, gl: str = "US") -> tuple[str, int]:
    """(response text, wire size). hl stays "en" so that age labels are parseable; gl localizes the results."""
    r = await session.post(SEARCH_URL, json={"context": {"client": {**CLIENT, "gl": gl}}, **payload}, headers=POST_HEADERS)
    if r.status_code != 200:
        raise YtError(r.status_code)
    return r.text, wire_size(r)


async def post_next(session: AsyncSession, payload: dict, mask: str | None = None) -> tuple[str, int]:
    """(response text, wire size in bytes). Raises YtError on a non-200 status."""
    headers = {**POST_HEADERS, "X-Goog-FieldMask": mask} if mask else POST_HEADERS
    r = await session.post(NEXT_URL, json={"context": {"client": CLIENT}, **payload}, headers=headers)
    if r.status_code != 200:
        raise YtError(r.status_code)
    return r.text, wire_size(r)
