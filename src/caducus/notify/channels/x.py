"""The X channel: post a drafted text to a connected X account, and take it down.

Contract with the host
----------------------
The host passes, and Caducus never stores or logs:

* `tokens` (`TokenProvider`): `access_token(account)` returns a current OAuth 2.0
  user-context access token for that account. The host keeps the rotating
  refresh token wherever it likes and refreshes under its own lock. If it
  cannot, it raises; the delivery then stays queued and is retried.
* `prices` (`PriceTable`): what X charges, copied from X's price list with its
  date. X returns no price with an answer, so the channel records the price it
  applied from this table and never guesses one.
* `guard` (`Guard`): the host's pause and budget. Asked before every post.
* `recent` (`RecentPosts`, optional): the check before retry. The default reads
  the account's latest posts from X.

Exactly once. X documents no idempotency key for creating a post, so a request
that timed out or answered 5xx has an unknown outcome and is never repeated
blindly. Before the request the delivery is claimed. If the claim is already
there when `send` runs, an earlier attempt may have posted (it timed out, or the
process died); the channel then asks `recent` for the account's posts and, if the
post is there, records it as sent instead of posting again. Only a definite "not
posted" lets the post go out. A definite refusal (4xx) is recorded as failed and
not retried. A 429 is a definite "not processed": the channel waits until
`x-rate-limit-reset` and repeats the request.

The text is posted exactly as the host drafted it; the channel adds nothing that
X would turn into a mention or a link.

Threads. A `story.announce` event whose `facts.thread` is `{posts: [{text, media}], after: [ids]}`
is posted as an ordered thread: the first post to make is a plain post (or a reply to the last
of `after`), and each later post replies to the one before it. `media` is
`{url, sha256, contentType, size, alt}`: one picture, verified exactly as a cover is, uploaded
(`POST /2/media/upload`) and given its alt text (`POST /2/media/metadata`) before it is attached.
`after` are the ids the host already confirmed: they are never posted again. Every picture is
checked and priced before the first post goes out. Each confirmed post is recorded on the delivery
at once (`threadPosts`), with its price. The Guard is asked before each post (with its upload); a
refusal part-way closes the delivery `refused` with the confirmed prefix kept. When X gives no
clear answer to a post (a timeout, a 5xx, a lost id), the channel stops, marks the delivery
`failed` with `threadAmbiguous`, and posts nothing more: it does not read the account and carry
on, because the host must have a person reconcile the account and resubmit with the confirmed
ids in `after`. A claim left by an attempt that died mid-request is treated the same way. A
definite refusal by X, or by a picture check, also ends the thread as `failed`, with the prefix
kept. `delete` takes down every post of the thread.

Counting. `recent_count(account, query)` asks X how many posts matched a search
query in the last seven days (`GET /2/tweets/counts/recent`, priced per request).
It goes through the same guard as a post: refused when the host has paused the
account or the budget cannot cover it, and charged to the same budget once X
answers. It never waits out a 429; it raises `XRefused` and the host carries on
without the number.
"""

from __future__ import annotations

import base64
import hashlib
import ipaddress
import json
import logging
import re
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence
from urllib.parse import quote, urlencode

from ..delivery_log import DeliveryLog
from ..directory import ChannelAccount, Directory
from ..logs import emit
from ..prices import Price
from ..store import Store
from .base import Channel, Outcome

LOGGER = logging.getLogger("caducus.notify.x")
API = "https://api.x.com"
NATIVE_IMAGE_UPLOAD_SUPPORTED = True
# Papyrus reads this as it reads the flag above: threads may be turned on only when it is True.
THREAD_SUPPORTED = True
ALT_TEXT_LIMIT = 1000  # what X allows for a picture's alt text
URL_IN_TEXT = re.compile(r"https?://\S+")


class UnknownOutcome(Exception):
    """The request may or may not have reached X. Do not repeat it blindly: the
    delivery stays claimed, and the next attempt checks X first."""


class XRefused(Exception):
    """X definitely refused the request."""


@dataclass(frozen=True)
class PriceTable:
    """The host's copy of X's price list. Each price names its source and date."""

    post: Price
    post_with_url: Price
    delete: Price
    read_per_post: Price
    # GET /2/tweets/counts/recent, per request. Optional: without it `recent_count` refuses.
    count_recent: Optional[Price] = None
    # X's published price list does not currently enumerate the media-upload endpoint.
    # A host must supply an explicit price before a required cover can be uploaded.
    media_upload: Optional[Price] = None


class MediaFetcher:
    def fetch(self, url: str, max_bytes: int) -> tuple[bytes, str]:
        raise NotImplementedError


class UrllibMediaFetcher(MediaFetcher):
    """Fetch a public HTTPS image without forwarding the X bearer token or following redirects."""

    def fetch(self, url: str, max_bytes: int) -> tuple[bytes, str]:
        parts = urllib.parse.urlsplit(url)
        if parts.scheme != "https" or not parts.hostname or parts.username or parts.password:
            raise XRefused("cover image must use a public HTTPS URL")
        hostname = parts.hostname.lower().rstrip(".")
        if hostname in {"localhost", "localhost.localdomain"} or hostname.endswith((".local", ".internal", ".localhost")):
            raise XRefused("cover image URL is not public")
        try:
            addresses = {ipaddress.ip_address(row[4][0]) for row in socket.getaddrinfo(hostname, parts.port or 443, type=socket.SOCK_STREAM)}
        except (OSError, ValueError):
            raise XRefused("cover image host could not be resolved") from None
        if not addresses or any(not address.is_global for address in addresses):
            raise XRefused("cover image host is not public")

        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, request, response, code, message, headers, new_url):  # type: ignore[no-untyped-def]
                return None

        opener = urllib.request.build_opener(NoRedirect)
        request = urllib.request.Request(url, headers={"Accept": "image/jpeg,image/png,image/webp,image/gif"})
        try:
            with opener.open(request, timeout=15) as response:
                content_type = response.headers.get_content_type().lower()
                if response.status != 200:
                    raise XRefused("cover image could not be fetched")
                raw = response.read(max_bytes + 1)
        except urllib.error.HTTPError as error:
            raise XRefused("cover image fetch returned HTTP %s" % error.code) from None
        except (urllib.error.URLError, TimeoutError, OSError):
            raise XRefused("cover image could not be fetched") from None
        if len(raw) > max_bytes:
            raise XRefused("cover image exceeds the upload limit")
        return raw, content_type


class TokenProvider:
    def access_token(self, account: ChannelAccount) -> str:
        raise NotImplementedError


class Guard:
    """The host's pause and budget."""

    def refusal(self, account: ChannelAccount, price: Price) -> Optional[str]:
        """Why this account may not spend `price` now (paused, budget reached), or None."""
        raise NotImplementedError

    def charged(self, account: ChannelAccount, price: Price) -> None:
        """Called once for every price the channel records on a delivery."""
        raise NotImplementedError


@dataclass(frozen=True)
class RecentResult:
    post_id: Optional[str]  # the post found, or None
    posts_read: int  # what X returned, because reads are priced per post returned


class RecentPosts:
    """The check before retry: is a post matching `match` already on the account?"""

    def find(self, account: ChannelAccount, match: str) -> RecentResult:
        raise NotImplementedError


def _image_signature_matches(content_type: str, raw: bytes) -> bool:
    """Check that the fetched bytes actually match the declared image format before upload."""
    if content_type == "image/jpeg":
        return raw.startswith(b"\xff\xd8\xff")
    if content_type == "image/png":
        return raw.startswith(b"\x89PNG\r\n\x1a\n")
    if content_type == "image/gif":
        return raw.startswith((b"GIF87a", b"GIF89a"))
    if content_type == "image/webp":
        return len(raw) >= 12 and raw.startswith(b"RIFF") and raw[8:12] == b"WEBP"
    return False


def _sum_price(*prices: Price) -> Price:
    """Reserve the combined amount in one guard check while retaining both source notes."""
    from decimal import Decimal

    currencies = {price.currency for price in prices}
    if len(currencies) != 1:
        raise ValueError("X request prices must use one currency")
    return Price(str(sum((Decimal(price.amount) for price in prices), Decimal("0"))),
                 prices[0].currency, "; ".join(dict.fromkeys(price.note for price in prices)))


@dataclass(frozen=True)
class HttpResponse:
    status: int
    headers: Mapping[str, str]  # lower-case names
    body: bytes


class Http:
    def request(
        self, method: str, url: str, headers: Mapping[str, str], body: Optional[bytes]
    ) -> HttpResponse:
        """Return any answer X gives; raise OSError (including timeouts) when none arrived."""
        raise NotImplementedError


class UrllibHttp(Http):
    def __init__(self, timeout: float):
        self._timeout = timeout

    def request(self, method, url, headers, body):  # type: ignore[no-untyped-def]
        request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
        try:
            with urllib.request.urlopen(request, timeout=self._timeout) as answer:
                return HttpResponse(
                    answer.status,
                    {k.lower(): v for k, v in answer.headers.items()},
                    answer.read(),
                )
        except urllib.error.HTTPError as error:
            return HttpResponse(
                error.code, {k.lower(): v for k, v in error.headers.items()}, error.read()
            )
        except urllib.error.URLError as error:
            raise OSError(str(error.reason)) from None


class XApi:
    """Authenticated calls to X that wait out a 429 and never swallow an unknown outcome."""

    def __init__(
        self,
        http: Http,
        tokens: TokenProvider,
        base_url: str,
        clock: Callable[[], datetime],
        sleep: Callable[[float], None],
    ):
        self._http = http
        self._tokens = tokens
        self._base = base_url.rstrip("/")
        self._clock = clock
        self._sleep = sleep

    def call(
        self, account: ChannelAccount, method: str, path: str, payload: Optional[Any] = None,
        wait_on_rate_limit: bool = True,
    ) -> Any:
        while True:
            headers = {
                "Authorization": "Bearer " + self._tokens.access_token(account),
                "Content-Type": "application/json",
            }
            body = json.dumps(payload).encode("utf-8") if payload is not None else None
            try:
                answer = self._http.request(method, self._base + path, headers, body)
            except OSError as error:
                raise UnknownOutcome("no answer from X: %s" % error) from None
            if answer.status == 429:
                if not wait_on_rate_limit:
                    raise XRefused("429 rate limited")
                reset = answer.headers.get("x-rate-limit-reset")
                if reset is None:
                    raise XRefused("429 with no x-rate-limit-reset; not processed")
                wait = float(reset) - self._clock().timestamp()
                emit(LOGGER, "x_rate_limited", wait=max(wait, 0))
                self._sleep(max(wait, 0))
                continue
            if answer.status >= 500:
                raise UnknownOutcome("X answered %d" % answer.status)
            data = _json(answer.body)
            if answer.status >= 400:
                raise XRefused(
                    "%d %s" % (answer.status, data.get("detail") or data.get("title") or "")
                )
            return data


def _json(body: bytes) -> Dict[str, Any]:
    try:
        value = json.loads(body.decode("utf-8")) if body else {}
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


class XRecentPosts(RecentPosts):
    """Reads the account's latest posts (GET /2/users/:id/tweets) and matches a link or text.

    `count` is how many of the latest posts to read (X allows 5 to 100). The
    account is the publication's own, so a post made a moment ago is among the
    newest; the host chooses how far back to look, and pays $ per post read.
    """

    def __init__(self, api: XApi, count: int):
        self._api = api
        self._count = count

    def find(self, account: ChannelAccount, match: str) -> RecentResult:
        query = urlencode({"max_results": self._count, "tweet.fields": "entities"})
        data = self._api.call(account, "GET", "/2/users/%s/tweets?%s" % (quote(account.external_id), query))
        posts: List[Mapping[str, Any]] = data.get("data") or []
        for post in posts:
            urls = [u.get("expanded_url") for u in (post.get("entities") or {}).get("urls") or []]
            if match in urls or match == post.get("text"):
                return RecentResult(post["id"], len(posts))
        return RecentResult(None, len(posts))


class XChannel(Channel):
    name = "x"

    def __init__(
        self,
        store: Store,
        log: DeliveryLog,
        directory: Directory,
        *,
        tokens: TokenProvider,
        prices: PriceTable,
        guard: Guard,
        clock: Callable[[], datetime],
        http: Http,
        recent: Optional[RecentPosts] = None,
        recent_count: Optional[int] = None,
        media_fetcher: Optional[MediaFetcher] = None,
        base_url: str = API,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self._store = store
        self._log = log
        self._directory = directory
        self._prices = prices
        self._guard = guard
        self._api = XApi(http, tokens, base_url, clock, sleep)
        if recent is None:
            if recent_count is None:
                raise ValueError("pass `recent`, or `recent_count` for the built-in reader")
            recent = XRecentPosts(self._api, recent_count)
        self._recent = recent
        self._media_fetcher = media_fetcher or UrllibMediaFetcher()

    # -- bookkeeping ---------------------------------------------------------

    def _fail(self, delivery: Mapping[str, Any], reason: str) -> Outcome:
        self._log.advance(delivery["eventId"], delivery["deliveryId"], "failed", reason=reason)
        emit(LOGGER, "x_failed", eventId=delivery["eventId"], deliveryId=delivery["deliveryId"], reason=reason)
        return Outcome("failed", reason=reason)

    def _sent(
        self, delivery: Mapping[str, Any], account: ChannelAccount, post_id: str,
        attempts: int, charge: Optional[Price],
    ) -> Outcome:
        """Record the post id and what it cost in one write, so neither is lost without the other."""
        self._log.advance(
            delivery["eventId"], delivery["deliveryId"], "sent",
            provider_message_id=post_id, attempts=attempts, charge=charge,
        )
        if charge is not None:
            self._guard.charged(account, charge)
        emit(LOGGER, "x_sent", eventId=delivery["eventId"], deliveryId=delivery["deliveryId"], postId=post_id)
        return Outcome("sent", provider_message_id=post_id)

    def _read_price(self, result: RecentResult) -> Optional[Price]:
        return self._prices.read_per_post.times(result.posts_read) if result.posts_read else None

    def _charge_read(self, delivery: Mapping[str, Any], account: ChannelAccount, charge: Optional[Price]) -> None:
        if charge is not None:
            self._log.advance(delivery["eventId"], delivery["deliveryId"], "queued", charge=charge)
            self._guard.charged(account, charge)

    # -- send ----------------------------------------------------------------

    def send(self, delivery: Mapping[str, Any]) -> Outcome:
        event_id, delivery_id, pk = delivery["eventId"], delivery["deliveryId"], delivery["pk"]
        current = self._log.get(event_id, delivery_id)
        if current is None or current["status"] != "queued":
            return Outcome("duplicate")
        account = self._directory.account(delivery["recipientKey"])
        content = self._store.get(pk, "CONTENT#" + delivery_id)
        if account is None or content is None:
            return self._fail(delivery, "account unknown" if account is None else "content missing")
        item = content["items"][0]
        if isinstance(item.get("thread"), Mapping):
            return self._send_thread(delivery, account, item["thread"], current)
        text, match = item["text"], item.get("url") or item["text"]
        image_required = bool(item.get("imageRequired"))
        image = item.get("image") if image_required else None
        if image_required and not isinstance(image, Mapping):
            return self._fail(delivery, "required cover image is unavailable; no text-only post was sent")
        post_price = self._prices.post_with_url if URL_IN_TEXT.search(text) else self._prices.post
        attempts = current.get("attempts", 0) + 1
        claimed = self._store.put_if_absent(
            {"pk": pk, "sk": "CLAIM#" + delivery_id, "expiresAt": delivery["expiresAt"]}
        )
        try:
            if not claimed:
                # An earlier attempt may have posted. Look before posting again.
                try:
                    result = self._recent.find(account, match)
                except XRefused as error:
                    return self._fail(delivery, "could not check for an earlier post: %s" % error)
                if result.post_id:
                    return self._sent(delivery, account, result.post_id, attempts, self._read_price(result))
                self._charge_read(delivery, account, self._read_price(result))
            image_price = self._prices.media_upload if image_required else None
            if image_required and image_price is None:
                return self._fail(delivery, "no configured price for required cover-image upload; no post was sent")
            guard_price = _sum_price(image_price, post_price) if image_price is not None else post_price
            reason = self._guard.refusal(account, guard_price)
            if reason:
                self._store.delete(pk, "CLAIM#" + delivery_id)
                self._log.advance(event_id, delivery_id, "refused", reason=reason)
                emit(LOGGER, "x_refused", eventId=event_id, deliveryId=delivery_id, reason=reason)
                return Outcome("failed", reason=reason)
            media_id = self._upload_cover(delivery, account, image, image_price) if image_required else None
            return self._post(delivery, account, text, match, post_price, attempts, media_id=media_id)
        except UnknownOutcome:
            self._log.advance(event_id, delivery_id, "queued", attempts=attempts)
            emit(LOGGER, "x_unknown_outcome", eventId=event_id, deliveryId=delivery_id)
            raise
        except XRefused as error:
            return self._fail(delivery, str(error))

    def _post(
        self, delivery: Mapping[str, Any], account: ChannelAccount, text: str,
        match: str, price: Price, attempts: int, *, media_id: Optional[str] = None,
    ) -> Outcome:
        try:
            payload: Dict[str, Any] = {"text": text}
            if media_id:
                payload["media"] = {"media_ids": [media_id]}
            answer = self._api.call(account, "POST", "/2/tweets", payload)
        except XRefused as error:
            if "duplicate content" in str(error).lower():
                # X says this text is already posted. Believe it only once the account shows it.
                result = self._recent.find(account, match)
                if result.post_id:
                    return self._sent(delivery, account, result.post_id, attempts, self._read_price(result))
                self._charge_read(delivery, account, self._read_price(result))
            raise
        post_id = (answer.get("data") or {}).get("id")
        if not post_id:
            raise UnknownOutcome("X accepted the post but returned no id")
        return self._sent(delivery, account, post_id, attempts, price)

    def _upload_cover(self, delivery: Mapping[str, Any], account: ChannelAccount, image: Mapping[str, Any], price: Price) -> str:
        """Upload only the validator-pinned bytes. Any mismatch ends the attempt before create-post."""
        raw = self._verified_image(
            image, "required cover descriptor is invalid; no post was sent",
            "cover image changed after validation or has an unsupported format; no post was sent",
        )
        return self._upload_image(delivery, account, raw, price, "cover", "No post was sent.")

    def _verified_image(self, image: Mapping[str, Any], invalid: str, changed: str) -> bytes:
        """Fetch the picture and check its bytes against the descriptor's digest, size and type."""
        url, digest, content_type, expected_size = image.get("url"), image.get("sha256"), image.get("contentType"), image.get("size")
        supported = {"image/jpeg", "image/png", "image/webp", "image/gif"}
        if (not isinstance(url, str) or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", digest)
                or content_type not in supported or isinstance(expected_size, bool) or not isinstance(expected_size, int)
                or expected_size < 1 or expected_size > 5_000_000):
            raise XRefused(invalid)
        raw, fetched_type = self._media_fetcher.fetch(url, 5_000_000)
        if (len(raw) != expected_size or fetched_type.lower() != content_type or hashlib.sha256(raw).hexdigest() != digest.lower()
                or not _image_signature_matches(content_type, raw)):
            raise XRefused(changed)
        return raw

    def _upload_image(
        self, delivery: Mapping[str, Any], account: ChannelAccount, raw: bytes, price: Price, noun: str, consequence: str,
    ) -> str:
        """POST /2/media/upload, recording its price as soon as X may have billed it."""
        try:
            answer = self._api.call(account, "POST", "/2/media/upload", {
                "media": base64.b64encode(raw).decode("ascii"), "media_category": "tweet_image",
            })
        except UnknownOutcome:
            # X may have accepted and billed the upload despite a lost response.
            self._log.advance(delivery["eventId"], delivery["deliveryId"], "queued", charge=price)
            self._guard.charged(account, price)
            raise
        except XRefused as error:
            if "403" in str(error) or "forbidden" in str(error).lower():
                raise XRefused("X refused the %s upload; reconnect the account with media.write. %s" % (noun, consequence)) from None
            raise
        media_id = (answer.get("data") or {}).get("id")
        if not isinstance(media_id, str) or not media_id:
            # The upload got a successful response. Charge it before refusing the incomplete answer.
            self._log.advance(delivery["eventId"], delivery["deliveryId"], "queued", charge=price)
            self._guard.charged(account, price)
            raise UnknownOutcome("X accepted the %s upload but returned no media id" % noun)
        self._log.advance(delivery["eventId"], delivery["deliveryId"], "queued", charge=price)
        self._guard.charged(account, price)
        return media_id

    # -- thread --------------------------------------------------------------

    def _thread_ambiguous(self, delivery: Mapping[str, Any], reason: str) -> Outcome:
        """X gave no clear answer for a post: stop, post nothing more, keep the claim, and say so."""
        self._log.advance(delivery["eventId"], delivery["deliveryId"], "failed", reason=reason, thread_ambiguous=True)
        emit(LOGGER, "x_thread_ambiguous", eventId=delivery["eventId"], deliveryId=delivery["deliveryId"])
        return Outcome("failed", reason=reason)

    def _send_thread(
        self, delivery: Mapping[str, Any], account: ChannelAccount, thread: Mapping[str, Any], current: Mapping[str, Any],
    ) -> Outcome:
        event_id, delivery_id, pk = delivery["eventId"], delivery["deliveryId"], delivery["pk"]
        posts: List[Mapping[str, Any]] = list(thread["posts"])
        after: List[str] = list(thread.get("after") or [])
        total, attempts = len(posts), current.get("attempts", 0) + 1
        claimed = self._store.put_if_absent(
            {"pk": pk, "sk": "CLAIM#" + delivery_id, "expiresAt": delivery["expiresAt"]}
        )
        if not claimed:
            # An earlier attempt died with a request in flight, so one post may be at X unrecorded.
            # Never read the account and carry on: a person reconciles it.
            return self._thread_ambiguous(
                delivery, "an earlier attempt was cut off mid-request; a person must read the account and resubmit with the confirmed posts"
            )
        self._log.advance(
            event_id, delivery_id, "queued", attempts=attempts, thread_after=after,
            provider_message_id=after[0] if after else None,
        )
        try:
            pictures = self._verified_thread_pictures(posts, len(after))
            confirmed = list(after)
            for number in range(len(after), total):
                text = posts[number]["text"]
                post_price = self._prices.post_with_url if number == total - 1 or URL_IN_TEXT.search(text) else self._prices.post
                upload_price = self._prices.media_upload if number in pictures else None
                reason = self._guard.refusal(account, _sum_price(upload_price, post_price) if upload_price else post_price)
                if reason:
                    self._store.delete(pk, "CLAIM#" + delivery_id)
                    self._log.advance(event_id, delivery_id, "refused", reason=reason)
                    emit(LOGGER, "x_refused", eventId=event_id, deliveryId=delivery_id, reason=reason)
                    return Outcome("failed", reason=reason)
                payload: Dict[str, Any] = {"text": text}
                if confirmed:
                    payload["reply"] = {"in_reply_to_tweet_id": confirmed[-1]}
                if upload_price is not None:
                    try:
                        media_id = self._upload_image(delivery, account, pictures[number], upload_price, "picture", "No more posts were made.")
                        self._set_alt_text(account, media_id, posts[number]["media"]["alt"])
                    except UnknownOutcome as error:
                        # No post was attempted for this picture, so nothing can be duplicated.
                        raise XRefused("no clear answer from X for the picture of post %d (%s); that post was not made" % (number + 1, error)) from None
                    payload["media"] = {"media_ids": [media_id]}
                try:
                    answer = self._api.call(account, "POST", "/2/tweets", payload)
                    post_id = (answer.get("data") or {}).get("id")
                    if not isinstance(post_id, str) or not post_id:
                        raise UnknownOutcome("X accepted the post but returned no id")
                except UnknownOutcome as error:
                    return self._thread_ambiguous(
                        delivery, "no clear answer from X for post %d of %d (%s); a person must read the account" % (number + 1, total, error)
                    )
                confirmed.append(post_id)
                self._log.advance(
                    event_id, delivery_id, "queued", charge=post_price, thread_post=post_id,
                    provider_message_id=post_id if not after and number == 0 else None,
                )
                self._guard.charged(account, post_price)
            self._log.advance(event_id, delivery_id, "sent", provider_message_id=confirmed[0], attempts=attempts)
            emit(LOGGER, "x_sent", eventId=event_id, deliveryId=delivery_id, postId=confirmed[0], posts=len(confirmed) - len(after))
            return Outcome("sent", provider_message_id=confirmed[0])
        except XRefused as error:
            return self._fail(delivery, str(error))

    def _verified_thread_pictures(self, posts: Sequence[Mapping[str, Any]], first: int) -> Dict[int, bytes]:
        """Every picture still to post, fetched and checked before the first post goes out."""
        pictures: Dict[int, bytes] = {}
        for number in range(first, len(posts)):
            media = posts[number].get("media")
            if media is None:
                continue
            label = "thread picture %d" % (number + 1)
            if not isinstance(media, Mapping):
                raise XRefused("%s descriptor is invalid; nothing more was posted" % label)
            alt = media.get("alt")
            if not isinstance(alt, str) or not alt.strip() or len(alt) > ALT_TEXT_LIMIT:
                raise XRefused("%s needs alt text of 1 to %d characters; nothing more was posted" % (label, ALT_TEXT_LIMIT))
            if self._prices.media_upload is None:
                raise XRefused("no configured price for picture upload; nothing more was posted")
            pictures[number] = self._verified_image(
                media, "%s descriptor is invalid; nothing more was posted" % label,
                "%s changed after validation or has an unsupported format; nothing more was posted" % label,
            )
        return pictures

    def _set_alt_text(self, account: ChannelAccount, media_id: str, alt: str) -> None:
        """POST /2/media/metadata. A picture never goes out without its alt text."""
        try:
            self._api.call(account, "POST", "/2/media/metadata", {"id": media_id, "metadata": {"alt_text": {"text": alt}}})
        except XRefused as error:
            raise XRefused("X refused the alt text of the picture (%s); that post was not made" % error) from None

    # -- count ---------------------------------------------------------------

    def recent_count(self, account: ChannelAccount, query: str) -> int:
        """How many posts matched `query` in the last seven days.

        Raises `XRefused` when the host's guard refuses (paused, budget reached), when
        there is no price for counts, or when X refuses, rate-limits or answers with no
        count; `UnknownOutcome` when X gives no answer. The price is charged to the
        host's guard once X has answered with a count.
        """
        price = self._prices.count_recent
        if price is None:
            raise XRefused("no price for counting posts")
        if not query.strip():
            raise XRefused("empty query")
        reason = self._guard.refusal(account, price)
        if reason:
            emit(LOGGER, "x_count_refused", reason=reason)
            raise XRefused(reason)
        data = self._api.call(
            account, "GET", "/2/tweets/counts/recent?" + urlencode({"query": query}),
            wait_on_rate_limit=False,
        )
        meta = data.get("meta") or {}
        # X's docs disagree on the name: the quickstart says total_tweet_count, the schema total_post_count.
        total = meta.get("total_post_count", meta.get("total_tweet_count"))
        if isinstance(total, bool) or not isinstance(total, int):
            raise XRefused("X answered with no count")
        self._guard.charged(account, price)
        emit(LOGGER, "x_counted", count=total)
        return total

    # -- delete --------------------------------------------------------------

    def delete(self, delivery: Mapping[str, Any], *, by: str) -> Outcome:
        """Take the post down (DELETE /2/tweets/:id) and record who did, when and what it cost."""
        event_id, delivery_id = delivery["eventId"], delivery["deliveryId"]
        current = self._log.get(event_id, delivery_id)
        if current is None or "providerMessageId" not in current:
            return Outcome("failed", reason="no post to delete")
        if current["status"] == "withdrawn":
            return Outcome("duplicate", provider_message_id=current["providerMessageId"])
        account = self._directory.account(current["recipientKey"])
        if account is None:
            return Outcome("failed", reason="account unknown")
        post_id = current["providerMessageId"]
        if "threadAfter" in current or "threadPosts" in current:
            return self._delete_thread(current, account, post_id, by)
        deleted_now = self._delete_post_or_find_it_gone(account, post_id)
        self._log.advance(
            event_id, delivery_id, "withdrawn", actor=by, charge=self._prices.delete if deleted_now else None,
            reason="withdrawn by " + by + ("" if deleted_now else "; the post was already gone at X"),
        )
        if deleted_now:
            self._guard.charged(account, self._prices.delete)
        emit(LOGGER, "x_withdrawn", eventId=event_id, deliveryId=delivery_id, postId=post_id)
        return Outcome("withdrawn", provider_message_id=post_id)

    def _delete_post_or_find_it_gone(self, account: ChannelAccount, post_id: str) -> bool:
        """True when this call deleted the post, False when X shows it was already gone (deleted by hand). Any other answer from X raises `XRefused`, so the delete is not recorded."""
        path = "/2/tweets/" + quote(post_id)
        try:
            answer = self._api.call(account, "DELETE", path)
        except XRefused as refusal:
            if not str(refusal).startswith("404"):
                raise
            return False
        if (answer.get("data") or {}).get("deleted"):
            return True
        try:
            found = self._api.call(account, "GET", path)
        except XRefused as refusal:
            if str(refusal).startswith("404"):
                return False
            raise
        if not found.get("data") and any(
            (item.get("title") or "").lower() == "not found error" for item in found.get("errors") or []
        ):
            return False
        raise XRefused("X did not confirm the delete of post %s" % post_id)

    def _delete_thread(self, current: Mapping[str, Any], account: ChannelAccount, lead: str, by: str) -> Outcome:
        """Delete every post of the thread, the ones an earlier event confirmed included. Each
        deletion is priced and recorded as it happens, so a repeat after a failure skips what is
        already down."""
        event_id, delivery_id = current["eventId"], current["deliveryId"]
        for post_id in [*current.get("threadAfter", []), *current.get("threadPosts", [])]:
            if post_id in (self._log.get(event_id, delivery_id) or {}).get("threadDeleted", []):
                continue
            deleted_now = self._delete_post_or_find_it_gone(account, post_id)
            self._log.advance(
                event_id, delivery_id, current["status"], charge=self._prices.delete if deleted_now else None, thread_deleted=post_id,
            )
            if deleted_now:
                self._guard.charged(account, self._prices.delete)
        self._log.advance(event_id, delivery_id, "withdrawn", actor=by, reason="withdrawn by " + by)
        emit(LOGGER, "x_withdrawn", eventId=event_id, deliveryId=delivery_id, postId=lead)
        return Outcome("withdrawn", provider_message_id=lead)
