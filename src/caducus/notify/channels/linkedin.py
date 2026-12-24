"""The LinkedIn channel: post a drafted text, with a link card, as an organization (a company page) or as a member, and take it down.

Contract with the host
----------------------
The host passes, and Caducus never stores or logs:

* `tokens` (`TokenProvider`): `access_token(account)` returns a current OAuth 2.0 access
  token for that account (scope `w_organization_social` to post as a page, `w_member_social`
  to post as a member). LinkedIn access tokens last sixty days and refresh tokens are issued
  only to approved partners, so the host decides when a person must sign in again. If it
  cannot supply a token it raises, and the delivery stays queued and is retried.
* `guard` (`Guard`): the host's pause. Asked before every post with a zero price, because
  LinkedIn does not charge per post; the host may still refuse because it paused the account.
* `api_version`: the `Linkedin-Version` header value (`YYYYMM`). LinkedIn retires each version
  after about a year, so the host sets the one it has tested.

The account's `external_id` is the author URN: `urn:li:organization:<id>` for a company page
or `urn:li:person:<id>` for a member.

Exactly once. LinkedIn documents no idempotency key for creating a post and the permission
needed to read the page's recent posts is a separate one, so a request that timed out or
answered 5xx has an unknown outcome and is never repeated. The delivery is claimed before the
request; if the claim is already there when `send` runs, an earlier attempt may have posted,
and the delivery is failed with "outcome unknown" so a person looks at the page. A 429 means
the request was not processed: the claim is released and the delivery stays queued. A refusal
(4xx) is recorded as failed and not retried.

The post is an article post when the event has a link: the link, its title and description
are sent as given, because LinkedIn does not read the page. A required cover picture is
fetched, hash-checked exactly as for X, uploaded with the Images API and used as the card's
thumbnail. The commentary has LinkedIn's reserved characters escaped so that nothing the host
wrote turns into a mention, a link target or formatting; hashtags are kept.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from datetime import datetime
from typing import Any, Callable, Dict, Mapping, Optional
from urllib.parse import quote

from ..delivery_log import DeliveryLog
from ..directory import ChannelAccount, Directory
from ..logs import emit
from ..prices import Price
from ..store import Store
from .base import Channel, Outcome
from .x import (
    Guard,
    Http,
    HttpResponse,
    MediaFetcher,
    TokenProvider,
    UnknownOutcome,
    UrllibMediaFetcher,
    _image_signature_matches,
)

LOGGER = logging.getLogger("caducus.notify.linkedin")
API = "https://api.linkedin.com"
RESERVED_CHARACTERS = re.compile(r"([\\|{}@\[\]()<>*_~]|#(?![A-Za-z0-9_]))")
FREE = Price("0", "USD", "LinkedIn does not charge for posts; the guard is asked so a paused account posts nothing")


class LinkedInRefused(Exception):
    """LinkedIn definitely refused the request."""


class LinkedInRateLimited(Exception):
    """LinkedIn did not process the request because of its rate limit; try again later."""


def escaped_commentary(text: str) -> str:
    return RESERVED_CHARACTERS.sub(lambda found: "\\" + found.group(1), text)


def post_urn_path(post_urn: str) -> str:
    return quote(post_urn, safe="")


class LinkedInApi:
    def __init__(self, http: Http, tokens: TokenProvider, base_url: str, api_version: str):
        self._http = http
        self._tokens = tokens
        self._base = base_url.rstrip("/")
        self._version = api_version

    def call(
        self, account: ChannelAccount, method: str, path: str, payload: Optional[Any] = None,
        raw_body: Optional[bytes] = None, content_type: str = "application/json",
    ) -> HttpResponse:
        headers = {
            "Authorization": "Bearer " + self._tokens.access_token(account),
            "Linkedin-Version": self._version,
            "X-Restli-Protocol-Version": "2.0.0",
            "Content-Type": content_type,
        }
        body = raw_body if raw_body is not None else (json.dumps(payload).encode("utf-8") if payload is not None else None)
        try:
            answer = self._http.request(method, path if path.startswith("https://") else self._base + path, headers, body)
        except OSError as error:
            raise UnknownOutcome("no answer from LinkedIn: %s" % error) from None
        if answer.status == 429:
            raise LinkedInRateLimited("429 rate limited")
        if answer.status >= 500:
            raise UnknownOutcome("LinkedIn answered %d" % answer.status)
        if answer.status >= 400:
            raise LinkedInRefused("%d %s" % (answer.status, _refusal_words(answer.body)))
        return answer


def _refusal_words(body: bytes) -> str:
    try:
        parsed = json.loads(body.decode("utf-8")) if body else {}
    except ValueError:
        return ""
    return str(parsed.get("message") or parsed.get("code") or "") if isinstance(parsed, dict) else ""


class LinkedInChannel(Channel):
    name = "linkedin"

    def __init__(
        self,
        store: Store,
        log: DeliveryLog,
        directory: Directory,
        *,
        tokens: TokenProvider,
        guard: Guard,
        clock: Callable[[], datetime],
        http: Http,
        api_version: str,
        media_fetcher: Optional[MediaFetcher] = None,
        base_url: str = API,
    ):
        self._store = store
        self._log = log
        self._directory = directory
        self._guard = guard
        self._api = LinkedInApi(http, tokens, base_url, api_version)
        self._media_fetcher = media_fetcher or UrllibMediaFetcher()

    def _fail(self, delivery: Mapping[str, Any], reason: str) -> Outcome:
        self._log.advance(delivery["eventId"], delivery["deliveryId"], "failed", reason=reason)
        emit(LOGGER, "linkedin_failed", eventId=delivery["eventId"], deliveryId=delivery["deliveryId"], reason=reason)
        return Outcome("failed", reason=reason)

    def send(self, delivery: Mapping[str, Any]) -> Outcome:
        event_id, delivery_id, pk = delivery["eventId"], delivery["deliveryId"], delivery["pk"]
        current = self._log.get(event_id, delivery_id)
        if current is None or current["status"] != "queued":
            return Outcome("duplicate")
        account = self._directory.account(delivery["recipientKey"])
        content = self._store.get(pk, "CONTENT#" + delivery_id)
        if account is None or content is None:
            return self._fail(delivery, "account unknown" if account is None else "content missing")
        if not account.external_id.startswith(("urn:li:organization:", "urn:li:person:")):
            return self._fail(delivery, "the account has no LinkedIn author address")
        item = content["items"][0]
        image_required = bool(item.get("imageRequired"))
        image = item.get("image") if image_required else None
        if image_required and not isinstance(image, Mapping):
            return self._fail(delivery, "required cover image is unavailable; no text-only post was sent")
        attempts = current.get("attempts", 0) + 1
        claimed = self._store.put_if_absent(
            {"pk": pk, "sk": "CLAIM#" + delivery_id, "expiresAt": delivery["expiresAt"]}
        )
        if not claimed:
            return self._fail(
                delivery,
                "outcome unknown: an earlier attempt may have posted, and LinkedIn cannot be asked "
                "without the permission to read the page's posts. Look at the page, then resubmit",
            )
        reason = self._guard.refusal(account, FREE)
        if reason:
            self._store.delete(pk, "CLAIM#" + delivery_id)
            self._log.advance(event_id, delivery_id, "refused", reason=reason)
            emit(LOGGER, "linkedin_refused", eventId=event_id, deliveryId=delivery_id, reason=reason)
            return Outcome("failed", reason=reason)
        try:
            thumbnail = self._upload_thumbnail(account, image) if image_required else None
            return self._post(delivery, account, item, thumbnail, attempts)
        except LinkedInRateLimited:
            self._store.delete(pk, "CLAIM#" + delivery_id)
            self._log.advance(event_id, delivery_id, "queued", attempts=attempts)
            emit(LOGGER, "linkedin_rate_limited", eventId=event_id, deliveryId=delivery_id)
            raise
        except UnknownOutcome:
            self._log.advance(event_id, delivery_id, "queued", attempts=attempts)
            emit(LOGGER, "linkedin_unknown_outcome", eventId=event_id, deliveryId=delivery_id)
            raise
        except LinkedInRefused as error:
            return self._fail(delivery, str(error))

    def _post(
        self, delivery: Mapping[str, Any], account: ChannelAccount, item: Mapping[str, Any],
        thumbnail: Optional[str], attempts: int,
    ) -> Outcome:
        body: Dict[str, Any] = {
            "author": account.external_id,
            "commentary": escaped_commentary(item["text"]),
            "visibility": "PUBLIC",
            "distribution": {"feedDistribution": "MAIN_FEED", "targetEntities": [], "thirdPartyDistributionChannels": []},
            "lifecycleState": "PUBLISHED",
            "isReshareDisabledByAuthor": False,
        }
        link = item.get("url")
        if link:
            article: Dict[str, Any] = {"source": link, "title": item.get("title") or link}
            if item.get("description"):
                article["description"] = item["description"]
            if thumbnail:
                article["thumbnail"] = thumbnail
            body["content"] = {"article": article}
        answer = self._api.call(account, "POST", "/rest/posts", body)
        post_urn = answer.headers.get("x-restli-id")
        if not post_urn:
            raise UnknownOutcome("LinkedIn accepted the post but returned no id")
        self._log.advance(
            delivery["eventId"], delivery["deliveryId"], "sent",
            provider_message_id=post_urn, attempts=attempts, charge=FREE,
        )
        self._guard.charged(account, FREE)
        emit(LOGGER, "linkedin_sent", eventId=delivery["eventId"], deliveryId=delivery["deliveryId"], postId=post_urn)
        return Outcome("sent", provider_message_id=post_urn)

    def _upload_thumbnail(self, account: ChannelAccount, image: Mapping[str, Any]) -> str:
        raw = self._verified_image(image)
        started = self._api.call(
            account, "POST", "/rest/images?action=initializeUpload",
            {"initializeUploadRequest": {"owner": account.external_id}},
        )
        value = (json.loads(started.body.decode("utf-8")) or {}).get("value") or {}
        upload_url, image_urn = value.get("uploadUrl"), value.get("image")
        if not upload_url or not image_urn:
            raise LinkedInRefused("LinkedIn gave no upload address for the cover image")
        self._api.call(account, "PUT", upload_url, raw_body=raw, content_type=str(image["contentType"]))
        return image_urn

    def _verified_image(self, image: Mapping[str, Any]) -> bytes:
        raw, content_type = self._media_fetcher.fetch(str(image["url"]), int(image["size"]))
        if (
            content_type != image.get("contentType")
            or len(raw) != image.get("size")
            or hashlib.sha256(raw).hexdigest() != image.get("sha256")
            or not _image_signature_matches(content_type, raw)
        ):
            raise LinkedInRefused("the cover image is not the one that was verified; nothing was posted")
        return raw

    def delete(self, delivery: Mapping[str, Any], *, by: str) -> Outcome:
        event_id, delivery_id = delivery["eventId"], delivery["deliveryId"]
        current = self._log.get(event_id, delivery_id)
        if current is None or "providerMessageId" not in current:
            return Outcome("failed", reason="no post to delete")
        if current["status"] == "withdrawn":
            return Outcome("duplicate", provider_message_id=current["providerMessageId"])
        account = self._directory.account(current["recipientKey"])
        if account is None:
            return Outcome("failed", reason="account unknown")
        post_urn = current["providerMessageId"]
        self._api.call(account, "DELETE", "/rest/posts/" + post_urn_path(post_urn))
        self._log.advance(event_id, delivery_id, "withdrawn", actor=by, reason="withdrawn by " + by)
        emit(LOGGER, "linkedin_withdrawn", eventId=event_id, deliveryId=delivery_id, postId=post_urn)
        return Outcome("withdrawn", provider_message_id=post_urn)
