"""Step definitions for threads on the X channel. A fake X answers over real HTTP; no live call is made."""

from __future__ import annotations

import hashlib
from dataclasses import replace

from behave import given, then, when

from caducus.notify.channels import x as x_module
from caducus.notify.fakes import X_PRICES

LINK = "https://example.com/s/story?utm_source=x"


class _Pictures:
    """The host's pictures, served by URL with the bytes the host approved."""

    def __init__(self):
        self.served = {}

    def fetch(self, url, max_bytes):
        raw, content_type = self.served[url]
        return raw, content_type


def _row(context):
    (row,) = context.xw.log.for_event(context.event_ids[0])
    return row


def _ready(context):
    if not hasattr(context, "thread"):
        context.thread = {"posts": []}
        context.pictures = _Pictures()
        context.xw.x._media_fetcher = context.pictures


@given("a thread of {count:d} posts")
def step_thread(context, count):
    _ready(context)
    context.thread["posts"] = [
        {"text": "Post %d of the thread" % (i + 1) + (" " + LINK if i == count - 1 else ""), "media": None}
        for i in range(count)
    ]


def _picture(context, number, alt, *, approved=True):
    raw = b"\x89PNG\r\n\x1a\npicture for post %d" % number
    url = "https://news.example.com/post-%d.png" % number
    context.pictures.served[url] = (raw, "image/png")
    descriptor = {
        "url": url, "sha256": hashlib.sha256(raw).hexdigest(), "contentType": "image/png",
        "size": len(raw), "alt": alt,
    }
    context.thread["posts"][number - 1]["media"] = descriptor
    return descriptor


@given('post {number:d} of the thread carries a picture with the alt text "{alt}"')
def step_picture(context, number, alt):
    _picture(context, number, alt)


@given("post {number:d} of the thread carries a picture with no alt text")
def step_picture_no_alt(context, number):
    _picture(context, number, "")


@given("post {number:d} of the thread has no text")
def step_no_text(context, number):
    context.thread["posts"][number - 1]["text"] = " "


@given("the picture at its source no longer matches its approved digest")
def step_changed_picture(context):
    for post in context.thread["posts"]:
        media = post["media"]
        if media:
            raw, content_type = context.pictures.served[media["url"]]
            context.pictures.served[media["url"]] = (raw[:-1] + b"!", content_type)


@given("the host has no price for media upload")
def step_no_upload_price(context):
    context.xw.x._prices = replace(X_PRICES, media_upload=None)


@given("X creates post {number:d} but does not answer in time")
def step_post_then_hang(context, number):
    context.xw.x_server.post_script[number] = ("post-then-hang",)


@given("X answers the request for post {number:d} with a 503")
def step_503(context, number):
    context.xw.x_server.post_script[number] = ("status", 503, {"title": "Service Unavailable"}, {})


@given('X answers the request for post {number:d} with 403 "{detail}"')
def step_403(context, number, detail):
    context.xw.x_server.post_script[number] = ("status", 403, {"title": "Forbidden", "detail": detail}, {})


@given('X answers the alt text request with 403 "{detail}"')
def step_alt_403(context, detail):
    # Requests go: post 1 (no picture), then post 2's upload, then its alt text.
    context.xw.x_server.script.extend([None, None, ("status", 403, {"title": "Forbidden", "detail": detail}, {})])


@given("X does not answer the picture upload in time")
def step_upload_hang(context):
    # Requests go: post 1 (no picture), then post 2's upload, which gets no answer.
    context.xw.x_server.script.extend([None, ("hang",)])


@given('the host pauses announcements after post {number:d} because "{reason}"')
def step_pause_after(context, number, reason):
    guard, charged = context.xw.guard, context.xw.guard.charged
    count = []

    def charged_then_pause(account, price):
        charged(account, price)
        count.append(price)
        if len(count) == number:
            guard.paused = reason

    guard.charged = charged_then_pause


@when('the host has paused announcements because "{reason}"')
def step_paused_now(context, reason):
    context.xw.guard.paused = reason


@given("an earlier attempt of the thread claimed the delivery and then died")
def step_claimed(context):
    context.claim_first = True


def _send(context, event_id, after, posts=None):
    context.event_ids.append(event_id)
    thread = {"posts": context.thread["posts"] if posts is None else posts, "after": after}
    context.results.append(context.xw.announce_thread(event_id, thread))
    if getattr(context, "claim_first", False):
        (row,) = context.xw.log.for_event(event_id)
        context.xw.store.put_if_absent(
            {"pk": row["pk"], "sk": "CLAIM#" + row["deliveryId"], "expiresAt": row["expiresAt"]}
        )


@when('the host sends the new thread "{event_id}"')
def step_send(context, event_id):
    _send(context, event_id, [])


@when('the host sends the thread "{event_id}" resuming after the posts "{ids}"')
def step_send_resuming(context, event_id, ids):
    _send(context, event_id, [i.strip() for i in ids.split(",")])


@when('the host sends the thread "{event_id}" with no posts')
def step_send_empty(context, event_id):
    _ready(context)
    _send(context, event_id, [], posts=[])


# -- what happened ----------------------------------------------------------


@then("the X channel module declares thread support")
def step_declares(context):
    assert x_module.THREAD_SUPPORTED is True


@then("{count:d} posts are made at X, in order")
@then("{count:d} post is made at X, in order")
def step_made(context, count):
    posts = context.xw.x_server.posts
    assert len(posts) == count, posts
    expected = context.thread["posts"][len(context.thread["posts"]) - count:]
    assert [p["text"] for p in posts] == [p["text"] for p in expected]


@then("the lead post is not a reply")
def step_lead_plain(context):
    assert context.xw.x_server.posts[0].get("reply") is None


@then("each later post replies to the post before it")
def step_replies(context):
    posts = context.xw.x_server.posts
    for earlier, later in zip(posts, posts[1:]):
        assert later.get("reply") == earlier["id"], posts


@then('the first of them replies to the post "{post_id}"')
def step_first_replies(context, post_id):
    assert context.xw.x_server.posts[0].get("reply") == post_id


@then("the delivery is \"sent\" with the lead post's id as its post id")
def step_sent_lead(context):
    row = _row(context)
    assert row["status"] == "sent" and row["providerMessageId"] == context.xw.x_server.posts[0]["id"], row


@then('the delivery is "sent" with the post id "{post_id}"')
def step_sent_id(context, post_id):
    row = _row(context)
    assert row["status"] == "sent" and row["providerMessageId"] == post_id, row


@then("the delivery lists the {count:d} confirmed posts in order")
@then("the delivery lists {count:d} confirmed post in order")
def step_lists(context, count):
    row = _row(context)
    made = [p["id"] for p in context.xw.x_server.posts]
    assert row["threadPosts"] == made[:count] and len(row["threadPosts"]) == count, (row, made)


@then("the delivery lists no confirmed posts")
def step_lists_none(context):
    assert _row(context).get("threadPosts", []) == []


@then("{count:d} pictures were uploaded to X as tweet images")
def step_uploaded(context, count):
    uploads = context.xw.x_server.uploads
    assert len(uploads) == count and all(u["category"] == "tweet_image" for u in uploads), uploads


@then("no picture was uploaded to X")
def step_none_uploaded(context):
    assert context.xw.x_server.uploads == []


@then("each picture's alt text was set before its post was made")
def step_alt_before(context):
    server = context.xw.x_server
    assert len(server.metadata) == len(server.uploads)
    for upload, metadata in zip(server.uploads, server.metadata):
        assert metadata["id"] == upload["id"]
        post = next(p for p in server.posts if (p["media"] or {}).get("media_ids") == [upload["id"]])
        assert server.order.index(("metadata", upload["id"])) < server.order.index(("post", post["id"]))
    alts = [m["alt"] for m in server.metadata]
    assert alts == [p["media"]["alt"] for p in context.thread["posts"] if p["media"]], alts


@then("post 1 and post 3 each carry their own picture's media id")
def step_own_media(context):
    server = context.xw.x_server
    first, last = server.uploads
    assert server.posts[0]["media"] == {"media_ids": [first["id"]]}
    assert server.posts[2]["media"] == {"media_ids": [last["id"]]}
    assert first["bytes"] != last["bytes"]


@then("post 2 carries no media")
def step_no_media(context):
    assert context.xw.x_server.posts[1]["media"] is None


@then("the account's recent posts were not read")
def step_not_read(context):
    assert all(r["method"] != "GET" for r in context.xw.x_server.requests)


@then("{count:d} posts exist at X")
@then("{count:d} post exists at X")
def step_exist(context, count):
    assert len(context.xw.x_server.posts) == count, context.xw.x_server.posts


@then("the delivery failed and is marked ambiguous")
def step_ambiguous(context):
    row = _row(context)
    assert row["status"] == "failed" and row["reason"] and row["threadAmbiguous"] is True, row


@then("the delivery is not marked ambiguous")
def step_not_ambiguous(context):
    assert not _row(context).get("threadAmbiguous")


@then("the picture upload was charged")
def step_upload_charged(context):
    # post 1 (0.015) + the upload (0.005); the refused alt text posts nothing more
    assert _row(context)["cost"] == "0.020", _row(context)


@then("no posts remain at X")
def step_none_remain(context):
    assert context.xw.x_server.posts == []


@then('X was asked to delete the posts "{first}", "{second}" and the new post')
def step_deleted_all(context, first, second):
    deleted = {r["path"].rsplit("/", 1)[1] for r in context.xw.x_server.requests if r["method"] == "DELETE"}
    made = [r for r in context.xw.x_server.requests if r["method"] == "POST" and r["path"] == "/2/tweets"]
    assert len(made) == 1 and len(deleted) == 3 and {first, second} < deleted, (deleted, made)
