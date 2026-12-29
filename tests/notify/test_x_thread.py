"""Threads on the X channel, against the fake X over loopback. No live X call is made."""

from __future__ import annotations

import hashlib
import json
import os

import pytest

from caducus.notify.channels.x import THREAD_SUPPORTED, XRefused
from caducus.notify.fakes import XWorld

PNG = b"\x89PNG\r\n\x1a\nunit picture"


class Pictures:
    def fetch(self, url, max_bytes):
        return PNG, "image/png"


def media(alt="A picture"):
    return {"url": "https://news.example.com/a.png", "sha256": hashlib.sha256(PNG).hexdigest(),
            "contentType": "image/png", "size": len(PNG), "alt": alt}


def thread(count, pictures=(), after=()):
    posts = [{"text": "Post %d" % (i + 1), "media": media() if i + 1 in pictures else None} for i in range(count)]
    return {"posts": posts, "after": list(after)}


@pytest.fixture
def world():
    w = XWorld()
    w.x._media_fetcher = Pictures()
    yield w
    w.close()


def send(world, event_id, body):
    assert world.announce_thread(event_id, body).outcome == "accepted"
    return world.x.send(world.queued_row(event_id))


def test_the_flag_papyrus_reads_is_true():
    assert THREAD_SUPPORTED is True


def test_the_request_bodies_are_the_documented_ones(world):
    send(world, "e1", thread(2, pictures=(2,)))
    bodies = [(r["method"], r["path"], r["body"]) for r in world.x_server.requests]
    upload_id = world.x_server.uploads[0]["id"]
    lead, upload, metadata, reply = bodies
    assert lead == ("POST", "/2/tweets", {"text": "Post 1"})
    assert upload[1] == "/2/media/upload" and upload[2]["media_category"] == "tweet_image"
    assert metadata == ("POST", "/2/media/metadata", {"id": upload_id, "metadata": {"alt_text": {"text": "A picture"}}})
    assert reply[2] == {"text": "Post 2", "reply": {"in_reply_to_tweet_id": world.x_server.posts[0]["id"]},
                        "media": {"media_ids": [upload_id]}}


def test_the_last_post_is_priced_with_its_url_and_a_picture_adds_the_upload(world):
    send(world, "e1", thread(2, pictures=(1,)))
    # 0.015 + 0.005 upload + 0.200 for the last post
    assert world.queued_row("e1")["cost"] == "0.220" and str(world.guard.spent) == "0.220"


def test_the_row_matches_the_schema_with_thread_fields(world):
    jsonschema = pytest.importorskip("jsonschema")
    path = os.path.join(os.path.dirname(__file__), "..", "..", "src", "caducus", "notify", "schemas", "delivery-log.v1.json")
    with open(path) as handle:
        schema = json.load(handle)
    send(world, "e1", thread(3, after=["501"]))
    row = world.queued_row("e1")
    assert row["threadAfter"] == ["501"] and len(row["threadPosts"]) == 2
    jsonschema.validate(row, schema)
    world.x.delete(row, by="editor")
    jsonschema.validate(world.queued_row("e1"), schema)
    send(world, "e2", thread(2))
    world.x_server.post_script[len(world.x_server.requests)] = ("post-then-hang",)
    jsonschema.validate(world.queued_row("e2"), schema)


def test_a_withdrawal_that_fails_part_way_resumes_without_deleting_twice(world):
    send(world, "e1", thread(3))
    ids = [p["id"] for p in world.x_server.posts]
    world.x_server.script.extend([None, ("status", 403, {"title": "Forbidden"}, {})])
    with pytest.raises(XRefused):
        world.x.delete(world.queued_row("e1"), by="editor")
    assert world.queued_row("e1")["threadDeleted"] == ids[:1]
    assert world.queued_row("e1")["status"] == "sent"
    assert world.x.delete(world.queued_row("e1"), by="editor").status == "withdrawn"
    deletes = [r["path"] for r in world.x_server.requests if r["method"] == "DELETE"]
    assert deletes == ["/2/tweets/" + i for i in (ids[0], ids[1], ids[1], ids[2])]
    assert world.x.delete(world.queued_row("e1"), by="editor").status == "duplicate"


def test_a_failed_thread_with_no_post_has_nothing_to_delete(world):
    world.x_server.post_script[1] = ("status", 403, {"title": "Forbidden"}, {})
    assert send(world, "e1", thread(2)).status == "failed"
    assert world.x.delete(world.queued_row("e1"), by="editor").status == "failed"


def test_a_resumed_thread_that_failed_still_names_the_lead(world):
    world.x_server.post_script[1] = ("status", 403, {"title": "Forbidden"}, {})
    send(world, "e1", thread(3, after=["501"]))
    row = world.queued_row("e1")
    assert row["status"] == "failed" and row["providerMessageId"] == "501" and "threadPosts" not in row


@pytest.mark.parametrize("facts, reason", [
    ({"posts": "x"}, "thread.posts must be a non-empty list"),
    ({"posts": [{"text": "a", "media": "x"}]}, "thread post media must be an object or null"),
    ({"posts": [{"text": "a"}, {"text": "b"}], "after": ["1", "1"]}, "thread.after must be a list of distinct post ids"),
    ({"posts": [{"text": "a"}, {"text": "b"}], "after": [1]}, "thread.after must be a list of distinct post ids"),
])
def test_a_malformed_thread_is_refused_and_queues_nothing(world, facts, reason):
    result = world.announce_thread("e1", facts)
    assert result.outcome == "refused" and reason in result.reason and world.queued_for("x") == []


def test_a_thread_that_is_not_an_object_is_refused(world):
    detail = {"schema": 1, "eventId": "e2", "kind": "story.announce", "product": "papyrus", "site": "mom",
              "occurredAt": "2026-11-04T12:00:00Z", "severity": "info", "audience": world.account.key,
              "facts": {"title": "t", "text": "a", "thread": "nope"}}
    assert "thread must be an object" in world.router.handle_detail(detail).reason


def test_a_picture_descriptor_missing_its_digest_stops_before_any_post(world):
    body = thread(2)
    body["posts"][1]["media"] = {"url": "https://news.example.com/a.png", "alt": "A picture"}
    out = send(world, "e1", body)
    assert out.status == "failed" and "descriptor is invalid" in out.reason and world.x_server.posts == []


def test_alt_text_over_the_limit_stops_before_any_post(world):
    body = thread(2, pictures=(2,))
    body["posts"][1]["media"]["alt"] = "x" * 1001
    out = send(world, "e1", body)
    assert out.status == "failed" and "alt text" in out.reason and world.x_server.posts == []


def test_a_post_answered_without_an_id_is_ambiguous(world):
    world.x_server.post_script[2] = ("status", 201, {"data": {}}, {})
    out = send(world, "e1", thread(3))
    row = world.queued_row("e1")
    assert out.status == "failed" and row["threadAmbiguous"] is True and len(row["threadPosts"]) == 1
    assert all(r["method"] != "GET" for r in world.x_server.requests)


def test_a_single_post_is_unchanged_by_threads(world):
    world.announce("e1", "Words https://example.com/s", url="https://example.com/s")
    row = world.queued_row("e1")
    assert world.x.send(row).status == "sent"
    after = world.queued_row("e1")
    assert not any(key.startswith("thread") for key in after)


def test_a_delete_answer_without_confirmation_counts_as_gone_when_a_get_says_not_found(world):
    send(world, "e1", thread(1))
    world.x_server.script.extend([("status", 200, {"data": {"deleted": False}}, {}),
                                  ("status", 200, {"errors": [{"title": "Not Found Error"}]}, {})])
    assert world.x.delete(world.queued_row("e1"), by="editor").status == "withdrawn"
    assert [r["method"] for r in world.x_server.requests][-2:] == ["DELETE", "GET"]


def test_a_delete_answer_without_confirmation_still_raises_when_the_post_is_there(world):
    send(world, "e1", thread(1))
    world.x_server.script.extend([("status", 200, {"data": {"deleted": False}}, {}),
                                  ("status", 200, {"data": {"id": "1"}}, {})])
    with pytest.raises(XRefused):
        world.x.delete(world.queued_row("e1"), by="editor")
    assert world.queued_row("e1")["status"] == "sent"


def test_any_other_error_on_delete_still_raises(world):
    send(world, "e1", thread(1))
    world.x_server.script.append(("status", 403, {"title": "Forbidden"}, {}))
    with pytest.raises(XRefused):
        world.x.delete(world.queued_row("e1"), by="editor")
    assert world.queued_row("e1")["status"] == "sent"


def test_a_thread_withdrawal_carries_on_past_a_post_already_gone(world):
    send(world, "e1", thread(3))
    ids = [p["id"] for p in world.x_server.posts]
    world.x_server.script.append(("status", 404, {"title": "Not Found"}, {}))
    assert world.x.delete(world.queued_row("e1"), by="editor").status == "withdrawn"
    deletes = [r["path"] for r in world.x_server.requests if r["method"] == "DELETE"]
    assert deletes == ["/2/tweets/" + i for i in ids]
    assert world.queued_row("e1")["threadDeleted"] == ids
