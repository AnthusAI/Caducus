from __future__ import annotations

import hashlib
import json
import os
from dataclasses import replace

import pytest

from caducus.notify.channels.x import UnknownOutcome, UrllibHttp, XChannel
from caducus.notify.fakes import X_PRICES, FakeGuard, FakeTokens, XWorld
from caducus.notify.prices import Price

LINK = "https://example.com/s/one"
IMAGE_BYTES = b"\x89PNG\r\n\x1a\nchecked cover image bytes"


class TestMediaFetcher:
    def fetch(self, url: str, max_bytes: int) -> tuple[bytes, str]:
        assert url == "https://news.example.com/cover.png" and max_bytes >= len(IMAGE_BYTES)
        return IMAGE_BYTES, "image/png"


def image_descriptor(**changes):
    return {
        "url": "https://news.example.com/cover.png", "sha256": hashlib.sha256(IMAGE_BYTES).hexdigest(),
        "contentType": "image/png", "size": len(IMAGE_BYTES), **changes,
    }


@pytest.fixture
def world():
    w = XWorld()
    yield w
    w.close()


def test_price_validation():
    assert Price("0.200", "USD", "list").times(3).amount == "0.600"
    for bad in (("-1", "USD", "n"), ("abc", "USD", "n"), ("1", "", "n"), ("1", "USD", " ")):
        with pytest.raises(ValueError):
            Price(*bad)


def test_the_built_in_reader_needs_a_look_back_count(world):
    with pytest.raises(ValueError):
        XChannel(
            world.store, world.log, world.directory, tokens=FakeTokens(), prices=X_PRICES,
            guard=FakeGuard(), clock=world.clock, http=UrllibHttp(timeout=1),
        )


def test_no_answer_at_all_is_an_unknown_outcome(world):
    world.announce("e1", "Words " + LINK, url=LINK)
    world.x_server.close()
    row = world.queued_row("e1")
    with pytest.raises(UnknownOutcome):
        world.x.send(row)
    assert world.queued_row("e1")["attempts"] == 1
    assert world.queued_row("e1")["status"] == "queued"


def test_a_429_without_a_reset_time_is_not_guessed(world):
    world.x_server.script.append(("status", 429, {"title": "Too Many Requests"}, {}))
    world.announce("e1", "Words " + LINK, url=LINK)
    out = world.x.send(world.queued_row("e1"))
    assert out.status == "failed" and "x-rate-limit-reset" in out.reason
    assert world.waits == [] and world.x_server.posts == []


def test_a_redelivered_message_after_sent_is_a_duplicate(world):
    world.announce("e1", "Words " + LINK, url=LINK)
    first = world.x.send(world.queued_row("e1"))
    again = world.x.send(world.queued_row("e1"))
    assert (first.status, again.status) == ("sent", "duplicate")
    assert len(world.x_server.posts) == 1


def test_delete_is_idempotent_and_needs_a_post(world):
    world.announce("e1", "Words " + LINK, url=LINK)
    row = world.queued_row("e1")
    assert world.x.delete(row, by="editor").status == "failed"  # nothing posted yet
    world.x.send(row)
    assert world.x.delete(world.queued_row("e1"), by="editor").status == "withdrawn"
    assert world.x.delete(world.queued_row("e1"), by="editor").status == "duplicate"
    assert world.queued_row("e1")["cost"] == "0.210"
    assert world.guard.spent == __import__("decimal").Decimal("0.210")


def test_a_post_already_gone_at_x_counts_as_deleted_and_costs_nothing(world):
    world.announce("e1", "Words " + LINK, url=LINK)
    world.x.send(world.queued_row("e1"))
    world.x_server.script.append(("status", 404, {"title": "Not Found"}, {}))
    assert world.x.delete(world.queued_row("e1"), by="editor").status == "withdrawn"
    row = world.queued_row("e1")
    assert row["status"] == "withdrawn" and "already gone" in row["reason"]
    assert row["cost"] == "0.200" and world.guard.spent == __import__("decimal").Decimal("0.200")


def test_the_log_row_with_cost_matches_the_schema(world):
    jsonschema = pytest.importorskip("jsonschema")
    path = os.path.join(
        os.path.dirname(__file__), "..", "..", "src", "caducus", "notify", "schemas",
        "delivery-log.v1.json",
    )
    with open(path) as handle:
        schema = json.load(handle)
    world.announce("e1", "Words " + LINK, url=LINK)
    world.x.send(world.queued_row("e1"))
    world.x.delete(world.queued_row("e1"), by="editor")
    jsonschema.validate(world.queued_row("e1"), schema)


def test_recent_count_reads_either_field_and_charges_once(world):
    world.x_server.counts["#A"] = 7
    assert world.x.recent_count(world.account, "#A") == 7
    world.x_server.count_field = "total_tweet_count"
    assert world.x.recent_count(world.account, "#A") == 7
    assert str(world.guard.spent) == "0.010"


def test_recent_count_needs_a_price_and_a_query(world):
    from dataclasses import replace

    from caducus.notify.channels.x import XRefused

    with pytest.raises(XRefused):
        world.x.recent_count(world.account, " ")
    world.x._prices = replace(X_PRICES, count_recent=None)
    with pytest.raises(XRefused, match="no price"):
        world.x.recent_count(world.account, "#A")
    assert world.x_server.requests == []


def test_recent_count_with_no_answer_is_unknown_outcome(world):
    world.x_server.script.append(("hang",))
    with pytest.raises(UnknownOutcome):
        world.x.recent_count(world.account, "#A")
    assert world.guard.spent == 0


def test_required_cover_uploads_exact_checked_bytes_and_attaches_returned_media_id(world):
    world.x._media_fetcher = TestMediaFetcher()
    world.announce("with-cover", "Words " + LINK, url=LINK, image=image_descriptor(), image_required=True)
    result = world.x.send(world.queued_row("with-cover"))
    assert result.status == "sent"
    assert world.x_server.uploads == [{"id": "1000", "bytes": IMAGE_BYTES, "category": "tweet_image"}]
    assert world.x_server.posts == [{"id": "1001", "text": "Words " + LINK, "media": {"media_ids": ["1000"]}}]
    assert world.queued_row("with-cover")["cost"] == "0.205"
    assert str(world.guard.spent) == "0.205"


def test_required_but_missing_cover_fails_without_text_only_fallback(world):
    world.announce("no-cover", "Words " + LINK, url=LINK, image_required=True)
    result = world.x.send(world.queued_row("no-cover"))
    assert result.status == "failed" and "no text-only" in result.reason
    assert world.x_server.requests == [] and world.x_server.posts == []


def test_missing_media_upload_price_fails_closed_before_any_x_request(world):
    world.x._prices = replace(X_PRICES, media_upload=None)
    world.x._media_fetcher = TestMediaFetcher()
    world.announce("unpriced-cover", "Words " + LINK, url=LINK, image=image_descriptor(), image_required=True)
    result = world.x.send(world.queued_row("unpriced-cover"))
    assert result.status == "failed" and "no configured price" in result.reason
    assert world.x_server.requests == [] and world.x_server.posts == []


def test_budget_must_cover_media_and_post_before_upload(world):
    from decimal import Decimal

    world.guard.budget = Decimal("0.204")
    world.x._media_fetcher = TestMediaFetcher()
    world.announce("budget-cover", "Words " + LINK, url=LINK, image=image_descriptor(), image_required=True)
    result = world.x.send(world.queued_row("budget-cover"))
    assert result.status == "failed" and "budget reached" in result.reason
    assert world.x_server.requests == [] and world.x_server.posts == []


def test_media_refusal_never_creates_text_only_post(world):
    world.x._media_fetcher = TestMediaFetcher()
    world.x_server.script.append(("status", 403, {"title": "media.write scope required"}, {}))
    world.announce("scope-cover", "Words " + LINK, url=LINK, image=image_descriptor(), image_required=True)
    result = world.x.send(world.queued_row("scope-cover"))
    assert result.status == "failed" and "media.write" in result.reason
    assert [request["path"] for request in world.x_server.requests] == ["/2/media/upload"]
    assert world.x_server.posts == []


def test_cover_hash_mismatch_never_reaches_x(world):
    world.x._media_fetcher = TestMediaFetcher()
    world.announce("changed-cover", "Words " + LINK, url=LINK, image=image_descriptor(sha256="0" * 64), image_required=True)
    result = world.x.send(world.queued_row("changed-cover"))
    assert result.status == "failed" and "changed after validation" in result.reason
    assert world.x_server.requests == [] and world.x_server.posts == []


def test_unknown_cover_upload_outcome_is_charged_and_does_not_post(world):
    world.x._media_fetcher = TestMediaFetcher()
    world.x_server.script.append(("hang",))
    world.announce("unknown-cover", "Words " + LINK, url=LINK, image=image_descriptor(), image_required=True)
    with pytest.raises(UnknownOutcome):
        world.x.send(world.queued_row("unknown-cover"))
    assert world.queued_row("unknown-cover")["cost"] == "0.005"
    assert str(world.guard.spent) == "0.005"
    assert world.x_server.posts == []


def test_content_type_must_match_the_actual_image_format(world):
    world.x._media_fetcher = TestMediaFetcher()
    world.announce("wrong-format", "Words " + LINK, url=LINK, image=image_descriptor(contentType="image/jpeg"), image_required=True)
    result = world.x.send(world.queued_row("wrong-format"))
    assert result.status == "failed" and "unsupported format" in result.reason
    assert world.x_server.requests == [] and world.x_server.posts == []
