from __future__ import annotations

import hashlib

import pytest

from caducus.notify.channels.linkedin import LinkedInRateLimited, escaped_commentary
from caducus.notify.channels.x import UnknownOutcome
from caducus.notify.fakes import LINKEDIN_API_VERSION, LINKEDIN_PAGE_URN, LINKEDIN_TOKEN, LinkedInWorld

LINK = "https://example.com/s/one"
COVER_BYTES = b"\x89PNG\r\n\x1a\nchecked cover image bytes"


class CoverFetcher:
    def fetch(self, url: str, max_bytes: int) -> tuple[bytes, str]:
        return COVER_BYTES, "image/png"


def cover_descriptor(**changes):
    return {
        "url": "https://news.example.com/cover.png", "sha256": hashlib.sha256(COVER_BYTES).hexdigest(),
        "contentType": "image/png", "size": len(COVER_BYTES), **changes,
    }


@pytest.fixture
def world():
    return LinkedInWorld()


def test_a_story_is_posted_once_as_the_page_with_a_link_card(world):
    world.announce("e1", "A new Story about agents", url=LINK, title="Agents arrive", description="What changed")
    first = world.linkedin.send(world.queued_row("e1"))
    again = world.linkedin.send(world.queued_row("e1"))
    assert (first.status, again.status) == ("sent", "duplicate")
    (created,) = world.linkedin_server.created_posts
    assert created["author"] == LINKEDIN_PAGE_URN
    assert created["commentary"] == "A new Story about agents"
    assert created["content"]["article"] == {"source": LINK, "title": "Agents arrive", "description": "What changed"}
    assert created["lifecycleState"] == "PUBLISHED" and created["visibility"] == "PUBLIC"
    request = world.linkedin_server.requests[0]
    assert request["headers"]["Authorization"] == "Bearer " + LINKEDIN_TOKEN
    assert request["headers"]["Linkedin-Version"] == LINKEDIN_API_VERSION
    assert request["headers"]["X-Restli-Protocol-Version"] == "2.0.0"
    assert world.queued_row("e1")["providerMessageId"].startswith("urn:li:share:")


def test_a_story_without_a_link_is_plain_text(world):
    world.announce("e1", "Just words")
    world.linkedin.send(world.queued_row("e1"))
    assert "content" not in world.linkedin_server.created_posts[0]


def test_reserved_characters_cannot_make_mentions_or_formatting_but_hashtags_stay(world):
    assert escaped_commentary("Hi @someone (see [this]) *bold* #agents #") == "Hi \\@someone \\(see \\[this\\]\\) \\*bold\\* #agents \\#"


def test_a_paused_account_posts_nothing_and_the_claim_is_released(world):
    world.guard.paused = "paused by the owner"
    world.announce("e1", "Words", url=LINK)
    outcome = world.linkedin.send(world.queued_row("e1"))
    assert outcome.status == "failed" and outcome.reason == "paused by the owner"
    assert world.linkedin_server.created_posts == [] and world.queued_row("e1")["status"] == "refused"


def test_a_refusal_is_recorded_and_not_retried(world):
    world.linkedin_server.script.append(("status", 403, {"message": "ACCESS_DENIED"}, {}))
    world.announce("e1", "Words", url=LINK)
    outcome = world.linkedin.send(world.queued_row("e1"))
    assert outcome.status == "failed" and "403" in outcome.reason and "ACCESS_DENIED" in outcome.reason
    assert world.linkedin.send(world.queued_row("e1")).status == "duplicate"


def test_a_rate_limit_leaves_the_delivery_queued_and_unclaimed(world):
    world.linkedin_server.script.append(("status", 429, {}, {}))
    world.announce("e1", "Words", url=LINK)
    with pytest.raises(LinkedInRateLimited):
        world.linkedin.send(world.queued_row("e1"))
    assert world.queued_row("e1")["status"] == "queued"
    assert world.linkedin.send(world.queued_row("e1")).status == "sent"
    assert len(world.linkedin_server.created_posts) == 1


def test_an_unknown_outcome_is_never_posted_again(world):
    world.linkedin_server.script.append(("silent",))
    world.announce("e1", "Words", url=LINK)
    with pytest.raises(UnknownOutcome):
        world.linkedin.send(world.queued_row("e1"))
    assert world.queued_row("e1")["status"] == "queued" and world.queued_row("e1")["attempts"] == 1
    outcome = world.linkedin.send(world.queued_row("e1"))
    assert outcome.status == "failed" and "outcome unknown" in outcome.reason
    assert world.linkedin_server.created_posts == []


def test_a_5xx_is_an_unknown_outcome(world):
    world.linkedin_server.script.append(("status", 503, {}, {}))
    world.announce("e1", "Words", url=LINK)
    with pytest.raises(UnknownOutcome):
        world.linkedin.send(world.queued_row("e1"))


def test_a_required_cover_is_uploaded_and_becomes_the_card_thumbnail(world):
    world.linkedin._media_fetcher = CoverFetcher()
    world.announce("e1", "Words", url=LINK, image=cover_descriptor(), image_required=True)
    world.linkedin.send(world.queued_row("e1"))
    assert world.linkedin_server.uploaded == [COVER_BYTES]
    assert world.linkedin_server.created_posts[0]["content"]["article"]["thumbnail"] == "urn:li:image:C4D22AQ"
    initialize = next(r for r in world.linkedin_server.requests if r["url"].endswith("initializeUpload"))
    assert initialize["body"] == {"initializeUploadRequest": {"owner": LINKEDIN_PAGE_URN}}


def test_a_cover_that_changed_since_it_was_verified_posts_nothing(world):
    world.linkedin._media_fetcher = CoverFetcher()
    world.announce("e1", "Words", url=LINK, image=cover_descriptor(sha256="0" * 64), image_required=True)
    outcome = world.linkedin.send(world.queued_row("e1"))
    assert outcome.status == "failed" and "not the one that was verified" in outcome.reason
    assert world.linkedin_server.created_posts == []


def test_a_required_cover_that_is_missing_posts_no_text_only_version(world):
    world.announce("e1", "Words", url=LINK, image_required=True)
    outcome = world.linkedin.send(world.queued_row("e1"))
    assert outcome.status == "failed" and "no text-only post" in outcome.reason
    assert world.linkedin_server.requests == []


def test_delete_takes_the_post_down_once_and_records_who(world):
    world.announce("e1", "Words", url=LINK)
    world.linkedin.send(world.queued_row("e1"))
    post_urn = world.queued_row("e1")["providerMessageId"]
    first = world.linkedin.delete(world.queued_row("e1"), by="an editor")
    again = world.linkedin.delete(world.queued_row("e1"), by="an editor")
    assert (first.status, again.status) == ("withdrawn", "duplicate")
    assert world.linkedin_server.deleted == [post_urn.replace(":", "%3A")]
    assert world.queued_row("e1")["status"] == "withdrawn"


def test_a_delivery_with_no_post_cannot_be_deleted(world):
    world.announce("e1", "Words", url=LINK)
    assert world.linkedin.delete(world.queued_row("e1"), by="an editor").reason == "no post to delete"
