"""Step definitions for the LinkedIn channel feature. The LinkedIn API is answered in memory; no live call is made."""

from __future__ import annotations

from behave import given, then, when

from caducus.notify.channels.x import UnknownOutcome
from caducus.notify.fakes import LinkedInWorld


def _row(context):
    (row,) = context.linkedin_world.log.for_event(context.linkedin_event_ids[0])
    return row


@given('a host that connected the LinkedIn page "{author}" as a broadcast recipient')
def step_connected(context, author):
    context.linkedin_world = LinkedInWorld()
    assert context.linkedin_world.account.external_id == author
    context.linkedin_event_ids = []
    context.linkedin_unknown = 0


@given("LinkedIn does not answer the post request in time")
def step_silent(context):
    context.linkedin_world.linkedin_server.script.append(("silent",))


@given("the host paused the account")
def step_paused(context):
    context.linkedin_world.guard.paused = "paused by the owner"


@when('the host sends the LinkedIn announcement "{event_id}" saying "{text}" linking "{link}" titled "{title}"')
def step_send(context, event_id, text, link, title):
    context.linkedin_world.announce(event_id, text, url=link, title=title)
    context.linkedin_event_ids.append(event_id)


@when("the LinkedIn channel handles the queue")
@when("the LinkedIn channel handles the queue again")
def step_handle(context):
    world = context.linkedin_world
    world.linkedin.send(_row(context))


@when("the LinkedIn channel handles the queue and the outcome is unknown")
def step_handle_unknown(context):
    try:
        context.linkedin_world.linkedin.send(_row(context))
    except UnknownOutcome:
        context.linkedin_unknown += 1
    assert context.linkedin_unknown == 1


@then("exactly one post is made at LinkedIn")
def step_one_post(context):
    assert len(context.linkedin_world.linkedin_server.created_posts) == 1


@then("no post is made at LinkedIn")
def step_no_post(context):
    assert context.linkedin_world.linkedin_server.created_posts == []


@then('that post is authored by "{author}" and its link card points at "{link}" titled "{title}"')
def step_post_content(context, author, link, title):
    (created,) = context.linkedin_world.linkedin_server.created_posts
    assert created["author"] == author
    assert created["content"]["article"]["source"] == link and created["content"]["article"]["title"] == title


@then("the LinkedIn delivery status is \"sent\" with the post's id")
def step_sent(context):
    row = _row(context)
    assert row["status"] == "sent" and row["providerMessageId"].startswith("urn:li:share:")


@then('the LinkedIn delivery status is "failed" saying the outcome is unknown')
def step_failed_unknown(context):
    row = _row(context)
    assert row["status"] == "failed" and "outcome unknown" in row["reason"]
