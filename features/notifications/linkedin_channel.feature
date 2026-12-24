Feature: A host announces on a publication's LinkedIn page through Caducus
  As a publication, I want each qualifying Story posted once to my own LinkedIn
  page with a link card, so that people who follow the page hear about it. LinkedIn
  offers no idempotency key, so the channel never repeats a post when it cannot
  tell whether the first one landed.

  Background:
    Given a host that connected the LinkedIn page "urn:li:organization:5515715" as a broadcast recipient

  Scenario: A broadcast is posted once as the page, with a link card
    When the host sends the LinkedIn announcement "story.announce:page:one" saying "A new Story" linking "https://example.com/s/one" titled "Agents arrive"
    And the LinkedIn channel handles the queue
    And the LinkedIn channel handles the queue again
    Then exactly one post is made at LinkedIn
    And that post is authored by "urn:li:organization:5515715" and its link card points at "https://example.com/s/one" titled "Agents arrive"
    And the LinkedIn delivery status is "sent" with the post's id

  Scenario: An unknown outcome is never posted again
    Given LinkedIn does not answer the post request in time
    When the host sends the LinkedIn announcement "story.announce:page:two" saying "A new Story" linking "https://example.com/s/two" titled "Two"
    And the LinkedIn channel handles the queue and the outcome is unknown
    And the LinkedIn channel handles the queue again
    Then no post is made at LinkedIn
    And the LinkedIn delivery status is "failed" saying the outcome is unknown

  Scenario: A paused account posts nothing
    Given the host paused the account
    When the host sends the LinkedIn announcement "story.announce:page:three" saying "A new Story" linking "https://example.com/s/three" titled "Three"
    And the LinkedIn channel handles the queue
    Then no post is made at LinkedIn
