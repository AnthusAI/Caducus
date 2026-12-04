Feature: A host asks how active a search term is on X
  As a publication, I want to know how many posts used a hashtag in the last
  seven days, so that I only announce with hashtags readers actually use. The
  lookup is a priced request to X, so it obeys the same pause and budget as
  a post and is charged to the same budget.

  Background:
    Given a host that connected the X account "@example_pub" as a broadcast recipient
    And X's price list as of 2026-12-04: counting recent posts 0.005 USD per request

  Scenario: The count of recent posts for a hashtag
    Given X says 1200 posts used "#AIAgents" in the last seven days
    When the host asks how many recent posts match "#AIAgents"
    Then the host is told 1200
    And X was asked for the query "#AIAgents" once
    And the host's budget guard was told about 0.005 USD

  Scenario: Either name of the count field is read
    Given X says 75 posts used "#Newsroom" in the last seven days
    And X names the count "total_tweet_count"
    When the host asks how many recent posts match "#Newsroom"
    Then the host is told 75

  Scenario: A hashtag nobody used counts as zero
    When the host asks how many recent posts match "#NobodyUsesThis"
    Then the host is told 0

  Scenario: A paused host counts nothing
    Given the host has paused announcements because "paused by the owner"
    When the host asks how many recent posts match "#AIAgents"
    Then the count is refused because "paused by the owner"
    And X was not asked anything
    And the host's budget guard was told about 0.000 USD

  Scenario: A budget that cannot cover the lookup stops it
    Given the host's budget is 0.004 USD
    When the host asks how many recent posts match "#AIAgents"
    Then the count is refused because "budget reached"
    And X was not asked anything

  Scenario: Lookups spend the same budget as posts
    Given the host's budget is 0.204 USD
    When the host asks how many recent posts match "#AIAgents"
    And the host sends the announcement "story.announce:acct1:counted" with a link twice
    And the X channel handles the queue
    Then the delivery was refused because "budget reached"
    And nothing was posted at X

  Scenario: A refusal from X is reported, not charged
    Given X answers the count request with 403 "Forbidden"
    When the host asks how many recent posts match "#AIAgents"
    Then the count is refused because "403 Forbidden"
    And the host's budget guard was told about 0.000 USD

  Scenario: A rate limit is not waited out
    Given X answers the count request with 429 and a reset time 90 seconds away
    When the host asks how many recent posts match "#AIAgents"
    Then the count is refused because "429 rate limited"
    And the channel did not wait

  Scenario: An answer with no count is not guessed
    Given X answers the count request with no count
    When the host asks how many recent posts match "#AIAgents"
    Then the count is refused because "X answered with no count"
    And the host's budget guard was told about 0.000 USD
