Feature: A host announces on a publication's X account as an ordered thread
  As a publication, I want an Article announced as a thread of posts, each with
  its own picture and alt text, so that readers see the illustrated story on
  X. X offers no idempotency key, so the channel never posts a post twice: it
  continues after the posts the host has already confirmed, and when X's answer
  for a post is unclear it stops and leaves a person to read the account.

  Background:
    Given a host that connected the X account "@example_pub" as a broadcast recipient
    And X's price list as of 2026-11-12: post with a link 0.200 USD, delete 0.010 USD, read 0.005 USD per post

  Scenario: The channel says it can post a thread
    Then the X channel module declares thread support

  Scenario: Each post replies to the one before it
    Given a thread of 3 posts
    When the host sends the new thread "thread1"
    And the X channel handles the queue
    Then 3 posts are made at X, in order
    And the lead post is not a reply
    And each later post replies to the post before it
    And the delivery is "sent" with the lead post's id as its post id
    And the delivery lists the 3 confirmed posts in order

  Scenario: Each post carries its own picture with alt text
    Given a thread of 3 posts
    And post 1 of the thread carries a picture with the alt text "A chart of rising prices"
    And post 3 of the thread carries a picture with the alt text "A map of the coast"
    When the host sends the new thread "thread2"
    And the X channel handles the queue
    Then 2 pictures were uploaded to X as tweet images
    And each picture's alt text was set before its post was made
    And post 1 and post 3 each carry their own picture's media id
    And post 2 carries no media

  Scenario: The cost is the running total including uploads
    Given a thread of 3 posts
    And post 2 of the thread carries a picture with the alt text "A diagram"
    When the host sends the new thread "thread3"
    And the X channel handles the queue
    Then the delivery records a cost of 0.235 USD
    And the host's budget guard was told about 0.235 USD

  Scenario: A thread resumes after a confirmed prefix without posting it again
    Given a thread of 4 posts
    When the host sends the thread "thread4" resuming after the posts "501, 502"
    And the X channel handles the queue
    Then 2 posts are made at X, in order
    And the first of them replies to the post "502"
    And the delivery is "sent" with the post id "501"
    And the delivery lists the 2 confirmed posts in order
    And the account's recent posts were not read

  Scenario: A picture of a post already confirmed is not uploaded again
    Given a thread of 3 posts
    And post 1 of the thread carries a picture with the alt text "A chart"
    When the host sends the thread "thread5" resuming after the posts "501"
    And the X channel handles the queue
    Then no picture was uploaded to X

  Scenario: An unclear answer stops the thread for reconciliation
    Given a thread of 4 posts
    And X creates post 3 but does not answer in time
    When the host sends the new thread "thread6"
    And the X channel handles the queue
    Then the delivery failed and is marked ambiguous
    And the delivery lists the 2 confirmed posts in order
    And 3 posts exist at X
    And the account's recent posts were not read

  Scenario: A server error is an unclear answer too
    Given a thread of 2 posts
    And X answers the request for post 2 with a 503
    When the host sends the new thread "thread7"
    And the X channel handles the queue
    Then the delivery failed and is marked ambiguous
    And the delivery lists 1 confirmed post in order

  Scenario: A redelivered ambiguous thread posts nothing more
    Given a thread of 4 posts
    And X creates post 3 but does not answer in time
    When the host sends the new thread "thread8"
    And the X channel handles the queue
    And the X channel handles the queue again
    Then 3 posts exist at X
    And the delivery failed and is marked ambiguous

  Scenario: An attempt that was cut off mid-request stops for reconciliation
    Given a thread of 3 posts
    And an earlier attempt of the thread claimed the delivery and then died
    When the host sends the new thread "thread9"
    And the X channel handles the queue
    Then nothing was posted at X
    And the delivery failed and is marked ambiguous
    And the account's recent posts were not read

  Scenario: A refusal by X part-way keeps the confirmed posts
    Given a thread of 3 posts
    And X answers the request for post 2 with 403 "You are not allowed to create a Tweet with this text"
    When the host sends the new thread "thread10"
    And the X channel handles the queue
    Then the delivery failed and says why
    And the delivery is not marked ambiguous
    And the delivery lists 1 confirmed post in order
    And 1 post exists at X

  Scenario: A pause part-way closes the delivery refused with the confirmed prefix
    Given a thread of 3 posts
    And the host pauses announcements after post 2 because "paused by an editor"
    When the host sends the new thread "thread11"
    And the X channel handles the queue
    Then the delivery was refused because "paused by an editor"
    And the delivery lists the 2 confirmed posts in order
    And 2 posts exist at X

  Scenario: A budget that cannot cover the next post closes the delivery refused
    Given a thread of 3 posts
    And the host's budget is 0.100 USD
    When the host sends the new thread "thread12"
    And the X channel handles the queue
    Then the delivery was refused because "budget reached"
    And the delivery lists the 2 confirmed posts in order

  Scenario: A paused account posts nothing
    Given a thread of 3 posts
    And the host has paused announcements because "paused by an editor"
    When the host sends the new thread "thread13"
    And the X channel handles the queue
    Then the delivery was refused because "paused by an editor"
    And nothing was posted at X
    And the delivery lists no confirmed posts

  Scenario: A picture that changed after it was approved stops the thread before any post
    Given a thread of 3 posts
    And post 2 of the thread carries a picture with the alt text "A diagram"
    And the picture at its source no longer matches its approved digest
    When the host sends the new thread "thread14"
    And the X channel handles the queue
    Then the delivery failed and says why
    And nothing was posted at X
    And no picture was uploaded to X

  Scenario: A picture with no alt text stops the thread before any post
    Given a thread of 3 posts
    And post 2 of the thread carries a picture with no alt text
    When the host sends the new thread "thread15"
    And the X channel handles the queue
    Then the delivery failed and says why
    And nothing was posted at X

  Scenario: A picture with no configured upload price stops the thread before any post
    Given a thread of 3 posts
    And post 2 of the thread carries a picture with the alt text "A diagram"
    And the host has no price for media upload
    When the host sends the new thread "thread16"
    And the X channel handles the queue
    Then the delivery failed and says why
    And nothing was posted at X

  Scenario: X refusing the alt text never posts the picture without it
    Given a thread of 3 posts
    And post 2 of the thread carries a picture with the alt text "A diagram"
    And X answers the alt text request with 403 "Forbidden"
    When the host sends the new thread "thread17"
    And the X channel handles the queue
    Then the delivery failed and says why
    And the delivery is not marked ambiguous
    And 1 post exists at X
    And the picture upload was charged

  Scenario: No answer to a picture upload is not an ambiguous post
    Given a thread of 3 posts
    And post 2 of the thread carries a picture with the alt text "A diagram"
    And X does not answer the picture upload in time
    When the host sends the new thread "thread18"
    And the X channel handles the queue
    Then the delivery failed and says why
    And the delivery is not marked ambiguous
    And 1 post exists at X

  Scenario: A thread delivered twice posts once
    Given a thread of 3 posts
    When the host sends the new thread "thread19"
    And the X channel handles the queue
    And the X channel handles the queue again
    Then 3 posts are made at X, in order

  Scenario: Withdrawing a thread deletes every post of it
    Given a thread of 3 posts
    When the host sends the new thread "thread20"
    And the X channel handles the queue
    And the host withdraws the post as "an editor"
    Then no posts remain at X
    And the delivery was withdrawn by "an editor" with the time
    And the delivery records a cost of 0.260 USD

  Scenario: Withdrawing a resumed thread deletes the earlier posts too
    Given a thread of 3 posts
    When the host sends the thread "thread21" resuming after the posts "501, 502"
    And the X channel handles the queue
    And the host withdraws the post as "an editor"
    Then X was asked to delete the posts "501", "502" and the new post

  Scenario: Withdrawing is never blocked by a pause or the budget
    Given a thread of 2 posts
    When the host sends the new thread "thread22"
    And the X channel handles the queue
    And the host has paused announcements because "paused by an editor"
    And the host withdraws the post as "an editor"
    Then no posts remain at X

  Scenario: A thread that names every post as already confirmed is refused
    Given a thread of 2 posts
    When the host sends the thread "thread23" resuming after the posts "501, 502"
    Then the event is refused with "invalid event: thread.after must be shorter than thread.posts"

  Scenario: A thread with a post that has no text is refused
    Given a thread of 2 posts
    And post 2 of the thread has no text
    When the host sends the new thread "thread24"
    Then the event is refused with "invalid event: every thread post needs text"

  Scenario: A thread with no posts is refused
    When the host sends the thread "thread25" with no posts
    Then the event is refused with "invalid event: thread.posts must be a non-empty list"
