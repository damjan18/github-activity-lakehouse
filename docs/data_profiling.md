# Data profiling

Silver profiled on 2026-12-20 over two hours of GH Archive data
(2026-12-19, 10:00 to 12:00 UTC): 7,606 events.

## Findings

- **No push, create or delete events.** `PushEvent`, `CreateEvent` and
  `DeleteEvent` do not appear at all. The same hour of GH Archive was
  121 MB in 2024 (2024-12-19, 10:00) and 4.5 MB in 2026. GitHub trimmed
  Events API payloads in 2025 and stopped returning commit details on
  2025-10-07. To be confirmed by running a 2024 hour through this pipeline.
- **Bots are 31.5% of events**, counted as actors whose login ends in `[bot]`.
- **Pull requests have a `merged` action** (1,033 events), next to
  `opened`, `closed`, `labeled` and others.
- **`WatchEvent` payload contains only `action: started`.** Each event is
  one new star.
- Largest types: `PullRequestEvent` 39.1%, `IssueCommentEvent` 20.2%,
  `IssuesEvent` 15.3%.

## Decisions for the gold layer

- No commit-based metrics, since commits are no longer in the data.
- Stars from `WatchEvent`, forks from `ForkEvent`.
- Opened and merged pull requests, and opened and closed issues, from `action`.
- Bot events counted separately. Contributor counts include humans only.
