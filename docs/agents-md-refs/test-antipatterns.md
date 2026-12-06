# Testing Pika changes

- Exercise the caller's entry point and assert the outcome a regression would
  change. For a replayed card action, check the resulting row and the number
  of outbound sends. Computing the expected payload with the production builder
  lets the same bug appear on both sides of the assertion.
- Use a temporary SQLite database with the real schema for queries, migrations,
  and transactions. A mocked cursor can return a plausible row for invalid SQL.
- Replace the network transport or subprocess runner at the boundary. Give it
  a small, realistic response and assert the request or state Pika produced.
  Run CLI tests with temporary paths for home, state, and deployment files.
- Make retries deterministic with a fake clock or a synchronization event.
  Exercise the timeout or duplicate that caused the bug, then assert one
  resulting delivery. A sleep duration cannot prove an operation completed.
- Use strings or numbers for `unittest.subTest` labels. A worker can report
  `error=repr(error)` to pytest-xdist even when the exception itself cannot be serialized.
- Pick one test at the cheapest layer that reproduces the failure. Confirm it
  would fail with the old behavior before adding more cases.
