# Daily positions

Each account's net quantity and gross notional in each security for the run's trade date, from the day's trades;
and each account's latest trade date and booking time.

| | |
|---|---|
| Reads | `trades` (the day's trades) and `accounts`, from `source` |
| Writes | `daily_positions`, replacing the run's trade date; `account_activity`, upserted by account; both to `warehouse` |
| Params | `include_closed_accounts`: whether trades in closed accounts count |
| Checks | every trade's account is listed; sides are BUY or SELL; every position is for the run's day |
| Limits | a trade booked late, for an earlier trade date, is counted only by a rerun of that date |
| Run | `uv run job run JOB --fixture`, or `uv run job run JOB --as-of DATE --publish` in an environment |
