# Prediction Market Alert Bot

This repo runs a multi-source daily recap bot:
- Ingests trades from Polymarket and Kalshi
- Computes top daily winners/losers per source
- Queues outbound posts by destination
- Posts to X now, with Telegram worker ready

## Architecture

- `run_loop.py`: Polymarket ingest (alerts disabled)
- `kalshi_run_loop.py`: Kalshi ingest (alerts disabled)
- `daily_movers_loop.py`: queues daily winner/loser recap posts
- `storage.py`: SQLite schema + queue helpers
- `publishers.py`: destination publisher adapter
- `x_poster.py`: worker that posts destination `X`
- `telegram_poster.py`: worker that posts destination `TELEGRAM`
- `start_all.py` / `stop_all.py`: process orchestration

### Outbox model

Producers do not call platform APIs directly. They enqueue posts into:
- `outbox_posts(destination, hash, kind, text, external_id, ...)`

Workers consume pending rows for their destination and set `external_id` once posted.

This lets you add new destinations (Discord, Slack, etc.) without changing detection logic.

## Run

1. Set `.env`:
- X credentials:
  - `X_API_KEY`
  - `X_API_SECRET`
  - `X_ACCESS_TOKEN`
  - `X_ACCESS_TOKEN_SECRET`
- Kalshi credentials:
  - `KALSHI_API_KEY_ID`
  - `KALSHI_PRIVATE_KEY_PATH`
  - optional `KALSHI_BASE_URL`
- Optional Telegram:
  - `TELEGRAM_ENABLED=true`
  - `TELEGRAM_BOT_TOKEN`
  - `TELEGRAM_CHAT_ID`

2. Start:
```bash
python3 start_all.py
```

3. Stop:
```bash
python3 stop_all.py
```

## Add another destination

1. Create `<destination>_poster.py` worker that reads `outbox_posts` where `destination='<NAME>'`.
2. Mark `external_id` when successful.
3. Queue to that destination by calling:
```python
from publishers import OutboxPublisher
publisher = OutboxPublisher(destination="<NAME>")
publisher.publish(con, kind="FLOW", text="...")
```

## Daily Bet Story Builder

Builds market stories for a target day (default: yesterday):
- refreshes market resolution/close status from Polymarket + Kalshi APIs
- picks the largest prior trade per market
- classifies terminal state as `RESOLVED`, `SOLD_EARLY`, or `CLOSED_UNRESOLVED`
- writes rows into `daily_bet_stories`

Run:
```bash
python3 story_builder.py
```

Useful options:
```bash
python3 story_builder.py --date 2026-02-25 --top 5
python3 story_builder.py --skip-refresh --date 2026-02-25
```

## Daily TikTok Report

Single command to generate yesterday's top bet story:

```bash
python3 daily_tiktok_report.py
```

Optional flags:

```bash
python3 daily_tiktok_report.py --date 2026-02-25
python3 daily_tiktok_report.py --skip-refresh
python3 daily_tiktok_report.py --json-out outputs/tiktok_top_story.json
```

## Daily Whale-Cash Story (Fast)

Fast path for content: pick yesterday's biggest whale-cash trade and trace backward to the biggest prior entry in that market.

```bash
python3 daily_whale_cash_story.py
```

Optional:
```bash
python3 daily_whale_cash_story.py --date 2026-02-25
```
