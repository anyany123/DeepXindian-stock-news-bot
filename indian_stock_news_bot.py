name: Indian Stock News 24x7 Bot

on:
  schedule:
    # Har 15 minute me 24/7 automatically run hoga
    - cron: '*/15 * * * *'
  workflow_dispatch: # Manual test run button ke liye

jobs:
  run-news-bot:
    runs-on: ubuntu-latest

    steps:
      - name: Checkout repository
        uses: actions/checkout@v4

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'

      - name: Restore seen news database cache
        uses: actions/cache@v4
        with:
          path: seen_news.db
          key: seen-news-db-${{ github.run_id }}
          restore-keys: |
            seen-news-db-

      - name: Install dependencies
        run: pip install -r requirements.txt

      - name: Run Indian Stock News Bot
        env:
          GEMINI_API_KEY: ${{ secrets.GEMINI_API_KEY }}
          TELEGRAM_BOT_TOKEN: ${{ secrets.TELEGRAM_BOT_TOKEN }}
          TELEGRAM_CHAT_ID: ${{ secrets.TELEGRAM_CHAT_ID }}
          MIN_ALERT_ABS_SCORE: '25'
          FILTER_ROUTINE_NOISE: 'true'
        run: python3 indian_stock_news_bot.py --once
