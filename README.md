# Google Maps Lead Scraper

A streaming Google Maps lead scraper with a dashboard, adaptive grid coverage, live Google Sheets export, and Apollo-ready domain output.

## Architecture

```
┌──────────────┐      ┌────────────────────┐      ┌────────────────┐
│  Dashboard   │──────│  Supabase Postgres │──────│  Worker        │
│  (FastAPI)   │      │  (jobs + state)    │      │  (Python loop) │
└──────────────┘      └────────────────────┘      └────────────────┘
       │                                                  │
       │                                                  ▼
       │                                          ┌──────────────────┐
       │                                          │  RapidAPI Maps   │
       │                                          │  Cloudflare      │
       │                                          │  OpenAI          │
       └──────────────────┬───────────────────────┘  Apollo (manual) │
                          ▼                          └──────────────────┘
                  ┌────────────────┐
                  │  Google Sheets │
                  │  (streaming)   │
                  └────────────────┘
```

## Deploy on Railway

1. Sign in to Railway with GitHub
2. New Project → Deploy from GitHub repo → pick this repo
3. Set environment variables (see `.env.example`):
   - `RAPIDAPI_KEY`
   - `DATABASE_URL` — Supabase session-pooler URL (port 5432, transaction pooler on 6543 is also OK)
   - `CLOUDFLARE_ACCOUNT_ID`, `CLOUDFLARE_API_TOKEN`
   - `OPENAI_API_KEY`
   - `GOOGLE_CREDENTIALS` — the entire contents of `credentials.json` as a JSON string
   - `OMNIVERIFIER_API_KEY`, `MILLIONVERIFIER_API_KEY` (optional)
4. Deploy → worker starts polling for jobs

## Run locally

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env  # fill in keys
python scripts/generate_cities.py
python worker.py        # background worker
python run_dashboard.py # dashboard on :8081
```

Or just `./start.sh` to run both with one command.
