# Google Maps Lead Scraper

A streaming Google Maps lead scraper with a dashboard, adaptive grid coverage, live Google Sheets export, and Apollo-ready domain output.

## Quick start

**Easiest — let Claude Code do it.** Open this folder in Claude Code and say:
> *"Read SETUP.md and get this running — ask me for the credentials and deploy it."*

**Or by hand, in the terminal:**

```bash
git clone https://github.com/mmsharif3232-cell/google-maps-lead-scraper.git
cd google-maps-lead-scraper

bash setup.sh                    # makes venv, installs deps, copies .env.example -> .env
nano .env                        # paste your keys (see .env.example for where to get each)

source venv/bin/activate
python run_dashboard.py          # dashboard at http://127.0.0.1:8081  (login: admin / your ADMIN_PASSWORD)
# ...and in a SECOND terminal:
source venv/bin/activate && python worker.py     # the scraper
```

The Postgres tables are created automatically on first run — no manual SQL.
Full credential list + Railway deploy steps are in **[SETUP.md](SETUP.md)**.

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
   - `GOOGLE_CREDENTIALS` — the entire contents of `credentials.json` as a JSON string
   - `SESSION_SECRET`, `ADMIN_PASSWORD` — login (required)
   - `OPENAI_API_KEY` (optional — AI query expansion)
   - `OMNIVERIFIER_API_KEY`, `MILLIONVERIFIER_API_KEY` (optional)
4. Set them on **both** the `web` and `worker` services
5. Deploy → it creates a `web` + `worker` from the `Procfile`; the worker starts polling for jobs

## Run locally

```bash
bash setup.sh                 # venv + deps + .env scaffold
nano .env                     # paste your keys

source venv/bin/activate
python run_dashboard.py       # dashboard on :8081  (login: admin / your ADMIN_PASSWORD)
python worker.py              # in another terminal — the scraper
```

(`us_cities.json` ships in the repo, so there's nothing to generate.)
