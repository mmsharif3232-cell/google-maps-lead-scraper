# SETUP — get this running (for Claude Code)

> **Human:** clone this repo, open Claude Code in the folder with auto-accept on, and say:
> **"Read SETUP.md and get this running — ask me for the credentials, set them up, and deploy it to Railway."**

> **Claude Code — READ THIS FIRST:** This repo is **complete, working, production code.**
> Your job is to **configure and deploy it — NOT to rewrite, refactor, or rebuild it.**
> Do **not** "improve" the modules, change the architecture, or regenerate files.
> The only things you create are `.env` (from `.env.example`) and, if needed, a
> `credentials.json`. The database tables are created automatically on first boot
> (`init_db` / `sync_init_db`) — **no manual SQL.** Work through the steps below,
> ask the user for each credential in Step 1, then deploy. If something doesn't
> run, debug the *config/credentials*, not the code.

---

## What this is
A US-scale Google Maps business scraper + live dashboard. Two processes from one
`Procfile`: a **web** app (FastAPI dashboard, login, job form, live US map) and a
**worker** (does the scraping). It walks every city in the chosen states, pulls
businesses from the Google Maps Data API, optionally scrapes emails off their
sites, dedupes, and **streams** results into a Google Sheet live. Features:
domains-only mode, exact-category filter, adaptive grid, pause/resume,
crash/OOM auto-recovery, resumability.

## Step 1 — collect credentials (ask the user, then write `.env`)
Copy `.env.example` → `.env` and fill these. Tell the user exactly where to get each:

| Var | What / where |
|---|---|
| `RAPIDAPI_KEY` | RapidAPI → subscribe to **"Maps Data"** (`maps-data.p.rapidapi.com`). |
| `DATABASE_URL` | A Postgres URI. **Supabase** free tier is easiest (Project → Database → Connection string). |
| `CLOUDFLARE_ACCOUNT_ID`, `CLOUDFLARE_API_TOKEN` | Cloudflare → Browser Rendering. Token perm: **Account › Browser Rendering › Edit** (needs Workers Paid ~$5/mo). *Skip only if you'll always use "Domains only" mode.* |
| `GOOGLE_CREDENTIALS` | Google Cloud → enable **Sheets API + Drive API** → service account → JSON key, pasted as a **one-line string**. **Share your Drive folder with the service-account email.** |
| `SESSION_SECRET` | `python -c "import secrets;print(secrets.token_hex(32))"` |
| `ADMIN_PASSWORD` | Pick the first admin login password (username defaults to `admin`). |
| `OPENAI_API_KEY` | *(optional)* AI query-variant expansion. Leave blank to skip. |

## Step 2 — run locally (verify it works before deploying)
```bash
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
# Web dashboard (terminal 1):
python run_dashboard.py            # → http://127.0.0.1:8081  (log in: admin / <ADMIN_PASSWORD>)
# Worker (terminal 2):
python worker.py
```
Tables auto-create on boot. Make a small test job from the dashboard (1 state,
"Domains only" ON) and confirm a Google Sheet appears and rows stream in.

## Step 3 — deploy to Railway (two services, auto from the Procfile)
```bash
# install + login if needed:  npm i -g @railway/cli  &&  railway login
railway init                       # creates a project
railway up                         # deploys; the Procfile makes `web` + `worker`
```
Then set **every** `.env` var on **BOTH** the `web` and `worker` services
(`GOOGLE_CREDENTIALS` = the full JSON string). Railway auto-redeploys on each
push to the connected repo. Generate a public domain for the **web** service.
(Alternatively: connect this GitHub repo to Railway and it auto-creates both
services from the `Procfile` on push.)

## Step 4 — done when
- Dashboard loads behind a login; logging in as `admin` works.
- A small "Domains only" job (1 state) creates a Sheet and fills it live; the US
  map lights up; the lead counter climbs.
- Pause → the job stops in ~2s and is resumable; killing the worker mid-run
  auto-resumes it.

## How it's wired (so you don't go looking)
- `Procfile` — `web` (uvicorn dashboard.app:app) + `worker` (worker.py)
- `dashboard/app.py` — routes, login, job form, status rendering
- `dashboard/db.py` — Postgres layer (async psycopg + sync pg8000); **migrations run on boot**
- `dashboard/job_queue.py` — in-process runner + pause/resume/cancel/approve
- `scripts/scraper.py` — `run_scraper()`: the scrape engine (Maps + filters + streaming)
- `dashboard/cloudflare.py` — Browser-Rendering email scrape
- `dashboard/sheets.py` — Google Sheets streaming output
- `worker.py` — standalone worker: claim → process → stream, with the recovery watchdog
- `us_cities.json` — the city dataset the scraper walks

Don't touch the code unless a credential/config genuinely requires it. It works.
