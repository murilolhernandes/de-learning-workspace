# Portfolio website

Next.js (TypeScript) site for the pipeline in this repo. The plan is in `../PORTFOLIO_DASHBOARD_PLAN.md`.

## Run it

From the repo root (uses Docker, so Node is not needed on the machine):

```bash
make web-install   # first time only
make web           # http://localhost:3005
make web-check     # lint + production build
```

With Node 20.9+ installed, `npm ci` and `npm run dev` in this folder also work.

## Where things are

| File | What it holds |
|---|---|
| `lib/site.ts` | Name, headline and links. An empty link is hidden. |
| `app/page.tsx` | Page text: intro, learning, about |
| `components/Pipeline.tsx` | The four pipeline layers |
| `components/Dashboard.tsx` | Filters, totals, charts and data table |
| `app/api/stats/route.ts` | `GET /api/stats?view=region_daily_weather`, cached for 30 minutes |
| `lib/stats.ts` | Allowed views and `loadView()`: live rows, or the snapshot if that fails |
| `lib/databricks.ts` | The Databricks query, request and response (three TODOs, checked by `make web-test`) |
| `.env.example` | The three settings live data needs. Copy it to `.env.local`. |
| `data/region-daily-weather.json` | Sample rows with the columns of `gold_region_daily_weather` |

## Put it on Vercel

1. Push this repo to GitHub.
2. In Vercel: **Add New > Project**, then import the repo.
3. Set **Root Directory** to `web`. Vercel detects Next.js by itself.
4. Deploy. Without the settings from `.env.example`, the site shows sample data.
