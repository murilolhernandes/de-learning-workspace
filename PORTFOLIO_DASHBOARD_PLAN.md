# Portfolio dashboard plan

Agreed 2026-12-14. Start **after Day 4** of the Databricks sprint is done. Do not let it delay the application or interview prep (Day 7).

## Goal

A public website for my resume that shows the work from this workspace: a live medallion pipeline in Databricks, charts fed by live gold-table data, how I used AI to learn, and my software development background. It is the showcase version of the capstone (weeks 7-8), not a separate project.

## Sections

1. **Pipeline:** one diagram of raw → bronze → silver → gold, with a short note per layer (what it does and why: dedupe, schema enforcement, quality checks).
2. **Simulator:** a Databricks notebook run as a scheduled Job that drops small JSON transaction files into a volume, which the Day 4 Auto Loader stream picks up. Run it on demand or a few times a day, not every minute (Free Edition compute limits).
3. **Live data:** charts on the site fed by the gold tables through an API (design below). Also build the Databricks AI/BI dashboard (Day 6) and show a screenshot of it.
4. **How I used AI to learn:** an AI tutor with rules (hints before solutions, failing tests to make pass, progress ticked only when tests pass). Message: "AI as tutor and reviewer; I wrote and debugged the code."
5. **About me:** a short section on software development, plus client success and construction superintendent experience (stakeholders, delivery on schedule).

## Live-data design

```
Databricks (Free Edition)
  Simulator job (scheduled)  →  small transaction files in a volume
  Auto Loader (Day 4)        →  bronze → silver → gold
  Small dashboard gold tables (daily sales, sales vs. weather)
        ▲
        │  SQL Statement Execution API: POST /api/2.0/sql/statements
        │  (workspace URL, warehouse ID, fixed SQL, bearer token)
Vercel
  /api/stats serverless function: holds the token, runs fixed queries, caches results
        ▲
        │  plain JSON, no token
  Website (charts in the browser)
```

### Safeguards

- **Token stays server-side:** locally in `.env` (already git-ignored), in production in a Vercel environment variable. I create and enter the token myself; Claude never reads, stores or uses it.
- **Cache 15-60 minutes** in the function, so visitors don't wake the warehouse (slow cold starts, Free Edition quota).
- **Fixed queries only:** the site requests e.g. `?view=daily_sales` and the function picks the query from an allow-list. No user input in SQL.
- **Least privilege:** read-only on the gold tables only, as far as Free Edition allows.
- **Fallback:** if Databricks is asleep or over quota, show the last cached snapshot with a "last updated" time.

### BI tools

Skip Power BI (Windows-only desktop app; public sharing generally needs a paid license). BI is covered by the Databricks AI/BI dashboard plus the website's charts.

## Who does what

- **Me (Claude tutors, hints first):** the simulator job, the dashboard gold tables, the Databricks API call and the API function's logic.
- **Claude builds:** the website layout, the charts and the Vercel setup.

## Order

1. Finish Day 4 (Auto Loader medallion pipeline).
2. Days 5-6: quality checks and the Databricks AI/BI dashboard.
3. **Practice exercise:** a Python script that reads the workspace URL, warehouse ID and token from `.env`, runs one query against a gold table through the Statement Execution API and prints the rows (TODOs, a test, a short README).
4. A one-page site: pipeline diagram, charts, AI section, about me.
5. Move the API call into a Vercel function with caching, then turn on live data.
6. Add the simulator job and its schedule.

## Status

- [x] Day 4 done (prerequisite)
- [ ] Day 6 AI/BI dashboard built
- [x] API practice done directly in TypeScript (`web/lib/databricks.ts`, 5 tests pass)
- [x] One-page site built in `web/` with sample data (2026-12-15)
- [x] One-page site live on Vercel: https://murilo-hernandes.vercel.app
- [x] Live data through the Vercel function (2026-12-16)
- [ ] Simulator job scheduled
