# Jobs Index

**Live site → [pedrororo.github.io/remote-jobs-index](https://pedrororo.github.io/remote-jobs-index/)**

A free, searchable index of public job postings: remote, hybrid and on-site, tech and non-tech,
collected every day from company career boards on 30+ applicant tracking systems (Workday,
Greenhouse, Ashby, Lever, SmartRecruiters and others), job boards, public APIs and Brazilian job
portals. The header of the live site shows today's counts.

**This repository is build output.** A private data pipeline rebuilds the whole site every day and
force-pushes it here as a single commit, so the history is always one commit long. How the pipeline
works is in the case study, **[pedrororo/jobs-index-showcase](https://github.com/pedrororo/jobs-index-showcase)**:
streaming fetch, lifecycle snapshots, a dbt lakehouse built every day on DuckDB (plus an optional
Databricks job that runs a SQL copy of the models), the data quality gate, and Kaplan-Meier time to
close.

## What is here

| Path | What it is |
|---|---|
| `index.html`, `app.js`, `app.css` | The site: plain HTML, CSS and JavaScript, with no backend and no build step |
| `data/v2/` | Versioned JSON. One shard per job category in `jobs/`, with rows as positional arrays and the repeated values in `lookups.json`. The newest 1,000 jobs are in `latest.json`, so the page loads fast. Also `meta.json`, `insights.json` and `lifecycle.json`. |
| `companies/`, `skills/`, `salaries/`, `jobs/`, `blog/` | Static landing pages and the blog |
| `sitemap.xml`, `robots.txt` | For search engines |

Full job descriptions are never published, only short summaries with a link to the original posting.
Job postings belong to their employers and the sites that published them.

Built by [Pedro A. A. Silva](https://github.com/pedrororo).
