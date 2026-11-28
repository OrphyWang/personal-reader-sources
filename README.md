# Personal Reader Verified Book Sources

Automated pure-novel Legado book source feed for **个人书屋 (iOS & Android)**.

## Live Feed URLs

- **Primary (CDN)**: `https://cdn.jsdelivr.net/gh/OrphyWang/personal-reader-sources@main/bookSources.json`
- **Fallback (GitHub Raw)**: `https://raw.githubusercontent.com/OrphyWang/personal-reader-sources/main/bookSources.json`
- **Purify Rules**: `https://cdn.jsdelivr.net/gh/OrphyWang/personal-reader-sources@main/replaceRules.json`
- **Metadata**: `https://raw.githubusercontent.com/OrphyWang/personal-reader-sources/main/meta.json`

## Auto-Refresh Schedule

Runs every Monday 04:00 (GMT+8) on GitHub Actions (`ubuntu-latest`) via `.github/workflows/refresh-sources.yml` with a safety circuit-breaker (`>= 100` live verified sources required before updating).
