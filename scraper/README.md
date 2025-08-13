# Scraper CLI

An async data scraper that fetches pages, respects robots.txt, extracts fields via CSS selectors, and writes JSONL or CSV.

## Install

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

## Usage

```bash
python -m scraper --url https://example.com \
  --select title=h1 \
  --select link=a@href \
  --out out.jsonl --format jsonl
```

- `--url` can be repeated. Or use `--url-file urls.txt` (one URL per line).
- `--select name=CSS[@attr]` can be repeated.
- Output formats: `jsonl` (default) or `csv`.
- Respects robots.txt by default. Disable with `--ignore-robots`.

See `python -m scraper --help` for all options.