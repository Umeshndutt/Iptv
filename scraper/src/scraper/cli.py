from __future__ import annotations

import argparse
import asyncio
import csv
import json
import sys
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from .robots import RobotsCache


@dataclass
class FieldSelector:
    name: str
    css: str
    attr: Optional[str] = None


def parse_field_selector(text: str) -> FieldSelector:
    # Format: name=css[@attr]
    if "=" not in text:
        raise argparse.ArgumentTypeError("--select must be in the form name=CSS[@attr]")
    name, selector = text.split("=", 1)
    attr = None
    if "@" in selector:
        selector, attr = selector.split("@", 1)
        attr = attr.strip()
    return FieldSelector(name=name.strip(), css=selector.strip(), attr=attr)


def read_urls(urls: List[str], url_file: Optional[str]) -> List[str]:
    collected: List[str] = []
    collected.extend(urls)
    if url_file:
        with open(url_file, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                collected.append(line)
    # De-duplicate while preserving order
    seen = set()
    unique_urls = []
    for u in collected:
        if u not in seen:
            seen.add(u)
            unique_urls.append(u)
    return unique_urls


async def fetch_with_retries(
    client: Any,
    url: str,
    max_retries: int,
    timeout: float,
) -> Optional[object]:
    attempt = 0
    delay = 1.0
    while True:
        try:
            resp = await client.get(url, timeout=timeout)
            return resp
        except Exception:
            attempt += 1
            if attempt > max_retries:
                return None
            await asyncio.sleep(delay)
            delay = min(delay * 2, 10.0)


def extract_fields(html: str, field_selectors: List[FieldSelector]) -> Dict[str, Optional[str]]:
    # Lazy import to allow --help without dependencies
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "html.parser")
    result: Dict[str, Optional[str]] = {}
    for fs in field_selectors:
        elements = soup.select(fs.css)
        if not elements:
            result[fs.name] = None
            continue
        element = elements[0]
        if fs.attr:
            value = element.get(fs.attr)
            result[fs.name] = value if value is not None else None
        else:
            text = element.get_text(strip=True)
            result[fs.name] = text if text != "" else None
    return result


async def scrape_url(
    client: Any,
    robots: RobotsCache,
    url: str,
    field_selectors: List[FieldSelector],
    timeout: float,
    max_retries: int,
    respect_robots: bool,
) -> Tuple[str, Dict[str, Optional[str]], Optional[int], Optional[str]]:
    if respect_robots:
        allowed = await robots.is_allowed(client, url)
        if not allowed:
            return url, {}, None, "blocked_by_robots"

    resp = await fetch_with_retries(client, url, max_retries=max_retries, timeout=timeout)
    if resp is None:
        return url, {}, None, "request_failed"

    status = getattr(resp, "status_code", None)
    if status is None:
        try:
            status = resp.status
        except Exception:
            status = None

    if status is not None and status >= 400:
        return url, {}, status, "http_error"

    text = getattr(resp, "text", None)
    if text is None:
        try:
            text = await resp.text()
        except Exception:
            text = str(resp)

    extracted = extract_fields(text, field_selectors)
    return url, extracted, status, None


async def bounded_worker(
    sem: asyncio.Semaphore,
    task: asyncio.Task,
):
    async with sem:
        return await task


async def run_async(
    urls: List[str],
    selectors: List[FieldSelector],
    concurrency: int,
    timeout: float,
    max_retries: int,
    respect_robots: bool,
    user_agent: str,
    headers: List[str],
) -> List[Tuple[str, Dict[str, Optional[str]], Optional[int], Optional[str]]]:
    # Lazy import to allow --help without dependencies
    import httpx

    sem = asyncio.Semaphore(concurrency)

    headers_dict = {"User-Agent": user_agent}
    for h in headers:
        if ":" in h:
            k, v = h.split(":", 1)
            headers_dict[k.strip()] = v.strip()

    async with httpx.AsyncClient(follow_redirects=True, headers=headers_dict) as client:
        robots = RobotsCache(user_agent)
        tasks = []
        for url in urls:
            coro = scrape_url(
                client,
                robots,
                url,
                selectors,
                timeout,
                max_retries,
                respect_robots,
            )
            tasks.append(asyncio.create_task(bounded_worker(sem, asyncio.create_task(coro))))

        results = await asyncio.gather(*tasks, return_exceptions=False)
    return results


def write_jsonl(
    results: List[Tuple[str, Dict[str, Optional[str]], Optional[int], Optional[str]]],
    out_path: Optional[str],
) -> None:
    out_stream = sys.stdout if not out_path or out_path == "-" else open(out_path, "w", encoding="utf-8")
    should_close = out_stream is not sys.stdout
    try:
        for url, data, status, error in results:
            record = {"url": url, "status": status, "error": error, **data}
            out_stream.write(json.dumps(record, ensure_ascii=False) + "\n")
    finally:
        if should_close:
            out_stream.close()


def write_csv(
    results: List[Tuple[str, Dict[str, Optional[str]], Optional[int], Optional[str]]],
    out_path: Optional[str],
) -> None:
    # Determine fieldnames
    fieldnames = ["url", "status", "error"]
    extra_fields = set()
    for _, data, _, _ in results:
        extra_fields.update(data.keys())
    fieldnames.extend(sorted(extra_fields))

    out_stream = sys.stdout if not out_path or out_path == "-" else open(out_path, "w", encoding="utf-8", newline="")
    should_close = out_stream is not sys.stdout

    try:
        writer = csv.DictWriter(out_stream, fieldnames=fieldnames)
        writer.writeheader()
        for url, data, status, error in results:
            row: Dict[str, Optional[str]] = {"url": url, "status": status, "error": error}
            for k in extra_fields:
                row[k] = data.get(k)
            writer.writerow(row)
    finally:
        if should_close:
            out_stream.close()


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Async data scraper with CSS selector extraction")
    p.add_argument("--url", "-u", action="append", default=[], help="URL to fetch (can be repeated)")
    p.add_argument("--url-file", help="Path to file with URLs (one per line)")
    p.add_argument("--select", "-s", action="append", type=parse_field_selector, default=[], help="Field selector: name=CSS[@attr] (can be repeated)")
    p.add_argument("--concurrency", "-c", type=int, default=10, help="Max concurrent requests")
    p.add_argument("--timeout", type=float, default=15.0, help="Per-request timeout in seconds")
    p.add_argument("--retries", type=int, default=2, help="Max retries on failure")
    p.add_argument("--ignore-robots", action="store_true", help="Do not respect robots.txt")
    p.add_argument("--user-agent", default="scraper-cli/0.1 (+https://example.com)", help="User-Agent header")
    p.add_argument("--header", action="append", default=[], help="Additional header 'Name: Value' (can be repeated)")
    p.add_argument("--out", "-o", help="Output file path or '-' for stdout", default="-")
    p.add_argument("--format", choices=["jsonl", "csv"], default="jsonl", help="Output format")
    return p


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    urls = read_urls(args.url, args.url_file)
    if not urls:
        parser.error("No URLs provided. Use --url or --url-file.")
    if not args.select:
        parser.error("At least one --select name=CSS[@attr] is required.")

    results = asyncio.run(
        run_async(
            urls=urls,
            selectors=args.select,
            concurrency=args.concurrency,
            timeout=args.timeout,
            max_retries=args.retries,
            respect_robots=(not args.ignore_robots),
            user_agent=args.user_agent,
            headers=args.header,
        )
    )

    if args.format == "jsonl":
        write_jsonl(results, args.out)
    else:
        write_csv(results, args.out)


if __name__ == "__main__":
    main()