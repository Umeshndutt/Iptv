import asyncio
import urllib.parse
from typing import Dict, Optional, Any
from urllib.robotparser import RobotFileParser


class RobotsCache:
    def __init__(self, user_agent: str) -> None:
        self._user_agent = user_agent
        self._parsers: Dict[str, RobotFileParser] = {}
        self._locks: Dict[str, asyncio.Lock] = {}

    async def is_allowed(self, client: Any, url: str) -> bool:
        hostname = urllib.parse.urlparse(url).netloc
        if not hostname:
            return True

        parser = await self._get_or_fetch_parser(client, hostname, url)
        # If parser not available (fetch failed), default to allowing
        if parser is None:
            return True
        try:
            return parser.can_fetch(self._user_agent, url)
        except Exception:
            return True

    async def _get_or_fetch_parser(
        self, client: Any, hostname: str, sample_url: str
    ) -> Optional[RobotFileParser]:
        if hostname in self._parsers:
            return self._parsers[hostname]

        lock = self._locks.setdefault(hostname, asyncio.Lock())
        async with lock:
            if hostname in self._parsers:
                return self._parsers[hostname]

            robots_url = self._build_robots_url(sample_url)
            try:
                resp = await client.get(robots_url, timeout=10.0)
                if resp.status_code >= 400:
                    # Treat as no robots
                    self._parsers[hostname] = None  # type: ignore[assignment]
                    return None
                content = resp.text
            except Exception:
                self._parsers[hostname] = None  # type: ignore[assignment]
                return None

            parser = RobotFileParser()
            parser.parse(content.splitlines())
            self._parsers[hostname] = parser
            return parser

    @staticmethod
    def _build_robots_url(url: str) -> str:
        parts = urllib.parse.urlparse(url)
        scheme = parts.scheme or "https"
        netloc = parts.netloc
        return f"{scheme}://{netloc}/robots.txt"