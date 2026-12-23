"""robots.txt rules for the sitemap connector, matched as RFC 9309 specifies.

The stdlib ``urllib.robotparser`` takes the first rule that matches and treats ``*`` and
``$`` as literal characters. Here the most specific rule wins: the longest matching path
pattern, with ``Allow`` winning a tie. ``*`` matches any run of characters and a trailing
``$`` anchors the end of the path.
"""

import math
import re
from dataclasses import dataclass, field
from typing import Optional
from urllib.parse import urlsplit


@dataclass
class _Group:
    agents: list = field(default_factory=list)  # lowercased product tokens, "*" included
    rules: list = field(default_factory=list)  # (is_allow, pattern, compiled) in file order
    crawl_delay: Optional[float] = None


def _compile(pattern: str):
    # Not cached with lru_cache: the merged single-file build nests this function, and Spark
    # must pickle it. re.compile keeps its own cache.
    anchored = pattern.endswith("$")
    body = pattern[:-1] if anchored else pattern
    regex = ".*".join(re.escape(part) for part in body.split("*"))
    return re.compile(regex + (r"\Z" if anchored else ""))


def _path_of(url: str) -> str:
    parts = urlsplit(url)
    path = parts.path or "/"
    return f"{path}?{parts.query}" if parts.query else path


class RobotsRules:
    """The rules of one robots.txt file, with the groups and Sitemap lines it holds."""

    def __init__(self, groups: list, sitemaps: list):
        self._groups = groups
        self.sitemaps = sitemaps

    @classmethod
    def parse(cls, text: str) -> "RobotsRules":
        groups: list = []
        sitemaps: list = []
        current: Optional[_Group] = None
        in_agent_lines = False
        for raw in text.splitlines():
            line = raw.split("#", 1)[0].strip()
            if ":" not in line:
                continue
            name, value = (part.strip() for part in line.split(":", 1))
            name = name.lower()
            if name == "user-agent":
                # Consecutive user-agent lines share a group; one after rules starts a new group.
                if current is None or not in_agent_lines:
                    current = _Group()
                    groups.append(current)
                current.agents.append(value.lower())
                in_agent_lines = True
                continue
            in_agent_lines = False
            if name == "sitemap":
                if value:
                    sitemaps.append(value)
                continue
            if current is None:
                continue
            if name in ("allow", "disallow"):
                # An empty Disallow allows everything, so it adds no rule.
                if value:
                    current.rules.append((name == "allow", value, _compile(value)))
            elif name == "crawl-delay":
                try:
                    seconds = float(value)
                except ValueError:
                    continue
                if math.isfinite(seconds) and seconds >= 0:
                    current.crawl_delay = seconds
        return cls(groups, sitemaps)

    def _selected(self, token: str) -> list:
        """The groups that apply to ``token``: the most specific named group, else ``*``."""
        token = token.lower()
        # Exact match on the product token: a substring test would let an empty "User-agent:"
        # line, or a short name such as "map", replace the "*" group.
        if any(group_agent == token for group in self._groups for group_agent in group.agents):
            return [group for group in self._groups if token in group.agents]
        return [group for group in self._groups if "*" in group.agents]

    def can_fetch(self, token: str, url: str) -> bool:
        path = _path_of(url)
        best_length = -1
        allowed = True
        for group in self._selected(token):
            for is_allow, pattern, regex in group.rules:
                if not regex.match(path):
                    continue
                length = len(pattern)
                if length > best_length or (length == best_length and is_allow):
                    best_length = length
                    allowed = is_allow
        return allowed

    def crawl_delay(self, token: str) -> Optional[float]:
        for group in self._selected(token):
            if group.crawl_delay is not None:
                return group.crawl_delay
        return None
