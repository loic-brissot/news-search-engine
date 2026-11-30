"""In-process bounded TTL+LRU caches for search results and query embeddings (D15)."""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from nse.api.search import SearchResponse

DEFAULT_RESULT_CACHE_TTL_SECONDS: int = 120
DEFAULT_RESULT_CACHE_MAXSIZE: int = 1024
DEFAULT_EMBEDDING_CACHE_TTL_SECONDS: int = 86400
DEFAULT_EMBEDDING_CACHE_MAXSIZE: int = 4096


def hash_embedding_key(clean_query: str, *, embedding_model: str) -> str:
    """Return a SHA-256 hex key for a normalized query and embedding model."""
    payload = json.dumps(
        {"embedding_model": embedding_model, "q": clean_query},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def hash_search_result_key(
    *,
    clean_query: str,
    embedding_model: str,
    lang: str | None,
    source: str | None,
    from_dt: datetime | None,
    to_dt: datetime | None,
    sort: str,
    recency_bias: float,
    limit: int,
    cursor: str | None,
    debug: bool,
    candidate_limit: int,
    rrf_k: int,
) -> str:
    """Return a SHA-256 hex key for a normalized search request (never stores raw `q`)."""
    payload = json.dumps(
        {
            "q": clean_query,
            "embedding_model": embedding_model,
            "lang": lang,
            "source": source,
            "from": from_dt.isoformat() if from_dt is not None else None,
            "to": to_dt.isoformat() if to_dt is not None else None,
            "sort": sort,
            "recency_bias": recency_bias,
            "limit": limit,
            "cursor": cursor,
            "debug": debug,
            "candidate_limit": candidate_limit,
            "rrf_k": rrf_k,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


class BoundedTTLCache[V]:
    """Thread-safe, bounded-size in-memory cache with per-entry TTL and LRU eviction."""

    def __init__(
        self,
        *,
        maxsize: int,
        ttl_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if maxsize < 0:
            raise ValueError(f"maxsize must be >= 0, got {maxsize}")
        if ttl_seconds < 0:
            raise ValueError(f"ttl_seconds must be >= 0, got {ttl_seconds}")
        self._maxsize = maxsize
        self._ttl_seconds = float(ttl_seconds)
        self._clock = clock
        self._lock = threading.RLock()
        self._entries: OrderedDict[str, tuple[float, V]] = OrderedDict()
        self._hits = 0
        self._misses = 0

    @property
    def maxsize(self) -> int:
        return self._maxsize

    @property
    def ttl_seconds(self) -> float:
        return self._ttl_seconds

    @property
    def hits(self) -> int:
        with self._lock:
            return self._hits

    @property
    def misses(self) -> int:
        with self._lock:
            return self._misses

    def get(self, key: str) -> V | None:
        """Return cached value if present and unexpired, else `None`."""
        with self._lock:
            if self._maxsize == 0 or self._ttl_seconds <= 0.0:
                self._misses += 1
                return None
            entry = self._entries.get(key)
            if entry is None:
                self._misses += 1
                return None
            expires_at, value = entry
            if self._clock() >= expires_at:
                del self._entries[key]
                self._misses += 1
                return None
            self._entries.move_to_end(key)
            self._hits += 1
            return value

    def set(self, key: str, value: V) -> None:
        """Store `value` under `key` with TTL expiration and LRU eviction at `maxsize`."""
        with self._lock:
            if self._maxsize == 0 or self._ttl_seconds <= 0.0:
                return
            expires_at = self._clock() + self._ttl_seconds
            if key in self._entries:
                self._entries[key] = (expires_at, value)
                self._entries.move_to_end(key)
                return
            while len(self._entries) >= self._maxsize:
                self._entries.popitem(last=False)
            self._entries[key] = (expires_at, value)

    def clear(self) -> None:
        """Remove all cached entries."""
        with self._lock:
            self._entries.clear()

    def keys(self) -> list[str]:
        """Return a snapshot of current cache keys."""
        with self._lock:
            return list(self._entries.keys())

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)


@dataclass(frozen=True, slots=True)
class SearchCache:
    """In-process result (2 min) and query-embedding (24h) caches for the search API (D15)."""

    results: BoundedTTLCache[SearchResponse]
    embeddings: BoundedTTLCache[tuple[float, ...]]

    @classmethod
    def from_settings(
        cls,
        *,
        result_ttl_seconds: float = DEFAULT_RESULT_CACHE_TTL_SECONDS,
        result_maxsize: int = DEFAULT_RESULT_CACHE_MAXSIZE,
        embedding_ttl_seconds: float = DEFAULT_EMBEDDING_CACHE_TTL_SECONDS,
        embedding_maxsize: int = DEFAULT_EMBEDDING_CACHE_MAXSIZE,
        clock: Callable[[], float] = time.monotonic,
    ) -> SearchCache:
        """Construct a `SearchCache` using configured TTLs and bounded sizes."""
        return cls(
            results=BoundedTTLCache(
                maxsize=result_maxsize,
                ttl_seconds=result_ttl_seconds,
                clock=clock,
            ),
            embeddings=BoundedTTLCache(
                maxsize=embedding_maxsize,
                ttl_seconds=embedding_ttl_seconds,
                clock=clock,
            ),
        )


__all__ = [
    "DEFAULT_EMBEDDING_CACHE_MAXSIZE",
    "DEFAULT_EMBEDDING_CACHE_TTL_SECONDS",
    "DEFAULT_RESULT_CACHE_MAXSIZE",
    "DEFAULT_RESULT_CACHE_TTL_SECONDS",
    "BoundedTTLCache",
    "SearchCache",
    "hash_embedding_key",
    "hash_search_result_key",
]
