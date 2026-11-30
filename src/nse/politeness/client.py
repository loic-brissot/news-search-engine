"""High-level PolitenessClient facade combining robots.txt, TDM opt-out, host slots, and breaker."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from types import TracebackType
from typing import Any

import httpx
import psycopg

from nse.config import Settings, get_settings
from nse.contracts.reasons import FilteredReason
from nse.politeness.breaker import record_failure, record_success
from nse.politeness.robots import RobotsCheckResult, can_fetch, check_robots, fetch_and_cache_robots
from nse.politeness.slots import SlotClaimResult, claim_host_slot
from nse.politeness.state import (
    MIN_CRAWL_DELAY_SECONDS,
    HostState,
    ensure_connection_idle,
    load_host_state,
    resolve_host_and_path,
)
from nse.politeness.tdm import (
    HeaderInput,
    TdmCheckResult,
    can_fetch_body,
    check_tdm_reservation,
    fetch_and_cache_tdmrep,
    is_tdm_reserved,
    record_response_headers,
)


@dataclass(frozen=True, slots=True)
class FetchPolicyDecision:
    """Combined robots.txt + TDM eligibility decision for fetching an article body."""

    host: str
    url: str
    allowed: bool
    reason: FilteredReason | None = None
    crawl_delay_s: float = MIN_CRAWL_DELAY_SECONDS


class PolitenessClient:
    """Reusable politeness coordinator for feed-poller, article-fetcher, and backfill."""

    def __init__(
        self,
        settings: Settings | None = None,
        *,
        http_client: httpx.Client | None = None,
        user_agent: str | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.user_agent = user_agent or self.settings.user_agent
        self._owns_http_client = http_client is None
        self._http_client = (
            http_client
            if http_client is not None
            else httpx.Client(
                timeout=self.settings.http_timeout_seconds,
                follow_redirects=True,
            )
        )

    def close(self) -> None:
        """Close the owned HTTP client if created by this instance."""
        if self._owns_http_client:
            self._http_client.close()

    def __enter__(self) -> PolitenessClient:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def check_robots(
        self,
        conn: psycopg.Connection[Any],
        url: str,
        *,
        now: datetime | None = None,
        force_refresh: bool = False,
    ) -> RobotsCheckResult:
        """Evaluate `robots.txt` for `url` using the 24h DB cache and configured user agent."""
        return check_robots(
            conn,
            url,
            user_agent=self.user_agent,
            http_client=self._http_client,
            now=now,
            force_refresh=force_refresh,
        )

    def can_fetch(
        self,
        conn: psycopg.Connection[Any],
        url: str,
        *,
        now: datetime | None = None,
    ) -> bool:
        """Return True if `robots.txt` allows fetching `url`."""
        return can_fetch(
            conn,
            url,
            user_agent=self.user_agent,
            http_client=self._http_client,
            now=now,
        )

    def check_tdm(
        self,
        conn: psycopg.Connection[Any],
        host_or_url: str,
        *,
        now: datetime | None = None,
        force_refresh: bool = False,
    ) -> TdmCheckResult:
        """Evaluate TDM reservation via DB state and `/.well-known/tdmrep.json`."""
        return check_tdm_reservation(
            conn,
            host_or_url,
            user_agent=self.user_agent,
            http_client=self._http_client,
            now=now,
            fetch_if_missing=True,
            force_refresh=force_refresh,
        )

    def is_tdm_reserved(
        self,
        conn: psycopg.Connection[Any],
        host_or_url: str,
        *,
        publisher_hosts: Iterable[str] | None = None,
        now: datetime | None = None,
    ) -> bool:
        """Return True if the host, URL path, or publisher has opted out of TDM."""
        return is_tdm_reserved(
            conn,
            host_or_url,
            publisher_hosts=publisher_hosts,
            user_agent=self.user_agent,
            http_client=self._http_client,
            now=now,
            fetch_if_missing=True,
        )

    def can_fetch_body(
        self,
        conn: psycopg.Connection[Any],
        url: str,
        *,
        publisher_hosts: Iterable[str] | None = None,
        now: datetime | None = None,
    ) -> bool:
        """Return True if fetching/storing the body for `url` is allowed by TDM policy."""
        return can_fetch_body(
            conn,
            url,
            publisher_hosts=publisher_hosts,
            user_agent=self.user_agent,
            http_client=self._http_client,
            now=now,
            fetch_if_missing=True,
        )

    def evaluate_article_fetch(
        self,
        conn: psycopg.Connection[Any],
        url: str,
        *,
        publisher_hosts: Iterable[str] | None = None,
        now: datetime | None = None,
    ) -> FetchPolicyDecision:
        """Evaluate both `robots.txt` and TDM policy before claiming a host slot for an article."""
        robots_res = self.check_robots(conn, url, now=now)
        if not robots_res.allowed:
            return FetchPolicyDecision(
                host=robots_res.host,
                url=url,
                allowed=False,
                reason=FilteredReason.ROBOTS_DISALLOWED,
                crawl_delay_s=robots_res.crawl_delay_s,
            )

        if self.is_tdm_reserved(conn, url, publisher_hosts=publisher_hosts, now=now):
            return FetchPolicyDecision(
                host=robots_res.host,
                url=url,
                allowed=False,
                reason=FilteredReason.TDM_OPT_OUT,
                crawl_delay_s=robots_res.crawl_delay_s,
            )

        return FetchPolicyDecision(
            host=robots_res.host,
            url=url,
            allowed=True,
            reason=None,
            crawl_delay_s=robots_res.crawl_delay_s,
        )

    def pre_resolve_host(
        self,
        conn: psycopg.Connection[Any],
        host: str,
        *,
        scheme: str = "https",
        now: datetime | None = None,
    ) -> HostState:
        """Pre-resolve and cache `robots.txt` and `tdmrep.json` for a seed host (D3)."""
        ensure_connection_idle(conn)
        normalized_host, resolved_scheme, _ = resolve_host_and_path(host, default_scheme=scheme)
        fetch_and_cache_robots(
            conn,
            normalized_host,
            scheme=resolved_scheme,
            user_agent=self.user_agent,
            http_client=self._http_client,
            now=now,
        )
        state, _, _ = fetch_and_cache_tdmrep(
            conn,
            normalized_host,
            scheme=resolved_scheme,
            user_agent=self.user_agent,
            http_client=self._http_client,
            now=now,
        )
        return state

    def load_host_state(
        self,
        conn: psycopg.Connection[Any],
        host_or_url: str,
    ) -> HostState | None:
        """Load current persisted `ctl.host_state` row for `host_or_url`."""
        return load_host_state(conn, host_or_url)

    def claim_slot(
        self,
        conn: psycopg.Connection[Any],
        host_or_url: str,
        *,
        now: datetime | None = None,
    ) -> SlotClaimResult:
        """Atomically claim the request-start slot for `host_or_url`."""
        return claim_host_slot(conn, host_or_url, now=now)

    def record_response_headers(
        self,
        conn: psycopg.Connection[Any],
        host_or_url: str,
        headers: HeaderInput,
        *,
        publisher_hosts: Iterable[str] | None = None,
        now: datetime | None = None,
    ) -> bool:
        """Inspect HTTP response headers for `tdm-reservation: 1` and persist opt-out."""
        return record_response_headers(
            conn,
            host_or_url,
            headers,
            publisher_hosts=publisher_hosts,
            now=now,
        )

    def record_success(
        self,
        conn: psycopg.Connection[Any],
        host_or_url: str,
        *,
        now: datetime | None = None,
    ) -> HostState:
        """Reset consecutive failures and clear expired breaker state after a successful request."""
        return record_success(conn, host_or_url, now=now)

    def record_failure(
        self,
        conn: psycopg.Connection[Any],
        host_or_url: str,
        *,
        status_code: int | None = None,
        retry_after: str | None = None,
        now: datetime | None = None,
    ) -> HostState:
        """Record a failed fetch, opening the breaker at 5 failures and honouring Retry-After."""
        return record_failure(
            conn,
            host_or_url,
            status_code=status_code,
            retry_after=retry_after,
            now=now,
        )
