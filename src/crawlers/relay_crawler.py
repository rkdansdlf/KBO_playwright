"""KBO PBP (Relay) Crawler - Powered by Naver Sports API.

Fetch play-by-play data from Naver Sports API instead of KBO website due to access restrictions.

"""

from __future__ import annotations

import dataclasses
import logging
from typing import TYPE_CHECKING, Any

from sqlalchemy.exc import SQLAlchemyError

from src.crawlers.base import BaseHttpCrawler
from src.crawlers.failure_taxonomy import FailureCode
from src.crawlers.http_client import CrawlerHttpClient, HttpPolicy
from src.crawlers.relay_models import (
    KBO_TO_NAVER_TEAM_CODE,
    PARSER_VERSION,
    RECENT_RELAY_DELAY_MINUTES,
    RELAY_CRAWL_EXCEPTIONS,
    RELAY_HTTP_TIMEOUT_SECONDS,
    RELAY_TRANSPORT_NAME,
    SOURCE_SCHEMA_VERSION,
    STALE_RELAY_DELAY_MINUTES,
    GameMatchContext,
    NaverEventContext,
    NaverHeaderRowContext,
    NaverPbpRowContext,
    NaverSegmentIdentity,
    _InningFetch,
)
from src.crawlers.relay_naver_parser import (
    _events_to_legacy_innings,
    _pbp_rows_to_legacy_innings,
    build_inning_header_row,
    build_naver_event,
    build_naver_pbp_row,
    classify_naver_segments,
    compute_payload_hash,
    finalize_payload,
    handle_unparseable_segment,
    parse_game_state,
    parse_naver_payload,
    parse_segment_inning_half,
    process_naver_segment,
    provider_log_id,
    resolve_batter_pitcher,
)
from src.crawlers.relay_outcome import (
    SOURCE_RELAY,
    SOURCE_SCHEDULE,
    AttemptSeed,
    InningStop,
    RelayAttempt,
    RelayStatus,
    build_attempt,
)
from src.crawlers.relay_schedule_matcher import (
    _time_diff_score,
    expected_match_values,
    game_time_mins,
    is_team_in_id,
    map_to_naver_id,
    match_schedule_game,
    naver_team_code,
    resolve_dh_no,
    schedule_game_has_team_match,
    schedule_query_context,
    schedule_query_dates,
    score_date_match,
    score_doubleheader,
    score_stadium_match,
    score_suffix_match,
    score_team_match,
    score_time_match,
)
from src.crawlers.result import CrawlOutcome, CrawlResult
from src.repositories.crawl_execution_repository import MAX_SOURCE_URLS
from src.services.wpa_calculator import WPACalculator
from src.services.wpa_transitions import apply_wpa_transitions, format_base_string
from src.utils.relay_text import (
    detect_relay_event_type,
    is_relay_result_event_text,
)
from src.utils.request_policy import RequestPolicy
from src.utils.team_codes import normalize_kbo_game_id

if TYPE_CHECKING:
    from src.utils.playwright_pool import AsyncPlaywrightPool

__all__ = [
    "KBO_TO_NAVER_TEAM_CODE",
    "PARSER_VERSION",
    "RECENT_RELAY_DELAY_MINUTES",
    "RELAY_CRAWL_EXCEPTIONS",
    "RELAY_HTTP_TIMEOUT_SECONDS",
    "RELAY_TRANSPORT_NAME",
    "SOURCE_SCHEMA_VERSION",
    "STALE_RELAY_DELAY_MINUTES",
    "GameMatchContext",
    "NaverEventContext",
    "NaverHeaderRowContext",
    "NaverPbpRowContext",
    "NaverSegmentIdentity",
    "RelayCrawler",
    "_InningFetch",
    "_events_to_legacy_innings",
    "_pbp_rows_to_legacy_innings",
    "_time_diff_score",
    "build_inning_header_row",
    "build_naver_event",
    "build_naver_pbp_row",
    "classify_naver_segments",
    "compute_payload_hash",
    "expected_match_values",
    "fetch_and_parse_relay",
    "finalize_payload",
    "game_time_mins",
    "handle_unparseable_segment",
    "is_relay_result_event_text",
    "is_team_in_id",
    "map_to_naver_id",
    "match_schedule_game",
    "naver_team_code",
    "parse_game_state",
    "parse_naver_payload",
    "parse_segment_inning_half",
    "process_naver_segment",
    "provider_log_id",
    "resolve_batter_pitcher",
    "resolve_dh_no",
    "schedule_game_has_team_match",
    "schedule_query_context",
    "schedule_query_dates",
    "score_date_match",
    "score_doubleheader",
    "score_stadium_match",
    "score_suffix_match",
    "score_team_match",
    "score_time_match",
]

logger = logging.getLogger(__name__)


class RelayCrawler(BaseHttpCrawler):
    """RelayCrawler class."""

    schedule_fallback_window_days = 7

    def __init__(
        self,
        request_delay: float = 1.0,
        policy: RequestPolicy | None = None,
        _pool: AsyncPlaywrightPool | None = None,
        http: CrawlerHttpClient | None = None,
    ) -> None:
        """Pool is retained for backward compatibility with GameDetailCrawler but is unused.

        Args:
            request_delay: Request Delay.
            policy: Policy.
            _pool: Connection pool for async operations.
            http: Shared transport, injected by tests to avoid a real request.

        """
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (iPhone; CPU iPhone OS 13_2_3 like Mac OS X) "
                "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/13.0.3 "
                "Mobile/15E148 Safari/604.1"
            ),
            "Accept": "application/json, text/plain, */*",
            "Origin": "https://m.sports.naver.com",
        }
        super().__init__(
            request_delay=request_delay,
            policy=policy or RequestPolicy.with_delay(request_delay),
            default_headers=headers,
        )
        self.api_base_url = "https://api-gw.sports.naver.com/schedule/games/{game_id}/relay"
        self.wpa_calc = WPACalculator()
        self.headers = headers
        self.schedule_api_base_url = "https://api-gw.sports.naver.com/schedule/today-games"
        self.last_resolved_naver_game_id: str | None = None
        self._last_failure_reason: dict[str, str] = {}
        self.last_failure_reason: str | None = None
        self._last_fetch_failure_reason: str | None = None
        self._last_fetch: _InningFetch | None = None
        # What each game's attempt actually asked for. The first fetch uses the
        # id derived from the KBO game id; the schedule lookup and the second
        # fetch only happen when that one came back empty, so the set is learned
        # while the run works and cannot be declared when it opens.
        self._requested_urls: dict[str, list[str]] = {}
        self._http = http or CrawlerHttpClient(
            # Named for the transport, not the crawler: the circuit registry is
            # keyed by name, so a shared "relay" breaker would refuse this Naver
            # host whenever an unrelated relay job stalled.
            name=RELAY_TRANSPORT_NAME,
            headers=dict(headers),
            policy=HttpPolicy(timeout_seconds=RELAY_HTTP_TIMEOUT_SECONDS),
        )

    def get_last_failure_reason(self, game_id: str) -> str | None:
        """Get last failure reason.

        Args:
            game_id: Game ID.
            game_id: Game ID.
            game_id: Game ID.

        Returns:
            The result of the operation.

        """
        return self._last_failure_reason.get(normalize_kbo_game_id(game_id))

    def get_requested_urls(self, game_id: str) -> tuple[str, ...]:
        """Return the sources this crawler has asked for on a game's behalf.

        The game-collection service reads this when it closes the run, so the
        ledger names the endpoints the attempt reached. Two of them only exist
        on the retry path -- the schedule lookup and the relay endpoint of the
        resolved id -- and a run that never needed them must not look as if it
        had: an endpoint that was planned but never requested is invisible here,
        which is the same rule the REST ledger keeps.

        Reading does not clear the record; a retried game is closed more than
        once within one process.

        Args:
            game_id: KBO game ID.

        Returns:
            The requested URLs, in request order, without duplicates.

        """
        return tuple(self._requested_urls.get(normalize_kbo_game_id(game_id), ()))

    def _note_requested_url(self, game_id: str, url: str) -> None:
        """Record that one game's attempt is asking for a URL.

        Called where the request is about to be made, so a request that comes
        back refused is still recorded: the reader needs the name of what
        refused, and that fact only exists after the attempt.

        Args:
            game_id: KBO game ID.
            url: The URL being requested.

        """
        normalized = normalize_kbo_game_id(game_id)
        recorded = self._requested_urls.setdefault(normalized, [])
        if not url or url in recorded:
            return
        if len(recorded) >= MAX_SOURCE_URLS:
            logger.debug("Request record for %s is full; %s not recorded", normalized, url)
            return
        recorded.append(url)

    def forget_requested_urls(self, game_id: str) -> None:
        """Drop one game's request record before a fresh attempt starts.

        A retry in the same process must not inherit the previous attempt's
        sources, or the ledger would keep crediting a resolution path the new
        attempt never took.

        Args:
            game_id: KBO game ID.

        """
        self._requested_urls.pop(normalize_kbo_game_id(game_id), None)

    def _set_failure_reason(self, game_id: str, reason: str) -> None:
        normalized_id = normalize_kbo_game_id(game_id)
        self._last_failure_reason[normalized_id] = reason
        self.last_failure_reason = reason

    async def close(self) -> None:
        """API-based crawler doesn't need explicit resource release for now."""

    async def crawl_game_events(self, game_id: str) -> dict[str, Any] | None:
        """Backward-compatible alias used by older CLI entrypoints.

        Args:
            game_id: Game ID.
            game_id: Game ID.

        """
        return await self.crawl_game_relay(game_id)

    @staticmethod
    def _map_to_naver_id(kbo_game_id: str) -> str:
        return map_to_naver_id(kbo_game_id)

    def _schedule_query_context(
        self,
        kbo_game_id: str | None = None,
        *,
        query_date: str | None = None,
    ) -> dict[str, str]:
        return schedule_query_context(kbo_game_id, query_date=query_date)

    def _naver_team_code(self, code: str) -> str:
        return naver_team_code(code)

    def _expected_match_values(self, kbo_game_id: str) -> tuple[str, str, str, str, str]:
        return expected_match_values(kbo_game_id)

    @staticmethod
    def _schedule_game_has_team_match(game: dict[str, Any], away_code: str, home_code: str) -> bool:
        return schedule_game_has_team_match(game, away_code, home_code)

    def _schedule_query_dates(self, kbo_game_id: str) -> list[str]:
        return schedule_query_dates(kbo_game_id, window_days=self.schedule_fallback_window_days)

    def _reason_for(self, result: CrawlResult[Any]) -> str | None:
        """Translate a transport classification into this crawler's vocabulary.

        The shared client classifies for the whole project; the relay-specific
        meaning of each outcome lives here. Two translations are load-bearing:

        A 404 from the relay endpoint is a permanent *absence*, not a fault. The
        shared client already treats it as permanent and will not retry it, so
        surfacing it as a bare transport error would only lose the distinction
        between "the source does not have this game" and "the request broke" --
        which is the distinction that decides whether anything is ever retried.

        An empty body is a successful request with nothing in it, so it stays a
        payload rather than a failure. The inning loop reads an empty envelope
        as an empty inning, and turning it into a failure here would report a
        finished game as a broken one.

        The code the client already chose is carried through rather than
        re-derived. Collapsing every transport fault into one reason made a
        timeout indistinguishable from a broken connection all the way down: the
        ledger, the dead letter and the Prometheus breakdown all reported the
        same thing, so an operator could not tell a slow site from a sick one.
        """
        if result.ok or result.outcome is CrawlOutcome.EMPTY:
            return None
        if result.outcome is CrawlOutcome.SCHEMA_CHANGED:
            # The response arrived and did not parse. The old catch-all called
            # this an API error, which blamed the site for a shape we changed.
            return "relay_schema_drift"
        # Ordered by specificity: the client's own code is the authority, and the
        # permanent-status branch below is the only case where a bare status says
        # more than the code does.
        carried = {
            FailureCode.FETCH_TIMEOUT.value: "relay_timeout",
            FailureCode.FETCH_RATE_LIMITED.value: "relay_rate_limited",
            FailureCode.FETCH_BLOCKED.value: "blocked",
        }.get(result.error_code or "")
        if carried is not None:
            return carried
        status = result.http_status
        if result.outcome is CrawlOutcome.PERMANENT_ERROR and status is not None:
            return f"http_{status}"
        return "relay_api_error"

    async def _request_json(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[dict[str, Any] | None, str | None]:
        """Fetch one JSON endpoint and report a payload or a reason.

        Args:
            url: Target URL.
            params: Optional query parameters.
            headers: Extra headers for this request only.

        Returns:
            The payload and no reason, or no payload and a reason from this
            crawler's vocabulary.

        """
        result = await self._http.fetch_json(url, params=params, headers=headers)
        reason = self._reason_for(result)
        if reason is not None:
            logger.warning("Relay API request failed: %s reason=%s", url, reason)
            return None, reason
        payload = result.data
        if not isinstance(payload, dict):
            # A JSON array where an object was expected. The shared client has
            # no opinion about shape beyond decoding, so the caller's dict-based
            # reads stay safe here.
            return {}, None
        return payload, None

    @staticmethod
    def _score_suffix_match(game_id: str, suffixes: dict) -> int:
        return score_suffix_match(game_id, suffixes)

    @staticmethod
    def _score_team_match(g_away: str, g_home: str, away_code: str, home_code: str) -> tuple[int, bool]:
        return score_team_match(g_away, g_home, away_code, home_code)

    def _resolve_dh_no(
        self,
        ctx: GameMatchContext,
        dh_no_val: object,
    ) -> str:
        return resolve_dh_no(ctx, dh_no_val)

    def _score_doubleheader(
        self,
        ctx: GameMatchContext,
        dh_no: str,
    ) -> int:
        return score_doubleheader(ctx, dh_no)

    @staticmethod
    def _score_date_match(game: dict, game_id: str, game_date_str: str) -> int:
        return score_date_match(game, game_id, game_date_str)

    @staticmethod
    def _score_time_match(game: dict, game_time: str | None) -> int:
        return score_time_match(game, game_time)

    @staticmethod
    def _score_stadium_match(game: dict, stadium: str | None) -> int:
        return score_stadium_match(game, stadium)

    @staticmethod
    def _game_time_mins(game: dict) -> int:
        return game_time_mins(game)

    def _match_schedule_game(
        self,
        kbo_game_id: str,
        games: list[dict[str, Any]],
        *,
        allow_team_fallback: bool = True,
        stadium: str | None = None,
        game_time: str | None = None,
    ) -> dict[str, Any] | None:
        return match_schedule_game(
            kbo_game_id, games, allow_team_fallback=allow_team_fallback, stadium=stadium, game_time=game_time
        )

    @staticmethod
    def _is_team_in_id(team_code: str, game_id: str) -> bool:
        return is_team_in_id(team_code, game_id)

    async def _resolve_naver_game_id(
        self,
        kbo_game_id: str,
        *,
        stadium: str | None = None,
        game_time: str | None = None,
    ) -> str | None:
        query_dates = self._schedule_query_dates(kbo_game_id)
        saw_schedule_games = False
        for index, query_date in enumerate(query_dates):
            query = self._schedule_query_context(kbo_game_id, query_date=query_date)
            # The lookup endpoint, recorded once per attempt however many dates
            # the window covers. The query parameters select within the endpoint
            # and are not what a policy verdict is made of, so they are not
            # carried: naming each date would pack the ledger's column with
            # fifteen spellings of one source.
            self._note_requested_url(kbo_game_id, self.schedule_api_base_url)
            payload, failure_reason = await self._request_json(
                self.schedule_api_base_url,
                params=query,
                headers=self.headers,
            )
            if payload is None:
                if failure_reason:
                    self._set_failure_reason(kbo_game_id, failure_reason)
                continue
            games = list((payload.get("result") or {}).get("games") or [])
            if games:
                saw_schedule_games = True
            matched = self._match_schedule_game(
                kbo_game_id,
                games,
                allow_team_fallback=(index == 0),
                stadium=stadium,
                game_time=game_time,
            )
            if matched:
                return str(matched.get("gameId") or "").strip() or None
        # Only answer "the source does not have it" when the schedule was
        # actually reachable. A lookup that failed for its own reasons cannot
        # conclude absence, and reporting absence here would turn a transport
        # outage into a permanent-looking result that nothing ever retries.
        if not self.get_last_failure_reason(kbo_game_id):
            self._set_failure_reason(
                kbo_game_id,
                "invalid_relay_match" if saw_schedule_games else "relay_not_found",
            )
        return None

    async def _fetch_text_relays(self, naver_id: str) -> _InningFetch:
        """Collect relay entries inning by inning, recording why the loop stopped.

        The stop cause and the inning it happened on are the two facts the
        payload cannot supply. An empty inning in the ninth is how a game ends;
        an empty first inning is a game the source does not carry. Both used to
        arrive as the same empty list.
        """
        all_text_relays: list[dict[str, Any]] = []
        self._last_fetch_failure_reason = None
        for inn in range(1, 16):
            url = f"{self.api_base_url.format(game_id=naver_id)}?inning={inn}"
            data, failure_reason = await self._request_json(
                url,
                headers={**self.headers, "Referer": f"https://m.sports.naver.com/game/{naver_id}/relay"},
            )
            if data is None:
                self._last_fetch_failure_reason = failure_reason
                return _InningFetch(
                    relays=all_text_relays,
                    stop=InningStop.FETCH_FAILED,
                    failure_reason=failure_reason,
                    innings_fetched=inn - 1,
                )
            result = data.get("result") or {}
            if not isinstance(result, dict):
                result = {}
            relay_data = result.get("textRelayData") or {}
            if not isinstance(relay_data, dict):
                relay_data = {}
            text_relays = relay_data.get("textRelays") or []
            if not isinstance(text_relays, list):
                text_relays = []
            if not text_relays:
                # An empty inning is how a finished game looks. Whether that is
                # expected depends entirely on which inning it was, so the inning
                # count travels with the outcome: zero means the very first
                # inning was empty, which is a real absence rather than an end.
                return _InningFetch(
                    relays=all_text_relays,
                    stop=InningStop.EMPTY_INNING,
                    failure_reason=None,
                    innings_fetched=inn - 1,
                )
            has_logs = any(len(tr.get("textOptions", [])) > 0 for tr in text_relays)
            if not has_logs and all_text_relays:
                return _InningFetch(
                    relays=all_text_relays,
                    stop=InningStop.TERMINAL_MARKER,
                    failure_reason=None,
                    innings_fetched=inn,
                )
            all_text_relays.extend(text_relays)
        return _InningFetch(
            relays=all_text_relays,
            stop=InningStop.INNINGS_EXHAUSTED,
            failure_reason=None,
            innings_fetched=len(all_text_relays),
        )

    async def crawl_game_relay(
        self,
        kbo_game_id: str,
        stadium: str | None = None,
        game_time: str | None = None,
        last_payload_hash: str | None = None,
    ) -> dict[str, Any] | None:
        """Crawl game relay.

        Args:
            kbo_game_id: Kbo Game ID.
            stadium: Stadium.
            game_time: Game Time.
            last_payload_hash: Last seen payload hash.

        Returns:
            The result of the operation.

        """
        kbo_game_id = normalize_kbo_game_id(kbo_game_id)

        self._last_failure_reason.pop(kbo_game_id, None)
        self.last_failure_reason = None
        self.last_resolved_naver_game_id = None
        # A fresh attempt learns fresh sources; carrying the previous attempt's
        # record forward would credit this run with a lookup it never made.
        self.forget_requested_urls(kbo_game_id)
        direct_naver_id = self._map_to_naver_id(kbo_game_id)

        stadium, game_time = self._resolve_game_metadata(kbo_game_id, stadium, game_time)

        try:
            fetched = await self._fetch_with_resolution(
                kbo_game_id,
                direct_naver_id,
                stadium,
                game_time,
            )
            naver_id = fetched.naver_game_id
            all_text_relays = fetched.relays

            if not all_text_relays:
                # The relay request's own outcome outranks the resolver's. When a
                # fetch failed, the resolver can still run and find nothing, but
                # "we could not reach it" must not be reported as "it is not
                # there": the first is worth retrying and the second is not, so
                # letting the resolver's answer win here strands real outages.
                reason = (
                    self._last_fetch_failure_reason or self.get_last_failure_reason(kbo_game_id) or "relay_not_found"
                )
                self._set_failure_reason(kbo_game_id, reason)
                return None

            current_hash = self._compute_payload_hash(all_text_relays)
            if last_payload_hash and last_payload_hash in {current_hash, current_hash[:12], current_hash[:16]}:
                logger.info(
                    "   ⏩ Relay payload hash matches last_payload_hash (%s). Skipping parse.", last_payload_hash
                )
                return {
                    "game_id": kbo_game_id,
                    "naver_game_id": naver_id,
                    "game_date": kbo_game_id[:8],
                    "status": "not_modified",
                    "events": [],
                    "raw_pbp_rows": [],
                    "payload_hash": current_hash,
                }

            return self._build_relay_result(kbo_game_id, naver_id, all_text_relays)
        except RELAY_CRAWL_EXCEPTIONS:
            logger.exception("Relay API crawl failed for %s", kbo_game_id)
            self._set_failure_reason(kbo_game_id, "relay_api_error")
            return None

    async def crawl_relay_attempt(
        self,
        kbo_game_id: str,
        *,
        last_payload_hash: str | None = None,
    ) -> RelayAttempt:
        """Crawl one game and report a durable outcome for it.

        `crawl_game_relay` returns a payload or `None` and leaves the reason in
        `_last_failure_reason`, so a caller cannot tell a game the source does
        not carry from a fetch that failed, and cannot tell either from a game
        that finished halfway. Those want different responses: one is never
        retried, one is retried, one is a success.

        The fetch itself is unchanged; this adds the classification on top.

        Args:
            kbo_game_id: The game to crawl.
            last_payload_hash: A hash already stored, to detect an unchanged
                payload.

        Returns:
            The typed attempt, whose status decides whether this is retryable.

        """
        kbo_game_id = normalize_kbo_game_id(kbo_game_id)
        result = await self.crawl_game_relay(kbo_game_id, last_payload_hash=last_payload_hash)
        reason = self.get_last_failure_reason(kbo_game_id)
        naver_game_id = self.last_resolved_naver_game_id or self._map_to_naver_id(kbo_game_id)

        if result is not None:
            # A payload is not automatically a finished game. If the inning loop
            # stopped on a failed request, the rows that arrived are real but the
            # game is incomplete, and calling it a success is how a game ends up
            # holding eight innings with no record that the ninth was never asked
            # for. The partial keeps the fetch's own code so a resume knows what
            # stopped it.
            fetch = self._last_fetch
            status = RelayStatus.NOT_MODIFIED if result.get("status") == "not_modified" else RelayStatus.SUCCESS
            if fetch is not None and fetch.stop is InningStop.FETCH_FAILED and result.get("status") != "not_modified":
                status = RelayStatus.PARTIAL
            return build_attempt(
                kbo_game_id,
                AttemptSeed(
                    status=status,
                    result=result,
                    reason=fetch.failure_reason if (fetch and fetch.stop is InningStop.FETCH_FAILED) else None,
                    source=SOURCE_RELAY,
                    naver_game_id=str(naver_game_id) if naver_game_id else None,
                    innings_fetched=fetch.innings_fetched if fetch else 0,
                    stop=fetch.stop if fetch else InningStop.COMPLETED,
                    resolution_attempted=bool(fetch and fetch.resolution_attempted),
                ),
            )

        # A relay-endpoint 404 is an absence, while a schedule-endpoint failure is
        # a lookup that did not work. The reason alone cannot say which happened,
        # so the direct-ID path is treated as the relay source unless the
        # resolver was the thing that ran.
        source = SOURCE_SCHEDULE if self.last_resolved_naver_game_id else SOURCE_RELAY
        return build_attempt(
            kbo_game_id,
            AttemptSeed(
                status=RelayStatus.FAILED,
                reason=reason or "relay_not_found",
                source=source,
                naver_game_id=str(naver_game_id) if naver_game_id else None,
                stop=InningStop.FETCH_FAILED if self._last_fetch_failure_reason else InningStop.EMPTY_INNING,
            ),
        )

    def _resolve_game_metadata(
        self,
        kbo_game_id: str,
        stadium: str | None,
        game_time: str | None,
    ) -> tuple[str | None, str | None]:
        if not stadium or not game_time:
            stadium, game_time = self._load_game_metadata_from_db(kbo_game_id, stadium, game_time)

        if game_time and not isinstance(game_time, str):
            try:
                game_time = game_time.strftime("%H:%M")
            except AttributeError:
                game_time = str(game_time)
        return stadium, game_time

    def _load_game_metadata_from_db(
        self,
        kbo_game_id: str,
        stadium: str | None,
        game_time: str | None,
    ) -> tuple[str | None, str | None]:
        try:
            from src.db.engine import SessionLocal
            from src.models.game import Game, GameMetadata

            with SessionLocal() as session:
                g_row = session.query(Game).filter(Game.game_id == kbo_game_id).first()
                if g_row and not game_time:
                    game_time = getattr(g_row, "game_time", None)
                meta_row = session.query(GameMetadata).filter(GameMetadata.game_id == kbo_game_id).first()
                if meta_row:
                    if not stadium:
                        stadium = getattr(meta_row, "stadium_name", None)
                    if not game_time:
                        game_time = getattr(meta_row, "start_time", None)
                        if hasattr(game_time, "strftime"):
                            game_time = game_time.strftime("%H:%M")  # type: ignore[union-attr]
        except SQLAlchemyError:
            logger.warning("Failed to extract game metadata for relay relay")
        return stadium, game_time

    async def _fetch_with_resolution(
        self,
        kbo_game_id: str,
        direct_naver_id: str | None,
        stadium: str | None,
        game_time: str | None,
    ) -> _InningFetch:
        """Fetch relays with the direct Naver ID, falling back to the schedule lookup.

        Whether the fallback ran is recorded, because "we looked and the source
        has nothing" and "we never found it" are different claims about the same
        empty result.
        """
        naver_id = direct_naver_id or ""
        if naver_id:
            # Recorded before the fetch, not after: an endpoint that refused the
            # request is the one a reader most needs named, and a successful
            # fetch is not the only kind of request worth recording.
            self._note_requested_url(kbo_game_id, self.api_base_url.format(game_id=naver_id))
        fetched = await self._fetch_text_relays(naver_id)
        fetched = dataclasses.replace(fetched, naver_game_id=naver_id or None)
        self._last_fetch = fetched

        if fetched.relays:
            return fetched

        resolved_naver_id = await self._resolve_naver_game_id(
            kbo_game_id,
            stadium=stadium,
            game_time=game_time,
        )
        if resolved_naver_id and resolved_naver_id != direct_naver_id:
            self.last_resolved_naver_game_id = resolved_naver_id
            # The endpoint of the id the lookup answered with, which differs from
            # the one above whenever the direct mapping was wrong. Both were
            # requested, so both are recorded.
            self._note_requested_url(kbo_game_id, self.api_base_url.format(game_id=resolved_naver_id))
            second = await self._fetch_text_relays(resolved_naver_id)
            fetched = dataclasses.replace(
                second,
                naver_game_id=resolved_naver_id,
                resolution_attempted=True,
            )
            self._last_fetch = fetched
            return fetched

        return dataclasses.replace(fetched, resolution_attempted=True)

    def _build_relay_result(
        self,
        kbo_game_id: str,
        naver_id: str | None,
        all_text_relays: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        parsed_payload = self._parse_naver_payload(all_text_relays)
        events = parsed_payload["events"]
        raw_pbp_rows = parsed_payload["raw_pbp_rows"]
        if not events and not raw_pbp_rows:
            self._set_failure_reason(kbo_game_id, "relay_empty")
            return None
        return {
            "game_id": kbo_game_id,
            "naver_game_id": naver_id,
            "game_date": kbo_game_id[:8],
            "status": "completed",
            "events": events,
            "raw_pbp_rows": raw_pbp_rows,
            "parser_version": parsed_payload.get("parser_version", PARSER_VERSION),
            "source_schema_version": parsed_payload.get("source_schema_version", SOURCE_SCHEMA_VERSION),
            "payload_hash": parsed_payload.get("payload_hash"),
            "source_payload": all_text_relays,
        }

    def _parse_naver_data(self, text_relays: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return self._parse_naver_payload(text_relays)["events"]

    @staticmethod
    def _compute_payload_hash(text_relays: list[dict[str, Any]]) -> str:
        return compute_payload_hash(text_relays)

    @staticmethod
    def _provider_log_id(
        identity: NaverSegmentIdentity,
    ) -> str:
        return provider_log_id(identity)

    def _parse_naver_payload(self, text_relays: list[dict[str, Any]]) -> dict[str, Any]:
        return parse_naver_payload(text_relays, apply_wpa_transitions_fn=self._apply_wpa_transitions)

    def _classify_naver_segments(
        self,
        text_relays: list[dict[str, Any]],
        payload_hash: str,
        raw_pbp_rows: list[dict[str, Any]],
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        return classify_naver_segments(text_relays, payload_hash, raw_pbp_rows)

    def _handle_unparseable_segment(
        self,
        segment: dict[str, Any],
        index: int,
        payload_hash: str,
        raw_pbp_rows: list[dict[str, Any]],
    ) -> None:
        return handle_unparseable_segment(segment, index, payload_hash, raw_pbp_rows)

    def _process_naver_segment(
        self,
        segment: dict[str, Any],
        payload_hash: str,
        pbp_raw_index: int,
        sequence: int,
    ) -> dict[str, Any]:
        return process_naver_segment(segment, payload_hash, pbp_raw_index, sequence)

    def _build_inning_header_row(
        self,
        ctx: NaverHeaderRowContext,
    ) -> dict[str, Any]:
        return build_inning_header_row(ctx)

    @staticmethod
    def _parse_game_state(log: dict[str, Any]) -> dict[str, int]:
        return parse_game_state(log)

    def _resolve_batter_pitcher(
        self,
        log: dict[str, Any],
    ) -> tuple[str | None, str | None]:
        return resolve_batter_pitcher(log)

    def _build_naver_pbp_row(
        self,
        ctx: NaverPbpRowContext,
    ) -> dict[str, Any]:
        return build_naver_pbp_row(ctx)

    def _build_naver_event(
        self,
        ctx: NaverEventContext,
    ) -> dict[str, Any]:
        return build_naver_event(ctx)

    def _finalize_payload(self, parsed_events: list[dict[str, Any]]) -> None:
        return finalize_payload(parsed_events, apply_wpa_transitions_fn=self._apply_wpa_transitions)

    @staticmethod
    def _parse_segment_inning_half(segment: dict[str, Any]) -> tuple[int, str | None]:
        return parse_segment_inning_half(segment)

    def _detect_event_type(self, text: str) -> str:
        return detect_relay_event_type(text)

    def _format_base_string(self, runners: int) -> str:
        return format_base_string(runners)

    def _apply_wpa_transitions(self, events: list[dict[str, Any]]) -> None:
        apply_wpa_transitions(events, calculator=self.wpa_calc)


async def fetch_and_parse_relay(game_id: str, game_date: str | None = None) -> dict[str, Any] | None:
    """Compatibility helper for older tests and scripts that expect inning-grouped output.

    Args:
        game_id: Game ID.
        game_date: Game Date.
        game_id: Game ID.
        game_date: Game Date.

    """
    crawler = RelayCrawler()

    result = await crawler.crawl_game_relay(game_id)
    if not result:
        return None
    events = list(result.get("events") or [])
    raw_pbp_rows = list(result.get("raw_pbp_rows") or [])
    return {
        "game_id": game_id,
        "game_date": game_date or game_id[:8],
        "innings": (_pbp_rows_to_legacy_innings(raw_pbp_rows) if raw_pbp_rows else _events_to_legacy_innings(events)),
    }
