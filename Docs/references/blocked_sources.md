# Blocked Source Registry

Last checked: 2026-12-07

These sources were previously stale because the original URLs were blocked, had TLS issues, or no longer resolved. They should not be treated as parser regressions until the access path below has been checked.

| Source key | Domain | Current issue | Verified behavior | Fallback / next action |
| --- | --- | --- | --- | --- |
| `doosan_bears_events` | event | Python TLS verification fails for Doosan public site | httpx fails with `CERTIFICATE_VERIFY_FAILED`; Playwright fallback returns 200 | Refresh via `refresh_source_snapshots`; Naver notice search remains operational fallback |
| `doosan_bears_ticket` | ticket | Python TLS verification fails and ticket platform is external | httpx fails with `CERTIFICATE_VERIFY_FAILED`; Playwright fallback returns 200 | Refresh via `refresh_source_snapshots`; investigate Interpark endpoint for structured ticket prices |
| `nc_dinos_events` | event | Previous probe returned 403 from old access path | Current base URL fetch returns httpx 200 | Refresh via `refresh_source_snapshots`; NC Naver search query is available for notices |
| `nc_dinos_ticket` | ticket | Old ticket URL returned 404/403 | Current base URL fetch returns httpx 200 | Use KBO ticket map/base page for source freshness; structured ticket prices require NC-specific parser |
| `nc_dinos_food_seat` | food | Page carries no menu content; removed from the food crawler 2026-12-07 | `/dinos/stadium.do` fetch returns httpx 200 but is a facility map: 먹거리/매점/식음 appear nowhere on the NC site (measured 2026-12-07), so every run was `PARSE_EMPTY` | Static Changwon food seed remains fallback for menu-level details |
| `lg_twins_seat` | seat | Python TLS verification fails (leaf-only chain; Sectigo intermediate not sent) | httpx `CERTIFICATE_VERIFY_FAILED` and container curl (60); Chromium via browserless returns 200 | Seat crawler recovers through its browser fallback when the transport receives no response; OB reads `doosanbears.com/bears/stadium` instead |
| `lotte_giants_fnb` | food | Old `/food` URL serves the site's "page removed" screen with HTTP 200 | `/html/?pcode=207` (구장안내) returns 200 and carries the 롯데리아 광장점 menu modal (measured 2026-12-07) | Crawler source updated to `pcode=207` |

Operational guidance:

- Prefer `python3 -m src.cli.refresh_source_snapshots --source-key <key>` to re-check a source before changing crawler selectors.
- If httpx fails but Playwright succeeds, treat the issue as access/TLS friction rather than selector drift.
- If both httpx and Playwright fail, classify the source as access blocked and avoid assigning it to parser maintenance.
