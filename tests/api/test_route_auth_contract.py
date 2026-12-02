"""Every state-changing API route must require the shared API key.

The RAG ledger is written by ``/api/v1/rag/ask``, so an unauthenticated route is not only a
security gap but a measurement-contamination path. ``live_stream`` was the last router with
unguarded mutations (``circuit/trip`` can stop live collection for every caller, ``circuit/reset``
can bypass the protection), which is why the rule is enforced repository-wide here instead of
per router: a new router added tomorrow must fail this test rather than open a hole silently.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

ROUTERS_DIR = Path("src/api/routers")
API_DIR = Path("src/api")
APP_FILE = Path("src/api/app.py")

MUTATING_METHODS = frozenset({"post", "put", "patch", "delete"})

# Read-only openings. Each one is deliberate; anything else must be guarded.
#   health: probes and the Prometheus scrape target must work without a secret, and they
#           mutate nothing.
#   websocket: a browser cannot attach ``X-API-Key`` during the handshake, so guarding the
#           socket would only block the legitimate client. The sockets are push-only.
ALLOWED_UNGUARDED = {
    ("health", "GET", "/health"),
    ("health", "GET", "/api/v1/health"),
    ("health", "GET", "/metrics"),
    ("live_stream", "WEBSOCKET", "/ws/live/multi"),
    ("live_stream", "WEBSOCKET", "/ws/live/{game_id}"),
}


@dataclass(frozen=True)
class Route:
    """One decorated route as written in the router module."""

    module: str
    method: str
    path: str
    guarded: bool


ROUTE_DECORATOR_NAMES = frozenset({"get", "post", "put", "patch", "delete", "websocket", "api_route"})


def _route_decorators_outside_routers() -> list[str]:
    """Routes attached straight to the app would be invisible to the router scan.

    ``app.py`` is the only place that could do it today, and it does not; this guard exists so a
    later ``@app.post("/admin/...")`` cannot slip past every assertion above.
    """
    offenders: list[str] = []
    for path in sorted(API_DIR.rglob("*.py")):
        if ROUTERS_DIR in path.parents:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for decorator in node.decorator_list:
                if not isinstance(decorator, ast.Call):
                    continue
                func = decorator.func
                if isinstance(func, ast.Attribute) and func.attr in ROUTE_DECORATOR_NAMES:
                    offenders.append(f"{path}:{node.name}")
    return offenders


def _mentions_api_key(node: ast.AST) -> bool:
    return "get_api_key" in ast.dump(node)


def _has_dependency_guard(call: ast.Call) -> bool:
    return any(_mentions_api_key(kw.value) for kw in call.keywords if kw.arg == "dependencies")


def _router_level_guard(tree: ast.Module) -> bool:
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "APIRouter":
            if _has_dependency_guard(node):
                return True
    return False


def _include_router_guards() -> set[str]:
    """Routers guarded centrally in ``app.py`` instead of on each endpoint."""
    tree = ast.parse(APP_FILE.read_text(encoding="utf-8"))
    guarded: set[str] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if not isinstance(func, ast.Attribute) or func.attr != "include_router":
            continue
        if not _has_dependency_guard(node):
            continue
        for arg in node.args:
            if isinstance(arg, ast.Attribute) and isinstance(arg.value, ast.Name):
                guarded.add(arg.value.id)
    return guarded


def _collect_routes() -> list[Route]:
    centrally_guarded = _include_router_guards()
    routes: list[Route] = []
    for path in sorted(ROUTERS_DIR.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        module_guarded = _router_level_guard(tree) or path.stem in centrally_guarded
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            # A guard may also be expressed as a ``Depends(get_api_key)`` parameter default.
            parameter_guard = any(
                isinstance(default, ast.Call) and _mentions_api_key(default) for default in node.args.defaults
            )
            for decorator in node.decorator_list:
                if not isinstance(decorator, ast.Call):
                    continue
                func = decorator.func
                if not isinstance(func, ast.Attribute) or not isinstance(func.value, ast.Name):
                    continue
                if func.value.id != "router":
                    continue
                if not decorator.args or not isinstance(decorator.args[0], ast.Constant):
                    continue
                routes.append(
                    Route(
                        module=path.stem,
                        method=func.attr.upper(),
                        path=str(decorator.args[0].value),
                        guarded=module_guarded or parameter_guard or _has_dependency_guard(decorator),
                    )
                )
    return routes


def test_the_scan_finds_the_routers() -> None:
    """A silent scan failure would make every assertion below vacuous."""
    routes = _collect_routes()
    assert len(routes) >= 40, f"only {len(routes)} routes parsed"
    assert {route.module for route in routes} >= {"rag", "live_stream", "games", "health"}


def test_every_route_is_declared_inside_the_routers_directory() -> None:
    """The router scan is only exhaustive if nothing attaches routes to the app directly."""
    offenders = _route_decorators_outside_routers()
    assert offenders == [], f"routes declared outside {ROUTERS_DIR}: {offenders}"


def test_every_state_changing_route_requires_the_api_key() -> None:
    unguarded = [
        f"{route.module}:{route.method} {route.path}"
        for route in _collect_routes()
        if route.method.lower() in MUTATING_METHODS and not route.guarded
    ]
    assert unguarded == [], f"unauthenticated mutating routes: {unguarded}"


def test_the_only_unguarded_routes_are_the_documented_ones() -> None:
    unguarded = {(route.module, route.method, route.path) for route in _collect_routes() if not route.guarded}
    assert unguarded == ALLOWED_UNGUARDED


def test_the_rag_ledger_writer_is_guarded() -> None:
    """The measurement path itself must never be reachable without the key."""
    guarded = {(route.method, route.path) for route in _collect_routes() if route.module == "rag" and route.guarded}
    assert ("POST", "/api/v1/rag/ask") in guarded


@pytest.fixture
def api_key(monkeypatch: pytest.MonkeyPatch) -> str:
    monkeypatch.setenv("REST_API_KEY", "contract-test-key")
    return "contract-test-key"


@pytest.fixture
def client() -> TestClient:
    from src.api.app import app

    return TestClient(app)


@pytest.mark.parametrize(
    ("method", "path", "payload"),
    [
        ("post", "/api/v1/live/circuit/trip", {"reason": "contract test"}),
        ("post", "/api/v1/live/circuit/reset", None),
        ("post", "/api/v1/live/20260401LGHT0/simulate", {"home_team": "KIA", "away_team": "LG", "innings": 1}),
        ("get", "/api/v1/live/circuit-status", None),
        ("get", "/api/v1/live/stats", None),
        ("get", "/api/v1/live/channels", None),
    ],
)
def test_live_endpoints_reject_a_missing_key(
    api_key: str,
    client: TestClient,
    method: str,
    path: str,
    payload: dict[str, object] | None,
) -> None:
    response = client.request(method, path, json=payload)
    assert response.status_code == 403, f"{method.upper()} {path} returned {response.status_code}"


def test_the_correct_key_is_accepted(api_key: str, client: TestClient) -> None:
    response = client.get("/api/v1/live/circuit-status", headers={"X-API-Key": api_key})
    assert response.status_code == 200


def test_a_wrong_key_is_rejected(api_key: str, client: TestClient) -> None:
    response = client.get("/api/v1/live/circuit-status", headers={"X-API-Key": "wrong"})
    assert response.status_code == 403


def test_the_read_only_websocket_stays_reachable(api_key: str, client: TestClient) -> None:
    """Guarding the socket would break the browser client without adding protection."""
    with client.websocket_connect("/ws/live/20260401LGHT0") as websocket:
        assert websocket.receive_json()["type"] == "CONNECTION_ESTABLISHED"
