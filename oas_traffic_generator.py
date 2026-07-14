#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""Generate controlled demo traffic from an OpenAPI 3.x definition.

Designed for authorized testing of demonstration applications. The generator:
  * reads an OpenAPI JSON/YAML file, or a ZIP containing one
  * exercises GET/POST/PUT/PATCH/DELETE/HEAD/OPTIONS operations
  * generates request bodies and path/query parameters from the schema
  * sends a configurable percentage of benign, out-of-OAS traffic
  * only deletes records created during this run
  * optionally removes leftover records during cleanup

Examples:
  python oas_traffic_generator.py demo.zip --base-url https://demo.example.com/api -n 250
  python oas_traffic_generator.py openapi.json -n 300 --concurrency 10 --oos-ratio 0.20
  SENTENCE_API_KEY=demo python oas_traffic_generator.py openapi.json --dry-run -n 25
"""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import json
import os
import random
import re
import signal
import string
import sys
import threading
import time
import zipfile
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping
from urllib.parse import quote, urljoin, urlparse

try:
    import requests
    from requests import Response, Session
except ImportError as exc:  # pragma: no cover
    raise SystemExit("Missing dependency: install it with 'python -m pip install requests'") from exc

HTTP_METHODS = ("get", "post", "put", "patch", "delete", "head", "options")
WRITE_METHODS = {"POST", "PUT", "PATCH"}
COLLECTION_WORDS: dict[str, list[str]] = {
    "adjectives": [
        "brave", "calm", "curious", "eager", "gentle", "happy", "lively",
        "playful", "proud", "quiet", "swift", "witty",
    ],
    "animals": [
        "badger", "beaver", "caribou", "cat", "dog", "falcon", "fox",
        "heron", "lynx", "moose", "otter", "raven",
    ],
    "locations": [
        "beach", "cabin", "forest", "garden", "harbour", "hill", "lake",
        "meadow", "river", "trail", "valley", "village",
    ],
    "colors": ["amber", "blue", "green", "indigo", "orange", "red", "violet"],
    "sizes": ["tiny", "small", "medium", "large", "enormous"],
}


@dataclass(frozen=True)
class Operation:
    method: str
    path_template: str
    spec: Mapping[str, Any]
    path_item: Mapping[str, Any]
    operation_id: str

    @property
    def collection(self) -> str:
        parts = [p for p in self.path_template.split("/") if p and not p.startswith("{")]
        return parts[-1] if parts else "resource"

    @property
    def is_item(self) -> bool:
        return bool(re.search(r"\{[^}]+\}", self.path_template))


@dataclass
class RequestPlan:
    method: str
    url: str
    headers: dict[str, str] = field(default_factory=dict)
    params: dict[str, Any] = field(default_factory=dict)
    json_body: Any = None
    category: str = "in-spec"
    operation: Operation | None = None
    selected_id: Any = None


@dataclass
class RequestResult:
    index: int
    category: str
    method: str
    url: str
    path: str
    status: int | None
    elapsed_ms: float
    ok: bool
    error: str = ""
    operation_id: str = ""


class SharedState:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.created_ids: dict[str, deque[Any]] = defaultdict(deque)
        self.known_ids: dict[str, list[Any]] = defaultdict(list)
        self.created_payloads: dict[tuple[str, Any], Any] = {}

    def add_created(self, collection: str, item_id: Any, payload: Any) -> None:
        if item_id is None:
            return
        with self.lock:
            if item_id not in self.created_ids[collection]:
                self.created_ids[collection].append(item_id)
            if item_id not in self.known_ids[collection]:
                self.known_ids[collection].append(item_id)
            self.created_payloads[(collection, item_id)] = payload

    def add_known_many(self, collection: str, ids: Iterable[Any]) -> None:
        with self.lock:
            existing = set(self.known_ids[collection])
            for item_id in ids:
                if item_id is not None and item_id not in existing:
                    self.known_ids[collection].append(item_id)
                    existing.add(item_id)

    def choose_known(self, collection: str, rng: random.Random) -> Any | None:
        with self.lock:
            candidates = list(self.created_ids[collection]) or list(self.known_ids[collection])
        return rng.choice(candidates) if candidates else None

    def reserve_created_for_delete(self, collection: str) -> Any | None:
        with self.lock:
            if not self.created_ids[collection]:
                return None
            return self.created_ids[collection].popleft()

    def reserve_specific_created(self, collection: str, item_id: Any) -> bool:
        with self.lock:
            try:
                self.created_ids[collection].remove(item_id)
            except ValueError:
                return False
            self.created_ids[collection].appendleft(item_id)
            return True

    def restore_created(self, collection: str, item_id: Any) -> None:
        with self.lock:
            if item_id is not None and item_id not in self.created_ids[collection]:
                self.created_ids[collection].appendleft(item_id)

    def remove_created(self, collection: str, item_id: Any) -> None:
        with self.lock:
            try:
                self.created_ids[collection].remove(item_id)
            except ValueError:
                pass
            self.created_payloads.pop((collection, item_id), None)

    def leftovers(self) -> list[tuple[str, Any]]:
        with self.lock:
            return [
                (collection, item_id)
                for collection, ids in self.created_ids.items()
                for item_id in list(ids)
            ]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate controlled in-spec and benign out-of-spec traffic from an OpenAPI definition.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("oas", type=Path, help="OpenAPI JSON/YAML file, or ZIP containing one")
    parser.add_argument("-n", "--requests", type=int, default=250, help="Number of primary requests")
    parser.add_argument("--base-url", help="Override the first server URL from the OAS")
    parser.add_argument("--concurrency", type=int, default=8, help="Maximum concurrent requests")
    parser.add_argument("--oos-ratio", type=float, default=0.15, help="Fraction of requests outside the OAS")
    parser.add_argument("--timeout", type=float, default=8.0, help="Per-request timeout in seconds")
    parser.add_argument("--min-delay", type=float, default=0.01, help="Minimum random pause per worker")
    parser.add_argument("--max-delay", type=float, default=0.15, help="Maximum random pause per worker")
    parser.add_argument("--seed", type=int, default=20260714, help="Random seed for repeatable traffic")
    parser.add_argument("--api-key", default=os.getenv("SENTENCE_API_KEY"), help="API key value; env SENTENCE_API_KEY")
    parser.add_argument("--bearer-token", default=os.getenv("SENTENCE_BEARER_TOKEN"), help="Bearer token; env SENTENCE_BEARER_TOKEN")
    parser.add_argument("--header", action="append", default=[], metavar="NAME:VALUE", help="Additional header; repeatable")
    parser.add_argument("--insecure", action="store_true", help="Disable TLS certificate verification")
    parser.add_argument("--dry-run", action="store_true", help="Print planned traffic without sending it")
    parser.add_argument("--no-cleanup", action="store_true", help="Do not delete records left from this run")
    parser.add_argument("--csv", type=Path, help="Write per-request results to CSV")
    parser.add_argument("--verbose", action="store_true", help="Print every request result")
    args = parser.parse_args()

    if args.requests < 1:
        parser.error("--requests must be at least 1")
    if not 0.0 <= args.oos_ratio <= 1.0:
        parser.error("--oos-ratio must be between 0 and 1")
    if args.concurrency < 1 or args.concurrency > 100:
        parser.error("--concurrency must be between 1 and 100")
    if args.min_delay < 0 or args.max_delay < args.min_delay:
        parser.error("delay values must be non-negative and max-delay >= min-delay")
    return args


def load_document(path: Path) -> tuple[dict[str, Any], str]:
    if not path.exists():
        raise FileNotFoundError(path)
    if path.suffix.lower() == ".zip":
        return load_from_zip(path)
    return parse_openapi_bytes(path.read_bytes(), path.name), path.name


def load_from_zip(path: Path) -> tuple[dict[str, Any], str]:
    with zipfile.ZipFile(path) as archive:
        candidates: list[tuple[int, str, dict[str, Any]]] = []
        for name in archive.namelist():
            if name.endswith("/") or Path(name).suffix.lower() not in {".json", ".yaml", ".yml"}:
                continue
            try:
                document = parse_openapi_bytes(archive.read(name), name)
            except Exception:
                continue
            if not str(document.get("openapi", "")).startswith("3"):
                continue
            score = len(document.get("paths", {}))
            lowered = name.lower()
            if "inventory" in lowered or "swagger" in lowered or "openapi" in lowered:
                score += 1000
            candidates.append((score, name, document))
        if not candidates:
            raise ValueError(f"No OpenAPI 3.x JSON/YAML document found in {path}")
        _, name, document = max(candidates, key=lambda item: item[0])
        return document, f"{path.name}:{name}"


def parse_openapi_bytes(data: bytes, name: str) -> dict[str, Any]:
    text = data.decode("utf-8-sig")
    if Path(name).suffix.lower() == ".json" or text.lstrip().startswith("{"):
        value = json.loads(text)
    else:
        try:
            import yaml  # type: ignore
        except ImportError as exc:
            raise RuntimeError("YAML input requires 'python -m pip install pyyaml'") from exc
        value = yaml.safe_load(text)
    if not isinstance(value, dict):
        raise ValueError(f"{name} does not contain an OpenAPI object")
    return value


def discover_operations(document: Mapping[str, Any]) -> list[Operation]:
    operations: list[Operation] = []
    for path_template, path_item in document.get("paths", {}).items():
        if not isinstance(path_item, Mapping):
            continue
        for method in HTTP_METHODS:
            spec = path_item.get(method)
            if not isinstance(spec, Mapping):
                continue
            operation_id = str(spec.get("operationId") or f"{method}_{path_template}")
            operations.append(Operation(method.upper(), str(path_template), spec, path_item, operation_id))
    if not operations:
        raise ValueError("The OpenAPI document contains no supported operations")
    return operations


def resolve_base_url(document: Mapping[str, Any], override: str | None) -> str:
    base = override
    if not base:
        servers = document.get("servers", [])
        if servers and isinstance(servers[0], Mapping):
            base = str(servers[0].get("url", ""))
    if not base:
        raise ValueError("No server URL exists in the OAS; provide --base-url")
    return base.rstrip("/") + "/"


def parse_extra_headers(values: list[str]) -> dict[str, str]:
    headers: dict[str, str] = {}
    for value in values:
        if ":" not in value:
            raise ValueError(f"Invalid --header value {value!r}; expected NAME:VALUE")
        name, header_value = value.split(":", 1)
        headers[name.strip()] = header_value.strip()
    return headers


def operation_parameters(operation: Operation) -> list[Mapping[str, Any]]:
    combined: list[Mapping[str, Any]] = []
    for source in (operation.path_item.get("parameters", []), operation.spec.get("parameters", [])):
        if isinstance(source, list):
            combined.extend(item for item in source if isinstance(item, Mapping))
    return combined


def dereference(schema: Any, document: Mapping[str, Any]) -> Any:
    seen: set[str] = set()
    while isinstance(schema, Mapping) and "$ref" in schema:
        ref = str(schema["$ref"])
        if ref in seen or not ref.startswith("#/"):
            return schema
        seen.add(ref)
        target: Any = document
        for token in ref[2:].split("/"):
            token = token.replace("~1", "/").replace("~0", "~")
            target = target[token]
        schema = target
    return schema


def example_for_schema(
    schema: Any,
    document: Mapping[str, Any],
    rng: random.Random,
    field_name: str = "value",
    collection: str = "resource",
    depth: int = 0,
) -> Any:
    if depth > 6:
        return None
    schema = dereference(schema, document)
    if not isinstance(schema, Mapping):
        return None
    if "example" in schema:
        return mutate_example(schema["example"], field_name, collection, rng)
    if "default" in schema:
        return schema["default"]
    enum = schema.get("enum")
    if isinstance(enum, list) and enum:
        return rng.choice(enum)
    if "oneOf" in schema and schema["oneOf"]:
        return example_for_schema(rng.choice(schema["oneOf"]), document, rng, field_name, collection, depth + 1)
    if "anyOf" in schema and schema["anyOf"]:
        return example_for_schema(rng.choice(schema["anyOf"]), document, rng, field_name, collection, depth + 1)

    schema_type = schema.get("type")
    if not schema_type:
        if "properties" in schema:
            schema_type = "object"
        elif "items" in schema:
            schema_type = "array"

    if schema_type == "object":
        properties = schema.get("properties", {})
        required = set(schema.get("required", []))
        output: dict[str, Any] = {}
        if isinstance(properties, Mapping):
            for key, child in properties.items():
                if key in required or rng.random() < 0.8:
                    output[key] = example_for_schema(child, document, rng, str(key), collection, depth + 1)
        return output
    if schema_type == "array":
        count = rng.randint(1, 3)
        return [example_for_schema(schema.get("items", {}), document, rng, field_name, collection, depth + 1) for _ in range(count)]
    if schema_type == "integer":
        minimum = int(schema.get("minimum", 1))
        maximum = int(schema.get("maximum", max(minimum + 100, 100)))
        return rng.randint(minimum, min(maximum, minimum + 10_000))
    if schema_type == "number":
        minimum = float(schema.get("minimum", 0.0))
        maximum = float(schema.get("maximum", minimum + 100.0))
        return round(rng.uniform(minimum, min(maximum, minimum + 10_000.0)), 2)
    if schema_type == "boolean":
        return rng.choice([True, False])
    if schema_type == "string" or schema_type is None:
        fmt = schema.get("format")
        if fmt == "date-time":
            return datetime.now(timezone.utc).isoformat()
        if fmt == "date":
            return datetime.now(timezone.utc).date().isoformat()
        if fmt == "uuid":
            import uuid
            return str(uuid.uuid4())
        if fmt == "email":
            return f"demo-{rng.randint(1000,9999)}@example.test"
        if field_name.lower() == "name":
            words = COLLECTION_WORDS.get(collection.lower())
            if words:
                return f"{rng.choice(words)}-{rng.randint(1000,9999)}"
        min_length = max(1, int(schema.get("minLength", 4)))
        max_length = min(30, max(min_length, int(schema.get("maxLength", 12))))
        length = rng.randint(min_length, max_length)
        return "demo-" + "".join(rng.choices(string.ascii_lowercase, k=max(1, length - 5)))
    return None


def mutate_example(value: Any, field_name: str, collection: str, rng: random.Random) -> Any:
    if isinstance(value, Mapping):
        return {str(k): mutate_example(v, str(k), collection, rng) for k, v in value.items()}
    if isinstance(value, list):
        return [mutate_example(v, field_name, collection, rng) for v in value]
    if isinstance(value, str) and field_name.lower() == "name":
        words = COLLECTION_WORDS.get(collection.lower(), [value])
        return f"{rng.choice(words)}-{rng.randint(1000,9999)}"
    return value


def request_body_for(operation: Operation, document: Mapping[str, Any], rng: random.Random) -> Any:
    request_body = dereference(operation.spec.get("requestBody", {}), document)
    if not isinstance(request_body, Mapping):
        return None
    content = request_body.get("content", {})
    if not isinstance(content, Mapping) or not content:
        return None
    media = content.get("application/json")
    if media is None:
        media = next((v for k, v in content.items() if "json" in str(k).lower()), None)
    if not isinstance(media, Mapping):
        return None
    if "example" in media:
        return mutate_example(media["example"], "body", operation.collection, rng)
    return example_for_schema(media.get("schema", {}), document, rng, "body", operation.collection)


def auth_headers(
    operation: Operation,
    document: Mapping[str, Any],
    api_key: str | None,
    bearer_token: str | None,
) -> dict[str, str]:
    output: dict[str, str] = {}
    security = operation.spec.get("security", document.get("security", []))
    if not isinstance(security, list) or not security:
        return output
    schemes = document.get("components", {}).get("securitySchemes", {})
    for requirement in security:
        if not isinstance(requirement, Mapping):
            continue
        candidate: dict[str, str] = {}
        satisfied = True
        for scheme_name in requirement:
            scheme = dereference(schemes.get(scheme_name, {}), document)
            if not isinstance(scheme, Mapping):
                satisfied = False
                continue
            if scheme.get("type") == "apiKey":
                if not api_key:
                    satisfied = False
                    continue
                if scheme.get("in") == "header":
                    candidate[str(scheme.get("name", scheme_name))] = api_key
                else:
                    satisfied = False
            elif scheme.get("type") == "http" and str(scheme.get("scheme", "")).lower() == "bearer":
                if not bearer_token:
                    satisfied = False
                    continue
                candidate["Authorization"] = f"Bearer {bearer_token}"
            else:
                satisfied = False
        if satisfied:
            return candidate
    return output


def build_in_spec_plan(
    operation: Operation,
    document: Mapping[str, Any],
    base_url: str,
    state: SharedState,
    rng: random.Random,
    api_key: str | None,
    bearer_token: str | None,
    extra_headers: Mapping[str, str],
) -> RequestPlan | None:
    path = operation.path_template
    params: dict[str, Any] = {}
    selected_id: Any = None

    for parameter in operation_parameters(operation):
        location = parameter.get("in")
        name = str(parameter.get("name", "param"))
        schema = parameter.get("schema", {})
        value: Any
        if location == "path" and name.lower() in {"id", "itemid", "resourceid"}:
            if operation.method == "DELETE":
                value = state.reserve_created_for_delete(operation.collection)
                if value is None:
                    return None
                selected_id = value
            else:
                value = state.choose_known(operation.collection, rng)
                if value is None:
                    value = rng.randint(1, 8)
                selected_id = value
        else:
            value = example_for_schema(schema, document, rng, name, operation.collection)
        if location == "path":
            path = path.replace("{" + name + "}", quote(str(value), safe=""))
        elif location == "query":
            params[name] = value

    # Fill undeclared path placeholders conservatively.
    for name in re.findall(r"\{([^}]+)\}", path):
        value = state.choose_known(operation.collection, rng) or rng.randint(1, 8)
        path = path.replace("{" + name + "}", quote(str(value), safe=""))

    headers = {"Accept": "application/json", "User-Agent": "oas-demo-traffic/1.0"}
    headers.update(extra_headers)
    headers.update(auth_headers(operation, document, api_key, bearer_token))
    body = request_body_for(operation, document, rng) if operation.method in WRITE_METHODS else None
    if body is not None:
        headers.setdefault("Content-Type", "application/json")
    return RequestPlan(
        method=operation.method,
        url=urljoin(base_url, path.lstrip("/")),
        headers=headers,
        params=params,
        json_body=body,
        category="in-spec",
        operation=operation,
        selected_id=selected_id,
    )


def base_path_from_url(base_url: str) -> str:
    parsed = urlparse(base_url)
    return "/" + parsed.path.strip("/") if parsed.path.strip("/") else ""


def build_oos_plan(base_url: str, rng: random.Random, extra_headers: Mapping[str, str]) -> RequestPlan:
    """Create benign unknown/legacy traffic using read-only or metadata-oriented methods."""
    base_path = base_path_from_url(base_url)
    # urljoin against base URL should use paths relative to the OAS server prefix.
    candidates = [
        ("GET", "v0/animals"),
        ("GET", "v1/animals"),
        ("GET", "v2/locations"),
        ("GET", "legacy/adjectives"),
        ("GET", "colors"),
        ("GET", "sizes"),
        ("GET", "health"),
        ("GET", "status"),
        ("GET", "metrics"),
        ("GET", "swagger.json"),
        ("GET", "openapi.json"),
        ("HEAD", "v1/animals"),
        ("OPTIONS", "legacy/locations"),
        ("GET", f"unknown-{rng.randint(100,999)}/resource"),
    ]
    method, relative_path = rng.choice(candidates)
    headers = {
        "Accept": "application/json",
        "User-Agent": rng.choice([
            "legacy-mobile-client/0.8",
            "partner-integration/1.4",
            "oas-demo-traffic/1.0",
            "old-sdk-python/2.1",
        ]),
        "X-Demo-Traffic": "out-of-oas",
    }
    headers.update(extra_headers)
    params: dict[str, Any] = {}
    if rng.random() < 0.35:
        params[rng.choice(["version", "client", "format", "page"])] = rng.choice(["0", "1", "json", "legacy", "mobile"])
    return RequestPlan(
        method=method,
        url=urljoin(base_url, relative_path),
        headers=headers,
        params=params,
        category="out-of-spec",
    )


def choose_operation(operations: list[Operation], state: SharedState, rng: random.Random) -> Operation:
    # Choose the method first so an OAS with many GET paths does not accidentally
    # drown out POST/DELETE traffic merely because it has more GET operations.
    method_weights = {
        "GET": 50,
        "POST": 27,
        "PUT": 10,
        "PATCH": 10,
        "DELETE": 18,
        "HEAD": 3,
        "OPTIONS": 2,
    }
    by_method: dict[str, list[Operation]] = defaultdict(list)
    for operation in operations:
        by_method[operation.method].append(operation)
    methods = list(by_method)
    selected_method = rng.choices(
        methods,
        weights=[method_weights.get(method, 1) for method in methods],
        k=1,
    )[0]
    return rng.choice(by_method[selected_method])


def extract_id(payload: Any) -> Any | None:
    if isinstance(payload, Mapping):
        for key in ("id", "ID", "uuid", "resourceId", "resource_id"):
            if key in payload:
                return payload[key]
        for key in ("data", "result", "item"):
            if key in payload:
                nested = extract_id(payload[key])
                if nested is not None:
                    return nested
    return None


def extract_ids(payload: Any) -> list[Any]:
    if isinstance(payload, list):
        return [item_id for item in payload if (item_id := extract_id(item)) is not None]
    if isinstance(payload, Mapping):
        for key in ("items", "data", "results"):
            if isinstance(payload.get(key), list):
                return extract_ids(payload[key])
    return []


def execute_plan(
    index: int,
    plan: RequestPlan,
    session: Session,
    state: SharedState,
    timeout: float,
    verify: bool,
    dry_run: bool,
    delay: tuple[float, float],
    rng: random.Random,
) -> RequestResult:
    if delay[1] > 0:
        time.sleep(rng.uniform(*delay))
    parsed_path = urlparse(plan.url).path
    if plan.params:
        param_string = "&".join(f"{k}={v}" for k, v in plan.params.items())
        display_url = f"{plan.url}?{param_string}"
    else:
        display_url = plan.url

    if dry_run:
        return RequestResult(
            index=index,
            category=plan.category,
            method=plan.method,
            url=display_url,
            path=parsed_path,
            status=0,
            elapsed_ms=0.0,
            ok=True,
            operation_id=plan.operation.operation_id if plan.operation else "",
        )

    started = time.perf_counter()
    try:
        response = session.request(
            plan.method,
            plan.url,
            headers=plan.headers,
            params=plan.params,
            json=plan.json_body,
            timeout=timeout,
            verify=verify,
            allow_redirects=False,
        )
        elapsed_ms = (time.perf_counter() - started) * 1000
        update_state_from_response(plan, response, state)
        return RequestResult(
            index=index,
            category=plan.category,
            method=plan.method,
            url=response.url,
            path=urlparse(response.url).path,
            status=response.status_code,
            elapsed_ms=elapsed_ms,
            ok=response.status_code < 500,
            operation_id=plan.operation.operation_id if plan.operation else "",
        )
    except requests.RequestException as exc:
        if plan.operation and plan.operation.method == "DELETE" and plan.selected_id is not None:
            state.restore_created(plan.operation.collection, plan.selected_id)
        return RequestResult(
            index=index,
            category=plan.category,
            method=plan.method,
            url=display_url,
            path=parsed_path,
            status=None,
            elapsed_ms=(time.perf_counter() - started) * 1000,
            ok=False,
            error=f"{type(exc).__name__}: {exc}",
            operation_id=plan.operation.operation_id if plan.operation else "",
        )


def update_state_from_response(plan: RequestPlan, response: Response, state: SharedState) -> None:
    operation = plan.operation
    if operation is None:
        return
    payload: Any = None
    content_type = response.headers.get("Content-Type", "")
    if "json" in content_type.lower() or response.text.lstrip().startswith(("{", "[")):
        try:
            payload = response.json()
        except ValueError:
            payload = None

    if operation.method == "POST" and 200 <= response.status_code < 300:
        item_id = extract_id(payload)
        state.add_created(operation.collection, item_id, plan.json_body)
    elif operation.method == "GET" and 200 <= response.status_code < 300:
        state.add_known_many(operation.collection, extract_ids(payload))
        item_id = extract_id(payload)
        if item_id is not None:
            state.add_known_many(operation.collection, [item_id])
    elif operation.method == "DELETE" and plan.selected_id is not None:
        if 200 <= response.status_code < 300 or response.status_code == 404:
            state.remove_created(operation.collection, plan.selected_id)
        else:
            state.restore_created(operation.collection, plan.selected_id)


def print_result(result: RequestResult) -> None:
    status = "DRY" if result.status == 0 else (str(result.status) if result.status is not None else "ERR")
    suffix = f" - {result.error}" if result.error else ""
    print(f"[{result.index:04d}] {result.category:11s} {result.method:7s} {status:>3s} {result.elapsed_ms:8.1f} ms {result.url}{suffix}")


def write_csv(path: Path, results: list[RequestResult]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(RequestResult.__dataclass_fields__.keys()))
        writer.writeheader()
        for result in results:
            writer.writerow(result.__dict__)


def summarize(results: list[RequestResult], duration: float, dry_run: bool) -> None:
    print("\n=== Traffic summary ===")
    print(f"Requests:       {len(results)}")
    print(f"Duration:       {duration:.2f} s")
    print(f"Average rate:   {len(results) / max(duration, 0.001):.1f} req/s")
    category_counts = Counter(result.category for result in results)
    method_counts = Counter(result.method for result in results)
    status_counts = Counter("DRY" if result.status == 0 else (str(result.status) if result.status is not None else "ERROR") for result in results)
    print("Categories:     " + ", ".join(f"{k}={v}" for k, v in sorted(category_counts.items())))
    print("Methods:        " + ", ".join(f"{k}={v}" for k, v in sorted(method_counts.items())))
    print("Statuses:       " + ", ".join(f"{k}={v}" for k, v in sorted(status_counts.items())))
    if not dry_run:
        elapsed = [r.elapsed_ms for r in results if r.status is not None]
        if elapsed:
            ordered = sorted(elapsed)
            p50 = ordered[int(0.50 * (len(ordered) - 1))]
            p95 = ordered[int(0.95 * (len(ordered) - 1))]
            print(f"Latency:        p50={p50:.1f} ms, p95={p95:.1f} ms, max={max(ordered):.1f} ms")
    errors = [result for result in results if result.error]
    if errors:
        print(f"Transport errors: {len(errors)}")

    top_paths = Counter((result.method, result.path) for result in results).most_common(12)
    print("\nTop method/path pairs:")
    for (method, path), count in top_paths:
        print(f"  {count:4d}  {method:7s} {path}")


def find_delete_operation(operations: list[Operation], collection: str) -> Operation | None:
    return next((op for op in operations if op.method == "DELETE" and op.collection == collection and op.is_item), None)


def cleanup_created(
    operations: list[Operation],
    document: Mapping[str, Any],
    base_url: str,
    state: SharedState,
    session: Session,
    args: argparse.Namespace,
    extra_headers: Mapping[str, str],
) -> list[RequestResult]:
    cleanup_results: list[RequestResult] = []
    leftovers = state.leftovers()
    if not leftovers or args.no_cleanup or args.dry_run:
        return cleanup_results
    print(f"\nCleaning up {len(leftovers)} record(s) created during this run...")
    for offset, (collection, item_id) in enumerate(leftovers, start=1):
        operation = find_delete_operation(operations, collection)
        if operation is None:
            print(f"  No DELETE operation for {collection}; leaving id={item_id}")
            continue
        # Put this specific item at the front so the DELETE builder reserves it.
        if not state.reserve_specific_created(collection, item_id):
            continue
        rng = random.Random(args.seed + 900_000 + offset)
        plan = build_in_spec_plan(
            operation, document, base_url, state, rng,
            args.api_key, args.bearer_token, extra_headers,
        )
        if plan is None:
            continue
        result = execute_plan(
            args.requests + offset, plan, session, state, args.timeout,
            not args.insecure, False, (0.0, 0.0), rng,
        )
        result.category = "cleanup"
        cleanup_results.append(result)
        if args.verbose or result.error or offset % 10 == 0 or offset == len(leftovers):
            print_result(result)
    return cleanup_results


def main() -> int:
    args = parse_args()
    document, source_name = load_document(args.oas)
    operations = discover_operations(document)
    base_url = resolve_base_url(document, args.base_url)
    extra_headers = parse_extra_headers(args.header)
    state = SharedState()
    stop_event = threading.Event()

    def stop_handler(_signum: int, _frame: Any) -> None:
        stop_event.set()
        print("\nStopping after active requests finish...", file=sys.stderr)

    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)

    if args.insecure:
        try:
            requests.packages.urllib3.disable_warnings()  # type: ignore[attr-defined]
        except Exception:
            pass

    print(f"OpenAPI source: {source_name}")
    print(f"API title:      {document.get('info', {}).get('title', 'Untitled')}")
    print(f"Base URL:       {base_url}")
    print(f"Operations:     {len(operations)}")
    print(f"Primary count:  {args.requests} ({args.oos_ratio:.0%} out-of-spec target)")
    print(f"Concurrency:    {args.concurrency}")
    if not args.api_key:
        api_key_ops = sum(1 for op in operations if "ApiKeyAuth" in json.dumps(op.spec.get("security", [])))
        if api_key_ops:
            print(f"Notice:         no API key supplied; {api_key_ops} operation(s) may return 401/403")
    if not args.bearer_token:
        bearer_ops = sum(1 for op in operations if "bearerAuth" in json.dumps(op.spec.get("security", [])))
        if bearer_ops:
            print(f"Notice:         no bearer token supplied; {bearer_ops} operation(s) may return 401/403")

    thread_local = threading.local()

    def worker_session() -> Session:
        session = getattr(thread_local, "session", None)
        if session is None:
            session = requests.Session()
            session.headers.update({"Connection": "keep-alive"})
            thread_local.session = session
        return session

    cleanup_session = requests.Session()
    cleanup_session.headers.update({"Connection": "keep-alive"})
    results: list[RequestResult] = []
    started = time.perf_counter()

    def prepare_and_execute(index: int) -> RequestResult:
        rng = random.Random(args.seed + index * 1009)
        use_oos = rng.random() < args.oos_ratio
        if use_oos:
            plan = build_oos_plan(base_url, rng, extra_headers)
        else:
            # A DELETE may not yet have a created ID. Fall back to a POST, then GET.
            operation = choose_operation(operations, state, rng)
            plan = build_in_spec_plan(
                operation, document, base_url, state, rng,
                args.api_key, args.bearer_token, extra_headers,
            )
            if plan is None:
                fallbacks = [op for op in operations if op.method == "POST"] or [op for op in operations if op.method == "GET"]
                operation = rng.choice(fallbacks)
                plan = build_in_spec_plan(
                    operation, document, base_url, state, rng,
                    args.api_key, args.bearer_token, extra_headers,
                )
            if plan is None:
                plan = build_oos_plan(base_url, rng, extra_headers)
        return execute_plan(
            index, plan, worker_session(), state, args.timeout,
            not args.insecure, args.dry_run,
            (args.min_delay, args.max_delay), rng,
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
        futures: dict[concurrent.futures.Future[RequestResult], int] = {}
        for index in range(1, args.requests + 1):
            if stop_event.is_set():
                break
            futures[executor.submit(prepare_and_execute, index)] = index
        for future in concurrent.futures.as_completed(futures):
            try:
                result = future.result()
            except Exception as exc:  # pragma: no cover - defensive guard around a worker
                index = futures[future]
                result = RequestResult(index, "internal", "", "", "", None, 0.0, False, f"{type(exc).__name__}: {exc}")
            results.append(result)
            if args.verbose or result.error or args.dry_run:
                print_result(result)
            elif len(results) % 25 == 0:
                print(f"Completed {len(results)}/{len(futures)} requests...")

    results.sort(key=lambda result: result.index)
    cleanup_results = cleanup_created(
        operations, document, base_url, state, cleanup_session, args, extra_headers,
    )
    duration = time.perf_counter() - started
    summarize(results, duration, args.dry_run)

    if args.csv:
        write_csv(args.csv, results + cleanup_results)
        print(f"\nCSV written to: {args.csv}")

    return 1 if any(result.error for result in results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
