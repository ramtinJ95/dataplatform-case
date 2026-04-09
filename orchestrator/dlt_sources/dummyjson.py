from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import dlt
import httpx

DUMMYJSON_BASE_URL = "https://dummyjson.com"
DUMMYJSON_TIMEOUT_SECONDS = 30.0
DUMMYJSON_USER_AGENT = "dataplatform-case/0.1.0"

Row = dict[str, Any]


@dataclass(frozen=True, slots=True)
class DummyJsonSnapshot:
    """Flattened DummyJSON rows ready to load into the raw warehouse layer."""

    source_load_timestamp_utc: datetime
    products: tuple[Row, ...]
    product_reviews: tuple[Row, ...]
    carts: tuple[Row, ...]
    cart_lines: tuple[Row, ...]


@dlt.source(name="dummyjson")
def dummyjson_source(snapshot: DummyJsonSnapshot | None = None) -> tuple[Any, Any, Any, Any]:
    """Build a dlt source for the four raw DummyJSON tables we plan to ingest."""

    normalized_snapshot = snapshot or fetch_dummyjson_snapshot()
    return (
        _records_resource("raw_dummyjson__products", "product_id", normalized_snapshot.products),
        _records_resource(
            "raw_dummyjson__product_reviews",
            "product_review_id",
            normalized_snapshot.product_reviews,
        ),
        _records_resource("raw_dummyjson__carts", "cart_id", normalized_snapshot.carts),
        _records_resource(
            "raw_dummyjson__cart_lines",
            "cart_line_id",
            normalized_snapshot.cart_lines,
        ),
    )


def fetch_dummyjson_snapshot() -> DummyJsonSnapshot:
    """Fetch DummyJSON and flatten it into the four raw tables we load."""

    source_load_timestamp_utc = datetime.now(UTC)
    with httpx.Client(
        base_url=DUMMYJSON_BASE_URL,
        headers={"User-Agent": DUMMYJSON_USER_AGENT},
        timeout=DUMMYJSON_TIMEOUT_SECONDS,
    ) as client:
        product_items = _object_list(_get_json(client, "/products"), "products")
        cart_items = _object_list(_get_json(client, "/carts"), "carts")

    return DummyJsonSnapshot(
        source_load_timestamp_utc=source_load_timestamp_utc,
        products=_product_rows(product_items, source_load_timestamp_utc),
        product_reviews=_product_review_rows(product_items, source_load_timestamp_utc),
        carts=_cart_rows(cart_items, source_load_timestamp_utc),
        cart_lines=_cart_line_rows(cart_items, source_load_timestamp_utc),
    )


def _records_resource(name: str, primary_key: str, records: Sequence[Row]) -> Any:
    @dlt.resource(name=name, primary_key=primary_key, write_disposition="replace")
    def resource() -> Iterator[Row]:
        yield from records

    return resource()


def _product_rows(
    product_items: Sequence[Row],
    source_load_timestamp_utc: datetime,
) -> tuple[Row, ...]:
    return tuple(
        {
            "source_load_timestamp_utc": source_load_timestamp_utc,
            "product_id": _required_int(product, "id"),
            "title": _required_str(product, "title"),
            "category": _required_str(product, "category"),
            "brand": _optional_str(product, "brand"),
            "price": _required_float(product, "price"),
            "stock": _required_int(product, "stock"),
            "rating": _required_float(product, "rating"),
            "discount_percentage": _required_float(product, "discountPercentage"),
        }
        for product in product_items
    )


def _product_review_rows(
    product_items: Sequence[Row],
    source_load_timestamp_utc: datetime,
) -> tuple[Row, ...]:
    rows: list[Row] = []
    for product in product_items:
        product_id = _required_int(product, "id")
        for review_index, review in enumerate(_object_list(product, "reviews"), start=1):
            rows.append(
                {
                    "source_load_timestamp_utc": source_load_timestamp_utc,
                    "product_review_id": f"{product_id}-{review_index}",
                    "product_id": product_id,
                    "review_index": review_index,
                    "rating": _required_int(review, "rating"),
                    "comment": _required_str(review, "comment"),
                    "review_timestamp_utc": _parse_timestamp(_required_str(review, "date")),
                    "reviewer_name": _required_str(review, "reviewerName"),
                    "reviewer_email": _required_str(review, "reviewerEmail"),
                }
            )
    return tuple(rows)


def _cart_rows(
    cart_items: Sequence[Row],
    source_load_timestamp_utc: datetime,
) -> tuple[Row, ...]:
    return tuple(
        {
            "source_load_timestamp_utc": source_load_timestamp_utc,
            "cart_id": _required_int(cart, "id"),
            "user_id": _required_int(cart, "userId"),
            "total": _required_float(cart, "total"),
            "discounted_total": _required_float(cart, "discountedTotal"),
            "total_products": _required_int(cart, "totalProducts"),
            "total_quantity": _required_int(cart, "totalQuantity"),
        }
        for cart in cart_items
    )


def _cart_line_rows(
    cart_items: Sequence[Row],
    source_load_timestamp_utc: datetime,
) -> tuple[Row, ...]:
    rows: list[Row] = []
    for cart in cart_items:
        cart_id = _required_int(cart, "id")
        for line_index, cart_line in enumerate(_object_list(cart, "products"), start=1):
            product_id = _required_int(cart_line, "id")
            rows.append(
                {
                    "source_load_timestamp_utc": source_load_timestamp_utc,
                    "cart_line_id": f"{cart_id}-{product_id}-{line_index}",
                    "cart_id": cart_id,
                    "line_index": line_index,
                    "product_id": product_id,
                    "title": _required_str(cart_line, "title"),
                    "price": _required_float(cart_line, "price"),
                    "quantity": _required_int(cart_line, "quantity"),
                    "total": _required_float(cart_line, "total"),
                    "discounted_total": _required_float(cart_line, "discountedTotal"),
                    "discount_percentage": _required_float(cart_line, "discountPercentage"),
                }
            )
    return tuple(rows)


def _get_json(client: httpx.Client, path: str) -> Row:
    response = client.get(path, params={"limit": 0})
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict):
        raise TypeError(f"DummyJSON response for {path} must be a JSON object")
    return {str(key): value for key, value in payload.items()}


def _object_list(data: Row, key: str) -> tuple[Row, ...]:
    value = data.get(key)
    if not isinstance(value, list):
        raise TypeError(f"Field {key!r} must be a JSON list")

    rows: list[Row] = []
    for item in value:
        if not isinstance(item, dict):
            raise TypeError(f"Field {key!r} items must be JSON objects")
        rows.append({str(item_key): item_value for item_key, item_value in item.items()})
    return tuple(rows)


def _required_str(data: Row, key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Field {key!r} must be a string")
    return value


def _optional_str(data: Row, key: str) -> str | None:
    value = data.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"Field {key!r} must be a string or null")
    return value


def _required_int(data: Row, key: str) -> int:
    value = data.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"Field {key!r} must be an integer")
    return value


def _required_float(data: Row, key: str) -> float:
    value = data.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"Field {key!r} must be numeric")
    return float(value)


def _parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))
