"""Custom dlt sources for the local data platform artifact."""

from .dummyjson import dummyjson_source, fetch_dummyjson_snapshot

__all__ = ["dummyjson_source", "fetch_dummyjson_snapshot"]
