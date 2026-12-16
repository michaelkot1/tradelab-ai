"""Read-only query interface for TradeLab historical datasets."""

from query.catalog import attach_nba_views, connect, refresh_gcs, storage_metadata
from query.research import ResearchCatalog
from query.session import ResearchSession

__all__ = [
    "ResearchCatalog",
    "ResearchSession",
    "attach_nba_views",
    "connect",
    "refresh_gcs",
    "storage_metadata",
]
