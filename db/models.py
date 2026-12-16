"""SQLAlchemy models for the TradeLab raw Polymarket NBA landing tables."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    Date,
    DateTime,
    Double,
    ForeignKey,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class DatasetImport(Base):
    __tablename__ = "dataset_imports"
    __table_args__ = (
        UniqueConstraint("source_name", "revision"),
        {"schema": "raw"},
    )

    import_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_name: Mapped[str] = mapped_column(Text, nullable=False)
    source_url: Mapped[str] = mapped_column(Text, nullable=False)
    revision: Mapped[str] = mapped_column(Text, nullable=False)
    license: Mapped[str | None] = mapped_column(Text)
    snapshot_date: Mapped[date | None] = mapped_column(Date)
    downloaded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    import_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    import_completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    status: Mapped[str] = mapped_column(Text, nullable=False)
    notes: Mapped[str | None] = mapped_column(Text)
    metadata_json: Mapped[dict[str, Any]] = mapped_column("metadata", JSONB, nullable=False)


class DatasetImportFile(Base):
    __tablename__ = "dataset_import_files"
    __table_args__ = (
        UniqueConstraint("import_id", "source_filename"),
        {"schema": "raw"},
    )

    file_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    import_id: Mapped[int] = mapped_column(ForeignKey("raw.dataset_imports.import_id"), nullable=False)
    source_filename: Mapped[str] = mapped_column(Text, nullable=False)
    dataset_group: Mapped[str] = mapped_column(Text, nullable=False)
    source_season: Mapped[str | None] = mapped_column(Text)
    sha256: Mapped[str | None] = mapped_column(Text)
    byte_size: Mapped[int | None] = mapped_column(BigInteger)
    source_row_count: Mapped[int | None] = mapped_column(BigInteger)
    loaded_row_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    rows_committed: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error_message: Mapped[str | None] = mapped_column(Text)


class PolymarketNbaEvent(Base):
    __tablename__ = "polymarket_nba_events"
    __table_args__ = (
        UniqueConstraint("source_filename", "source_row_number"),
        {"schema": "raw"},
    )

    event_id: Mapped[str] = mapped_column(Text, primary_key=True)
    slug: Mapped[str | None] = mapped_column(Text)
    title: Mapped[str | None] = mapped_column(Text)
    is_game: Mapped[bool | None] = mapped_column(Boolean)
    series_id: Mapped[str | None] = mapped_column(Text)
    tags: Mapped[list[str] | None] = mapped_column(ARRAY(Text))
    start_date: Mapped[str | None] = mapped_column(Text)
    end_date: Mapped[str | None] = mapped_column(Text)
    start_date_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    end_date_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    closed: Mapped[bool | None] = mapped_column(Boolean)
    closed_time: Mapped[str | None] = mapped_column(Text)
    closed_time_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    volume: Mapped[float | None] = mapped_column(Double)
    liquidity: Mapped[float | None] = mapped_column(Double)
    open_interest: Mapped[float | None] = mapped_column(Double)
    neg_risk: Mapped[bool | None] = mapped_column(Boolean)
    n_markets: Mapped[int | None] = mapped_column(BigInteger)
    description: Mapped[str | None] = mapped_column(Text)
    source_filename: Mapped[str] = mapped_column(Text, nullable=False)
    source_row_number: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_revision: Mapped[str] = mapped_column(Text, nullable=False)
    imported_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class PolymarketNbaMarket(Base):
    __tablename__ = "polymarket_nba_markets"
    __table_args__ = (
        UniqueConstraint("source_filename", "source_row_number"),
        {"schema": "raw"},
    )

    condition_id: Mapped[str] = mapped_column(Text, primary_key=True)
    market_id: Mapped[str | None] = mapped_column(Text)
    event_id: Mapped[str | None] = mapped_column(Text)
    event_slug: Mapped[str | None] = mapped_column(Text)
    event_title: Mapped[str | None] = mapped_column(Text)
    slug: Mapped[str | None] = mapped_column(Text)
    question: Mapped[str | None] = mapped_column(Text)
    group_item_title: Mapped[str | None] = mapped_column(Text)
    market_type: Mapped[str | None] = mapped_column(Text)
    player: Mapped[str | None] = mapped_column(Text)
    line: Mapped[float | None] = mapped_column(Double)
    outcomes: Mapped[list[str] | None] = mapped_column(ARRAY(Text))
    token_ids: Mapped[list[str] | None] = mapped_column(ARRAY(Text))
    final_prices: Mapped[list[float] | None] = mapped_column(ARRAY(Double))
    winner: Mapped[str | None] = mapped_column(Text)
    closed: Mapped[bool | None] = mapped_column(Boolean)
    resolution_status: Mapped[str | None] = mapped_column(Text)
    game_start_time: Mapped[str | None] = mapped_column(Text)
    game_start_time_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    season: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[str | None] = mapped_column(Text)
    created_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    start_date: Mapped[str | None] = mapped_column(Text)
    start_date_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    end_date: Mapped[str | None] = mapped_column(Text)
    end_date_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    closed_time: Mapped[str | None] = mapped_column(Text)
    closed_time_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    volume: Mapped[float | None] = mapped_column(Double)
    volume_clob: Mapped[float | None] = mapped_column(Double)
    liquidity: Mapped[float | None] = mapped_column(Double)
    neg_risk: Mapped[bool | None] = mapped_column(Boolean)
    description: Mapped[str | None] = mapped_column(Text)
    trades_coverage: Mapped[str | None] = mapped_column(Text)
    source_filename: Mapped[str] = mapped_column(Text, nullable=False)
    source_row_number: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_revision: Mapped[str] = mapped_column(Text, nullable=False)
    imported_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


# raw.polymarket_nba_prices and raw.polymarket_nba_trades were dropped after the
# GCS cutover. They are not mapped here, so Base.metadata.create_all() cannot
# recreate them. The historical columns remain in
# db/migrations/001_raw_polymarket_nba.sql. Query prices and trades with
# query.catalog.connect().


class LakeDataset(Base):
    __tablename__ = "lake_datasets"
    __table_args__ = (
        UniqueConstraint("dataset_name", "source_revision"),
        {"schema": "raw"},
    )

    dataset_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    dataset_name: Mapped[str] = mapped_column(Text, nullable=False)
    source_name: Mapped[str] = mapped_column(Text, nullable=False)
    source_url: Mapped[str | None] = mapped_column(Text)
    source_revision: Mapped[str] = mapped_column(Text, nullable=False)
    license: Mapped[str | None] = mapped_column(Text)
    snapshot_date: Mapped[date | None] = mapped_column(Date)
    relative_path: Mapped[str] = mapped_column(Text, nullable=False)
    format: Mapped[str] = mapped_column(Text, nullable=False)
    compression: Mapped[str] = mapped_column(Text, nullable=False)
    row_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    file_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    byte_size: Mapped[int] = mapped_column(BigInteger, nullable=False)
    min_timestamp_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    max_timestamp_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    min_timestamp_ns: Mapped[int | None] = mapped_column(BigInteger)
    max_timestamp_ns: Mapped[int | None] = mapped_column(BigInteger)
    schema_json: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    metadata_json: Mapped[dict[str, Any]] = mapped_column("metadata", JSONB, nullable=False)
    imported_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    notes: Mapped[str | None] = mapped_column(Text)


class LakeFile(Base):
    __tablename__ = "lake_files"
    __table_args__ = (
        UniqueConstraint("dataset_id", "relative_path"),
        {"schema": "raw"},
    )

    file_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    dataset_id: Mapped[int] = mapped_column(ForeignKey("raw.lake_datasets.dataset_id"), nullable=False)
    relative_path: Mapped[str] = mapped_column(Text, nullable=False)
    source_season: Mapped[str | None] = mapped_column(Text)
    observation_month: Mapped[str | None] = mapped_column(Text)
    sha256: Mapped[str] = mapped_column(Text, nullable=False)
    byte_size: Mapped[int] = mapped_column(BigInteger, nullable=False)
    row_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    min_timestamp_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    max_timestamp_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    min_timestamp_ns: Mapped[int | None] = mapped_column(BigInteger)
    max_timestamp_ns: Mapped[int | None] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class SchemaMigration(Base):
    __tablename__ = "schema_migrations"
    __table_args__ = {"schema": "ingest"}

    version: Mapped[str] = mapped_column(Text, primary_key=True)
    applied_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    checksum: Mapped[str] = mapped_column(Text, nullable=False)


class ResearchExperiment(Base):
    """One historical research run. Result rows are never stored here."""

    __tablename__ = "research_experiments"
    __table_args__ = {"schema": "raw"}

    experiment_id: Mapped[str] = mapped_column(Text, primary_key=True)
    agent_id: Mapped[str] = mapped_column(Text, nullable=False)
    objective: Mapped[str] = mapped_column(Text, nullable=False)
    hypothesis: Mapped[str | None] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    research_mode: Mapped[str] = mapped_column(Text, nullable=False)
    prediction_cutoff_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    crosswalk_audit_id: Mapped[str | None] = mapped_column(Text)
    tags: Mapped[list[str] | None] = mapped_column(ARRAY(Text))
    metadata_json: Mapped[dict[str, Any]] = mapped_column("metadata", JSONB, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    notes: Mapped[str | None] = mapped_column(Text)


class ResearchStep(Base):
    """One recorded step. Parameter VALUES and result rows are never stored."""

    __tablename__ = "research_steps"
    __table_args__ = (
        UniqueConstraint("experiment_id", "step_index"),
        {"schema": "raw"},
    )

    step_id: Mapped[str] = mapped_column(Text, primary_key=True)
    experiment_id: Mapped[str] = mapped_column(ForeignKey("raw.research_experiments.experiment_id"), nullable=False)
    step_index: Mapped[int] = mapped_column(BigInteger, nullable=False)
    parent_step_id: Mapped[str | None] = mapped_column(Text)
    step_type: Mapped[str] = mapped_column(Text, nullable=False)
    execution_status: Mapped[str] = mapped_column(Text, nullable=False)
    sql_text: Mapped[str | None] = mapped_column(Text)
    transformation_ref: Mapped[str | None] = mapped_column(Text)
    sql_sha256: Mapped[str | None] = mapped_column(Text)
    parameter_manifest: Mapped[list[Any]] = mapped_column(JSONB, nullable=False)
    dataset_names: Mapped[list[str] | None] = mapped_column(ARRAY(Text))
    source_revisions: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    curated_revisions: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    crosswalk_revision: Mapped[str | None] = mapped_column(Text)
    prediction_cutoff_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    research_mode_requested: Mapped[str | None] = mapped_column(Text)
    validation_results: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    temporal_eligibility: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    runtime_seconds: Mapped[float | None] = mapped_column(Double)
    row_count: Mapped[int | None] = mapped_column(BigInteger)
    truncated: Mapped[bool | None] = mapped_column(Boolean)
    warnings: Mapped[list[Any]] = mapped_column(JSONB, nullable=False)
    error_class: Mapped[str | None] = mapped_column(Text)
    error_message: Mapped[str | None] = mapped_column(Text)
    output_ref: Mapped[str | None] = mapped_column(Text)
    output_format: Mapped[str | None] = mapped_column(Text)
    output_sha256: Mapped[str | None] = mapped_column(Text)
    output_size_bytes: Mapped[int | None] = mapped_column(BigInteger)
    output_row_count: Mapped[int | None] = mapped_column(BigInteger)
    result_fingerprint_sha256: Mapped[str | None] = mapped_column(Text)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
