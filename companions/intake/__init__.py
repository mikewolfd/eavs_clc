"""DRY metadata-first schema extraction and canonical Parquet intake framework."""

from companions.intake.registry import (
    SCHEMA_CATALOG_ARROW_SCHEMA,
    SCHEMA_CATALOG_COLUMNS,
    AdapterRoute,
    AdapterSpec,
    canonical_header_sig,
    default_adapter_specs,
    detect_pii_columns,
    normalize_col_name,
    route_probe_record,
)
from companions.intake.schema_probe import (
    DEFAULT_PEEK_BYTES,
    MIN_INTAKE_FREE_DISK_GIB,
    ProbeResult,
    probe_bytes_sample,
    probe_local_file,
    probe_manifest_entries,
    sniff_csv_header_and_dialect,
    sniff_magic_format,
)
from companions.intake.writers import (
    validate_table_columns,
    write_schema_catalog,
    write_silver_parquet,
)

__all__ = [
    "AdapterRoute",
    "AdapterSpec",
    "DEFAULT_PEEK_BYTES",
    "MIN_INTAKE_FREE_DISK_GIB",
    "ProbeResult",
    "SCHEMA_CATALOG_ARROW_SCHEMA",
    "SCHEMA_CATALOG_COLUMNS",
    "canonical_header_sig",
    "default_adapter_specs",
    "detect_pii_columns",
    "normalize_col_name",
    "probe_bytes_sample",
    "probe_local_file",
    "probe_manifest_entries",
    "route_probe_record",
    "sniff_csv_header_and_dialect",
    "sniff_magic_format",
    "validate_table_columns",
    "write_schema_catalog",
    "write_silver_parquet",
]
