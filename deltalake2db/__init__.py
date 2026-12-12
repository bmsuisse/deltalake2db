import warnings

from .delta_meta_retrieval import DuckDBEngine as DuckDBMetaEngine
from .delta_meta_retrieval import MetaState as DeltaTableMeta
from .delta_meta_retrieval import PolarsEngine as PolarsMetaEngine
from .delta_meta_retrieval import get_meta as get_deltalake_meta
from .duckdb import apply_storage_options as duckdb_apply_storage_options
from .duckdb import create_view_for_delta as duckdb_create_view_for_delta
from .duckdb import get_sql_for_delta, get_sql_for_delta_expr
from .filter_by_meta import FilterType, FilterTypeOld, Operator
from .polars import (
    PolarsSettings,
    get_polars_schema,
)
from .polars import scan_delta_union as polars_scan_delta
from .protocol_check import DeltaProtocolError, is_protocol_supported

warnings.warn(
    "deltalake2db is deprecated and no longer maintained. It will not receive further updates.",
    DeprecationWarning,
    stacklevel=2,
)

__all__ = [
    "get_sql_for_delta",
    "get_sql_for_delta_expr",
    "duckdb_create_view_for_delta",
    "duckdb_apply_storage_options",
    "polars_scan_delta",
    "get_polars_schema",
    "PolarsSettings",
    "is_protocol_supported",
    "FilterType",
    "FilterTypeOld",
    "get_deltalake_meta",
    "DeltaTableMeta",
    "DeltaProtocolError",
    "Operator",
    "PolarsMetaEngine",
    "DuckDBMetaEngine",
]
