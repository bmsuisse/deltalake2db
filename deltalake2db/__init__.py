import warnings

from deltalake2db.delta_meta_retrieval import DuckDBEngine as DuckDBMetaEngine
from deltalake2db.delta_meta_retrieval import MetaState as DeltaTableMeta
from deltalake2db.delta_meta_retrieval import PolarsEngine as PolarsMetaEngine
from deltalake2db.delta_meta_retrieval import get_meta as get_deltalake_meta
from deltalake2db.duckdb import apply_storage_options as duckdb_apply_storage_options
from deltalake2db.duckdb import create_view_for_delta as duckdb_create_view_for_delta
from deltalake2db.duckdb import get_sql_for_delta, get_sql_for_delta_expr
from deltalake2db.filter_by_meta import FilterType, FilterTypeOld, Operator
from deltalake2db.polars import PolarsSettings, get_polars_schema
from deltalake2db.polars import scan_delta_union as polars_scan_delta
from deltalake2db.protocol_check import DeltaProtocolError, is_protocol_supported

warnings.warn(
    "deltalake2db is deprecated and no longer maintained. It will not receive further updates.",
    DeprecationWarning,
    stacklevel=2,
)

__all__ = [
    "DeltaProtocolError",
    "DeltaTableMeta",
    "DuckDBMetaEngine",
    "FilterType",
    "FilterTypeOld",
    "Operator",
    "PolarsMetaEngine",
    "PolarsSettings",
    "duckdb_apply_storage_options",
    "duckdb_create_view_for_delta",
    "get_deltalake_meta",
    "get_polars_schema",
    "get_sql_for_delta",
    "get_sql_for_delta_expr",
    "is_protocol_supported",
    "polars_scan_delta",
]
