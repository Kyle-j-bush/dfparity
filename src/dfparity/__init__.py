"""dfparity: prove two DataFrames / tables / schemas hold the same data."""

try:
    import pyspark  # noqa: F401
except ImportError as e:  # pragma: no cover
    raise ImportError(
        "dfparity needs pyspark. On Databricks it's already installed; "
        "elsewhere run: pip install 'dfparity[spark]'"
    ) from e

from .compare import ParityResult, compare
from .fingerprint import Fingerprint, FingerprintDiff, compare_fingerprints, fingerprint
from .keys import infer_keys
from .migrate import MigrationReport, TableCheck, check_migration
from .normalize import Options, SchemaDiff, Tolerance
from .tables import compare_queries, compare_tables, fingerprint_table, read, table_metadata

__version__ = "0.1.0"

__all__ = [
    "compare", "compare_tables", "compare_queries", "ParityResult",
    "fingerprint", "fingerprint_table", "compare_fingerprints", "Fingerprint", "FingerprintDiff",
    "check_migration", "MigrationReport", "TableCheck",
    "infer_keys", "read", "table_metadata", "Options", "SchemaDiff", "Tolerance",
]
