"""Shared exception classes for CDEBite."""


class CDEBiteError(Exception):
    """Base exception for CDEBite pipeline errors."""


class ExtractionError(CDEBiteError):
    """Raised when source data extraction fails."""


class SchemaValidationError(CDEBiteError):
    """Raised when a dataset fails schema validation."""


class SerializationError(CDEBiteError):
    """Raised when Parquet serialization fails."""


class StorageError(CDEBiteError):
    """Raised when data lake operations fail."""


class ManifestError(CDEBiteError):
    """Raised when ingestion manifest operations fail."""


class WatermarkError(CDEBiteError):
    """Raised when incremental state operations fail."""


class LoadingError(CDEBiteError):
    """Raised when warehouse loading fails."""