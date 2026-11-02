"""streamhouse: real-time streaming lakehouse with an EU Data Act portability API."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("streamhouse")
except PackageNotFoundError:  # pragma: no cover - only when imported from a source tree that is not installed
    __version__ = "0.0.0+unknown"

__all__ = ["__version__"]
