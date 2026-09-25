"""Configuration for Parquet Explorer Fast."""

from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class Config:
    """Application configuration."""
    # Server settings
    host: str = "0.0.0.0"
    port: int = 8080
    debug: bool = False

    # Data settings
    default_page_size: int = 1000
    max_page_size: int = 100000
    max_preview_rows: int = 100
    large_file_threshold_mb: float = 100.0

    # Cache settings
    cache_ttl: int = 3600  # seconds
    max_cache_size: int = 100  # MB

    # AI settings
    anthropic_api_key: str = ""
    ai_model: str = "claude-sonnet-4-20250514"

    # Export settings
    excel_max_rows: int = 1_048_576

    # Paths
    base_dir: Path = field(default_factory=lambda: Path(__file__).parent)
    data_dir: Path = field(default_factory=lambda: Path.home())

    # Performance
    enable_profiling: bool = True
    log_level: str = "INFO"


# Global config instance
config = Config()
