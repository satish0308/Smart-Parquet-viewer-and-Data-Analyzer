"""Session state management."""

from dataclasses import dataclass, field
from typing import Optional

from core.engine import ParquetEngine
from core.query import SQLQueryEngine


@dataclass
class SessionState:
    """Manage session state for the application."""
    # File info
    file_path: Optional[str] = None
    file_loaded: bool = False

    # Engines
    engine: Optional[ParquetEngine] = field(default=None, repr=False)
    query_engine: Optional[SQLQueryEngine] = field(default=None, repr=False)

    # Current view
    current_page: str = "overview"
    current_tab: str = "overview"

    # Pagination
    data_offset: int = 0
    data_limit: int = 1000

    # Filters
    filters: list = field(default_factory=list)
    sort_column: Optional[str] = None
    sort_ascending: bool = True

    # Search
    search_term: Optional[str] = None

    # AI
    anthropic_api_key: str = ""
    ai_chat_history: list = field(default_factory=list)
    ai_generated_sql: Optional[str] = None

    # Developer mode
    dev_mode: bool = False
    perf_logs: list = field(default_factory=list)

    # Note: engine and query_engine already have defaults via field(default=None, repr=False)
    # They will be initialized when first accessed via __getattr__ pattern if needed
    pass

    def __post_init__(self):
        """Initialize engines if not already set."""
        if self.engine is None:
            self.engine = ParquetEngine()
        if self.query_engine is None:
            self.query_engine = SQLQueryEngine()

    def reset(self):
        """Reset session state."""
        self.file_path = None
        self.file_loaded = False
        self.current_page = "overview"
        self.current_tab = "overview"
        self.data_offset = 0
        self.data_limit = 1000
        self.filters = []
        self.sort_column = None
        self.sort_ascending = True
        self.search_term = None
        self.ai_chat_history = []
        self.ai_generated_sql = None
        self.perf_logs = []
        if self.engine is not None:
            self.engine.reset()
        if self.query_engine is not None:
            self.query_engine.reset()
