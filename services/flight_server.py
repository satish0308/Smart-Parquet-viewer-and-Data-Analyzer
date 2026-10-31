"""Apache Arrow Flight RPC Server & DuckDB Spill-to-Disk Scale Manager.

Enables zero-copy streaming of active datasets to Jupyter Notebooks, external Python scripts,
and BI clients over Arrow Flight RPC, alongside dynamic RAM memory limits and disk spill management.
"""

from dataclasses import dataclass
import os
from pathlib import Path
import threading
from typing import Any, Callable, Dict, Optional, Tuple

import pyarrow as pa
import pyarrow.flight as fl
from core.query import SQLQueryEngine


class DatasetFlightServer(fl.FlightServerBase):
    """Arrow Flight RPC Server implementation for serving Parquet Explorer datasets."""

    def __init__(self, location: str, get_table_fn: Callable[[str], Optional[pa.Table]]):
        super().__init__(location)
        self._get_table_fn = get_table_fn

    def do_get(self, context, ticket: fl.Ticket):
        table_name = ticket.ticket.decode("utf-8")
        pa_table = self._get_table_fn(table_name)
        if pa_table is None:
            raise fl.FlightServerError(f"Dataset '{table_name}' not found on server.")
        return fl.RecordBatchStream(pa_table)

    def list_flights(self, context, criteria):
        # Optional flight discovery
        return []


class FlightServiceManager:
    """Manages lifecycle of the background Apache Arrow Flight server."""

    def __init__(self, query_engine: SQLQueryEngine):
        self.engine = query_engine
        self._server: Optional[DatasetFlightServer] = None
        self._server_thread: Optional[threading.Thread] = None
        self._host: str = "0.0.0.0"
        self._port: int = 8815
        self._is_running: bool = False

    def is_running(self) -> bool:
        return self._is_running

    def get_endpoint(self) -> str:
        return f"grpc://127.0.0.1:{self._port}"

    def _get_table_as_arrow(self, table_name: str) -> Optional[pa.Table]:
        """Fetch dataset directly as PyArrow Table from DuckDB without serialization overhead."""
        try:
            return self.engine.connection.execute(f'SELECT * FROM "{table_name}"').arrow()
        except Exception:
            return None

    def start(self, host: str = "0.0.0.0", port: int = 8815) -> Tuple[bool, str]:
        """Start the Flight RPC server on a background thread."""
        if self._is_running:
            return True, f"Flight server is already running on port {self._port}"

        self._host = host
        self._port = port
        location = f"grpc://{host}:{port}"

        try:
            self._server = DatasetFlightServer(location, self._get_table_as_arrow)
            self._server_thread = threading.Thread(target=self._server.serve, daemon=True)
            self._server_thread.start()
            self._is_running = True
            return True, f"Arrow Flight RPC server listening at {location}"
        except Exception as e:
            self._is_running = False
            return False, f"Failed to start Flight server: {str(e)}"

    def stop(self) -> Tuple[bool, str]:
        """Shutdown the running Flight server."""
        if not self._is_running or not self._server:
            return False, "Flight server is not currently running."

        try:
            self._server.shutdown()
            self._server = None
            self._is_running = False
            return True, "Arrow Flight server shut down cleanly."
        except Exception as e:
            return False, f"Error stopping Flight server: {str(e)}"

    @staticmethod
    def get_client_snippet(endpoint: str, table_name: str) -> str:
        """Generate ready-to-run Python snippet for client notebook or script."""
        return f"""# Connect to Parquet Explorer Fast via Zero-Copy Arrow Flight RPC
import pyarrow.flight as fl
import polars as pl

client = fl.connect("{endpoint}")
ticket = fl.Ticket(b"{table_name}")

# Zero-copy streaming fetch directly into Polars or Pandas
reader = client.do_get(ticket)
arrow_table = reader.read_all()

# Convert to Polars DataFrame (SIMD Accelerated)
df = pl.from_arrow(arrow_table)
print(f"Loaded '{{table_name}}': {{df.shape[0]:,}} rows, {{df.shape[1]}} columns")
print(df.head())
"""


class ScaleRAMManager:
    """Configures DuckDB out-of-core memory limits and spill-to-disk directories."""

    def __init__(self, query_engine: SQLQueryEngine):
        self.engine = query_engine

    def configure_memory(
        self,
        max_memory_gb: Optional[float] = None,
        spill_dir: Optional[str] = None,
        threads: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Set DuckDB memory ceiling, disk spill storage, and parallelism."""
        conn = self.engine.connection
        results = {}

        if max_memory_gb is not None and max_memory_gb > 0:
            mem_str = f"{int(max_memory_gb)}GB" if max_memory_gb >= 1 else f"{int(max_memory_gb * 1024)}MB"
            try:
                conn.execute(f"SET max_memory = '{mem_str}';")
                results["max_memory"] = mem_str
            except Exception as e:
                results["max_memory_error"] = str(e)
        elif max_memory_gb == 0:
            # Uncapped
            try:
                conn.execute("SET max_memory = '80%';")
                results["max_memory"] = "80% System RAM"
            except Exception as e:
                results["max_memory_error"] = str(e)

        if spill_dir:
            spill_path = Path(spill_dir).resolve()
            spill_path.mkdir(parents=True, exist_ok=True)
            try:
                conn.execute(f"SET temp_directory = '{str(spill_path)}';")
                results["temp_directory"] = str(spill_path)
            except Exception as e:
                results["temp_directory_error"] = str(e)

        if threads and threads > 0:
            try:
                conn.execute(f"SET threads = {int(threads)};")
                results["threads"] = threads
            except Exception as e:
                results["threads_error"] = str(e)

        return results

    def get_memory_stats(self) -> Dict[str, Any]:
        """Fetch current DuckDB memory and configuration metrics."""
        conn = self.engine.connection
        stats = {
            "max_memory": "Default",
            "temp_directory": "/tmp",
            "threads": os.cpu_count() or 4,
        }

        try:
            settings_df = conn.execute("SELECT name, value FROM duckdb_settings() WHERE name IN ('max_memory', 'temp_directory', 'threads')").pl()
            for row in settings_df.iter_rows(named=True):
                stats[row["name"]] = row["value"]
        except Exception:
            pass

        return stats
