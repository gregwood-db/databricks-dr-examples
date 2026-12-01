# Implementation Plan: AWS-Enhanced DR Sync

## Overview

This plan documents the implementation of AWS-focused enhancements to the Databricks DR sync tools, including:
- Proper Python packaging (pyproject.toml)
- CI/CD with GitHub Actions
- Comprehensive test suite with TDD approach
- New sync modules for AWS customers (Jobs, Cluster Policies, Instance Pools, Notebooks)
- Core infrastructure improvements (retry, checkpointing, selective filtering)

## Branch Strategy

- New branch: `feature/aws-enhancements` (from `feature/performance`)
- All changes committed here before opening upstream PR
- Separate from existing stacked branches (this is a net-new feature branch)

---

## Phase 1: Foundation (Packaging, CI/CD, Test Infrastructure)

### 1.1 Create `pyproject.toml`

**Purpose**: Proper Python package metadata, dependencies, and build configuration.

**Content**:
```toml
[build-system]
requires = ["setuptools>=68.0", "wheel"]
build-backend = "setuptools.build_meta"

[project]
name = "databricks-dr-sync"
version = "0.2.0"
description = "Databricks Disaster Recovery sync tools for Unity Catalog resources"
readme = "README.md"
requires-python = ">=3.9"
license = {text = "BSD-3-Clause"}
authors = [
    {name = "Databricks Community"}
]
keywords = ["databricks", "dr", "disaster-recovery", "unity-catalog", "sync"]
classifiers = [
    "Development Status :: 4 - Beta",
    "Intended Audience :: Developers",
    "Programming Language :: Python :: 3",
    "Programming Language :: Python :: 3.9",
    "Programming Language :: Python :: 3.10",
    "Programming Language :: Python :: 3.11",
    "Programming Language :: Python :: 3.12",
]

dependencies = [
    "databricks-sdk>=0.20.0",
    "pandas>=2.0.0",
]

[project.optional-dependencies]
dev = [
    "pytest>=7.4.0",
    "pytest-cov>=4.1.0",
    "pytest-mock>=3.11.0",
    "black>=23.0.0",
    "ruff>=0.1.0",
    "mypy>=1.5.0",
    "pandas-stubs>=2.0.0",
    "types-requests>=2.31.0",
]

[project.scripts]
dr-sync = "dr_sync.cli:main"

[project.urls]
Homepage = "https://github.com/gregwood-db/databricks-dr-examples"
Repository = "https://github.com/gregwood-db/databricks-dr-examples"
Issues = "https://github.com/gregwood-db/databricks-dr-examples/issues"

[tool.setuptools.packages.find]
include = ["dr_sync*"]

[tool.black]
line-length = 100
target-version = ["py39", "py310", "py311", "py312"]

[tool.ruff]
line-length = 100
target-version = "py39"
builtins = ["spark", "sql", "display"]

[tool.mypy]
python_version = "3.9"
ignore_missing_imports = true
warn_return_any = true
warn_unused_configs = true
disallow_untyped_defs = true

[tool.pytest.ini_options]
testpaths = ["tests"]
python_files = ["test_*.py"]
python_classes = ["Test*"]
python_functions = ["test_*"]
addopts = "-v --cov=dr_sync --cov-report=term-missing --cov-report=html"
markers = [
    "integration: marks tests as integration tests (deselect with '-m \"not integration\"')",
    "unit: marks tests as unit tests",
]
```

**Files Created**:
- `/Users/vijaysingh/code/databricks-dr-examples/pyproject.toml`

**Complexity**: Medium

---

### 1.2 Create `Makefile`

**Purpose**: Developer convenience commands for common operations.

**Content**:
```makefile
.PHONY: help install install-dev test lint format clean

help:  ## Show this help message
	@echo 'Usage: make [target]'
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-15s %s\n", $$1, $$2}'

install:  ## Install package
	pip install -e .

install-dev:  ## Install package with dev dependencies
	pip install -e ".[dev]"
	pre-commit install

test:  ## Run tests with coverage
	pytest

test-unit:  ## Run unit tests only
	pytest -m "not integration"

test-integration:  ## Run integration tests only
	pytest -m integration

lint:  ## Run linters
	black --check .
	ruff check .
	mypy dr_sync

format:  ## Format code with black and ruff
	black .
	ruff check --fix .

clean:  ## Clean build artifacts
	rm -rf build dist *.egg-info .pytest_cache .coverage htmlcov .mypy_cache
	find . -type d -name __pycache__ -exec rm -rf {} +
```

**Files Created**:
- `/Users/vijaysingh/code/databricks-dr-examples/Makefile`

**Complexity**: Small

---

### 1.3 Create GitHub Actions CI/CD Workflow

**Purpose**: Automated testing and linting on every PR.

**Content** (`.github/workflows/ci.yml`):
```yaml
name: CI

on:
  push:
    branches: [main, feature/*, fix/*]
  pull_request:
    branches: [main, feature/*, fix/*]

jobs:
  test:
    runs-on: ubuntu-latest
    strategy:
      matrix:
        python-version: ["3.9", "3.10", "3.11", "3.12"]

    steps:
      - uses: actions/checkout@v4

      - name: Set up Python ${{ matrix.python-version }}
        uses: actions/setup-python@v5
        with:
          python-version: ${{ matrix.python-version }}

      - name: Install dependencies
        run: |
          pip install -e ".[dev]"

      - name: Run linters
        run: |
          black --check .
          ruff check .
          mypy dr_sync

      - name: Run tests
        run: |
          pytest -m "not integration" --cov=dr_sync --cov-report=xml

      - name: Upload coverage
        uses: codecov/codecov-action@v4
        with:
          file: ./coverage.xml
```

**Files Created**:
- `/Users/vijaysingh/code/databricks-dr-examples/.github/workflows/ci.yml`

**Complexity**: Small

---

### 1.4 Create Test Infrastructure

**Purpose**: Pytest fixtures and test utilities for all tests.

**Content** (`tests/conftest.py`):
```python
"""Pytest configuration and fixtures for dr_sync tests."""

import os
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, Mock

import pandas as pd
import pytest

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import catalog, sql

from dr_sync.config import DRSyncConfig


@pytest.fixture
def mock_source_client():
    """Mock source WorkspaceClient."""
    client = MagicMock(spec=WorkspaceClient)
    client.host = "https://source.cloud.databricks.com"
    return client


@pytest.fixture
def mock_target_client():
    """Mock target WorkspaceClient."""
    client = MagicMock(spec=WorkspaceClient)
    client.host = "https://target.cloud.databricks.com"
    return client


@pytest.fixture
def mock_config(monkeypatch):
    """Mock DRSyncConfig with minimal valid settings."""
    monkeypatch.setenv("DR_SYNC_TARGET_HOST", "https://target.example.com")
    monkeypatch.setenv("DR_SYNC_TARGET_TOKEN", "target-token")
    monkeypatch.setenv("DR_SYNC_CATALOGS_TO_COPY", "test_catalog")
    return DRSyncConfig.from_env()


@pytest.fixture
def temp_csv_file():
    """Create a temporary CSV file for testing."""
    with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as f:
        # Write minimal CSV content
        f.write("source,target\n")
        f.write("src1,tgt1\n")
        f.write("src2,tgt2\n")
        path = f.name
    yield path
    # Cleanup
    os.unlink(path)


@pytest.fixture
def sample_catalog():
    """Sample catalog object."""
    return catalog.CloudCatalog(
        name="test_catalog",
        comment="Test catalog",
        owner="admin",
    )


@pytest.fixture
def sample_schema():
    """Sample schema object."""
    return catalog.Schema(
        name="test_schema",
        catalog_name="test_catalog",
        comment="Test schema",
    )


@pytest.fixture
def sample_warehouse_response():
    """Sample warehouse creation response."""
    return sql.CreateWarehouseResponse(
        id="warehouse-123",
        name="test-warehouse",
        warehouse_type=sql.WarehouseType.PRO,
    )


@pytest.fixture
def sample_statement_response():
    """Sample statement execution response."""
    return sql.ExecuteStatementResponse(
        statement_id="statement-123",
        status=sql.StatementStatus(state=sql.StatementState.SUCCEEDED),
        result=sql.StatementResult(manifest={}),
    )
```

**Files Created**:
- `/Users/vijaysingh/code/databricks-dr-examples/tests/__init__.py` (empty)
- `/Users/vijaysingh/code/databricks-dr-examples/tests/conftest.py`

**Complexity**: Medium

---

### 1.5 Create Unit Tests for `dr_sync/` Modules

**Purpose**: Comprehensive test coverage for existing utilities.

**Files Created**:

1. `tests/test_config.py` - Test DRSyncConfig:
   - `test_from_env_with_all_vars`
   - `test_from_env_with_defaults`
   - `test_from_common_module`
   - `test_validate_success`
   - `test_validate_missing_target_host`
   - `test_validate_empty_catalogs`
   - `test_validate_invalid_cloud_type`

2. `tests/test_csv_mapping.py` - Test CSV utilities:
   - `test_load_mapping_success`
   - `test_load_mapping_file_not_found`
   - `test_load_mapping_missing_columns`
   - `test_lookup_value_found`
   - `test_lookup_value_not_found`
   - `test_validate_catalog_mapping_success`
   - `test_validate_catalog_mapping_duplicates`
   - `test_validate_cred_mapping_aws_success`
   - `test_validate_cred_mapping_aws_empty_iam_role`

3. `tests/test_sql_utils.py` - Test SQL utilities:
   - `test_execute_statement_sync_success` (mock client)
   - `test_execute_statement_sync_timeout` (mock client with timeout)
   - `test_execute_statement_sync_failure` (mock client with error)
   - `test_managed_warehouse_creates_and_deletes` (mock client)
   - `test_managed_warehouse_deletes_on_exception` (mock client)
   - `test_drop_table_if_exists_success` (mock client)
   - `test_drop_table_if_exists_failure` (mock client)

4. `tests/test_workspace.py` - Test client factory:
   - `test_create_client_with_explicit_args`
   - `test_create_client_from_env`
   - `test_create_client_from_profile`

5. `tests/test_thread_utils.py` - Test parallel utilities:
   - `test_parallel_map_all_success`
   - `test_parallel_map_with_exceptions`
   - `test_progress_counter_increment`

**Complexity**: Large (5 new files, ~30 tests total)

---

## Phase 2: Core Infrastructure Improvements

### 2.1 Create Retry Decorator with Exponential Backoff

**Purpose**: Application-level retry logic for Databricks SDK operations.

**Content** (`dr_sync/retry.py`):
```python
"""Retry decorator with exponential backoff and jitter for Databricks SDK calls."""

import random
import time
from functools import wraps
from typing import Callable, Type, Tuple

from databricks.sdk.errors import NotFound, BadRequest, RequestError
from databricks.sdk.errors import platform as platform_errors

from dr_sync.exceptions import SyncError


def retry_with_backoff(
    max_retries: int = 3,
    initial_backoff: float = 1.0,
    max_backoff: float = 32.0,
    exponential_base: float = 2.0,
    jitter: bool = True,
    retryable_exceptions: Tuple[Type[Exception], ...] = (
        RequestError,
        platform_errors.InternalError,
        platform_errors.TooManyRequestsError,
        platform_errors.ServiceUnavailableError,
    ),
    non_retryable_exceptions: Tuple[Type[Exception], ...] = (
        NotFound,
        BadRequest,
    ),
):
    """Decorator for retrying function calls with exponential backoff.

    Args:
        max_retries: Maximum number of retry attempts (excluding initial call).
        initial_backoff: Initial backoff in seconds before first retry.
        max_backoff: Maximum backoff in seconds between retries.
        exponential_base: Base for exponential backoff calculation.
        jitter: If True, add random jitter to backoff to avoid thundering herd.
        retryable_exceptions: Exception types that should trigger retry.
        non_retryable_exceptions: Exception types that should NOT be retried.

    Returns:
        Decorated function that retries on retryable exceptions.
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            last_exception = None

            for attempt in range(max_retries + 1):
                try:
                    return func(*args, **kwargs)
                except non_retryable_exceptions as e:
                    # Non-retryable exceptions should fail immediately
                    raise
                except retryable_exceptions as e:
                    last_exception = e

                    if attempt >= max_retries:
                        # Max retries exhausted
                        break

                    # Calculate backoff with exponential increase
                    backoff = min(
                        initial_backoff * (exponential_base ** attempt),
                        max_backoff
                    )

                    # Add jitter to avoid synchronized retries
                    if jitter:
                        backoff = backoff * (0.5 + random.random())

                    # Log retry attempt if logger is available
                    import logging
                    logger = logging.getLogger("dr_sync")
                    logger.warning(
                        "Attempt %d/%d failed for %s: %s. Retrying in %.2fs...",
                        attempt + 1,
                        max_retries + 1,
                        func.__name__,
                        e,
                        backoff,
                    )

                    time.sleep(backoff)

            # All retries exhausted
            raise SyncError(
                resource_type="function",
                resource_name=func.__name__,
                message=f"Failed after {max_retries} retries: {last_exception}"
            ) from last_exception

        return wrapper
    return decorator
```

**Files Created**:
- `/Users/vijaysingh/code/databricks-dr-examples/dr_sync/retry.py`

**Files Modified**:
- `/Users/vijaysingh/code/databricks-dr-examples/dr_sync/__init__.py` - Add `retry_with_backoff` export

**Complexity**: Medium

---

### 2.2 Create Checkpoint/Resume Module

**Purpose**: Track completed items in state file for resumable sync operations.

**Content** (`dr_sync/checkpoint.py`):
```python
"""Checkpoint tracking for resumable sync operations."""

import json
import os
from dataclasses import dataclass, field, asdict
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from dr_sync.exceptions import SyncError


@dataclass
class SyncCheckpoint:
    """Checkpoint data for tracking sync progress.

    Attributes:
        sync_type: Type of sync operation (e.g., "tables", "jobs").
        source_host: Source workspace host.
        target_host: Target workspace host.
        started_at: Timestamp when sync started.
        completed_items: Set of completed item identifiers.
        failed_items: Dict mapping item identifier to error message.
        last_checkpoint_time: Timestamp of last checkpoint update.
        metadata: Optional additional metadata (catalogs, filters, etc.).
    """
    sync_type: str
    source_host: str
    target_host: str
    started_at: str
    completed_items: Set[str] = field(default_factory=set)
    failed_items: Dict[str, str] = field(default_factory=dict)
    last_checkpoint_time: str = field(default_factory=lambda: datetime.utcnow().isoformat())
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Convert to JSON-serializable dict."""
        return {
            "sync_type": self.sync_type,
            "source_host": self.source_host,
            "target_host": self.target_host,
            "started_at": self.started_at,
            "completed_items": list(self.completed_items),
            "failed_items": self.failed_items,
            "last_checkpoint_time": self.last_checkpoint_time,
            "metadata": self.metadata,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "SyncCheckpoint":
        """Create from JSON-serializable dict."""
        return cls(
            sync_type=data["sync_type"],
            source_host=data["source_host"],
            target_host=data["target_host"],
            started_at=data["started_at"],
            completed_items=set(data.get("completed_items", [])),
            failed_items=data.get("failed_items", {}),
            last_checkpoint_time=data.get("last_checkpoint_time", data["started_at"]),
            metadata=data.get("metadata", {}),
        )


class CheckpointManager:
    """Manages checkpoint state file for resumable sync operations."""

    def __init__(self, state_dir: str = ".dr_sync_state"):
        """Initialize checkpoint manager.

        Args:
            state_dir: Directory to store checkpoint state files.
        """
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)

    def _get_checkpoint_path(self, sync_type: str, source_host: str, target_host: str) -> Path:
        """Generate checkpoint file path based on sync parameters."""
        # Create unique filename from sync parameters
        safe_source = source_host.replace("https://", "").replace("http://", "").replace("/", "_")
        safe_target = target_host.replace("https://", "").replace("http://", "").replace("/", "_")
        filename = f"{sync_type}_{safe_source}_to_{safe_target}.json"
        return self.state_dir / filename

    def load(self, sync_type: str, source_host: str, target_host: str) -> Optional[SyncCheckpoint]:
        """Load existing checkpoint if available.

        Args:
            sync_type: Type of sync operation.
            source_host: Source workspace host.
            target_host: Target workspace host.

        Returns:
            SyncCheckpoint if exists, None otherwise.
        """
        path = self._get_checkpoint_path(sync_type, source_host, target_host)

        if not path.exists():
            return None

        try:
            with open(path, "r") as f:
                data = json.load(f)
            return SyncCheckpoint.from_dict(data)
        except (json.JSONDecodeError, KeyError) as e:
            raise SyncError(
                resource_type="checkpoint",
                resource_name=str(path),
                message=f"Invalid checkpoint file: {e}"
            ) from e

    def save(self, checkpoint: SyncCheckpoint):
        """Save checkpoint to file.

        Args:
            checkpoint: Checkpoint to save.
        """
        path = self._get_checkpoint_path(
            checkpoint.sync_type,
            checkpoint.source_host,
            checkpoint.target_host,
        )

        checkpoint.last_checkpoint_time = datetime.utcnow().isoformat()

        with open(path, "w") as f:
            json.dump(checkpoint.to_dict(), f, indent=2)

    def delete(self, sync_type: str, source_host: str, target_host: str):
        """Delete checkpoint file.

        Args:
            sync_type: Type of sync operation.
            source_host: Source workspace host.
            target_host: Target workspace host.
        """
        path = self._get_checkpoint_path(sync_type, source_host, target_host)
        if path.exists():
            path.unlink()

    def list_checkpoints(self) -> List[Dict[str, Any]]:
        """List all checkpoint files with metadata.

        Returns:
            List of checkpoint metadata dicts.
        """
        checkpoints = []

        for path in self.state_dir.glob("*.json"):
            try:
                with open(path, "r") as f:
                    data = json.load(f)
                checkpoints.append({
                    "file": str(path),
                    "sync_type": data.get("sync_type"),
                    "source_host": data.get("source_host"),
                    "target_host": data.get("target_host"),
                    "started_at": data.get("started_at"),
                    "last_checkpoint_time": data.get("last_checkpoint_time"),
                    "completed_count": len(data.get("completed_items", [])),
                    "failed_count": len(data.get("failed_items", {})),
                })
            except (json.JSONDecodeError, KeyError):
                # Skip invalid checkpoint files
                continue

        return checkpoints
```

**Files Created**:
- `/Users/vijaysingh/code/databricks-dr-examples/dr_sync/checkpoint.py`

**Files Modified**:
- `/Users/vijaysingh/code/databricks-dr-examples/dr_sync/__init__.py` - Add `CheckpointManager, SyncCheckpoint` export
- `/Users/vijaysingh/code/databricks-dr-examples/.gitignore` - Add `.dr_sync_state/` directory

**Complexity**: Large

---

### 2.3 Create Selective Filtering Module

**Purpose**: Support --include/--exclude glob patterns for filtering resources.

**Content** (`dr_sync/filter.py`):
```python
"""Filtering utilities for selective sync operations."""

import fnmatch
from typing import List, Optional, Set


class ResourceFilter:
    """Filter resources based on include/exclude glob patterns.

    Patterns use Unix shell-style wildcards:
        * matches everything
        ? matches any single character
        [seq] matches any character in seq
        [!seq] matches any character not in seq

    For three-part names (catalog.schema.table):
        - "cat.*.tbl_*" matches tbl_* tables in any schema under cat catalog
        - "*.prod.*" matches prod schemas in any catalog
    """

    def __init__(
        self,
        include_patterns: Optional[List[str]] = None,
        exclude_patterns: Optional[List[str]] = None,
    ):
        """Initialize resource filter.

        Args:
            include_patterns: List of glob patterns to include (None = include all).
            exclude_patterns: List of glob patterns to exclude (None = exclude none).
        """
        self.include_patterns = include_patterns or []
        self.exclude_patterns = exclude_patterns or []

    def matches(self, resource_name: str, parts: int = 3) -> bool:
        """Check if resource name matches filter criteria.

        Args:
            resource_name: Full resource name (e.g., "catalog.schema.table").
            parts: Expected number of dot-separated parts (default: 3).

        Returns:
            True if resource should be included, False otherwise.
        """
        # Check exclude patterns first (take precedence)
        for pattern in self.exclude_patterns:
            if self._pattern_matches(pattern, resource_name, parts):
                return False

        # If no include patterns, include everything not excluded
        if not self.include_patterns:
            return True

        # Check include patterns
        for pattern in self.include_patterns:
            if self._pattern_matches(pattern, resource_name, parts):
                return True

        return False

    def _pattern_matches(self, pattern: str, name: str, expected_parts: int) -> bool:
        """Check if a glob pattern matches a resource name.

        Args:
            pattern: Glob pattern (may contain wildcards).
            name: Resource name to match against.
            expected_parts: Expected number of dot-separated parts.

        Returns:
            True if pattern matches name.
        """
        name_parts = name.split(".")

        # Handle multi-part patterns (e.g., "cat.*.tbl_*")
        if "." in pattern:
            pattern_parts = pattern.split(".")

            # If pattern has different number of parts, it can't match
            if len(pattern_parts) != expected_parts or len(name_parts) != expected_parts:
                return False

            # Match each part individually
            for pattern_part, name_part in zip(pattern_parts, name_parts):
                if not fnmatch.fnmatch(name_part, pattern_part):
                    return False
            return True
        else:
            # Single-part pattern matches against full name
            return fnmatch.fnmatch(name, pattern)

    def filter_names(self, names: List[str], parts: int = 3) -> List[str]:
        """Filter a list of resource names.

        Args:
            names: List of resource names.
            parts: Expected number of dot-separated parts.

        Returns:
            Filtered list of names.
        """
        return [name for name in names if self.matches(name, parts)]

    def filter_dicts(
        self, items: List[dict], name_key: str = "name", parts: int = 3
    ) -> List[dict]:
        """Filter a list of dictionaries by name field.

        Args:
            items: List of dictionaries with name field.
            name_key: Key containing the resource name.
            parts: Expected number of dot-separated parts.

        Returns:
            Filtered list of dictionaries.
        """
        return [
            item for item in items
            if self.matches(item[name_key], parts)
        ]


def parse_filter_args(
    include: Optional[str] = None,
    exclude: Optional[str] = None,
) -> ResourceFilter:
    """Parse comma-separated filter arguments into ResourceFilter.

    Args:
        include: Comma-separated include patterns.
        exclude: Comma-separated exclude patterns.

    Returns:
        ResourceFilter instance.
    """
    include_patterns = include.split(",") if include else None
    exclude_patterns = exclude.split(",") if exclude else None

    return ResourceFilter(include_patterns, exclude_patterns)
```

**Files Created**:
- `/Users/vijaysingh/code/databricks-dr-examples/dr_sync/filter.py`

**Files Modified**:
- `/Users/vijaysingh/code/databricks-dr-examples/dr_sync/__init__.py` - Add `ResourceFilter, parse_filter_args` export

**Complexity**: Medium

---

### 2.4 Create Sync Registry for Extensibility

**Purpose**: Plugin/registry pattern so new sync modules can be dynamically discovered and executed.

**Content** (`dr_sync/registry.py`):
```python
"""Sync module registry for extensible sync operations."""

from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Set

from dr_sync.config import DRSyncConfig


@dataclass
class SyncModule:
    """Metadata for a sync module.

    Attributes:
        name: Module name (used for CLI and logging).
        description: Human-readable description.
        resource_types: List of Unity Catalog resource types synced.
        dependencies: List of sync module names that must run first.
        function: Callable that executes the sync.
        requires_source_client: Whether source WorkspaceClient is required.
        requires_target_client: Whether target WorkspaceClient is required.
        requires_spark: Whether Spark session is required (for notebooks).
    """
    name: str
    description: str
    resource_types: List[str]
    dependencies: List[str]
    function: Callable
    requires_source_client: bool = True
    requires_target_client: bool = True
    requires_spark: bool = False


class SyncRegistry:
    """Registry of sync modules with dependency resolution.

    Modules are registered via decorator and executed in dependency order.
    """

    def __init__(self):
        self._modules: Dict[str, SyncModule] = {}

    def register(self, module: SyncModule):
        """Register a sync module.

        Args:
            module: SyncModule metadata.

        Raises:
            ValueError: If module name already registered.
        """
        if module.name in self._modules:
            raise ValueError(f"Sync module '{module.name}' already registered")
        self._modules[module.name] = module

    def get(self, name: str) -> Optional[SyncModule]:
        """Get registered sync module by name.

        Args:
            name: Module name.

        Returns:
            SyncModule if found, None otherwise.
        """
        return self._modules.get(name)

    def list_all(self) -> List[SyncModule]:
        """List all registered sync modules.

        Returns:
            List of SyncModule objects.
        """
        return list(self._modules.values())

    def get_execution_order(self, modules: Optional[List[str]] = None) -> List[SyncModule]:
        """Get modules in dependency-resolved execution order.

        Args:
            modules: List of module names to execute (None = all registered).

        Returns:
            List of SyncModule objects in execution order.

        Raises:
            ValueError: If circular dependency detected or dependency not found.
        """
        if modules is None:
            modules = list(self._modules.keys())

        # Topological sort (Kahn's algorithm)
        in_degree = {name: 0 for name in modules}
        order = []
        queue = []

        # Build graph and calculate in-degrees
        graph: Dict[str, List[str]] = {name: [] for name in modules}

        for name in modules:
            module = self._modules[name]
            for dep in module.dependencies:
                if dep not in modules:
                    raise ValueError(f"Module '{name}' depends on unregistered module '{dep}'")
                if dep in graph:
                    graph[dep].append(name)
                    in_degree[name] += 1

        # Start with modules that have no dependencies
        for name in modules:
            if in_degree[name] == 0:
                queue.append(name)

        # Process nodes
        while queue:
            name = queue.pop(0)
            order.append(self._modules[name])

            for dependent in graph[name]:
                in_degree[dependent] -= 1
                if in_degree[dependent] == 0:
                    queue.append(dependent)

        # Check for cycles
        if len(order) != len(modules):
            raise ValueError("Circular dependency detected in sync modules")

        return order


# Global registry instance
_registry = SyncRegistry()


def register_sync(
    name: str,
    description: str,
    resource_types: List[str],
    dependencies: Optional[List[str]] = None,
    requires_source_client: bool = True,
    requires_target_client: bool = True,
    requires_spark: bool = False,
):
    """Decorator to register a sync function.

    Usage:
        @register_sync(
            name="catalogs",
            description="Sync Unity Catalog catalogs and schemas",
            resource_types=["catalog", "schema"],
            dependencies=["credentials"],
        )
        def sync_catalogs(config, source_client, target_client, logger):
            ...
    """
    def decorator(func: Callable) -> Callable:
        module = SyncModule(
            name=name,
            description=description,
            resource_types=resource_types,
            dependencies=dependencies or [],
            function=func,
            requires_source_client=requires_source_client,
            requires_target_client=requires_target_client,
            requires_spark=requires_spark,
        )
        _registry.register(module)
        return func

    return decorator


def get_registry() -> SyncRegistry:
    """Get the global sync registry."""
    return _registry
```

**Files Created**:
- `/Users/vijaysingh/code/databricks-dr-examples/dr_sync/registry.py`

**Files Modified**:
- `/Users/vijaysingh/code/databricks-dr-examples/dr_sync/__init__.py` - Add `register_sync, get_registry, SyncRegistry, SyncModule` export

**Complexity**: Medium

---

### 2.5 Create CLI Entry Point

**Purpose**: Unified CLI for running sync modules with options for filtering, checkpointing, and orchestration.

**Content** (`dr_sync/cli.py`):
```python
"""CLI entry point for dr-sync tool."""

import argparse
import sys
from typing import List, Optional

from dr_sync.checkpoint import CheckpointManager
from dr_sync.config import DRSyncConfig
from dr_sync.filter import parse_filter_args
from dr_sync.log import setup_logging
from dr_sync.registry import get_registry
from dr_sync.workspace import create_client


def build_parser() -> argparse.ArgumentParser:
    """Build CLI argument parser."""
    parser = argparse.ArgumentParser(
        description="Databricks Disaster Recovery sync tool",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  dr-sync run --all                         # Run all sync modules in dependency order
  dr-sync run catalogs tables views         # Run specific modules
  dr-sync run --all --include "prod.*.*"    # Only sync prod catalogs
  dr-sync run --all --resume                # Resume from last checkpoint
  dr-sync list                              # List available sync modules
  dr-sync checkpoint list                   # List all checkpoints
  dr-sync checkpoint clear tables           # Clear checkpoint for tables module
        """,
    )

    subparsers = parser.add_subparsers(dest="command", help="Command to run")

    # 'run' command
    run_parser = subparsers.add_parser("run", help="Run sync modules")
    run_parser.add_argument(
        "modules",
        nargs="*",
        help="Sync modules to run (default: --all)",
    )
    run_parser.add_argument(
        "--all",
        action="store_true",
        help="Run all registered sync modules in dependency order",
    )
    run_parser.add_argument(
        "--include",
        help="Comma-separated include patterns (e.g., 'prod.*.*,*.staging.*')",
    )
    run_parser.add_argument(
        "--exclude",
        help="Comma-separated exclude patterns",
    )
    run_parser.add_argument(
        "--resume",
        action="store_true",
        help="Resume from last checkpoint (skip completed items)",
    )
    run_parser.add_argument(
        "--no-checkpoint",
        action="store_true",
        help="Disable checkpointing for this run",
    )
    run_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Log planned operations without executing",
    )
    run_parser.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="Logging level (default: INFO)",
    )

    # 'list' command
    subparsers.add_parser("list", help="List available sync modules")

    # 'checkpoint' command
    checkpoint_parser = subparsers.add_parser("checkpoint", help="Manage checkpoints")
    checkpoint_subparsers = checkpoint_parser.add_subparsers(dest="checkpoint_cmd")

    checkpoint_subparsers.add_parser("list", help="List all checkpoints")

    clear_parser = checkpoint_subparsers.add_parser("clear", help="Clear a checkpoint")
    clear_parser.add_argument("module", help="Sync module name to clear checkpoint for")

    return parser


def cmd_list(args):
    """List available sync modules."""
    registry = get_registry()
    modules = registry.list_all()

    if not modules:
        print("No sync modules registered.")
        return

    print("Available sync modules:")
    print()
    for module in sorted(modules, key=lambda m: m.name):
        deps = f" (depends on: {', '.join(module.dependencies)})" if module.dependencies else ""
        print(f"  {module.name:20} {module.description}{deps}")
        print(f"                       Resources: {', '.join(module.resource_types)}")
        print()


def cmd_checkpoint_list(args):
    """List all checkpoints."""
    manager = CheckpointManager()
    checkpoints = manager.list_checkpoints()

    if not checkpoints:
        print("No checkpoints found.")
        return

    print("Checkpoints:")
    print()
    for cp in checkpoints:
        print(f"  File: {cp['file']}")
        print(f"  Type: {cp['sync_type']}")
        print(f"  Source: {cp['source_host']}")
        print(f"  Target: {cp['target_host']}")
        print(f"  Started: {cp['started_at']}")
        print(f"  Last update: {cp['last_checkpoint_time']}")
        print(f"  Completed: {cp['completed_count']}, Failed: {cp['failed_count']}")
        print()


def cmd_checkpoint_clear(args):
    """Clear a checkpoint."""
    config = DRSyncConfig.from_env() if sys.environ.get("DR_SYNC_SOURCE_HOST") else DRSyncConfig.from_common_module()

    manager = CheckpointManager()
    manager.delete(args.module, config.source_host or "", config.target_host or "")
    print(f"Cleared checkpoint for module: {args.module}")


def cmd_run(args):
    """Run sync modules."""
    # Setup logging
    logger = setup_logging(level=args.log_level)

    # Load config
    config = (
        DRSyncConfig.from_env()
        if sys.environ.get("DR_SYNC_SOURCE_HOST")
        else DRSyncConfig.from_common_module()
    )
    config.validate()

    # Override dry_run if specified
    if args.dry_run:
        config.dry_run = True

    # Create resource filter
    resource_filter = parse_filter_args(args.include, args.exclude)

    # Get sync modules to run
    registry = get_registry()

    if args.all:
        modules_to_run = [m.name for m in registry.list_all()]
    elif args.modules:
        modules_to_run = args.modules
    else:
        print("Error: Specify --all or list modules to run", file=sys.stderr)
        return 1

    # Get execution order (topological sort)
    try:
        execution_order = registry.get_execution_order(modules_to_run)
    except ValueError as e:
        logger.error("Dependency error: %s", e)
        return 1

    # Create clients
    source_client = create_client(
        host=config.source_host,
        token=config.source_token,
    ) if config.source_host else None

    target_client = create_client(
        host=config.target_host,
        token=config.target_token,
    )

    # Run modules in order
    checkpoint_mgr = CheckpointManager() if not args.no_checkpoint else None

    for module in execution_order:
        logger.info("Running sync module: %s", module.name)

        try:
            module.function(
                config=config,
                source_client=source_client,
                target_client=target_client,
                logger=logger,
                resource_filter=resource_filter,
                checkpoint_mgr=checkpoint_mgr,
                resume=args.resume,
            )
            logger.info("Completed sync module: %s", module.name)
        except Exception as e:
            logger.error("Failed sync module %s: %s", module.name, e)
            return 1

    return 0


def main():
    """Main CLI entry point."""
    parser = build_parser()
    args = parser.parse_args()

    if args.command == "list":
        return cmd_list(args)
    elif args.command == "checkpoint":
        if args.checkpoint_cmd == "list":
            return cmd_checkpoint_list(args)
        elif args.checkpoint_cmd == "clear":
            return cmd_checkpoint_clear(args)
        else:
            parser.print_help()
            return 1
    elif args.command == "run":
        return cmd_run(args)
    else:
        parser.print_help()
        return 0


if __name__ == "__main__":
    sys.exit(main())
```

**Files Created**:
- `/Users/vijaysingh/code/databricks-dr-examples/dr_sync/cli.py`

**Complexity**: Large

---

## Phase 3: New Sync Modules (AWS-Focused)

### 3.1 Create sync_jobs.py

**Purpose**: Sync Databricks Jobs and Workflows definitions.

**Key Features**:
- List jobs from source workspace
- Filter by name/include/exclude patterns
- Remap cluster configurations (instance profiles, policies)
- Handle job permissions and ACLs
- Checkpoint/resume support

**File**: `/Users/vijaysingh/code/databricks-dr-examples/sync_jobs.py`

**Complexity**: Large

---

### 3.2 Create sync_cluster_policies.py

**Purpose**: Sync cluster policies.

**Key Features**:
- List policies from source
- Create in target with same policy JSON
- Handle policy families and restrictions

**File**: `/Users/vijaysingh/code/databricks-dr-examples/sync_cluster_policies.py`

**Complexity**: Medium

---

### 3.3 Create sync_instance_pools.py

**Purpose**: Sync instance pools.

**Key Features**:
- List pools from source
- Remap AWS instance types if needed (e.g., us-east-1 → us-west-2 specific types)
- Create in target

**File**: `/Users/vijaysingh/code/databricks-dr-examples/sync_instance_pools.py`

**Complexity**: Medium

---

### 3.4 Create sync_instance_profiles.py

**Purpose**: Sync AWS instance profile registrations.

**Key Features**:
- List instance profiles from source
- Register in target workspace (instance profile must exist in AWS target account)

**File**: `/Users/vijaysingh/code/databricks-dr-examples/sync_instance_profiles.py`

**Complexity**: Small

---

### 3.5 Create sync_secret_scopes.py

**Purpose**: Sync secret scope metadata and ACLs (NOT secret values).

**Key Features**:
- List scopes from source
- Create scopes in target (Databricks-backed or AWS Secrets Manager-backed)
- Sync ACLs for scopes
- Document limitation: secret values themselves are NOT synced

**File**: `/Users/vijaysingh/code/databricks-dr-examples/sync_secret_scopes.py`

**Complexity**: Medium

---

### 3.6 Create sync_notebooks.py

**Purpose**: Export/import notebooks preserving folder structure.

**Key Features**:
- Export notebooks from source (SOURCE/DBC/JUPYTER format)
- Recreate folder structure in target
- Import notebooks
- Handle workspace language bindings

**File**: `/Users/vijaysingh/code/databricks-dr-examples/sync_notebooks.py`

**Complexity**: Large

---

## Phase 4: Documentation and Examples

### 4.1 Update README.md

Add sections for:
- New CLI usage
- Checkpoint/resume feature
- Selective filtering patterns
- New sync modules
- AWS-specific setup

**File**: `/Users/vijaysingh/code/databricks-dr-examples/README.md`

---

### 4.2 Create AWS Usage Guide

Document:
- AWS IAM role setup for instance profiles
- S3 cross-region replication for landing zone
- CloudWatch monitoring integration
- Secrets Manager-backed secret scopes

**File**: `/Users/vijaysingh/code/databricks-dr-examples/docs/aws_usage_guide.md`

---

## Implementation Order

### Phase 1: Foundation (4 files, ~5 tests)
1. pyproject.toml
2. Makefile
3. .github/workflows/ci.yml
4. tests/conftest.py
5. Unit tests for dr_sync/ modules (5 files)

**Estimated Effort**: 2-3 days

### Phase 2: Core Infrastructure (5 files)
1. dr_sync/retry.py
2. dr_sync/checkpoint.py
3. dr_sync/filter.py
4. dr_sync/registry.py
5. dr_sync/cli.py

**Estimated Effort**: 3-4 days

### Phase 3: New Sync Modules (6 files)
1. sync_jobs.py
2. sync_cluster_policies.py
3. sync_instance_pools.py
4. sync_instance_profiles.py
5. sync_secret_scopes.py
6. sync_notebooks.py

**Estimated Effort**: 5-7 days

### Phase 4: Documentation (2 files)
1. Update README.md
2. Create docs/aws_usage_guide.md

**Estimated Effort**: 1 day

**Total Estimated Effort**: 11-15 days

---

## Success Criteria

1. All tests pass (pytest) with >80% code coverage
2. CI/CD pipeline passes on all Python versions (3.9-3.12)
3. CLI can run: `dr-sync run --all`
4. Checkpointing works across runs
5. Filtering with include/exclude patterns works
6. New sync modules execute in dependency order
7. All existing scripts remain backward compatible

---

## Next Steps After Approval

1. Create branch `feature/aws-enhancements` from `feature/performance`
2. Implement Phase 1 (Foundation)
3. Implement Phase 2 (Core Infrastructure)
4. Implement Phase 3 (New Sync Modules)
5. Implement Phase 4 (Documentation)
6. Run full test suite and CI/CD validation
7. Create PR to upstream repo
