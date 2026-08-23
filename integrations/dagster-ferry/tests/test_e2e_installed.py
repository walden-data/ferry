"""Network-free end-to-end tests run against installed artifacts.

These tests exercise the real native Ferry runtime through Dagster
without relying on fakes, spies, or editable source paths. They run
identically from the checkout's editable environment (dev CI) and from
a release/CI job. That job installs a built wheel or sdist and runs
``pytest`` against the installed package from a neutral working
directory.

Each test imports only public symbols from the installed
``dagster_ferry`` and ``ferry`` packages and builds its fixtures from
tmp dirs. The fixture projects use absolute paths so discovery and
execution do not depend on the current working directory.

Covered behaviors (one test each):

* Discovery: ``Project.list_syncs_metadata`` returns the expected
  syncs. ``ferry_assets`` builds an ``AssetsDefinition`` keyed by sync
  name.
* Subset delivery: materializing a single selected sync writes the
  expected CSV rows through the real DuckDB -> file path.
* Metadata: the ASSET_MATERIALIZATION event carries typed metadata
  from a real ``ferry.SyncResult`` (row count, run id, delivered rows,
  duration, mode) and omits metrics Ferry does not expose
  (changed/skipped/status).
* Native failure: materializing a sync whose SQL references a missing
  table raises ``ferry.SourceError`` (a ``FerryError`` subclass), proving
  real native runtime failures propagate through Dagster's boundary.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import ferry
import pytest
from dagster import (
    AssetKey,
    AssetsDefinition,
    BoolMetadataValue,
    FloatMetadataValue,
    IntMetadataValue,
    MaterializeResult,
    TextMetadataValue,
    materialize,
)

from dagster_ferry import DagsterFerryResource, ferry_assets

# A single shared return annotation avoids repeating the long signature in
# every decorated function. Dagster only inspects the context parameter
# annotation, not the return type.
_SyncFn = Iterator[MaterializeResult[Any]]


# ---------------------------------------------------------------------------
# Discovery
# ---------------------------------------------------------------------------


def test_discovery_returns_real_metadata_and_builds_specs(
    ferry_multi_sync_project: Path,
) -> None:
    """Discovery against a real Ferry project returns the two configured syncs
    and the decorator builds one AssetsDefinition with specs keyed by name.
    """
    project = ferry.Project(str(ferry_multi_sync_project))
    metas = list(project.list_syncs_metadata())
    assert [m.name for m in metas] == ["alpha_sync", "beta_sync"]

    @ferry_assets(project_dir=str(ferry_multi_sync_project))
    def syncs(context, ferry: DagsterFerryResource) -> _SyncFn:
        yield from ferry.run(context)

    assert isinstance(syncs, AssetsDefinition)
    keys = [s.key for s in syncs.specs]
    assert keys == [AssetKey("alpha_sync"), AssetKey("beta_sync")]


# ---------------------------------------------------------------------------
# Subset delivery (real DuckDB -> file)
# ---------------------------------------------------------------------------


def test_subset_delivery_writes_expected_rows(
    ferry_multi_sync_project: Path,
) -> None:
    """Selecting one sync materializes it through the real native path and
    writes the expected CSV rows.
    """
    res = DagsterFerryResource(project_dir=str(ferry_multi_sync_project))

    @ferry_assets(project_dir=str(ferry_multi_sync_project))
    def syncs(context, ferry: DagsterFerryResource) -> _SyncFn:
        yield from ferry.run(context)

    result = materialize(
        [syncs],
        resources={"ferry": res},
        selection=[AssetKey("alpha_sync")],
    )
    assert result.success

    out_dir = ferry_multi_sync_project.parent / "out"
    files = list(out_dir.glob("alpha_sync_*.csv"))
    assert files, f"expected alpha_sync output file in {out_dir}"
    contents = files[0].read_text(encoding="utf-8")
    assert "id,name" in contents
    assert "1,Alice" in contents
    assert "2,Bob" in contents
    assert "3,Carol" in contents


# ---------------------------------------------------------------------------
# Metadata from a real SyncResult
# ---------------------------------------------------------------------------


def test_real_run_metadata_keys_types_and_omissions(
    ferry_multi_sync_project: Path,
) -> None:
    """The ASSET_MATERIALIZATION event carries typed metadata from a real
    ``ferry.SyncResult`` (not a fake) and omits metrics Ferry does not expose.
    """
    res = DagsterFerryResource(project_dir=str(ferry_multi_sync_project))

    @ferry_assets(project_dir=str(ferry_multi_sync_project))
    def syncs(context, ferry: DagsterFerryResource) -> _SyncFn:
        yield from ferry.run(context)

    result = materialize(
        [syncs],
        resources={"ferry": res},
        selection=[AssetKey("alpha_sync")],
    )
    assert result.success

    events = [e for e in result.all_events if e.event_type_value == "ASSET_MATERIALIZATION"]
    assert events
    md = events[0].event_specific_data.materialization.metadata  # type: ignore[union-attr]

    # Row count is an int metadata value equal to the 3 source rows.
    assert "dagster/row_count" in md
    assert isinstance(md["dagster/row_count"], IntMetadataValue)
    assert md["dagster/row_count"].value == 3

    # Run id is text (a foreign Ferry UUID, not a Dagster run id).
    assert isinstance(md["ferry/run_id"], TextMetadataValue)
    assert md["ferry/run_id"].value

    # Delivered rows mirror the row count for a fresh incremental run.
    assert isinstance(md["ferry/rows_delivered"], IntMetadataValue)
    assert md["ferry/rows_delivered"].value == 3

    # Duration and mode are scalar fields exposed directly by SyncResult.
    assert isinstance(md["ferry/duration_seconds"], FloatMetadataValue)
    assert isinstance(md["ferry/mode"], TextMetadataValue)
    assert md["ferry/mode"].value == "incremental"

    # dry_run is a bool and false for a real materialization.
    assert isinstance(md["ferry/dry_run"], BoolMetadataValue)
    assert md["ferry/dry_run"].value is False

    # Metrics Ferry does not expose are omitted entirely (never fabricated).
    assert "ferry/rows_changed" not in md
    assert "ferry/rows_skipped" not in md
    assert "ferry/status" not in md


# ---------------------------------------------------------------------------
# Native failure propagation (real SourceError)
# ---------------------------------------------------------------------------


def test_native_failure_propagates_through_dagster(
    ferry_failing_project: Path,
) -> None:
    """A real native failure (SQL against a missing table) propagates as a
    ``ferry.SourceError`` (a ``FerryError`` subclass) through Dagster's
    materialize boundary. Proves the installed package surfaces native errors
    without swallowing or rewriting them.
    """
    res = DagsterFerryResource(project_dir=str(ferry_failing_project))

    @ferry_assets(project_dir=str(ferry_failing_project))
    def syncs(context, ferry: DagsterFerryResource) -> _SyncFn:
        yield from ferry.run(context)

    with pytest.raises(ferry.FerryError) as exc_info:
        materialize(
            [syncs],
            resources={"ferry": res},
            selection=[AssetKey("broken_sync")],
        )
    # The concrete native error is a SourceError, which is a FerryError.
    assert isinstance(exc_info.value, ferry.SourceError)
