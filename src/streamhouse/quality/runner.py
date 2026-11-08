"""The Great Expectations engine: suites as code, one ephemeral context per run, severities.

``run_suites`` validates each :class:`SuiteSpec` against the frame with its name and reduces GX's
results to :class:`SuiteResult` objects. Severity comes from each expectation's ``severity`` field:
a run is :attr:`~QualityRun.ok` unless an expectation with severity ``critical`` failed; any other
failure stays in the results (as a ``warning_failure``) and in the Data Docs, without failing the
run.

Importing this module imports ``great_expectations``: callers that may never validate (the
command line) import it lazily.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import great_expectations as gx
import pandas as pd  # type: ignore[import-untyped]  # no stubs in the dev group
from great_expectations.checkpoint.actions import UpdateDataDocsAction
from great_expectations.checkpoint.checkpoint import Checkpoint
from great_expectations.core.batch_definition import BatchDefinition
from great_expectations.core.expectation_suite import ExpectationSuite
from great_expectations.core.run_identifier import RunIdentifier
from great_expectations.core.validation_definition import ValidationDefinition
from great_expectations.data_context.types.base import ProgressBarsConfig
from great_expectations.expectations.expectation_configuration import ExpectationConfiguration
from great_expectations.expectations.metadata_types import FailureSeverity

from streamhouse.quality.frames import Layer

if TYPE_CHECKING:
    from great_expectations.core.expectation_validation_result import (
        ExpectationSuiteValidationResult,
        ExpectationValidationResult,
    )
    from great_expectations.data_context.data_context.ephemeral_data_context import (
        EphemeralDataContext,
    )
    from great_expectations.data_context.store.store import DataDocsSiteConfigTypedDict
    from great_expectations.datasource.fluent.pandas_datasource import PandasDatasource
    from great_expectations.expectations.expectation import Expectation

_SITE = "local"
_ASSET_BATCH = "whole_frame"
MISSING_FRAME = "missing_frame"


@dataclass(frozen=True)
class SuiteSpec:
    """A suite as code: it validates the frame named ``name`` with its ``expectations``."""

    name: str
    layer: Layer
    expectations: tuple[Expectation, ...]


@dataclass(frozen=True)
class SuiteResult:
    """A suite's outcome: GX's success and the failures by severity.

    ``success`` is whether every expectation passed (a warning alone makes it ``False``, as it does
    in GX); whether the run may go on is :attr:`QualityRun.ok`'s to say. ``failed`` lists each
    failing expectation, as ``<expectation>[<columns>]``, sorted.
    """

    suite: str
    layer: Layer
    success: bool
    evaluated: int
    critical_failures: int
    warning_failures: int
    failed: tuple[str, ...]


@dataclass(frozen=True)
class QualityRun:
    """The result of validating ``day``: ``ok`` unless a ``critical`` expectation failed."""

    day: date
    results: tuple[SuiteResult, ...]

    @property
    def ok(self) -> bool:
        return all(result.critical_failures == 0 for result in self.results)

    def to_json(self) -> str:
        """The run as JSON with sorted keys: equal runs serialize to the same text."""
        document = {
            "day": self.day.isoformat(),
            "ok": self.ok,
            "results": [asdict(result) for result in self.results],
        }
        return json.dumps(document, indent=2, sort_keys=True)


def run_suites(
    frames: Mapping[str, pd.DataFrame],
    suites: Sequence[SuiteSpec],
    *,
    day: date,
    docs_dir: Path | None = None,
) -> QualityRun:
    """Validate ``suites`` against ``frames``; with ``docs_dir``, build the Data Docs site there.

    A suite whose frame is not in ``frames`` fails critically with ``failed=("missing_frame",)``
    instead of being skipped. Each run builds one ephemeral context: the suites are code
    (:class:`SuiteSpec`), nothing is read from or written to a GX project on disk.
    """
    context: EphemeralDataContext = gx.get_context(mode="ephemeral")
    context.variables.progress_bars = ProgressBarsConfig(globally=False)
    context.variables.analytics_enabled = False  # in code, not only through the image's variable
    if docs_dir is not None:
        docs_dir.mkdir(parents=True, exist_ok=True)
        context.add_data_docs_site(site_name=_SITE, site_config=_site_config(docs_dir))
    source: PandasDatasource = context.data_sources.add_pandas("streamhouse")
    run_id = RunIdentifier(run_name=day.isoformat())
    results: list[SuiteResult] = []
    for spec in suites:
        frame = frames.get(spec.name)
        if frame is None:
            results.append(_missing_frame(spec))
            continue
        batch = source.add_dataframe_asset(name=spec.name).add_batch_definition_whole_dataframe(
            _ASSET_BATCH
        )
        validation = _validate(context, spec, batch, frame, run_id, build_docs=docs_dir is not None)
        results.append(_summarise(spec, validation))
    return QualityRun(day, tuple(results))


def _site_config(docs_dir: Path) -> DataDocsSiteConfigTypedDict:
    return {
        "class_name": "SiteBuilder",
        "store_backend": {
            "class_name": "TupleFilesystemStoreBackend",
            "base_directory": str(docs_dir),
        },
        "site_index_builder": {"class_name": "DefaultSiteIndexBuilder"},
    }


def _validate(
    context: EphemeralDataContext,
    spec: SuiteSpec,
    batch: BatchDefinition[Any],
    frame: pd.DataFrame,
    run_id: RunIdentifier,
    *,
    build_docs: bool,
) -> ExpectationSuiteValidationResult:
    """Run one suite through a ``ValidationDefinition`` and a ``Checkpoint``; return its result.

    The expectations are copied: GX binds them to the context's suite, and a spec is shared by
    every run of the process.
    """
    suite = context.suites.add(
        ExpectationSuite(
            name=spec.name,
            expectations=[copy.deepcopy(expectation) for expectation in spec.expectations],
        )
    )
    definition = context.validation_definitions.add(
        ValidationDefinition(name=spec.name, data=batch, suite=suite)
    )
    checkpoint = context.checkpoints.add(
        Checkpoint(
            name=spec.name,
            validation_definitions=[definition],
            actions=[UpdateDataDocsAction(name="update_data_docs")] if build_docs else [],
        )
    )
    outcome = checkpoint.run(batch_parameters={"dataframe": frame}, run_id=run_id)
    return next(iter(outcome.run_results.values()))


def _summarise(spec: SuiteSpec, validation: ExpectationSuiteValidationResult) -> SuiteResult:
    failures = [result for result in validation.results if not result.success]
    critical = sum(1 for result in failures if _severity(result) is FailureSeverity.CRITICAL)
    return SuiteResult(
        suite=spec.name,
        layer=spec.layer,
        success=bool(validation.success),
        evaluated=len(validation.results),
        critical_failures=critical,
        warning_failures=len(failures) - critical,
        failed=tuple(sorted(expectation_label(_configuration(result)) for result in failures)),
    )


def _configuration(result: ExpectationValidationResult) -> ExpectationConfiguration:
    # Optional only in GX's types: a validation result always carries its expectation.
    return cast("ExpectationConfiguration", result.expectation_config)


def _severity(result: ExpectationValidationResult) -> FailureSeverity:
    return _configuration(result).severity


def expectation_label(expectation: Expectation | ExpectationConfiguration) -> str:
    """``expectation_type[column]`` or ``expectation_type[a,b]``; no bracket for table checks.

    The label :attr:`SuiteResult.failed` uses for a failing expectation, of an expectation as
    declared in a suite or of its configuration.
    """
    configuration = (
        expectation
        if isinstance(expectation, ExpectationConfiguration)
        else expectation.configuration
    )
    kwargs = configuration.kwargs
    columns = [kwargs[key] for key in ("column", "column_A", "column_B") if key in kwargs]
    columns.extend(kwargs.get("column_list", ()))
    suffix = f"[{','.join(str(column) for column in columns)}]" if columns else ""
    return f"{configuration.type}{suffix}"


def _missing_frame(spec: SuiteSpec) -> SuiteResult:
    return SuiteResult(
        suite=spec.name,
        layer=spec.layer,
        success=False,
        evaluated=0,
        critical_failures=1,
        warning_failures=0,
        failed=(MISSING_FRAME,),
    )
