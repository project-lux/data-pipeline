"""The steps of `lux update` that have a class, by name (`UpdateStep`). The
reconcile step is `lux reconcile --work-dir`, and has none."""

from lux_pipeline.process.update.cascade import CascadeStep
from lux_pipeline.process.update.changes import ChangesStep
from lux_pipeline.process.update.export import ExportStep
from lux_pipeline.process.update.identify import IdentifyStep
from lux_pipeline.process.update.merge import MergeStep

STEPS = {cls.name: cls for cls in (ChangesStep, IdentifyStep, MergeStep, CascadeStep, ExportStep)}
