"""Not configured; not runnable: no harvester is defined here.

Meant to read Arches' Activity Stream differently from the others: only
Updates, never Creates, and never Deletes."""

from lux_pipeline.process.base.harvester import ASHarvester
