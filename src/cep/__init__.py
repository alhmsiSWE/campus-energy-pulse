"""Campus Energy Pulse — a small, re-runnable energy data pipeline.

Modules
-------
config         Constants, time helpers and dataset descriptions.
rules          Validation, duplicate/conflict/revision rules (single source of truth).
generator      Reproducible simulated data (fixed seed) for the demo and the test set.
reference      Pure-Python implementation used for unit tests and to cross-check Spark.
spark_pipeline PySpark + Delta Lake implementation (Bronze, Silver, Gold, features).
acceptance     The six acceptance tests from the guide, run on the Spark pipeline.
evidence       Trace, chart and evidence-file helpers.
"""

__version__ = "1.0.0"
