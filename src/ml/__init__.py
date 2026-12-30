"""
MLOps helpers: experiment tracking, model registry, signal evaluation, LLM tracing.

Everything here degrades gracefully: when ``MLFLOW_TRACKING_URI`` is not set the tracking
helpers are no-ops, so notebooks, tests and ad-hoc CLI runs behave exactly as before.
"""
