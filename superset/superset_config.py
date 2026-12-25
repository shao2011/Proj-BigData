"""Apache Superset 1.5.3 configuration overrides for the Lambda Analytics dashboard."""

FEATURE_FLAGS = {
    "GENERIC_CHART_AXES": True,
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
}

# Match the container default secret key if not provided via env
import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "lambda-traffic-accidents-secret-key")
