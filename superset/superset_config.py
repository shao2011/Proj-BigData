"""Apache Superset 1.5.3 configuration overrides for the Lambda Analytics dashboard."""

FEATURE_FLAGS = {
    "GENERIC_CHART_AXES": True,
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
}

# Match the container default secret key if not provided via env
import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "lambda-traffic-accidents-secret-key")

# Workaround for trinodb/trino:351 which does not register SQL function version()
for _mod_name in ("trino.sqlalchemy.dialect", "sqlalchemy_trino.dialect"):
    try:
        _mod = __import__(_mod_name, fromlist=["TrinoDialect"])
        _mod.TrinoDialect._get_server_version_info = lambda self, connection: (351,)
    except Exception:
        pass
