#!/bin/bash
set -euo pipefail

ADMIN_USER="${SUPERSET_ADMIN_USER:-admin}"
ADMIN_PASSWORD="${SUPERSET_ADMIN_PASSWORD:-admin}"
ADMIN_EMAIL="${SUPERSET_ADMIN_EMAIL:-admin@example.com}"
TRINO_URI="${TRINO_SQLALCHEMY_URI:-trino://trino@trino:8085/cassandra/traffic_accidents}"
DASHBOARD_ZIP="${DASHBOARD_ZIP_PATH:-/app/superset_assets/dashboard_export.zip}"

if ! python3 -c "import trino, sqlalchemy_trino" >/dev/null 2>&1; then
  echo "[superset_init] Installing Trino SQLAlchemy dialect..."
  pip install --no-cache-dir "trino<0.320.0" "sqlalchemy-trino<0.5.0" || \
    pip install --user --no-cache-dir "trino<0.320.0" "sqlalchemy-trino<0.5.0"
fi

echo "[superset_init] Upgrading metadata DB and initializing roles..."
superset db upgrade
superset fab create-admin \
  --username "${ADMIN_USER}" \
  --firstname "Lambda" \
  --lastname "Admin" \
  --email "${ADMIN_EMAIL}" \
  --password "${ADMIN_PASSWORD}" || true
superset init

echo "[superset_init] Registering Trino database URI: ${TRINO_URI}"
superset set-database-uri -d "Trino-Cassandra" -u "${TRINO_URI}" || true

if [ -f "${DASHBOARD_ZIP}" ]; then
  echo "[superset_init] Importing v1 dashboard bundle from ${DASHBOARD_ZIP} via REST API..."
  python3 - <<PYEOF || true
import http.cookiejar, json, os, urllib.request, uuid
base = "http://127.0.0.1:8088"
cj = http.cookiejar.CookieJar()
opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
req = urllib.request.Request(
    base + "/api/v1/security/login",
    data=json.dumps({"username": "${ADMIN_USER}", "password": "${ADMIN_PASSWORD}", "provider": "db", "refresh": True}).encode(),
    headers={"Content-Type": "application/json"},
    method="POST",
)
token = json.loads(opener.open(req, timeout=30).read().decode())["access_token"]
csrf = json.loads(opener.open(urllib.request.Request(base + "/api/v1/security/csrf_token/", headers={"Authorization": "Bearer " + token}), timeout=30).read().decode())["result"]
with open("${DASHBOARD_ZIP}", "rb") as f:
    zdata = f.read()
boundary = "----SupersetBoundary" + uuid.uuid4().hex
body = (
    ("--" + boundary + "\r\nContent-Disposition: form-data; name=\"formData\"; filename=\"dashboard_export.zip\"\r\nContent-Type: application/zip\r\n\r\n").encode()
    + zdata
    + ("\r\n--" + boundary + "\r\nContent-Disposition: form-data; name=\"overwrite\"\r\n\r\ntrue\r\n--" + boundary + "--\r\n").encode()
)
req_imp = urllib.request.Request(
    base + "/api/v1/dashboard/import/",
    data=body,
    headers={"Authorization": "Bearer " + token, "X-CSRFToken": csrf, "Content-Type": "multipart/form-data; boundary=" + boundary, "Referer": base + "/"},
    method="POST",
)
resp = opener.open(req_imp, timeout=60)
print("[superset_init] Import status:", resp.status, resp.read().decode())
PYEOF
else
  echo "[superset_init] Note: ${DASHBOARD_ZIP} not found; skipping dashboard import."
fi

echo "[superset_init] Superset initialization complete."
