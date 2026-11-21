#!/usr/bin/env bash
# ferry_lakehouse — run-once setup. Creates catalog + schemas, deploys, runs pipeline.
#   ./scripts/setup.sh [dev|prod]
set -euo pipefail

TARGET="${1:-dev}"
[ "$TARGET" = "dev" ] || [ "$TARGET" = "prod" ] || { echo "target must be dev|prod"; exit 1; }

CATALOG="ferrylakehouse"

# dev schemas are username-prefixed; prod are clean. Must match databricks.yml.
if [ "$TARGET" = "dev" ]; then
  # Same normalisation as the bundle's ${workspace.current_user.short_name}:
  # local part of the e-mail, every non-alphanumeric character -> "_".
  DB_SHORT_NAME=$(databricks current-user me --output json \
    | python3 -c "import sys,json,re;print(re.sub(r'[^A-Za-z0-9]', '_', json.load(sys.stdin)['userName'].split('@')[0]).lower())")
  PREFIX="${DB_SHORT_NAME}_"
else
  PREFIX=""
fi

echo "=== ferry_lakehouse setup (${TARGET}) ==="

# 1. deps
uv sync --dev

# 2. catalog (the piece a bundle can't create) — idempotent
databricks catalogs create "${CATALOG}" 2>/dev/null && echo "  ✓ catalog created" || echo "  ✓ catalog exists"

# 3. schemas — idempotent
for layer in bronze silver gold; do
  databricks schemas create "${PREFIX}${layer}" "${CATALOG}" 2>/dev/null \
    && echo "  ✓ ${PREFIX}${layer} created" || echo "  ✓ ${PREFIX}${layer} exists"
done

# Next steps are deliberately not run here — they create/refresh tables:
echo "next:"
echo "  databricks bundle deploy -t ${TARGET}"
echo "  databricks bundle run bronze_ais_backfill -t ${TARGET} --params start_date=2021-01-01,end_date=2021-01-07"
echo "  databricks bundle run ferry_lakehouse_etl -t ${TARGET}"

echo "=== done ==="