#!/usr/bin/env bash
# ferry_lakehouse — run-once setup. Creates catalog + schemas, deploys, runs pipeline.
#   ./scripts/setup.sh [dev|prod]
set -e

TARGET="${1:-dev}"
[ "$TARGET" = "dev" ] || [ "$TARGET" = "prod" ] || { echo "target must be dev|prod"; exit 1; }

CATALOG="ferrylakehouse"

# dev schemas are username-prefixed; prod are clean. Must match databricks.yml.
if [ "$TARGET" = "dev" ]; then
  USER=$(databricks current-user me --output json | python3 -c "import sys,json;print(json.load(sys.stdin)['userName'].split('@')[0].replace('.','_'))")
  PREFIX="${USER}_"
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

# 4. deploy the bundle (jobs/pipelines) into the now-existing catalog
#databricks bundle deploy -t "${TARGET}"

# 5. run the pipeline (fills the tables)
#databricks bundle run <PIPELINE_NAME> -t "${TARGET}"

echo "=== done ==="