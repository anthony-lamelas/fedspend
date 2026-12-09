#!/bin/bash
# EC2 user-data for the temporary ingest machine (Amazon Linux 2023).
# The launch command fills in the three variables below, then this script:
#   1. installs tools, 2. fetches the ingest scripts from S3, 3. runs them,
#   4. uploads the log to S3, 5. shuts the machine down (which terminates it).
# A safety timer terminates the machine after MAX_HOURS no matter what.
BUCKET="__BUCKET__"
INGEST_ARGS="__INGEST_ARGS__"        # e.g. --types contracts --years 2024
RUN_REFERENCE="__RUN_REFERENCE__"    # yes | no
MAX_HOURS="__MAX_HOURS__"            # hard cutoff in hours, e.g. 4

set -uo pipefail
RUN_ID="run-$(date -u +%Y%m%dT%H%M%SZ)"
LOG="/var/log/fedspend-ingest.log"
exec > >(tee -a "$LOG") 2>&1

shutdown -h "+$((MAX_HOURS * 60))" "fedspend ingest safety timer"   # hard cutoff

upload_log() { aws s3 cp "$LOG" "s3://$BUCKET/_ingest/logs/$RUN_ID.log" --only-show-errors || true; }
trap 'upload_log; shutdown -h now' EXIT

echo "== $RUN_ID starting on $(hostname); args: $INGEST_ARGS; reference: $RUN_REFERENCE"
dnf install -y -q unzip pigz >/dev/null
mkdir -p /data/ingest /opt/fedspend
aws s3 cp "s3://$BUCKET/scripts/ingest/" /opt/fedspend/ --recursive --only-show-errors

# Upload the log to S3 every 2 minutes so progress is visible from outside.
( while true; do sleep 120; upload_log; done ) &

STATUS=0
if [ "$RUN_REFERENCE" = "yes" ]; then
  # Never pip-install into the system Python: Amazon Linux's AWS CLI runs on it and breaks.
  python3 -m venv /opt/venv || { dnf install -y -q python3-pip >/dev/null && python3 -m venv /opt/venv; }
  /opt/venv/bin/pip install -q --upgrade pip
  /opt/venv/bin/pip install -q pandas==2.2.3 openpyxl==3.1.5 xlrd==2.0.2  # pinned: this runs as root with the bucket role
  /opt/venv/bin/python /opt/fedspend/fetch_reference.py --bucket "$BUCKET" || STATUS=1
fi
aws --version || { echo "AWS CLI is broken; aborting"; exit 1; }
read -r -a INGEST_ARGV <<< "$INGEST_ARGS"   # split into words without glob expansion
python3 /opt/fedspend/ingest.py --bucket "$BUCKET" --workdir /data/ingest "${INGEST_ARGV[@]}" || STATUS=1

echo "== $RUN_ID finished with status $STATUS"
exit $STATUS
