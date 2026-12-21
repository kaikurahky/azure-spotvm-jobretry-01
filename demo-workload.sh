#!/usr/bin/env bash
set -euo pipefail

printf 'JobID=%s Node=%s\n' "$SLURM_JOB_ID" "$(hostname)"
nvidia-smi --query-gpu=name,memory.total --format=csv
printf 'Ready for the eviction test\n'
sleep 600
printf 'Workload completed\n'
