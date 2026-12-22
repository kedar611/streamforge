# Coordinator HTTP interface

Use the coordinator origin on port 8080. JSON errors have an error field. Submit one YAML or JSON document at a time. The coordinator validates partition paths and job IDs. Each worker must see identical input and snapshot paths.

| Method | Path | Response |
|---|---|---|
| GET | /api/v1/health | status, service, version |
| GET | /api/v1/overview | jobs_total, workers_active, workers_total, committed_records, jobs_by_state, recoveries_recorded (retry count) |
| GET | /api/v1/workers | workers with id, address, status, heartbeat_age_ms, slots, slots_used and tasks |
| GET | /api/v1/jobs | jobs with id, state, attempt, tasks_done, tasks_total, last_committed_checkpoint and committed_records |
| POST | /api/v1/jobs | Raw YAML/JSON up to 1 MiB. Returns 201 and job detail or 400 |
| GET | /api/v1/jobs/{id} | Summary plus spec_yaml, tasks and event_time |
| GET | /api/v1/jobs/{id}/graph | nodes, edges, tasks, attempt and graph_hash |
| GET | /api/v1/jobs/{id}/metrics?limit=120 | samples, tasks and event_time. Rate is operator events per second |
| GET | /api/v1/jobs/{id}/checkpoints | checkpoints with checkpoint_id, status, trigger, attempt, duration_ms and records_committed |
| GET | /api/v1/jobs/{id}/recoveries | recoveries with failed_attempt, new_attempt, restore_checkpoint, reason and duration_ms |
| GET | /api/v1/jobs/{id}/results?kind=main&limit=50 | records, total, checkpoints and manifests. Select main, late or reject. Use 1 to 2000 records |
| POST | /api/v1/jobs/{id}/checkpoint | Empty body. 202 indicates trigger accepted. Check history for commit |
| POST | /api/v1/jobs/{id}/cancel | Empty body. 200 with cancelled flag. Already terminal jobs return 409 |
| GET | /metrics | Prometheus text exposition |

Example from PowerShell while the demo is running

    Invoke-RestMethod http://127.0.0.1:8080/api/v1/jobs/recovery
    Invoke-RestMethod http://127.0.0.1:8080/api/v1/jobs/recovery/recoveries

The dashboard polls every two seconds while visible. A successful HTTP request to submit a job only confirms registration. Inspect state and final_committed before reading final output. Use the verifier for a complete comparison.
