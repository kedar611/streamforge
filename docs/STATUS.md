# StreamForge handoff

## Delivered

- The original Go coordinator, CLI, worker, generated protocol bindings, operators, source, file sink, state backend and tests remain in the project. Setup notes and the previous status checklist are preserved in docs/reports.
- Added cmd/demo with process supervision, deterministic fixtures, a real worker failure mode, job verification and isolated directories. Start.cmd and Recovery.cmd target Windows x64.
- Added a responsive dependency-free web client in dashboard/dist. It uses the existing REST API, reads actual metrics, shows job placement and history, loads YAML/JSON and exposes checkpoint and cancel operations. No separate frontend build is required.
- Added example jobs, a Dockerfile and three-worker Compose deployment, CI workflow, benchmark and API guide.
- Corrected stale attempt, state and checkpoint reads after releasing the coordinator lock. Made barrier flags and staged record counters safe for concurrent metrics collection. Allocate input mailboxes before publishing tasks. Prefer terminal task reports over old heartbeat snapshots. Reset the rate baseline after recovery.
- Reject a single oversized queue entry immediately, enforce single-document submissions, bound HTTP result requests and prevent accidental local reruns over earlier committed results. Automatically advertise the selected worker port for local demo subprocesses.
- Updated the crash test to allow a three-second heartbeat lease and wait for the stopped worker to be marked dead, while retaining checks for restore, retry, and output identity. The seeded join test uses a disorder bound covering its shuffled payment times and asserts 87 matches. Separate late-data tests exercise rejection.

## Evidence

See reports for the actual test summaries, launcher log, verification JSON and benchmark. The Linux exercise uses one host with multiple processes, a shared filesystem and loopback gRPC. The verifier compares canonical committed main outputs against the engine's separate oracle implementation. Generated payments require a watermark bound consistent with input disorder. A smaller bound produced different accepted pairs when streams advanced in a different order.

A desktop and 390-pixel mobile Chromium session exercised the live coordinator. All six job tabs, the results stream selector, an invalid submission and a successful order submission were exercised. Manual checkpoint and cancellation buttons are wired to the API but were not separately browser-tested. The generated order fixture produced 60 aggregated rows. The payment example yielded 1,724 matching pairs. The one-run benchmark includes startup and final checkpoint overhead for 10,000 input events. Treat it as a reproducible smoke measurement, not a capacity estimate.

## Remaining deployment checks

Windows x64 was cross-compiled on Linux. Run both launch scripts locally to confirm Windows behavior. Docker Compose YAML was parsed, but no Docker daemon was available for a container test. The workflow contains a Compose smoke test for a CI runner. GitHub Actions was not run here. No credentials, external infrastructure, or live cloud data are needed for the demo. This release targets local development with trusted inputs. It does not provide high availability, end-user authentication or host-loss protection.
