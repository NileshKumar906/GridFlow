# Runbook (target procedures)

## Deployment / rollback

The Helm chart is a starter chart. Validate with `helm lint deploy/helm/gridflow` and test on kind before deployment. Roll back using `helm rollback <release> <revision>` after checking the release history.

## Logs

Worker/API logs are JSON structured where Pino is used. Look for flow IDs and batch summary counts.

## Consumer lag

Check broker/consumer lag, worker health, and database throughput. Scale only after verifying partition count and bounded in-flight work.

## DLQ

Inspect reason codes, correct flow/source data, then replay using a reviewed replay process. The replay CLI is not yet complete; don't replay production-like data with the current scaffold.

## Database outage

Worker retry and restart behavior are incomplete. Ensure no data loss by keeping Kafka retention sufficient and manually verifying offsets and DB before resuming.
