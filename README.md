# QueueForge

QueueForge is a local prototype for distributed background processing. The goal is to let
clients submit slow tasks and check their results without keeping an HTTP request open.

**QF-009** adds CSV summaries to the idempotent Jobs API. The API owns all Flyway migrations.
Keep this demo on localhost.

## Architecture

```mermaid
flowchart LR
  API[queueforge-api · 8080] -->|depends on| Common[queueforge-common]
  Worker[queueforge-worker · 8081] -->|depends on| Common
  API --> DB
  Broker --> Worker
  Worker --> DB
  API -->|Outbox relay| Broker
  subgraph Docker Compose
    DB[(PostgreSQL · 5432)]
    Broker[RabbitMQ · 5672]
  end
```

The API and worker run independently. The common JAR contains the versioned job event and CSV input contract.
Both processes use Spring JDBC. Only the API runs Flyway migrations.
See [ADR 0001](docs/adr/0001-bootstrap.md) for the Java, Maven and Spring Boot decisions.

## Build and test

Install JDK 21. The first build requires internet access. The wrapper downloads Maven 3.9.14.
API and worker tests use Testcontainers with PostgreSQL 17.12 and RabbitMQ 4.4.2. Start Docker first. Alternatively, set
`QF_TEST_URL` (a PostgreSQL JDBC URL), `QF_TEST_USER` and `QF_TEST_PASSWORD` for a disposable
test database with schema creation rights. Each test database fixture uses a unique schema.
Broker tests optionally use local RabbitMQ on 127.0.0.1:5672 with username `queueforge`
when `QF_TEST_RABBIT_PASSWORD` is set. They create and remove uniquely named test resources.
External test schemas are retained for inspection. Never point tests at production.

```powershell
./mvnw.cmd verify
```

On Unix, run `./mvnw verify` (use `sh ./mvnw verify` if the executable bit is missing).
Each application starts on a random port in its test. The tests verify the exact health
response and check that environment and metrics endpoints return HTTP 404.

## Run locally

Start [local infrastructure](#local-infrastructure) first. Set `POSTGRES_PASSWORD` and `RABBITMQ_DEFAULT_PASS` in the
API and worker process environments to the same values used by Compose. Compose reads .env automatically,
Java does not. In PowerShell 7, use `$env:POSTGRES_PASSWORD = Read-Host -MaskInput` and `$env:RABBITMQ_DEFAULT_PASS = Read-Host -MaskInput`.
The default database is `jdbc:postgresql://127.0.0.1:5432/queueforge` with user `queueforge`.
Override with `SPRING_DATASOURCE_URL` or `POSTGRES_USER` as needed. On first launch the API
creates tables in this database. Start the API, wait for its health endpoint to return UP, then start the worker in a second terminal. Set the environment variables in both terminals.

```sh
java -jar queueforge-api/target/queueforge-api-0.1.0-SNAPSHOT.jar
java -jar queueforge-worker/target/queueforge-worker-0.1.0-SNAPSHOT.jar
```

Check both processes from a third terminal. Each request should return HTTP 200
with `{"status":"UP"}`. Stop each process with Ctrl+C.

```powershell
Invoke-RestMethod http://127.0.0.1:8080/actuator/health
Invoke-RestMethod http://127.0.0.1:8081/actuator/health
```

## Local infrastructure

Start Docker Desktop with Linux containers or use Docker Engine with Compose v2 or later.
On first setup, run `Copy-Item .env.example .env` in PowerShell or `cp .env.example .env`
on Unix. Fill both empty fields with distinct, randomly generated local passwords.
Keep the file private and out of version control. If using a synced directory, prefer
setting POSTGRES_PASSWORD and RABBITMQ_DEFAULT_PASS in the shell instead.

```sh
docker compose config --quiet
docker compose up -d --wait --wait-timeout 150
docker compose ps
```

Both services should report healthy. The PostgreSQL database and both usernames are
`queueforge`. Open [RabbitMQ Management](http://127.0.0.1:15672) with the RabbitMQ credentials.
Use `docker compose down` to stop the services. Named volumes preserve data.
Changing the environment does not rotate credentials in initialized volumes.

## Jobs API

The API accepts jobs at `http://127.0.0.1:8080/api/v1/jobs`. It commits a job and a pending
execution event in one PostgreSQL transaction. A 202 response confirms storage only.
Jobs remain QUEUED until a worker claims them.
Without an Idempotency-Key, every accepted POST creates a distinct job.

```powershell
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
$body = '{"type":"TEXT_STATS","payload":{"text":"Hello QueueForge"},"maxAttempts":3}'
$job = Invoke-RestMethod -Method Post -Uri $jobs -ContentType 'application/json' -Body $body
Invoke-RestMethod "$jobs/$($job.id)"
Invoke-RestMethod "$jobs/$($job.id)/attempts"
Invoke-RestMethod "${jobs}?status=QUEUED&type=TEXT_STATS&page=0&size=20&sort=createdAt,desc"
```

| Method | Path | Response |
| --- | --- | --- |
| POST | /api/v1/jobs | 202, Location and job summary including id |
| GET | /api/v1/jobs/{id} | Status, result, timestamps, attempt counters and error information |
| GET | /api/v1/jobs | Page with items, page, size and hasNext |
| GET | /api/v1/jobs/{id}/attempts | Array ordered by attempt number, initially empty |
| POST | /api/v1/jobs/{id}/retry | Create a child of a FAILED job, returning 202 and Location |

- TEXT_STATS accepts only a nonblank `text` field of up to 65,536 UTF-8 bytes.
  DEMO_DELAY accepts only integer `seconds` from 0 to 10.
  CSV_SUMMARY accepts exactly two strings, `csv` and `column` (see below).
- Optional maxAttempts defaults to 3 and accepts integers from 1 to 10 including the first attempt.
- List filters are optional. Page numbering starts at 0. Size defaults to 20 and is limited to 100.
  Sort by `createdAt,desc` (default) or `createdAt,asc`. Job ID breaks timestamp ties.
- Errors use application/problem+json. Invalid requests return 400, missing jobs return 404,
  and request bodies larger than 512 KiB return 413.
- Authentication and cancellation are not available yet.

## CSV summaries

Submit inline CSV text and the exact, case-sensitive name of a numeric column.
The API and worker both validate with Apache Commons CSV 1.14.1. Neither reads files
nor fetches URLs. The API rejects invalid input with HTTP 400 before persisting a job.
The worker treats invalid stored data as a permanent failure.

- The CSV limit is 256 KiB of decoded UTF-8 text, including any initial BOM.
  The existing 512 KiB limit also applies to the entire JSON request.
- Use a comma delimiter, unique nonblank headers and at least one data record.
  All records must have the same width. Quoted commas, escaped double quotes and
  embedded newlines are supported. The header does not count toward `rowCount`.
- Each selected value must be a signed or unsigned decimal with a period as the
  optional decimal separator. Surrounding whitespace is ignored. The limit is 64
  characters per number. Blank cells, exponent notation and nonfinite numbers are invalid.
- The worker uses BigDecimal for exact addition and rounds the average to six
  decimal places with HALF_UP. JSON numbers may omit trailing zeros.

Run this PowerShell example from the repository root with the API and worker running.
The [sample request](examples/csv-summary.json) includes a quoted name and a refund.

```powershell
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
$job = Invoke-RestMethod -Uri $jobs -Method Post -ContentType 'application/json' -InFile './examples/csv-summary.json'
Invoke-RestMethod "$jobs/$($job.id)" | Select-Object status, result
```

Poll the last command until SUCCEEDED. The expected result is
`{"rowCount":3,"sum":18.75,"average":6.25}`.

## Idempotent submission

Send one optional `Idempotency-Key` header on `POST /api/v1/jobs`. Use a fresh random key
for each logical submission and reuse it after a timeout. Keys are case-sensitive and
accept 1–128 visible ASCII characters except commas. Invalid or repeated headers return
400. Keys share a single namespace in this local demo until authentication is added.
They remain reserved while their job exists. Do not put credentials or personal data in a key.

| Request | Outcome |
| --- | --- |
| New key | 202 with a new job and Location |
| Same key and equivalent inputs | 202 with the same ID, Location and current job summary |
| Same key and different valid inputs | 409 with a problem detail and no new job |

The API hashes compact UTF-8 JSON with sorted object keys using SHA-256. Inputs are the
validated type, payload and effective maxAttempts (default 3). JSON formatting and object
field order do not matter. Whitespace inside text values does. A replay never schedules
another execution. Manual retry via `POST /api/v1/jobs/{id}/retry` remains a separate operation.

PostgreSQL arbitrates concurrent inserts using the existing unique key constraint.
Only the winning insert creates an execution event in the same transaction. A competing
request reads the committed job in a separate READ COMMITTED statement and checks the
request hash. A rollback releases the key. This protects submission across API restarts.
RabbitMQ can still redeliver events. The worker checks job state and execution tokens.

```powershell
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
$headers = @{ 'Idempotency-Key' = [guid]::NewGuid().ToString() }
$params = @{ Uri = $jobs; Method = 'Post'; ContentType = 'application/json'; Headers = $headers }
$first = Invoke-RestMethod @params -Body '{"type":"TEXT_STATS","payload":{"text":"Hello"}}'
$replay = Invoke-RestMethod @params -Body '{"payload":{"text":"Hello"},"maxAttempts":3,"type":"TEXT_STATS"}'
$first.id -eq $replay.id  # True
# This last call intentionally returns HTTP 409.
Invoke-RestMethod @params -Body '{"type":"TEXT_STATS","payload":{"text":"Changed"}}'
```

## RabbitMQ outbox relay

The API publishes outbox events. On its first AMQP connection Spring declares two durable
direct exchanges, durable queues and their bindings. Configure names under `queueforge.rabbit`.

| Event | Exchange | Routing key | Queue |
| --- | --- | --- | --- |
| JOB_EXECUTE | queueforge.jobs.exchange | jobs.execute | queueforge.jobs.execute |
| JOB_FAILED | queueforge.jobs.dead.exchange | jobs.dead | queueforge.jobs.dead |

Every 500 ms the relay handles up to ten events, claiming one at a time with a single
PostgreSQL UPDATE using FOR UPDATE SKIP LOCKED. The statement commits before network I/O.
Each claim has a fresh token and a 30-second lease. Expired leases can be reclaimed.
Only the unexpired token holder can acknowledge or reschedule a claim.

Messages are persistent JSON containing eventId, jobId and schemaVersion. The message ID is
the stable event ID. The publisher waits up to five seconds for a correlated confirm.
Only an ACK with no mandatory return marks the event PUBLISHED. Other outcomes defer it
by 1, 2, 4, 8, 16, 32, then 60 seconds per attempt. Failure logs escalate to ERROR from
attempt five. There is no external alert receiver yet. A crash after a confirmed publish
can cause duplicate delivery. The worker uses a conditional claim and execution token to protect the stored result.

API health checks PostgreSQL and intentionally excludes RabbitMQ so local job acceptance
can continue during a broker outage. To inspect delivery, submit a job and check the
execute queue in RabbitMQ Management with the worker stopped. Use this query to check its publication state:

```sql
SELECT job_id, status, publish_attempts, available_at, published_at, last_error
FROM outbox_events ORDER BY created_at DESC LIMIT 20;
```

Set `QUEUEFORGE_RELAY_ENABLED=false` to pause polling on the next API start.
An outbox retry only repeats message publication. It never counts as a job attempt.
A running worker consumes execution messages. The terminal queue retains failure notifications.

## Worker execution

Start the API first. The worker checks the Flyway version and required tables before
consuming messages. Use the same database, RabbitMQ instance and execution queue for
both processes. A worker can immediately consume previously queued jobs in that environment.
Use a separate database and queue for isolated experiments.

The shared JobEvent contract carries eventId, jobId and schemaVersion (1). For each valid
execution event the worker checks the outbox association and atomically changes an eligible
QUEUED row to RUNNING. The claim increments attempt_count and inserts a running attempt in
one transaction. The handler executes outside that transaction. A second transaction checks
the unexpired execution token, writes the result and completes the attempt before manual ACK.
Duplicate deliveries cannot claim a running or terminal job.

| Job type | Input | Result |
| --- | --- | --- |
| TEXT_STATS | {"text":"Hello QueueForge"} | {"length":16,"words":2,"lines":1} |
| DEMO_DELAY | {"seconds":2} | {"seconds":2} after a two-second wait |
| CSV_SUMMARY | [Sample](examples/csv-summary.json) | {"rowCount":3,"sum":18.75,"average":6.25} |

Length counts Unicode code points. Words are runs of non-whitespace characters. Lines follow
Java String.lines() semantics (a trailing line separator does not add an extra empty line).
Poll GET /api/v1/jobs/{id} for SUCCEEDED and its result. Short jobs may finish between polls.
Use GET /api/v1/jobs/{id}/attempts to check the worker ID and attempt status.

Two listeners each prefetch one message by default. Each waits for its interruptible handler
for up to 15 seconds. The database lease lasts 30 seconds. Set WORKER_ID to override the
generated ID. Give additional local processes distinct SERVER_PORT values.
Invalid envelopes and unknown event IDs produce a confirmed diagnostic notice on
`queueforge.jobs.quarantine` without storing the untrusted message body.
Transient completion write conflicts get two short retries without executing the handler again.

## Retries and terminal failures

A transient handler failure closes the attempt as FAILED. Timeouts close it as TIMED_OUT. If the job still has
attempts available, the worker sets RETRY_SCHEDULED and nextRunAt in the same transaction.
The worker multiplies the delay by three after each failure. The defaults are 5, 15, 45,
then 60 seconds. Configure `queueforge.retry.initial-seconds` and `queueforge.retry.max-seconds`
on the worker (1 through 3600, initial no greater than maximum). The default budget of
three attempts allows two retries.

The API polls every second (`queueforge.retry.poll-delay`). Each scheduler locks up to 50
due jobs with FOR UPDATE SKIP LOCKED, marks them QUEUED and inserts new JOB_EXECUTE events
in one transaction. Multiple API instances can share this work. Broker redelivery and
outbox publication do not advance the retry schedule.

Invalid input, unsupported jobs, unclassified handler errors and exhausted attempts end in
FAILED with a JOB_FAILED event in the same transaction. The relay publishes that notification
to `queueforge.jobs.dead`. Query `GET /api/v1/jobs?status=FAILED` without consuming the queue.
A manual retry copies the payload, type and attempt budget into a new job. Its details expose
parentJobId. Each accepted request creates a separate child. A missing parent returns 404
and any state other than FAILED returns 409.

### Local failure demo

Activate the dev or test profile on **both** processes before startup, for example with
`$env:SPRING_PROFILES_ACTIVE = "dev"` in each PowerShell terminal. DEMO_FAIL accepts one
field, either an integer `failures` from 1 to 10 or `permanent` set to true.

```powershell
$jobs = "http://127.0.0.1:8080/api/v1/jobs"
$body = '{"type":"DEMO_FAIL","payload":{"failures":1},"maxAttempts":3}'
$job = Invoke-RestMethod $jobs -Method Post -ContentType application/json -Body $body
# Poll until SUCCEEDED, then inspect the failed first attempt and successful second attempt.
Invoke-RestMethod "$jobs/$($job.id)/attempts"
$body = '{"type":"DEMO_FAIL","payload":{"permanent":true}}'
$failed = Invoke-RestMethod $jobs -Method Post -ContentType application/json -Body $body
# Wait for FAILED before resubmitting. This deterministic child will also fail.
Invoke-RestMethod "$jobs/$($failed.id)/retry" -Method Post
```

## Worker recovery and scaling

Each worker polls PostgreSQL for expired RUNNING jobs every second, processing up to
25 per poll. Each recovery transaction locks one row with FOR UPDATE SKIP LOCKED.
The worker closes the matching attempt as TIMED_OUT with LEASE_EXPIRED and clears
the execution token. Remaining attempts go through RETRY_SCHEDULED and the existing
API retry scheduler. Exhausted jobs become FAILED with a JOB_FAILED outbox event in
the same transaction. Recovery resumes when a worker starts if all workers were down.

A handler timeout requests interruption and records HANDLER_TIMEOUT. A normal completion
requires the current token and an unexpired lease according to the database clock.
A late completion cannot overwrite a newer attempt. The lease does not renew. A long
pause can cause a handler to run again, so external effects still need idempotency.

| Worker setting | Default | Constraint |
| --- | --- | --- |
| queueforge.worker.timeout-seconds | 15 | Positive, shorter than the lease |
| queueforge.worker.lease-seconds | 30 | At most 3600 seconds |
| queueforge.worker.recovery-delay | 1s | Positive Spring fixed delay |
| spring.rabbitmq.listener.simple.concurrency | 2 | 1 to 32 |
| spring.rabbitmq.listener.simple.max-concurrency | Same as concurrency | From concurrency to 32 |
| spring.rabbitmq.listener.simple.prefetch | 1 | 1 to 32 per listener |

Keep the lease long enough for the handler and database writes. The handler pool and
its bounded waiting queue each have capacity equal to the maximum listener count.
A saturated executor reports a transient failure instead of spawning additional threads.

### Local recovery check

Use an isolated test database and RabbitMQ topology. Start the API first, then launch
one worker in a separate terminal with the same database and broker settings.

```powershell
java -jar queueforge-worker/target/queueforge-worker-0.1.0-SNAPSHOT.jar --server.port=8081 --queueforge.worker.id=worker-a
```

Submit the following job in another terminal. When it reaches RUNNING, terminate only
the test worker process before its delay ends. Restart the worker and check the attempt
history after the lease, backoff and second execution have elapsed.

```powershell
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
$job = Invoke-RestMethod $jobs -Method Post -ContentType application/json -Body '{"type":"DEMO_DELAY","payload":{"seconds":10},"maxAttempts":2}'
Invoke-RestMethod "$jobs/$($job.id)"
Invoke-RestMethod "$jobs/$($job.id)/attempts"
```

Expect TIMED_OUT followed by SUCCEEDED. With maxAttempts set to 1, expect a single
TIMED_OUT attempt and a FAILED job. For a distribution check, run a second copy with
`--server.port=8082 --queueforge.worker.id=worker-b` and submit a burst of delay jobs.
Inspect workerId in the attempt histories. Exact load distribution is not guaranteed.

## CI and roadmap

GitHub Actions runs the Maven build and checks Compose health on pushes and pull requests.
The next planned milestone is authentication and authorization.
See [PROJECT_SPEC.md](PROJECT_SPEC.md) for the full roadmap. No performance or delivery
guarantees have been established. A license has not yet been selected.
