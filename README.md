# QueueForge

QueueForge is a local prototype for distributed background processing. The goal is to let
clients submit slow tasks and check their results without keeping an HTTP request open.

**QF-004** adds confirmed RabbitMQ publication to the Jobs API and PostgreSQL outbox. The API owns all Flyway migrations.
Keep this demo on localhost.

## Architecture

```mermaid
flowchart LR
  API[queueforge-api · 8080] -->|depends on| Common[queueforge-common]
  Worker[queueforge-worker · 8081] -->|depends on| Common
  API --> DB
  API -->|Outbox relay| Broker
  subgraph Docker Compose
    DB[(PostgreSQL · 5432)]
    Broker[RabbitMQ · 5672]
  end
```

The API and worker run independently. The common JAR is reserved for shared contracts.
The worker has no database or messaging integration yet. The API uses Spring JDBC and validates migrations at startup.
See [ADR 0001](docs/adr/0001-bootstrap.md) for the Java, Maven and Spring Boot decisions.

## Build and test

Install JDK 21. The first build requires internet access. The wrapper downloads Maven 3.9.14.
API tests use Testcontainers with PostgreSQL 17.12 and RabbitMQ 4.4.2. Start Docker first. Alternatively, set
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
API process environment to the same values used by Compose. Compose reads .env automatically,
Java does not. In PowerShell 7, use `$env:POSTGRES_PASSWORD = Read-Host -MaskInput` and `$env:RABBITMQ_DEFAULT_PASS = Read-Host -MaskInput`.
The default database is `jdbc:postgresql://127.0.0.1:5432/queueforge` with user `queueforge`.
Override with `SPRING_DATASOURCE_URL` or `POSTGRES_USER` as needed. On first launch the API
creates tables in this database. Start each JAR in its own terminal from the repository root.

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
Jobs remain QUEUED after publication until worker execution is implemented.
Idempotency is planned for QF-008. Each successful submission creates a distinct job,
including repeated requests. Do not retry blindly.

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

- TEXT_STATS accepts only a nonblank `text` field of up to 65,536 UTF-8 bytes.
  DEMO_DELAY accepts only integer `seconds` from 0 to 10.
- Optional maxAttempts defaults to 3 and accepts integers from 1 to 10 including the first attempt.
- List filters are optional. Page numbering starts at 0. Size defaults to 20 and is limited to 100.
  Sort by `createdAt,desc` (default) or `createdAt,asc`. Job ID breaks timestamp ties.
- Errors use application/problem+json. Invalid requests return 400, missing jobs return 404,
  and request bodies larger than 512 KiB return 413.
- Authentication, execution, job retries and cancellation are not available yet.

## RabbitMQ outbox relay

The API is the only publisher. On its first AMQP connection Spring declares two durable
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
can cause duplicate delivery. The future worker must handle duplicate messages safely.

API health checks PostgreSQL and intentionally excludes RabbitMQ so local job acceptance
can continue during a broker outage. To inspect delivery, submit a job and check the
execute queue in RabbitMQ Management. Use this query to check its publication state:

```sql
SELECT job_id, status, publish_attempts, available_at, published_at, last_error
FROM outbox_events ORDER BY created_at DESC LIMIT 20;
```

Set `QUEUEFORGE_RELAY_ENABLED=false` to pause polling on the next API start.
An outbox retry only repeats message publication. It never counts as a job attempt.
No worker is consuming messages yet. The terminal route is ready for later failure handling.

## CI and roadmap

GitHub Actions runs the Maven build and checks Compose health on pushes and pull requests.
The next planned milestones are worker execution and job retries.
See [PROJECT_SPEC.md](PROJECT_SPEC.md) for the full roadmap. No performance or delivery
guarantees have been established. A license has not yet been selected.
