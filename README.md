# QueueForge

QueueForge is a local prototype for distributed background processing. The goal is to let
clients submit slow tasks and check their results without keeping an HTTP request open.

**QF-001 scope** covers two runnable Spring Boot applications, local infrastructure and
health checks. There is no job API, database schema, message consumer or authentication yet.
Keep this demo on localhost.

## Architecture

```mermaid
flowchart LR
  API[queueforge-api · 8080] -->|depends on| Common[queueforge-common]
  Worker[queueforge-worker · 8081] -->|depends on| Common
  subgraph Docker Compose
    DB[(PostgreSQL · 5432)]
    Broker[RabbitMQ · 5672]
  end
```

The API and worker run independently. The common JAR is reserved for shared contracts.
PostgreSQL and RabbitMQ run separately and are not yet connected to either application.
See [ADR 0001](docs/adr/0001-bootstrap.md) for the Java, Maven and Spring Boot decisions.

## Build and test

Install JDK 21. The first build requires internet access. The wrapper downloads Maven 3.9.14.
Docker is optional for the Java tests.

```powershell
./mvnw.cmd verify
```

On Unix, run `./mvnw verify` (use `sh ./mvnw verify` if the executable bit is missing).
Each application starts on a random port in its test. The tests verify the exact health
response and check that environment and metrics endpoints return HTTP 404.

## Run locally

Run each command in a separate terminal from the repository root after building.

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

## CI and roadmap

GitHub Actions runs the Maven build and checks Compose health on pushes and pull requests.
The next planned milestones are persistent storage, job submission and broker delivery.
See [PROJECT_SPEC.md](PROJECT_SPEC.md) for the full roadmap. No performance or delivery
guarantees have been established. A license has not yet been selected.
