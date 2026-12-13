# Keycloak Event Listener

A Keycloak SPI (`ext-event-kafka`) that forwards user and admin events to
Kafka as JSON. It is a one-way, event-driven push: other services react to
logins, registrations, and admin changes without polling Keycloak or sharing
its database.

## Features

- **Filtering**: choose realms (`KAFKA_ALLOWED_REALMS`) and event types or
  admin operations (`events-config.json`) with no code change.
- **Two topics**: user events keyed by user id (fallback: realm id), admin
  events keyed by realm id.
- **Fail-fast producer**: one shared Kafka producer; a send failure is logged
  and never thrown into Keycloak. SASL/PLAIN authentication is supported.

## Architecture

<img src="docs/diagrams/architecture.svg" alt="Architecture" width="1000">

The diagram source is `docs/diagrams/architecture.d2`; re-render it with
`cd docs/diagrams && d2 architecture.d2 architecture.svg`.

Keycloak loads the SPI at startup. It reads the filter from
`events-config.json` and its settings from `KAFKA_*` environment variables,
then publishes matching events to Kafka for downstream services to consume.

| Topic | Default | Key |
| --- | --- | --- |
| User events | `keycloak-user-events` | user id, falling back to realm id |
| Admin events | `keycloak-admin-events` | realm id |

## How it works

`send()` runs on Keycloak's own request thread. When the producer buffer is
ready it returns immediately; otherwise it blocks for at most
`KAFKA_MAX_BLOCK_MS` (default 2s instead of the library's 60s), then logs a
timeout and moves on. Retries come from the Kafka producer only: there is no
backfill and no retry queue.

## Configuration

### Event filter

`events-config.json` is loaded from the classpath (`KAFKA_CONFIG_FILE`).
Values must match Keycloak's `EventType`, `ResourceType`, and
`OperationType`. If the file is missing or invalid, the listener falls back
to `LOGIN`, `REGISTER`, and `LOGOUT` plus admin `USER` create, update, and
delete.

```json
{
  "userEvents": ["LOGIN", "LOGOUT", "REGISTER", "UPDATE_PROFILE", "UPDATE_EMAIL", "VERIFY_EMAIL", "RESET_PASSWORD"],
  "adminEvents": {
    "USER": ["CREATE", "UPDATE", "DELETE"],
    "REALM": ["UPDATE"],
    "CLIENT": ["CREATE", "UPDATE", "DELETE"]
  }
}
```

### Environment variables

| Area | Variables (defaults) |
| --- | --- |
| Connection | `KAFKA_BOOTSTRAP_SERVERS` (`localhost:9092`), `KAFKA_CLIENT_ID` (`keycloak`) |
| Delivery | `KAFKA_ACKS` (`all`), `KAFKA_RETRIES` (`3`), `KAFKA_COMPRESSION` (`gzip`), `KAFKA_DELIVERY_TIMEOUT_MS` (`120000`) |
| Blocking | `KAFKA_MAX_BLOCK_MS` (`2000`), `KAFKA_BUFFER_MEMORY` (`16777216`) |
| Topics | `KAFKA_USER_TOPIC` (`keycloak-user-events`), `KAFKA_ADMIN_TOPIC` (`keycloak-admin-events`) |
| Security | `KAFKA_SECURITY_PROTOCOL` (`PLAINTEXT`), `KAFKA_SASL_MECHANISM` (`PLAIN`), `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` (both empty) |
| Filtering | `KAFKA_ALLOWED_REALMS` (empty = all, comma-separated or `*`), `KAFKA_CONFIG_FILE` (`events-config.json`) |

## Getting Started

### Installation

Requirements:

- JDK 21 to build the provider.
- Docker with Docker Compose for the local stack.

```bash
./gradlew clean build
# build/libs/keycloak-event-listener-<version>.jar
```

### Running Locally

```bash
cd deployment
docker compose up -d
```

This starts Keycloak (`http://localhost:8084`, `admin` / `password`) with the
provider already mounted, Kafka and Kafka UI (`http://localhost:8088`), and
Postgres with Adminer (`http://localhost:8080`).

### Deploying

1. Copy the jar into Keycloak's `providers/` directory.
2. Put `events-config.json` where `KAFKA_CONFIG_FILE` points on the classpath.
3. Set the `KAFKA_*` environment variables.
4. Restart Keycloak, running `kc.sh build` first if your distribution needs it.
