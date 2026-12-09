# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres
to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Early cancellation handling in `notification-service`: records cancelled orders in `cancelled_orders` and
  skips sending the confirmation e-mail when `OrderCancelledEvent` arrives before `OrderCreatedEvent`
  (#102, @AK-Elshamy)
- Service-specific OpenAPI metadata in `order-service` and `loyalty-service`: API titles and descriptions, Maven project version, and Apache 2.0 license (#87, @Arpit-Seth232)
- Common `application` tag on every Micrometer meter (`application=${spring.application.name}`) across
  `order-service`, `loyalty-service`, and `notification-service` (#69, @aryankumar1717)
- OpenAPI documentation and Swagger UI in `notification-service` (`/v3/api-docs` and `/swagger-ui.html`,
  disabled in `prod`), documenting `GET /api/v1/notifications` and `400` RFC 9457 `Problem` responses
  (#56, @aryankumar1717)
- JSON round-trip tests for order events cover timestamps, decimal scale and nullable cancellation reasons (#65, @hnln9063)
- Event replay in `order-service`: `POST /api/v1/admin/event-replays` sends published events to Kafka again under their
  original id and headers, so consumers skip what they have consumed; replays are logged as
  `event.replayed` and counted in `event_replays_total` (#76, #77, #78, #79, #80, @dmitriy-iliyov)
- Send timing in `notification-service`: `notifications.send.duration` times each SMTP send, tagged
  `outcome=sent` or `outcome=failed`, with a percentile histogram so Prometheus can compute p95 (#43,
  @trangb2306688-create)
- A redelivered event whose send failed once does not retry the e-mail — the inbox already recorded it, confirming the
  at-most-once guarantee with an integration test (#45, @Nip27)
- Batch listener in `notification-service`: consumes order events in batches of up to 50 records, routing malformed or
  unsupported records individually to `orders.events.DLT` (#24, @Nip27)
- Sender address validation at startup: `notification.mail.from` must be non-blank and a valid e-mail address; invalid
  configuration prevents `notification-service` from starting (#23, @demonipun)
- Prometheus metrics in every service: `/actuator/prometheus` with the oncebox inbox and outbox meters, orders placed
  and cancelled, loyalty points accrued and reverted, confirmations sent and failed; health with liveness and readiness
  groups (@dmitriy-iliyov)
- Structured JSON logs with shared field names, `X-Correlation-Id` on every request, and consumed / skipped / failed
  events logged with their ids in `loyalty-service` (#25, @dmitriy-iliyov)
  `outcome=sent` or `outcome=failed`, with a percentile histogram so Prometheus can compute p95
  (#43, @trangb2306688-create)
- A redelivered event whose send failed once does not retry the e-mail — the inbox already recorded it,
  confirming the at-most-once guarantee with an integration test (#45, @Nip27)
- Batch listener in `notification-service`: consumes order events in batches of up to 50 records, routing
  malformed or unsupported records individually to `orders.events.DLT` (#24, @Nip27)
- Sender address validation at startup: `notification.mail.from` must be non-blank and a valid e-mail address;
  invalid configuration prevents `notification-service` from starting (#23, @demonipun)
- Prometheus metrics in every service: `/actuator/prometheus` with the oncebox inbox and outbox meters, orders
  placed and cancelled, loyalty points accrued and reverted, confirmations sent and failed; health with liveness
  and readiness groups (@dmitriy-iliyov)
- Structured JSON logs with shared field names, `X-Correlation-Id` on every request, and consumed / skipped /
  failed events logged with their ids in `loyalty-service` (#25, @dmitriy-iliyov)
- JSON log file integration tests in `loyalty-service` and `notification-service` verify shared service identity fields (#97, @diegorojasfaundez139)

### Changed

- Bumped GreenMail from 2.1.13 to 2.1.15 (#89, @diegorojasfaundez139)
- Updated local infrastructure images: PostgreSQL to 18.7, Apache Kafka to 4.3.2, and Mailpit to v1.33.1; synchronized PostgreSQL and Kafka versions across all three Testcontainers classes (#94, @diegorojasfaundez139)
- Bumped the JaCoCo plugin from 0.8.14 to 0.8.16 (#19, @ahin042)
- Bumped Spring Boot from 3.5.14 to 3.5.16 (#18, @ahin042)
- Documented the oncebox version in the README (#104, @StarpawsLabs)
- Moved order endpoint OpenAPI annotations to a new `OrderApi` interface, implemented by `OrderController` (#96, @atharvaajoshii)
- Bumped springdoc-openapi from 2.8.15 to 2.8.17 (#93, @atharvaajoshii)

## [0.1.0] - 2026-11-14

### Added

- `order-service`: orders API (create, get, cancel) with RFC 9457 errors and OpenAPI documentation
- `order-service`: order events published through a transactional outbox, with a `published_events` log
- `loyalty-service`: loyalty points accrued and reverted through an effectively-once inbox, points API
- `notification-service`: order confirmation e-mails through an at-most-once inbox, notifications API
- Dead letter topic `orders.events.DLT` for events that fail every retry
- Docker Compose infrastructure for running the services from source

[Unreleased]: https://github.com/dmitriy-iliyov/spring-transactional-inbox/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/dmitriy-iliyov/spring-transactional-inbox/releases/tag/v0.1.0
