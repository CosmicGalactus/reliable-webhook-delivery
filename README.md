# Reliable Webhook Delivery Service

[**Open the interactive delivery simulator**](index.html) · Download the HTML file and open it in a browser. Explore what happens when a worker stops after the receiver saves an event but before the worker marks it delivered.

A PostgreSQL-backed webhook service with bounded retries, worker crash recovery, and a reproducible delivery drill.

**Status — Planned.** This repository contains the product requirements and implementation backlog. Demo commands and results will be added once they are verified.

## Architecture

FastAPI commits an event and its pending delivery in one PostgreSQL transaction. A worker claims a lease and sends HTTP outside the transaction. The demo receiver deduplicates by event ID. A lease expiry can result in another HTTP delivery.

**Planned stack** — Python, FastAPI, PostgreSQL, SQLAlchemy, Alembic, HTTPX, Docker Compose, pytest, and GitHub Actions.

## What the first release will demonstrate

The flagship demo will stop a worker after receiver commit and before delivery completion. A retry should reach the receiver while the receiver still has one receipt. The benchmark will reconcile accepted events, HTTP attempts, delivery outcomes, and unique effects.

The planned quick start will use Docker Compose. The first smoke test will submit the same event twice and verify one event ID and one receipt.

## Scope

The first version uses one configured local receiver. Authentication, arbitrary destination URLs, and cloud hosting are outside the MVP.

## Roadmap

1. **Durable delivery foundation**
2. **Retries and crash recovery**
3. **Benchmark and first release**

- [Product requirements](docs/PRD.md)
- [Implementation issues](https://github.com/CosmicGalactus/reliable-webhook-delivery/issues)
- [Milestones](https://github.com/CosmicGalactus/reliable-webhook-delivery/milestones)
