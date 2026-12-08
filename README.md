# IBM ACE & IBM MQ Event-Driven Pub/Sub Router

A containerized, event-driven payment audit router built with **IBM App Connect Enterprise (ACE v11)** and **IBM MQ**, featuring content-based ESQL topic classification, wildcard fan-out subscriptions, transactional `BOTHRESH(3)` dead-letter backout, an automated Python E2E test suite, and a zero-dependency IBM Carbon observability console.

Designed as the asynchronous downstream event backbone consuming payment audit events from `AUDIT.TRANSFERS.Q` and fanning them out to decoupled Analytics, Compliance, and Fraud subscribers.

## Live Observability Console

![IBM ACE and MQ Pub/Sub Observability Console](docs/console-preview.png)

## Architecture

```mermaid
flowchart LR
    P[Producer / Console] -->|POST REST v2| IN[(AUDIT.TRANSFERS.Q<br/>BOTHRESH=3)]
    IN -->|Syncpoint MQInput| ACE[IBM ACE: EventRouter.msgflow<br/>ESQL ClassifyAndEnrich]
    ACE -->|Validation / JSON Error<br/>Rollback x3| DLQ[(AUDIT.TRANSFERS.DLQ)]
    ACE -->|ComIbmPublication<br/>Dynamic Topic| T((PAYMENTS.TOPIC<br/>payments/events/tier/risk))
    T -->|payments/events/#| Q1[(ANALYTICS.LEDGER.Q)]
    T -->|payments/events/highvalue/#| Q2[(COMPLIANCE.HIGHVALUE.Q)]
    T -->|payments/events/+/flagged| Q3[(ALERTS.FRAUD.Q)]
```

## Content-Based Routing Rules

`EventRouter.esql` parses the raw `BLOB` payload as UTF-8 JSON, validates required fields (`transactionId`, positive `amount`), classifies `tier` and `risk`, enriches the event with `routing` telemetry, and dynamically sets `OutputRoot.Properties.Topic`:

| Event Profile | Classification Logic | Routed Topic | Matched Subscribers |
| :--- | :--- | :--- | :--- |
| **Standard / Clean** | `amount < 10,000`, no risk triggers | `payments/events/standard/clean` | `ANALYTICS.LEDGER.Q` |
| **High-Value / Clean** | `10,000 <= amount < 50,000`, clean | `payments/events/highvalue/clean` | `ANALYTICS.LEDGER.Q`, `COMPLIANCE.HIGHVALUE.Q` |
| **High-Value / Flagged** | `amount >= 50,000` or risk keyword/flag | `payments/events/highvalue/flagged` | `ANALYTICS.LEDGER.Q`, `COMPLIANCE.HIGHVALUE.Q`, `ALERTS.FRAUD.Q` |
| **Standard / Flagged** | `amount < 10,000` + `SUSPICIOUS` / `SANCTION` / `URGENT` / `riskFlag=true` | `payments/events/standard/flagged` | `ANALYTICS.LEDGER.Q`, `ALERTS.FRAUD.Q` *(proves `+` wildcard)* |
| **Poison / Malformed** | Empty body, invalid JSON, missing fields, `amount <= 0` | *(Rolled back under syncpoint)* | `AUDIT.TRANSFERS.DLQ` *(after `BOTHRESH=3`)* |

## Repository Structure

```text
ace-mq-pubsub-router/
├── docker-compose.yml                # IBM MQ (QM1) + IBM ACE (PUBSUB_ROUTER_IS) stack
├── mq/
│   └── 20-pubsub-topology.mqsc       # Queues, BOTHRESH(3) DLQ, Topic, Wildcard Subs, AUTHREC
├── ace/
│   ├── MQPolicyProject/              # Externalized MQEndpoint policy (QM1Policy.policyxml)
│   └── EventPubSubRouter/            # EventRouter.msgflow + EventRouter.esql
├── scripts/
│   └── deploy-ace.cmd                # Sets mq::mqCreds, deploys ACE projects, restarts server
├── tests/
│   └── test_pubsub_e2e.py            # 5 automated E2E tests (fan-out, wildcards, DLQ backout)
├── console/
│   ├── server.py                     # Zero-dependency Python BFF proxy (MQ REST v1/v2 + ACE v2)
│   └── index.html                    # IBM Carbon dark/light observability & DLQ replay UI
└── docs/
    └── console-preview.png           # Live console screenshot
```

## Quick Start

### 1. Start IBM MQ & IBM ACE Containers
```cmd
docker compose up -d
```
Wait ~30 seconds for `QM1` to apply `mq/20-pubsub-topology.mqsc` and initialize all three wildcard subscriptions.

### 2. Deploy the ACE Policy & Pub/Sub Flow
```cmd
scripts\deploy-ace.cmd
```
Wait ~10 seconds and verify `EventRouter` started cleanly:
```cmd
docker logs pubsub-ace --tail 30
```

### 3. Run the Automated E2E Test Suite
```cmd
python -m unittest -v tests/test_pubsub_e2e.py
```
Expected output: all 5 cases (`test_01_standard_clean_event` through `test_05_poison_message_to_dlq`) pass in ~5–6 seconds.

### 4. Launch the Observability Console
```cmd
python console/server.py
```
Open **`http://localhost:8080`** to monitor live `CURDEPTH` across all 5 queues, inject preset or custom events, inspect enriched payloads, and pop/fix/replay poison messages from `AUDIT.TRANSFERS.DLQ`.

## Key Engineering Highlights
* **Externalized MQ Connectivity:** Uses an ACE `MQEndpoint` policy (`{MQPolicyProject}:QM1Policy`) with `mqsisetdbparms` (`mq::mqCreds`) so connection details and credentials remain decoupled from the message flow.
* **Transactional Poison-Message Isolation:** `MQInput` runs with `transactionMode="yes"` and unwired `Catch`/`Failure` terminals; ESQL validation exceptions roll back cleanly until IBM MQ's `BOTHRESH(3)` moves the message to `AUDIT.TRANSFERS.DLQ` without leaking to subscribers.
* **Least-Privilege MQ Security:** Explicitly scopes `ALLMQI` on `PAYMENTS.TOPIC` / `SYSTEM.BASE.TOPIC` and `ALTUSR` on `QM1` for the `app` principal to support `ComIbmPublication` context propagation without disabling MQ authority checks.

---

## End-to-End IBM SOA Portfolio Suite

| Layer | Repository | Role |
| :--- | :--- | :--- |
| **1. Synchronous Mediation** | [`ace-fintech-payment-mediator`](https://github.com/mmohibali/ace-fintech-payment-mediator) | REST-to-SOAP gateway in IBM ACE v11 with IBAN masking, SOAP Fault translation, and async MQ audit logging |
| **2. Event-Driven Backbone** | [`ace-mq-pubsub-router`](https://github.com/mmohibali/ace-mq-pubsub-router) | Content-based ESQL Pub/Sub router consuming `AUDIT.TRANSFERS.Q`, fanning out via MQ wildcards, with `BOTHRESH(3)` DLQ recovery |
| **3. Legacy Core Backend** | [`core-banking-soap-service`](https://github.com/mmohibali/core-banking-soap-service) | Contract-first SOAP 1.1 / XSD / WSDL Core Banking ledger in Java 17 (Spring-WS) with XXE-hardened XSLT & SoapUI suite |
