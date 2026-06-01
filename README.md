# RabbitMQ Event-Driven Architecture Demo

A fully working **TypeScript + RabbitMQ** demo that simulates a modular-monolith SaaS platform.  
All six domain flows run in a single `npm start` — no HTTP server, no database — just RabbitMQ message flows printed to the console.

---

## Table of Contents

1. [Quick Start](#quick-start)
2. [Project Structure](#project-structure)
3. [Core RabbitMQ Concepts](#core-rabbitmq-concepts)
   - [Connection & Channel](#connection--channel)
   - [Exchanges](#exchanges)
   - [Queues](#queues)
   - [Bindings](#bindings)
   - [Routing Keys](#routing-keys)
   - [assertExchange / assertQueue](#assertexchange--assertqueue)
   - [Dead Letter Queues (DLQ)](#dead-letter-queues-dlq)
   - [Retry Queues (TTL pattern)](#retry-queues-ttl-pattern)
   - [ack / nack](#ack--nack)
   - [prefetch(1) — Fair Dispatch](#prefetch1--fair-dispatch)
4. [Topology Overview](#topology-overview)
5. [Demo Flows](#demo-flows)
   - [Flow 1 — User Registration](#flow-1--user-registration)
   - [Flow 2 — Organization Invite](#flow-2--organization-invite)
   - [Flow 3 — Task Assignment](#flow-3--task-assignment)
   - [Flow 4 — Document Upload](#flow-4--document-upload)
   - [Flow 5 — Retry + DLQ](#flow-5--retry--dlq)
   - [Flow 6 — Audit-only Events](#flow-6--audit-only-events)
6. [Exchange Comparison](#exchange-comparison)
7. [Retry & DLQ Deep Dive](#retry--dlq-deep-dive)
8. [Management UI](#management-ui)

---

## Quick Start

**Prerequisites:** Docker, Node.js ≥ 18

```bash
# 1. Start RabbitMQ
docker compose up -d

# 2. Install dependencies
npm install

# 3. Run the demo
npm start
```

Open the Management UI at **http://localhost:15672** (guest / guest) while the demo runs to watch live message flow.

---

## Project Structure

```
rabbit-mq/
├── docker-compose.yml              ← RabbitMQ 3.13 + Management plugin
├── package.json
├── tsconfig.json
└── src/
    ├── index.ts                    ← Demo runner — executes all 6 flows
    ├── events/
    │   └── event-types.ts          ← TypeScript interfaces for every event & command
    ├── infrastructure/
    │   ├── connection.ts           ← connect() / disconnect() with retry logic
    │   ├── topology.ts             ← Declares all exchanges, queues, and bindings
    │   ├── publisher.ts            ← publishEvent() / publishCommand() helpers
    │   └── consumer.ts             ← consume() with retry + DLQ logic
    ├── modules/                    ← Domain modules (publish events)
    │   ├── auth/
    │   ├── organization/
    │   ├── project/
    │   ├── crm/
    │   ├── chat/
    │   └── document/
    └── workers/                    ← Workers (consume events)
        ├── audit.worker.ts         ← Receives every event via # wildcard
        ├── notification.worker.ts  ← Invite / assign / complete → triggers send.email
        ├── email.worker.ts         ← Handles send.email command
        └── document-processing.worker.ts ← thumbnail → OCR → metadata pipeline
```

### Responsibility Split

| Layer | Role |
|---|---|
| **modules/** | Business logic — publishes events after mutating state |
| **workers/** | Side effects — consumes events and acts on them |
| **infrastructure/** | Plumbing — connection, topology, publish/consume helpers |

---

## Core RabbitMQ Concepts

### Connection & Channel

```
App Process
  └── Connection  (TCP socket to RabbitMQ)
        └── Channel  (lightweight virtual connection)
              ├── assertExchange(...)
              ├── assertQueue(...)
              ├── bindQueue(...)
              ├── publish(...)
              └── consume(...)
```

A **Connection** is an expensive TCP socket. A **Channel** is a cheap multiplexed lane inside that connection. All operations (declare queues, publish, consume) happen on a channel, not the connection directly.

This demo creates **one connection** and **one channel** shared across the whole process.

---

### Exchanges

An exchange is the **entry point** for every published message. Publishers never write to a queue directly — they publish to an exchange, and the exchange decides which queues receive the message based on its type and the binding rules.

This demo uses two exchange types:

| Exchange | Type | Routing rule |
|---|---|---|
| `events.topic` | **topic** | Pattern matching on routing key (`*` = one word, `#` = zero or more words) |
| `commands.direct` | **direct** | Exact match on routing key — no wildcards |

> **Why two exchanges?**  
> Events are broadcast ("this happened, whoever cares — listen"). Commands are targeted ("do this specific thing"). Separating them prevents the audit worker's `#` wildcard from accidentally consuming commands.

---

### Queues

A queue is a **buffer** that holds messages until a consumer processes them.

```typescript
await channel.assertQueue('notification-queue', {
  durable: true,           // queue definition survives RabbitMQ restart
  arguments: {
    'x-dead-letter-exchange':    '',               // default exchange on failure
    'x-dead-letter-routing-key': 'notification.dlq', // route to this DLQ
  },
});
```

**`durable: true`** persists the queue *definition* to disk. To persist the messages themselves, publish with `{ persistent: true }` (done in `publisher.ts`).

Queues in this project:

| Queue | Purpose |
|---|---|
| `audit-log-queue` | Receives every event — no DLQ by design |
| `notification-queue` | Invite / task events → in-app notifications |
| `email-queue` | `send.email` commands → email delivery |
| `document-processing-queue` | Document uploads → thumbnail, OCR, metadata |
| `notification.retry` | Holds failed notifications for 5s before re-delivery |
| `email.retry` | Holds failed email commands for 5s |
| `document.retry` | Holds failed document jobs for 5s |
| `notification.dlq` | Terminal resting place after max retries exceeded |
| `email.dlq` | Same for email |
| `document.dlq` | Same for document processing |

---

### Bindings

A **binding** is a rule that wires an exchange to a queue via a routing key pattern. A queue only receives a message if at least one binding matches.

```typescript
// Audit receives EVERY event — # matches any routing key
await channel.bindQueue('audit-log-queue', 'events.topic', '#');

// Notification receives only these three specific events
await channel.bindQueue('notification-queue', 'events.topic', 'organization.member.invited');
await channel.bindQueue('notification-queue', 'events.topic', 'project.task.assigned');
await channel.bindQueue('notification-queue', 'events.topic', 'project.task.completed');

// Email receives the send.email command from the direct exchange
await channel.bindQueue('email-queue', 'commands.direct', 'send.email');
```

---

### Routing Keys

A routing key is a dot-separated string attached to every published message.

```
auth.user.created
organization.member.invited
project.task.assigned
project.task.completed
document.uploaded
crm.contact.created
chat.message.sent
```

Topic exchange wildcard rules:

| Symbol | Meaning | Example |
|---|---|---|
| `*` | Exactly one word | `project.task.*` matches `project.task.assigned` |
| `#` | Zero or more words | `#` matches everything; `project.#` matches all project events |

---

### assertExchange / assertQueue

Both are **idempotent** — "ensure this exists with these properties":

- If it **doesn't exist** → create it
- If it **exists with same config** → do nothing
- If it **exists with different config** → throw an error

This means calling `setupTopology()` on every startup is safe — it won't recreate queues or lose messages.

---

### Dead Letter Queues (DLQ)

A DLQ is a normal queue used to park messages that could not be processed after all retry attempts.

In this project, main queues declare a **dead-letter exchange** (`x-dead-letter-exchange`) and a **dead-letter routing key** (`x-dead-letter-routing-key`). When a message is `nack`-ed (rejected without requeue), RabbitMQ automatically forwards it using those settings.

```typescript
// On notification-queue: failed messages go to notification.dlq
arguments: {
  'x-dead-letter-exchange':    '',                 // default exchange
  'x-dead-letter-routing-key': 'notification.dlq', // routed by queue name
}
```

The **default exchange** (`''`) routes a message directly to a queue whose name matches the routing key — so `notification.dlq` is exactly where it lands.

In production: alert on DLQ depth, inspect the failed messages, fix the bug, then replay.

---

### Retry Queues (TTL pattern)

A retry queue uses two RabbitMQ features together to implement **delayed re-delivery**:

```typescript
await channel.assertQueue('notification.retry', {
  durable: true,
  arguments: {
    'x-message-ttl':          5000,          // message expires after 5 seconds
    'x-dead-letter-exchange': 'events.topic' // expired message goes here
  },
});
```

**How it works:**

1. Consumer fails → publishes message to `notification.retry`
2. Message waits in the retry queue for 5 000 ms
3. TTL fires → RabbitMQ dead-letters the message to `events.topic`
4. `events.topic` re-routes the message to `notification-queue` via its existing binding
5. Consumer gets another attempt

This is the **TTL + Dead Letter Exchange pattern** — the industry-standard approach for delayed retries without any application-level timers.

---

### ack / nack

Every consumed message must be explicitly acknowledged:

| Call | Meaning | RabbitMQ action |
|---|---|---|
| `channel.ack(msg)` | Processing succeeded | Remove message from queue |
| `channel.nack(msg, false, false)` | Processing failed, don't requeue | Forward to DLX (if configured) |
| `channel.nack(msg, false, true)` | Failed, put back immediately | Re-queues at front (careful — tight loop) |

This demo uses `ack` on success and `nack(..., false, false)` on final failure so the DLQ receives the message.

---

### prefetch(1) — Fair Dispatch

```typescript
await channel.prefetch(1);
```

Without this, RabbitMQ pushes all queued messages to a consumer at once ("push all"). With `prefetch(1)`, RabbitMQ sends **one message at a time** and waits for an `ack` before sending the next. This prevents a slow consumer from being flooded and ensures work is distributed evenly across multiple consumer instances.

---

## Topology Overview

```mermaid
flowchart LR
    subgraph Publishers
        AUTH[auth module]
        ORG[organization module]
        PROJ[project module]
        DOC[document module]
        CRM[crm module]
        CHAT[chat module]
    end

    subgraph Exchanges
        ET([events.topic\ntopic exchange])
        CD([commands.direct\ndirect exchange])
    end

    subgraph MainQueues["Main Queues"]
        ALQ[audit-log-queue]
        NQ[notification-queue]
        EQ[email-queue]
        DPQ[document-processing-queue]
    end

    subgraph RetryQueues["Retry Queues (TTL=5s)"]
        NR[notification.retry]
        ER[email.retry]
        DR[document.retry]
    end

    subgraph DLQs["Dead Letter Queues"]
        NDLQ[[notification.dlq]]
        EDLQ[[email.dlq]]
        DDLQ[[document.dlq]]
    end

    subgraph Workers
        AW[Audit Worker]
        NW[Notification Worker]
        EW[Email Worker]
        DW[Document Worker]
    end

    AUTH -- auth.user.created --> ET
    ORG -- organization.*\nmember.invited --> ET
    PROJ -- project.*\ntask.* --> ET
    DOC -- document.uploaded --> ET
    CRM -- crm.* --> ET
    CHAT -- chat.* --> ET

    ET -- "#" all events --> ALQ
    ET -- member.invited\ntask.assigned\ntask.completed --> NQ
    ET -- document.uploaded --> DPQ

    NW -- send.email command --> CD
    CD -- send.email --> EQ

    ALQ --> AW
    NQ --> NW
    EQ --> EW
    DPQ --> DW

    NQ -. fail → retry .-> NR
    EQ -. fail → retry .-> ER
    DPQ -. fail → retry .-> DR

    NR -. TTL expires .-> ET
    ER -. TTL expires .-> CD
    DR -. TTL expires .-> ET

    NQ -. max retries .-> NDLQ
    EQ -. max retries .-> EDLQ
    DPQ -. max retries .-> DDLQ

    style ET fill:#e67e22,color:#fff
    style CD fill:#e67e22,color:#fff
    style AW fill:#2980b9,color:#fff
    style NW fill:#2980b9,color:#fff
    style EW fill:#2980b9,color:#fff
    style DW fill:#2980b9,color:#fff
    style NDLQ fill:#c0392b,color:#fff
    style EDLQ fill:#c0392b,color:#fff
    style DDLQ fill:#c0392b,color:#fff
    style NR fill:#8e44ad,color:#fff
    style ER fill:#8e44ad,color:#fff
    style DR fill:#8e44ad,color:#fff
```

---

## Demo Flows

### Flow 1 — User Registration

**Routing key:** `auth.user.created`

```mermaid
sequenceDiagram
    participant A as Auth Module
    participant ET as events.topic
    participant ALQ as audit-log-queue
    participant AW as Audit Worker

    A->>ET: publish("auth.user.created", payload)
    ET->>ALQ: binding "#" matches
    ALQ->>AW: deliver message
    AW->>ALQ: ack ✓
```

Only the audit worker receives this event. The notification queue has no binding for `auth.user.created`.

---

### Flow 2 — Organization Invite

**Routing keys:** `organization.created` → `organization.member.invited`

```mermaid
sequenceDiagram
    participant O as Org Module
    participant ET as events.topic
    participant ALQ as audit-log-queue
    participant NQ as notification-queue
    participant CD as commands.direct
    participant EQ as email-queue
    participant NW as Notification Worker
    participant EW as Email Worker

    O->>ET: publish("organization.member.invited")
    ET->>ALQ: binding "#"
    ET->>NQ: binding "organization.member.invited"
    ALQ->>AW: ack ✓
    NQ->>NW: deliver
    NW->>NW: write in-app notification
    NW->>CD: publish("send.email")
    NW->>NQ: ack ✓
    CD->>EQ: binding "send.email"
    EQ->>EW: deliver
    EW->>EW: call email provider API
    EW->>EQ: ack ✓
```

This flow shows **event chaining**: the Notification Worker consumes an event from a topic exchange, then publishes a *command* to a direct exchange, which a completely separate worker picks up.

---

### Flow 3 — Task Assignment

**Routing keys:** `project.task.assigned` → (notification worker) → `send.email`

Same chain as Flow 2. Additionally, `project.task.completed` goes to audit + notification (no email — completion doesn't trigger an email in this demo).

---

### Flow 4 — Document Upload

**Routing key:** `document.uploaded`

```mermaid
sequenceDiagram
    participant D as Document Module
    participant ET as events.topic
    participant ALQ as audit-log-queue
    participant DPQ as document-processing-queue
    participant DW as Document Worker

    D->>ET: publish("document.uploaded", {filename, size, ...})
    ET->>ALQ: binding "#"
    ET->>DPQ: binding "document.uploaded"
    ALQ->>AW: ack ✓
    DPQ->>DW: deliver
    DW->>DW: generate thumbnail
    DW->>DW: run OCR (text extraction)
    DW->>DW: extract metadata
    DW->>DPQ: ack ✓
```

The Document Worker runs a sequential pipeline (thumbnail → OCR → metadata) inside a single message handler before ack-ing.

---

### Flow 5 — Retry + DLQ

**Routing key:** `project.task.assigned` with `taskId = "task-FAIL"`

The Notification Worker detects this task ID and throws intentionally to simulate a processing failure.

```mermaid
sequenceDiagram
    participant ET as events.topic
    participant NQ as notification-queue
    participant NW as Notification Worker
    participant NR as notification.retry
    participant NDLQ as notification.dlq

    ET->>NQ: deliver "project.task.assigned" (task-FAIL)
    NQ->>NW: attempt 1
    NW-->>NQ: ✗ throws error
    NQ->>NR: nack → retry queue (TTL 5s)
    NR-->>ET: TTL expires → republish
    ET->>NQ: redeliver (attempt 2)
    NQ->>NW: attempt 2
    NW-->>NQ: ✗ throws error
    NQ->>NR: nack → retry queue (TTL 5s)
    NR-->>ET: TTL expires → republish
    ET->>NQ: redeliver (attempt 3)
    NQ->>NW: attempt 3
    NW-->>NQ: ✗ throws error
    NQ->>NDLQ: max retries → DLQ
```

After three failures the message lands in `notification.dlq` and is never re-delivered automatically. You can inspect it in the Management UI under **Queues → notification.dlq → Get messages**.

---

### Flow 6 — Audit-only Events

**Routing keys:** `crm.contact.created`, `crm.deal.created`, `chat.message.sent`

These routing keys match **only** the `#` wildcard on `audit-log-queue`. No other queue has bindings for them. This demonstrates that you can publish events freely — if no consumer cares today, only the audit log captures them, and you can add new consumers later without touching the publisher.

---

## Exchange Comparison

```mermaid
flowchart TD
    subgraph TopicExchange["events.topic  (topic exchange)"]
        P1([publisher]) -- project.task.assigned --> TE[events.topic]
        TE -- "#" --> ALQ[audit-log-queue]
        TE -- "project.task.assigned" --> NQ[notification-queue]
        TE -- "document.uploaded" --> DPQ[document-processing-queue]
        TE -- "project.task.*" --> X[any queue bound\nwith that pattern]
    end

    subgraph DirectExchange["commands.direct  (direct exchange)"]
        P2([notification worker]) -- send.email --> DE[commands.direct]
        DE -- "send.email" exact --> EQ[email-queue]
    end
```

| | Topic Exchange | Direct Exchange |
|---|---|---|
| Semantics | "this happened" | "do this" |
| Routing | Wildcard patterns | Exact match only |
| Fan-out | Yes — many queues can bind | No — one key → one queue |
| Use for | Domain events | Commands / imperative actions |

---

## Retry & DLQ Deep Dive

### Two Different `x-dead-letter-exchange` Values

**On retry queues** — dead-letter back to an exchange for reprocessing:

```typescript
// notification.retry
'x-dead-letter-exchange': 'events.topic'
// After TTL → message re-enters events.topic with original routing key
// → events.topic routes it back to notification-queue
```

**On main queues** — dead-letter to a DLQ for parking:

```typescript
// notification-queue
'x-dead-letter-exchange':    ''                   // default exchange
'x-dead-letter-routing-key': 'notification.dlq'  // routed by queue name
// After nack → default exchange routes to the queue named 'notification.dlq'
```

### Why not just re-publish immediately?

Without a delay:
```
fail → retry instantly → fail → retry instantly → fail  (3x in milliseconds)
```

With the TTL retry queue:
```
fail → wait 5s → retry → fail → wait 5s → retry → DLQ  (spread over ~10s)
```

The delay gives downstream services time to recover (database unavailable, external API throttling, etc.).

### Retry Attempt Tracking

The consumer in `consumer.ts` increments a custom header `x-retry-count` on each republish. When it reaches the max (2 retries = 3 total attempts), it `nack`s the message without requeue, which triggers the main queue's DLX config and sends it to the DLQ.

---

## Management UI

Open **http://localhost:15672** (guest / guest) after starting the demo.

| Tab | What to look for |
|---|---|
| **Queues** | Message rates, queue depths, consumer counts |
| **notification.dlq** | Click → Get messages → see the task-FAIL payload |
| **Exchanges** | Click `events.topic` → Bindings to see all routing keys |
| **Connections** | One connection from the Node.js process |

To replay a DLQ message in production, consume it from the DLQ and republish it to the original exchange with the original routing key.
