import type { Channel } from 'amqplib';

/**
 * RabbitMQ Topology
 * =================
 * Creates all exchanges, queues, and bindings on startup.
 * No manual RabbitMQ configuration needed.
 *
 * ┌─────────────────────────────────────────────────────────────────┐
 * │                    TOPOLOGY DIAGRAM                             │
 * │                                                                 │
 * │  Publisher                                                      │
 * │     │                                                           │
 * │     ├──► [events.topic]  ──────┬──► audit-log-queue            │
 * │     │    (topic exchange)      ├──► notification-queue         │
 * │     │                          └──► document-processing-queue  │
 * │     │                                                           │
 * │     └──► [commands.direct] ───────► email-queue               │
 * │          (direct exchange)                                      │
 * │                                                                 │
 * │  Retry/DLQ per queue:                                           │
 * │    notification-queue ──(fail)──► notification.retry           │
 * │                          ──(max retries)──► notification.dlq   │
 * └─────────────────────────────────────────────────────────────────┘
 */
export async function setupTopology(channel: Channel): Promise<void> {
  console.log('[TOPOLOGY] Setting up RabbitMQ topology...\n');

  // ══════════════════════════════════════════
  // EXCHANGES
  // ══════════════════════════════════════════

  /**
   * Topic Exchange: events.topic
   *
   * Routes messages using pattern matching on routing keys.
   *   *  = exactly one word    →  "project.task.*" matches "project.task.assigned"
   *   #  = zero or more words  →  "#" matches everything
   *
   * Used for: all domain events (auth.user.created, project.task.assigned, etc.)
   */
  await channel.assertExchange('events.topic', 'topic', { durable: true });
  console.log('[TOPOLOGY] ✓ Exchange: events.topic  (type=topic, durable)');

  /**
   * Direct Exchange: commands.direct
   *
   * Routes messages where routingKey EXACTLY matches the binding key.
   * No wildcards — one routing key → one queue.
   *
   * Used for: commands like "send.email" (imperative, targeted)
   */
  await channel.assertExchange('commands.direct', 'direct', { durable: true });
  console.log('[TOPOLOGY] ✓ Exchange: commands.direct  (type=direct, durable)');

  // ══════════════════════════════════════════
  // DEAD LETTER QUEUES (created first — main queues reference them)
  // ══════════════════════════════════════════

  /**
   * Dead Letter Queues (DLQ)
   *
   * Final resting place for messages that failed all retry attempts.
   * In production: alert on DLQ depth, inspect and replay manually.
   */
  await channel.assertQueue('notification.dlq', { durable: true });
  await channel.assertQueue('email.dlq', { durable: true });
  await channel.assertQueue('document.dlq', { durable: true });
  console.log('[TOPOLOGY] ✓ DLQs: notification.dlq | email.dlq | document.dlq');

  // ══════════════════════════════════════════
  // RETRY QUEUES
  // ══════════════════════════════════════════

  /**
   * Retry Queues — TTL + Dead Letter Exchange pattern
   *
   * How it works:
   *   1. Consumer fails → publishes message to retry queue
   *   2. Message waits in retry queue (x-message-ttl milliseconds)
   *   3. After TTL, RabbitMQ dead-letters the message to x-dead-letter-exchange
   *   4. Message re-enters the main queue for another attempt
   *
   * In this demo: we simulate the TTL delay using setTimeout in the consumer
   * (avoids routing-key preservation complexity for clarity).
   * The retry queues below show the production pattern.
   */
  await channel.assertQueue('notification.retry', {
    durable: true,
    arguments: {
      'x-message-ttl': 5000,                    // Wait 5s before re-delivery
      'x-dead-letter-exchange': 'events.topic', // Dead-letter back to topic exchange
    },
  });
  console.log('[TOPOLOGY] ✓ Retry: notification.retry  (TTL=5s → events.topic)');

  await channel.assertQueue('email.retry', {
    durable: true,
    arguments: {
      'x-message-ttl': 5000,
      'x-dead-letter-exchange': 'commands.direct',
    },
  });
  console.log('[TOPOLOGY] ✓ Retry: email.retry  (TTL=5s → commands.direct)');

  await channel.assertQueue('document.retry', {
    durable: true,
    arguments: {
      'x-message-ttl': 5000,
      'x-dead-letter-exchange': 'events.topic',
    },
  });
  console.log('[TOPOLOGY] ✓ Retry: document.retry  (TTL=5s → events.topic)');

  // ══════════════════════════════════════════
  // MAIN QUEUES
  // ══════════════════════════════════════════

  /**
   * audit-log-queue
   *
   * Receives every event. No DLQ — audit messages must never silently disappear.
   * If processing fails, we nack and let ops investigate.
   */
  await channel.assertQueue('audit-log-queue', { durable: true });
  console.log('[TOPOLOGY] ✓ Queue: audit-log-queue');

  /**
   * notification-queue
   *
   * x-dead-letter-exchange: ''  = default exchange (routes by queue name)
   * x-dead-letter-routing-key   = 'notification.dlq'
   *
   * Effect: if a message is nacked (rejected without requeue), RabbitMQ
   * automatically routes it to notification.dlq via the default exchange.
   */
  await channel.assertQueue('notification-queue', {
    durable: true,
    arguments: {
      'x-dead-letter-exchange': '',
      'x-dead-letter-routing-key': 'notification.dlq',
    },
  });
  console.log('[TOPOLOGY] ✓ Queue: notification-queue  (DLX → notification.dlq)');

  await channel.assertQueue('email-queue', {
    durable: true,
    arguments: {
      'x-dead-letter-exchange': '',
      'x-dead-letter-routing-key': 'email.dlq',
    },
  });
  console.log('[TOPOLOGY] ✓ Queue: email-queue  (DLX → email.dlq)');

  await channel.assertQueue('document-processing-queue', {
    durable: true,
    arguments: {
      'x-dead-letter-exchange': '',
      'x-dead-letter-routing-key': 'document.dlq',
    },
  });
  console.log('[TOPOLOGY] ✓ Queue: document-processing-queue  (DLX → document.dlq)');

  // ══════════════════════════════════════════
  // BINDINGS
  // ══════════════════════════════════════════

  /**
   * Bindings wire exchanges to queues via routing key patterns.
   * A queue ONLY receives a message if at least one binding matches.
   */

  // Audit receives EVERYTHING — the # wildcard matches any routing key
  await channel.bindQueue('audit-log-queue', 'events.topic', '#');
  console.log('\n[TOPOLOGY] ✓ Binding: audit-log-queue        ← events.topic  [#]  (all events)');

  // Notification receives specific events that need in-app notifications
  await channel.bindQueue('notification-queue', 'events.topic', 'organization.member.invited');
  await channel.bindQueue('notification-queue', 'events.topic', 'project.task.assigned');
  await channel.bindQueue('notification-queue', 'events.topic', 'project.task.completed');
  console.log('[TOPOLOGY] ✓ Binding: notification-queue      ← events.topic  [organization.member.invited | project.task.assigned | project.task.completed]');

  // Email receives the send.email COMMAND (not an event) from the direct exchange
  await channel.bindQueue('email-queue', 'commands.direct', 'send.email');
  console.log('[TOPOLOGY] ✓ Binding: email-queue             ← commands.direct  [send.email]');

  // Document processing receives document upload events
  await channel.bindQueue('document-processing-queue', 'events.topic', 'document.uploaded');
  console.log('[TOPOLOGY] ✓ Binding: document-processing-queue ← events.topic  [document.uploaded]');

  console.log('\n[TOPOLOGY] Topology ready.\n');
}
