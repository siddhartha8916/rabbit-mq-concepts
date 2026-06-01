import type { Channel, ConsumeMessage } from 'amqplib';

export type MessageHandler = (
  payload: Record<string, unknown>,
  routingKey: string,
  headers: Record<string, unknown>
) => Promise<void>;

/**
 * Maximum number of attempts before a message goes to the DLQ.
 * attempt 0 = first try, attempt 1 = retry 1, attempt 2 = retry 2 → DLQ
 */
const MAX_ATTEMPTS = 3;

/**
 * Base delay between retries (ms). Multiplied by attempt number for backoff.
 *   attempt 0 fails → retry in 2s
 *   attempt 1 fails → retry in 4s
 *   attempt 2 fails → DLQ
 */
const BASE_RETRY_DELAY_MS = 2000;

/**
 * Maps each retryable queue to its retry queue, DLQ, and retry exchange.
 *
 * Retry exchange: the exchange to republish to on retry.
 * Must match the exchange the queue is originally bound to.
 */
const RETRY_CONFIG: Record<string, { dlq: string; retryExchange: string }> = {
  'notification-queue': {
    dlq: 'notification.dlq',
    retryExchange: 'events.topic',
  },
  'email-queue': {
    dlq: 'email.dlq',
    retryExchange: 'commands.direct',
  },
  'document-processing-queue': {
    dlq: 'document.dlq',
    retryExchange: 'events.topic',
  },
};

/**
 * EventConsumer
 *
 * Wraps amqplib channel.consume() with retry and dead-letter logic.
 *
 * Message lifecycle:
 *   1. Message arrives in queue
 *   2. Consumer receives it (prefetch=1 ensures fair dispatch)
 *   3. Handler runs
 *   4. SUCCESS  →  channel.ack()    — message removed from queue
 *   5. FAILURE:
 *        attempt < MAX_ATTEMPTS  →  schedule retry (setTimeout + republish)
 *        attempt = MAX_ATTEMPTS  →  send to DLQ
 *
 * Retry mechanism (setTimeout + republish):
 *   We ack the failed message immediately, then republish it after a delay
 *   with an incremented x-retry-attempt header. This simulates the TTL-based
 *   retry queue pattern without routing-key preservation complexity.
 *
 *   Production pattern: use retry queues with x-message-ttl + x-dead-letter-exchange
 *   (already configured in topology.ts) — same concept, zero setTimeout needed.
 */
export class EventConsumer {
  constructor(private readonly channel: Channel) {}

  async consume(queue: string, handler: MessageHandler): Promise<void> {
    await this.channel.consume(queue, async (msg: ConsumeMessage | null) => {
      if (!msg) return; // Consumer was cancelled

      const routingKey = msg.fields.routingKey;
      const rawHeaders = msg.properties.headers as Record<string, unknown> | undefined;
      const headers: Record<string, unknown> = rawHeaders ?? {};
      const attempt = Number(headers['x-retry-attempt'] ?? 0);

      const retryLabel = attempt > 0 ? ` [RETRY ${attempt}/${MAX_ATTEMPTS - 1}]` : '';
      console.log(`\n  [${queue}] ← "${routingKey}"${retryLabel}`);

      try {
        const payload = JSON.parse(msg.content.toString()) as Record<string, unknown>;
        await handler(payload, routingKey, headers);

        // ✓ Success: remove message from queue
        this.channel.ack(msg);
        console.log(`  [${queue}] ✓ ack`);
      } catch (err) {
        const errorMsg = err instanceof Error ? err.message : String(err);
        console.error(`  [${queue}] ✗ FAILED: ${errorMsg}`);

        const config = RETRY_CONFIG[queue];

        if (!config) {
          // No retry configured (e.g. audit-log-queue) — nack, discard
          this.channel.nack(msg, false, false);
          console.error(`  [${queue}] ✗ nacked (no retry config)`);
          return;
        }

        if (attempt < MAX_ATTEMPTS - 1) {
          // ── RETRY ──
          const delay = BASE_RETRY_DELAY_MS * (attempt + 1);
          console.log(`  [${queue}] ↻ Scheduling retry in ${delay / 1000}s...`);

          // Ack immediately — free the queue slot while we wait
          this.channel.ack(msg);

          // After delay, republish to the same exchange with the same routing key.
          // The x-retry-attempt header tracks how many times we've tried.
          setTimeout(() => {
            console.log(`\n  [RETRY] Republishing "${routingKey}" → ${config.retryExchange} (attempt ${attempt + 1})`);
            this.channel.publish(config.retryExchange, routingKey, msg.content, {
              persistent: true,
              headers: {
                ...headers,
                'x-retry-attempt': attempt + 1,
                'x-retried-at': new Date().toISOString(),
                'x-origin-queue': queue,
              },
            });
          }, delay);
        } else {
          // ── DEAD LETTER ──
          console.log(`  [${queue}] ✗ Max attempts reached → DLQ: ${config.dlq}`);

          this.channel.sendToQueue(config.dlq, msg.content, {
            persistent: true,
            headers: {
              ...headers,
              'x-origin-queue': queue,
              'x-origin-routing-key': routingKey,
              'x-failure-reason': errorMsg,
              'x-failed-at': new Date().toISOString(),
              'x-total-attempts': attempt + 1,
            },
          });

          // Ack original — we've manually forwarded it to DLQ
          this.channel.ack(msg);
          console.log(`  [${queue}] → Moved to ${config.dlq}`);
        }
      }
    });

    console.log(`[CONSUMER] Listening on "${queue}"`);
  }
}
