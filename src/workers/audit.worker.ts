import { EventConsumer } from '../infrastructure/consumer';

/**
 * Audit Worker
 * ─────────────────────────────────────────────────────────────────────
 * Queue   : audit-log-queue
 * Binding : events.topic  [#]  ← every single event
 *
 * Receives ALL domain events and logs them.
 * In production: writes to audit_logs table.
 *
 * Because it uses the # wildcard, it picks up:
 *   auth.user.created, organization.created, project.task.assigned,
 *   crm.contact.created, chat.message.sent, document.uploaded — everything.
 */
export class AuditWorker {
  constructor(private readonly consumer: EventConsumer) {}

  async start(): Promise<void> {
    await this.consumer.consume(
      'audit-log-queue',
      async (payload, routingKey, headers) => {
        const retryAttempt = Number(headers['x-retry-attempt'] ?? 0);
        const retryNote = retryAttempt > 0 ? `  ← RETRIED (attempt ${retryAttempt})` : '';

        console.log('  ┌─ [AUDIT WORKER] ────────────────────────────────────');
        console.log(`  │  event     : ${routingKey}${retryNote}`);
        console.log(`  │  timestamp : ${String(payload['timestamp'] ?? 'n/a')}`);
        console.log(`  │  payload   : ${JSON.stringify(payload)}`);
        console.log('  └────────────────────────────────────────────────────');
        console.log('  [AUDIT] → Written to audit_logs (simulated)');
      }
    );

    console.log('[AUDIT WORKER] Ready — bound to events.topic with routing key "#"\n');
  }
}
