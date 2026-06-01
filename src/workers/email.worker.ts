import { EventConsumer } from '../infrastructure/consumer';

/**
 * Email Worker
 * ─────────────────────────────────────────────────────────────────────
 * Queue    : email-queue
 * Binding  : commands.direct  [send.email]
 *
 * This worker ONLY listens on the COMMANDS exchange, NOT on events.topic.
 * It never receives domain events directly.
 *
 * Flow:
 *   Notification Worker  →  publishCommand("send.email")  →  commands.direct
 *                        →  email-queue  →  Email Worker
 *
 * This demonstrates the COMMAND pattern:
 *   - Commands are imperative ("send this email")
 *   - Exactly one consumer handles each command
 *   - The sender doesn't care about event-to-queue routing — it just issues the command
 *
 * In production: call SendGrid / SES / Postmark here.
 */
export class EmailWorker {
  constructor(private readonly consumer: EventConsumer) {}

  async start(): Promise<void> {
    await this.consumer.consume(
      'email-queue',
      async (payload, routingKey) => {
        const to = String(payload['to'] ?? '');
        const subject = String(payload['subject'] ?? '');
        const body = String(payload['body'] ?? '');
        const triggeredBy = String(payload['triggeredBy'] ?? 'unknown');

        console.log(`  [EMAIL WORKER] Processing command: ${routingKey}`);
        console.log(`  [EMAIL WORKER]   To         : ${to}`);
        console.log(`  [EMAIL WORKER]   Subject    : ${subject}`);
        console.log(`  [EMAIL WORKER]   Body       : ${body}`);
        console.log(`  [EMAIL WORKER]   TriggeredBy: ${triggeredBy}`);

        // Simulate email provider call (e.g. POST https://api.sendgrid.com/v3/mail/send)
        await simulateEmailProviderCall(to);

        console.log(`  [EMAIL WORKER] ✓ Email delivered to ${to} (simulated)`);
      }
    );

    console.log('[EMAIL WORKER] Ready — bound to: commands.direct [send.email]\n');
  }
}

async function simulateEmailProviderCall(to: string): Promise<void> {
  // Simulate network latency to email provider
  await new Promise<void>(resolve => setTimeout(resolve, 150));
  console.log(`  [EMAIL WORKER] → API call to email provider for ${to} ... 200 OK (simulated)`);
}
