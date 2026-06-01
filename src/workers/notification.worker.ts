import { EventConsumer } from '../infrastructure/consumer';
import { EventPublisher } from '../infrastructure/publisher';
import type { SendEmailCommand } from '../events/event-types';

/**
 * Notification Worker
 * ─────────────────────────────────────────────────────────────────────
 * Queue   : notification-queue
 * Binding : events.topic  [organization.member.invited]
 *                         [project.task.assigned]
 *                         [project.task.completed]
 *
 * On each event:
 *   1. Creates in-app notification (writes to notifications table)
 *   2. Publishes send.email COMMAND → commands.direct → email-queue
 *      → Email Worker picks it up and sends the email
 *
 * This demonstrates EVENT CHAINING:
 *   Domain Event → Notification Worker → Command → Email Worker
 *
 * ─── RETRY DEMO ──────────────────────────────────────────────────────
 * If taskId === 'task-FAIL', the handler throws intentionally.
 * Watch the console to see: fail → retry 1 → retry 2 → DLQ
 */
export class NotificationWorker {
  constructor(
    private readonly consumer: EventConsumer,
    private readonly publisher: EventPublisher,
  ) {}

  async start(): Promise<void> {
    await this.consumer.consume(
      'notification-queue',
      async (payload, routingKey) => {
        console.log(`  [NOTIFICATION WORKER] Processing: ${routingKey}`);

        // ── DEMO: simulate a failure for retry/DLQ demonstration ──
        if (payload['taskId'] === 'task-FAIL') {
          throw new Error(`Simulated processing failure for taskId="${String(payload['taskId'])}"`);
        }

        switch (routingKey) {
          case 'organization.member.invited': {
            const invitedEmail = String(payload['invitedEmail'] ?? '');
            const invitedBy = String(payload['invitedBy'] ?? '');
            const orgId = String(payload['organizationId'] ?? '');
            const role = String(payload['role'] ?? 'member');

            console.log(`  [NOTIFICATION WORKER] → In-app: "${invitedEmail}" invited to org ${orgId}`);
            console.log('  [NOTIFICATION WORKER] → Written to notifications table (simulated)');

            // Chain: publish send.email command to Email Worker
            const cmd: SendEmailCommand = {
              command: 'send.email',
              timestamp: new Date().toISOString(),
              to: invitedEmail,
              subject: `You've been invited to join ${orgId}`,
              body: `${invitedBy} invited you as ${role}. Click here to accept.`,
              triggeredBy: routingKey,
            };
            this.publisher.publishCommand('send.email', cmd as unknown as Record<string, unknown>);
            console.log('  [NOTIFICATION WORKER] → Published command: send.email');
            break;
          }

          case 'project.task.assigned': {
            const assigneeEmail = String(payload['assigneeEmail'] ?? '');
            const assigneeId = String(payload['assigneeId'] ?? '');
            const taskId = String(payload['taskId'] ?? '');
            const assignedBy = String(payload['assignedBy'] ?? '');

            console.log(`  [NOTIFICATION WORKER] → In-app: Task ${taskId} assigned to ${assigneeId}`);
            console.log('  [NOTIFICATION WORKER] → Written to notifications table (simulated)');

            const cmd: SendEmailCommand = {
              command: 'send.email',
              timestamp: new Date().toISOString(),
              to: assigneeEmail,
              subject: `New task assigned: ${taskId}`,
              body: `${assignedBy} assigned you task "${taskId}". Log in to view details.`,
              triggeredBy: routingKey,
            };
            this.publisher.publishCommand('send.email', cmd as unknown as Record<string, unknown>);
            console.log('  [NOTIFICATION WORKER] → Published command: send.email');
            break;
          }

          case 'project.task.completed': {
            const taskId = String(payload['taskId'] ?? '');
            const completedBy = String(payload['completedBy'] ?? '');

            console.log(`  [NOTIFICATION WORKER] → In-app: Task ${taskId} completed by ${completedBy}`);
            console.log('  [NOTIFICATION WORKER] → Written to notifications table (simulated)');
            // No email for task completion in this demo
            break;
          }

          default:
            console.log(`  [NOTIFICATION WORKER] Unknown routing key: ${routingKey}`);
        }
      }
    );

    console.log(
      '[NOTIFICATION WORKER] Ready — bound to: organization.member.invited | project.task.assigned | project.task.completed\n'
    );
  }
}
