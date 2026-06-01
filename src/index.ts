/**
 * RabbitMQ SaaS Demo — Entry Point
 * ─────────────────────────────────────────────────────────────────────
 * Demonstrates 5 event flows:
 *
 *   Flow 1: User Registration
 *   Flow 2: Organization Member Invite
 *   Flow 3: Task Assignment
 *   Flow 4: Document Upload
 *   Flow 5: Retry + Dead Letter Queue (intentional failure)
 *
 * Run:
 *   docker compose up -d
 *   npm start
 *
 * Watch queues at http://localhost:15672 (guest/guest)
 */

import { connect, disconnect } from './infrastructure/connection';
import { setupTopology } from './infrastructure/topology';
import { EventPublisher } from './infrastructure/publisher';
import { EventConsumer } from './infrastructure/consumer';

import { AuthModule } from './modules/auth/auth.module';
import { OrganizationModule } from './modules/organization/organization.module';
import { ProjectModule } from './modules/project/project.module';
import { CrmModule } from './modules/crm/crm.module';
import { ChatModule } from './modules/chat/chat.module';
import { DocumentModule } from './modules/document/document.module';

import { AuditWorker } from './workers/audit.worker';
import { NotificationWorker } from './workers/notification.worker';
import { EmailWorker } from './workers/email.worker';
import { DocumentProcessingWorker } from './workers/document-processing.worker';

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function banner(title: string, description: string): void {
  const line = '═'.repeat(60);
  console.log(`\n\n${line}`);
  console.log(`  ${title}`);
  console.log(`  ${description}`);
  console.log(line + '\n');
}

async function main(): Promise<void> {
  console.log('╔════════════════════════════════════════════════════════════╗');
  console.log('║     RabbitMQ Event-Driven Architecture Demo               ║');
  console.log('║     Modular Monolith — console.log based                  ║');
  console.log('╚════════════════════════════════════════════════════════════╝\n');

  // ── 1. Connect ──────────────────────────────────────────────────────
  const channel = await connect();

  // ── 2. Setup Exchanges + Queues + Bindings ──────────────────────────
  await setupTopology(channel);

  // ── 3. Instantiate infrastructure ───────────────────────────────────
  const publisher = new EventPublisher(channel);
  const consumer = new EventConsumer(channel);

  // ── 4. Instantiate domain modules (they publish events) ─────────────
  const auth = new AuthModule(publisher);
  const org = new OrganizationModule(publisher);
  const project = new ProjectModule(publisher);
  const crm = new CrmModule(publisher);
  const chat = new ChatModule(publisher);
  const docs = new DocumentModule(publisher);

  // ── 5. Start workers (they consume events) ──────────────────────────
  console.log('[BOOTSTRAP] Registering consumers...\n');
  const auditWorker = new AuditWorker(consumer);
  const notifWorker = new NotificationWorker(consumer, publisher);
  const emailWorker = new EmailWorker(consumer);
  const docWorker = new DocumentProcessingWorker(consumer);

  await auditWorker.start();
  await notifWorker.start();
  await emailWorker.start();
  await docWorker.start();

  // Small pause — ensure all consumers have registered with broker
  await sleep(300);

  // ════════════════════════════════════════════════════════════════════
  //  FLOW 1: User Registration
  //
  //  auth.user.created → audit-log-queue
  //                     (notification-queue does NOT have this binding)
  //
  //  Routing key "auth.user.created" matches:
  //    #  → audit-log-queue            ✓ RECEIVES
  //    organization.member.invited     ✗ no match
  //    project.task.assigned           ✗ no match
  //    document.uploaded               ✗ no match
  // ════════════════════════════════════════════════════════════════════
  banner('FLOW 1: User Registration', 'auth.user.created → [audit]');

  auth.registerUser({ userId: 'user-001', email: 'alice@example.com', name: 'Alice Smith' });

  await sleep(1500);

  // ════════════════════════════════════════════════════════════════════
  //  FLOW 2: Organization Member Invite
  //
  //  organization.created        → audit only
  //  organization.member.invited → audit + notification
  //                                notification → send.email → email worker
  //
  //  Routing key "organization.member.invited" matches:
  //    #                              → audit-log-queue             ✓
  //    organization.member.invited    → notification-queue          ✓
  // ════════════════════════════════════════════════════════════════════
  banner(
    'FLOW 2: Organization Invite',
    'organization.member.invited → [audit] [notification → send.email → email]'
  );

  org.createOrganization({ organizationId: 'org-001', name: 'Acme Corp', createdBy: 'user-001' });

  await sleep(1000);

  org.inviteMember({
    organizationId: 'org-001',
    invitedEmail: 'bob@example.com',
    invitedBy: 'alice@example.com',
    role: 'member',
  });

  await sleep(2500);

  // ════════════════════════════════════════════════════════════════════
  //  FLOW 3: Task Assignment
  //
  //  project.created         → audit only
  //  project.task.created    → audit only
  //  project.task.assigned   → audit + notification + (email via chain)
  //  project.task.completed  → audit + notification
  // ════════════════════════════════════════════════════════════════════
  banner(
    'FLOW 3: Task Assignment',
    'project.task.assigned → [audit] [notification → send.email → email]'
  );

  project.createProject({
    projectId: 'proj-001',
    name: 'Website Redesign',
    organizationId: 'org-001',
    createdBy: 'user-001',
  });

  await sleep(800);

  project.createTask({
    taskId: 'task-001',
    projectId: 'proj-001',
    title: 'Design homepage mockup',
    createdBy: 'user-001',
  });

  await sleep(800);

  project.assignTask({
    taskId: 'task-001',
    projectId: 'proj-001',
    assigneeId: 'user-002',
    assigneeEmail: 'bob@example.com',
    assignedBy: 'user-001',
  });

  await sleep(2000);

  project.completeTask({ taskId: 'task-001', projectId: 'proj-001', completedBy: 'user-002' });

  await sleep(2000);

  // ════════════════════════════════════════════════════════════════════
  //  FLOW 4: Document Upload
  //
  //  document.uploaded → audit + document-processing-queue
  //
  //  Routing key "document.uploaded" matches:
  //    #                → audit-log-queue                 ✓
  //    document.uploaded→ document-processing-queue       ✓
  // ════════════════════════════════════════════════════════════════════
  banner(
    'FLOW 4: Document Upload',
    'document.uploaded → [audit] [document-processing: thumbnail → OCR → metadata]'
  );

  docs.uploadDocument({
    documentId: 'doc-001',
    filename: 'contract.pdf',
    mimeType: 'application/pdf',
    uploadedBy: 'user-001',
    sizeBytes: 1_048_576,
  });

  await sleep(3000);

  // ════════════════════════════════════════════════════════════════════
  //  FLOW 5: Retry + Dead Letter Queue
  //
  //  Publishes project.task.assigned with taskId="task-FAIL".
  //  The Notification Worker throws for this taskId (simulated failure).
  //
  //  Watch:
  //    attempt 1 fails → retry scheduled (2s)
  //    attempt 2 fails → retry scheduled (4s)
  //    attempt 3 fails → moved to notification.dlq
  //
  //  The audit worker STILL receives every attempt (# wildcard).
  // ════════════════════════════════════════════════════════════════════
  banner(
    'FLOW 5: Retry + Dead Letter Queue',
    'task-FAIL triggers intentional failure → retry x2 → notification.dlq'
  );
  console.log('  Watch for: [RETRY], [CONSUMER ✗], and final DLQ move\n');

  project.assignTask({
    taskId: 'task-FAIL',          // triggers intentional error in notification worker
    projectId: 'proj-001',
    assigneeId: 'user-002',
    assigneeEmail: 'fail@example.com',
    assignedBy: 'user-001',
  });

  // Wait long enough for all retries:
  //   attempt 0 fails → retry in 2s
  //   attempt 1 fails → retry in 4s
  //   attempt 2 fails → DLQ
  //   total: ~8s + processing overhead
  await sleep(12_000);

  // ════════════════════════════════════════════════════════════════════
  //  FLOW 6: CRM + Chat (audit-only events)
  //
  //  These routing keys don't match any consumer other than audit.
  //  Demonstrates how events you don't act on still get logged.
  // ════════════════════════════════════════════════════════════════════
  banner(
    'FLOW 6: CRM + Chat Events',
    'crm.* and chat.* → [audit only] — no other queue has these bindings'
  );

  crm.createContact({
    contactId: 'contact-001',
    email: 'prospect@startup.io',
    name: 'Charlie Brown',
    createdBy: 'user-001',
  });

  await sleep(600);

  crm.createDeal({
    dealId: 'deal-001',
    contactId: 'contact-001',
    value: 50_000,
    createdBy: 'user-001',
  });

  await sleep(600);

  chat.sendMessage({
    messageId: 'msg-001',
    conversationId: 'conv-001',
    senderId: 'user-001',
    content: 'Hey team, the contract is uploaded!',
  });

  await sleep(2000);

  // ── Done ─────────────────────────────────────────────────────────────
  console.log('\n\n═══════════════════════════════════════════════════════════');
  console.log('  All demo flows complete.');
  console.log('');
  console.log('  RabbitMQ Management UI → http://localhost:15672');
  console.log('  Login: guest / guest');
  console.log('');
  console.log('  Check:');
  console.log('    Queues tab  → see message rates + depths');
  console.log('    notification.dlq → contains the task-FAIL message');
  console.log('    Exchanges tab → see events.topic and commands.direct bindings');
  console.log('═══════════════════════════════════════════════════════════\n');
  console.log('  Press Ctrl+C to stop.\n');

  // Graceful shutdown on SIGINT
  process.on('SIGINT', async () => {
    console.log('\n[SHUTDOWN] Closing connections...');
    await disconnect();
    process.exit(0);
  });
}

main().catch(err => {
  console.error('[FATAL]', err);
  process.exit(1);
});
