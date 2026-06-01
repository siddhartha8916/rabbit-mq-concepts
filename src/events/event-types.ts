// ─────────────────────────────────────────────────────────────────────────────
// Domain Event Types
// ─────────────────────────────────────────────────────────────────────────────
// Every event extends DomainEvent.
// eventType IS the RabbitMQ routing key (e.g. "auth.user.created").
// ─────────────────────────────────────────────────────────────────────────────

export interface DomainEvent {
  eventType: string;
  timestamp: string;
}

// ── Auth ──────────────────────────────────────────────────────────────────────

export interface AuthUserCreatedEvent extends DomainEvent {
  eventType: 'auth.user.created';
  userId: string;
  email: string;
  name: string;
}

// ── Organization ──────────────────────────────────────────────────────────────

export interface OrganizationCreatedEvent extends DomainEvent {
  eventType: 'organization.created';
  organizationId: string;
  name: string;
  createdBy: string;
}

export interface OrganizationMemberInvitedEvent extends DomainEvent {
  eventType: 'organization.member.invited';
  organizationId: string;
  invitedEmail: string;
  invitedBy: string;
  role: string;
}

// ── Project ───────────────────────────────────────────────────────────────────

export interface ProjectCreatedEvent extends DomainEvent {
  eventType: 'project.created';
  projectId: string;
  name: string;
  organizationId: string;
  createdBy: string;
}

export interface ProjectTaskCreatedEvent extends DomainEvent {
  eventType: 'project.task.created';
  taskId: string;
  projectId: string;
  title: string;
  createdBy: string;
}

export interface ProjectTaskAssignedEvent extends DomainEvent {
  eventType: 'project.task.assigned';
  taskId: string;
  projectId: string;
  assigneeId: string;
  assigneeEmail: string;
  assignedBy: string;
}

export interface ProjectTaskCompletedEvent extends DomainEvent {
  eventType: 'project.task.completed';
  taskId: string;
  projectId: string;
  completedBy: string;
}

// ── CRM ───────────────────────────────────────────────────────────────────────

export interface CrmContactCreatedEvent extends DomainEvent {
  eventType: 'crm.contact.created';
  contactId: string;
  email: string;
  name: string;
  createdBy: string;
}

export interface CrmDealCreatedEvent extends DomainEvent {
  eventType: 'crm.deal.created';
  dealId: string;
  contactId: string;
  value: number;
  createdBy: string;
}

// ── Chat ──────────────────────────────────────────────────────────────────────

export interface ChatMessageSentEvent extends DomainEvent {
  eventType: 'chat.message.sent';
  messageId: string;
  conversationId: string;
  senderId: string;
  content: string;
}

// ── Document ──────────────────────────────────────────────────────────────────

export interface DocumentUploadedEvent extends DomainEvent {
  eventType: 'document.uploaded';
  documentId: string;
  filename: string;
  mimeType: string;
  uploadedBy: string;
  sizeBytes: number;
}

// ─────────────────────────────────────────────────────────────────────────────
// Command Types (sent to commands.direct exchange, not events.topic)
// ─────────────────────────────────────────────────────────────────────────────

export interface SendEmailCommand {
  command: 'send.email';
  timestamp: string;
  to: string;
  subject: string;
  body: string;
  triggeredBy: string; // Which event triggered this command
}
