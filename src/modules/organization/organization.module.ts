import { EventPublisher } from '../../infrastructure/publisher';
import type { OrganizationCreatedEvent, OrganizationMemberInvitedEvent } from '../../events/event-types';

/**
 * Organization Module
 * Simulates: POST /organizations  POST /organizations/:id/invite
 *
 * organization.created        → only audit receives it
 * organization.member.invited → audit + notification receive it
 *   Notification worker creates in-app notification + publishes send.email
 */
export class OrganizationModule {
  constructor(private readonly publisher: EventPublisher) {}

  createOrganization(data: { organizationId: string; name: string; createdBy: string }): void {
    console.log(`[ORG] POST /organizations  →  name=${data.name}`);
    console.log('[ORG] Saved to organizations table (simulated)');

    const event: OrganizationCreatedEvent = {
      eventType: 'organization.created',
      timestamp: new Date().toISOString(),
      ...data,
    };

    this.publisher.publishEvent(event);
  }

  inviteMember(data: {
    organizationId: string;
    invitedEmail: string;
    invitedBy: string;
    role: string;
  }): void {
    console.log(`[ORG] POST /organizations/${data.organizationId}/invite  →  invitedEmail=${data.invitedEmail}`);
    console.log('[ORG] Saved invitation to organization_members table (simulated)');

    const event: OrganizationMemberInvitedEvent = {
      eventType: 'organization.member.invited',
      timestamp: new Date().toISOString(),
      ...data,
    };

    this.publisher.publishEvent(event);
  }
}
