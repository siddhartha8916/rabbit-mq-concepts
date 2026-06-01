import { EventPublisher } from '../../infrastructure/publisher';
import type { CrmContactCreatedEvent, CrmDealCreatedEvent } from '../../events/event-types';

/**
 * CRM Module
 * Simulates: POST /contacts  POST /deals
 *
 * crm.contact.created → audit only (no notification binding)
 * crm.deal.created    → audit only
 */
export class CrmModule {
  constructor(private readonly publisher: EventPublisher) {}

  createContact(data: { contactId: string; email: string; name: string; createdBy: string }): void {
    console.log(`[CRM] POST /contacts  →  name=${data.name}`);
    console.log('[CRM] Saved to contacts table (simulated)');

    const event: CrmContactCreatedEvent = {
      eventType: 'crm.contact.created',
      timestamp: new Date().toISOString(),
      ...data,
    };
    this.publisher.publishEvent(event);
  }

  createDeal(data: { dealId: string; contactId: string; value: number; createdBy: string }): void {
    console.log(`[CRM] POST /deals  →  value=$${data.value}`);
    console.log('[CRM] Saved to deals table (simulated)');

    const event: CrmDealCreatedEvent = {
      eventType: 'crm.deal.created',
      timestamp: new Date().toISOString(),
      ...data,
    };
    this.publisher.publishEvent(event);
  }
}
