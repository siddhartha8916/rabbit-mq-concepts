import { EventPublisher } from '../../infrastructure/publisher';
import type { ChatMessageSentEvent } from '../../events/event-types';

/**
 * Chat Module
 * Simulates: POST /messages
 *
 * chat.message.sent → audit only
 */
export class ChatModule {
  constructor(private readonly publisher: EventPublisher) {}

  sendMessage(data: { messageId: string; conversationId: string; senderId: string; content: string }): void {
    console.log(`[CHAT] POST /messages  →  sender=${data.senderId}`);
    console.log('[CHAT] Saved to messages table (simulated)');

    const event: ChatMessageSentEvent = {
      eventType: 'chat.message.sent',
      timestamp: new Date().toISOString(),
      ...data,
    };
    this.publisher.publishEvent(event);
  }
}
