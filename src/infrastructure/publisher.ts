import type { Channel } from 'amqplib';
import type { DomainEvent } from '../events/event-types';

/**
 * EventPublisher
 *
 * Thin wrapper around amqplib's channel.publish().
 *
 * Two publish methods:
 *   publishEvent   → events.topic exchange  (domain events, fan-out via pattern matching)
 *   publishCommand → commands.direct exchange (targeted commands, exact routing key match)
 *
 * Why separate exchanges?
 *   Events  = "something happened" — multiple consumers can react
 *   Commands = "do this specific thing" — goes to exactly one handler
 */
export class EventPublisher {
  constructor(private readonly channel: Channel) {}

  /**
   * Publish a domain event to the topic exchange.
   *
   * The event's `eventType` IS the routing key.
   * RabbitMQ routes it to all queues whose binding pattern matches.
   *
   * Example routing:
   *   "auth.user.created"       → audit-log-queue (matches #)
   *   "project.task.assigned"   → audit-log-queue (matches #) + notification-queue (exact match)
   *   "document.uploaded"       → audit-log-queue (matches #) + document-processing-queue (exact match)
   */
  publishEvent(event: DomainEvent): void {
    const routingKey = event.eventType;
    const content = Buffer.from(JSON.stringify(event as unknown as Record<string, unknown>));

    this.channel.publish('events.topic', routingKey, content, {
      persistent: true,        // Message survives broker restart
      contentType: 'application/json',
      timestamp: Math.floor(Date.now() / 1000),
    });

    console.log(`  [→ events.topic]   routing_key="${routingKey}"`);
  }

  /**
   * Publish a command to the direct exchange.
   *
   * Commands go to exactly ONE queue — whichever queue is bound to this routing key.
   * "send.email" → email-queue only.
   */
  publishCommand(routingKey: string, payload: Record<string, unknown>): void {
    const content = Buffer.from(JSON.stringify(payload));

    this.channel.publish('commands.direct', routingKey, content, {
      persistent: true,
      contentType: 'application/json',
    });

    console.log(`  [→ commands.direct] routing_key="${routingKey}"`);
  }
}
