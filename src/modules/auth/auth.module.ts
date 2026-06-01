import { EventPublisher } from '../../infrastructure/publisher';
import type { AuthUserCreatedEvent } from '../../events/event-types';

/**
 * Auth Module
 * Simulates: POST /auth/register  POST /auth/login
 *
 * On register → publishes auth.user.created
 *   Audit worker receives it (# binding)
 *   Notification worker does NOT receive it (not in its binding list)
 *   → Notification worker would publish send.email if it received it,
 *     but in this design auth events trigger emails a different way
 *     (see index.ts for the full flow demonstration)
 */
export class AuthModule {
  constructor(private readonly publisher: EventPublisher) {}

  registerUser(data: { userId: string; email: string; name: string }): void {
    console.log(`[AUTH] POST /auth/register  →  email=${data.email}`);
    console.log('[AUTH] Saving user to users table... (simulated)');
    console.log('[AUTH] Hashing password... (simulated)');

    const event: AuthUserCreatedEvent = {
      eventType: 'auth.user.created',
      timestamp: new Date().toISOString(),
      ...data,
    };

    this.publisher.publishEvent(event);
  }

  login(data: { email: string }): void {
    console.log(`[AUTH] POST /auth/login  →  email=${data.email}`);
    console.log('[AUTH] Credentials validated (simulated) — no event published for login');
  }
}
