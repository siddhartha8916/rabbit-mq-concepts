import amqp from 'amqplib';
import type { Channel } from 'amqplib';

const RABBITMQ_URL = process.env.RABBITMQ_URL ?? 'amqp://guest:guest@localhost:5672';

// amqplib.connect() returns ChannelModel (renamed from Connection in newer versions)
type AmqpConnection = Awaited<ReturnType<typeof amqp.connect>>;

let connection: AmqpConnection | null = null;
let channel: Channel | null = null;

/**
 * Connect to RabbitMQ with automatic retry.
 *
 * prefetch(1) = each consumer gets at most 1 unacknowledged message at a time.
 * This prevents a single slow consumer from hoarding all messages.
 */
export async function connect(maxRetries = 5, retryDelayMs = 3000): Promise<Channel> {
  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    try {
      console.log(`[RABBITMQ] Connecting (attempt ${attempt}/${maxRetries})...`);
      const conn = await amqp.connect(RABBITMQ_URL);
      connection = conn;
      channel = await conn.createChannel();

      // Only process 1 message at a time per consumer (fair dispatch)
      await channel.prefetch(1);

      connection.on('error', (err: Error) => {
        console.error('[RABBITMQ] Connection error:', err.message);
      });
      connection.on('close', () => {
        console.log('[RABBITMQ] Connection closed');
      });

      console.log('[RABBITMQ] Connected successfully\n');
      return channel;
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      console.error(`[RABBITMQ] Failed: ${msg}`);
      if (attempt < maxRetries) {
        console.log(`[RABBITMQ] Retrying in ${retryDelayMs / 1000}s...`);
        await sleep(retryDelayMs);
      }
    }
  }
  throw new Error('Could not connect to RabbitMQ after multiple attempts');
}

export function getChannel(): Channel {
  if (!channel) throw new Error('RabbitMQ not connected. Call connect() first.');
  return channel;
}

export async function disconnect(): Promise<void> {
  try {
    if (channel) await channel.close();
    if (connection) await connection.close();
    console.log('[RABBITMQ] Disconnected');
  } catch {
    // ignore errors during shutdown
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}
