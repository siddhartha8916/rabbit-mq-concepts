import { EventConsumer } from '../infrastructure/consumer';

/**
 * Document Processing Worker
 * ─────────────────────────────────────────────────────────────────────
 * Queue   : document-processing-queue
 * Binding : events.topic  [document.uploaded]
 *
 * Runs a multi-step processing pipeline on every uploaded document:
 *   1. Thumbnail generation
 *   2. OCR text extraction
 *   3. Metadata extraction
 *
 * Results written to document_metadata table (simulated).
 *
 * This demonstrates how a single event can trigger a multi-step
 * background job completely decoupled from the HTTP request.
 */
export class DocumentProcessingWorker {
  constructor(private readonly consumer: EventConsumer) {}

  async start(): Promise<void> {
    await this.consumer.consume(
      'document-processing-queue',
      async (payload) => {
        const filename = String(payload['filename'] ?? 'unknown');
        const mimeType = String(payload['mimeType'] ?? '');
        const sizeBytes = Number(payload['sizeBytes'] ?? 0);
        const documentId = String(payload['documentId'] ?? '');

        console.log(`  [DOC WORKER] Starting pipeline for: ${filename} (${documentId})`);

        // Step 1: Thumbnail
        await step('Generating thumbnail', 200);
        console.log(`  [DOC WORKER] ✓ Thumbnail: ${filename}.thumb.jpg`);

        // Step 2: OCR
        await step('Running OCR (text extraction)', 400);
        console.log(`  [DOC WORKER] ✓ OCR: extracted 3 pages, 1,240 words (simulated)`);

        // Step 3: Metadata
        await step('Extracting metadata', 150);
        console.log(`  [DOC WORKER] ✓ Metadata: { mimeType: "${mimeType}", size: ${sizeBytes} bytes }`);

        console.log(`  [DOC WORKER] → Written to document_metadata (simulated)`);
      }
    );

    console.log('[DOC WORKER] Ready — bound to: events.topic [document.uploaded]\n');
  }
}

async function step(label: string, delayMs: number): Promise<void> {
  console.log(`  [DOC WORKER] ⏳ ${label}...`);
  await new Promise<void>(resolve => setTimeout(resolve, delayMs));
}
