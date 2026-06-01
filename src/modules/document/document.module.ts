import { EventPublisher } from '../../infrastructure/publisher';
import type { DocumentUploadedEvent } from '../../events/event-types';

/**
 * Document Module
 * Simulates: POST /documents
 *
 * document.uploaded → audit + document-processing-queue
 *   Document worker runs: thumbnail → OCR → metadata extraction
 */
export class DocumentModule {
  constructor(private readonly publisher: EventPublisher) {}

  uploadDocument(data: {
    documentId: string;
    filename: string;
    mimeType: string;
    uploadedBy: string;
    sizeBytes: number;
  }): void {
    console.log(`[DOCUMENT] POST /documents  →  filename=${data.filename}`);
    console.log('[DOCUMENT] Saved file to object storage (simulated)');
    console.log('[DOCUMENT] Saved record to documents table (simulated)');

    const event: DocumentUploadedEvent = {
      eventType: 'document.uploaded',
      timestamp: new Date().toISOString(),
      ...data,
    };
    this.publisher.publishEvent(event);
  }
}
