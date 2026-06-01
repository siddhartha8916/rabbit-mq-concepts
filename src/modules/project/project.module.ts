import { EventPublisher } from '../../infrastructure/publisher';
import type {
  ProjectCreatedEvent,
  ProjectTaskCreatedEvent,
  ProjectTaskAssignedEvent,
  ProjectTaskCompletedEvent,
} from '../../events/event-types';

/**
 * Project Module
 * Simulates: POST /projects  POST /tasks  PATCH /tasks/:id/assign  PATCH /tasks/:id/complete
 *
 * project.created         → audit only
 * project.task.created    → audit only
 * project.task.assigned   → audit + notification (→ send.email)
 * project.task.completed  → audit + notification
 */
export class ProjectModule {
  constructor(private readonly publisher: EventPublisher) {}

  createProject(data: { projectId: string; name: string; organizationId: string; createdBy: string }): void {
    console.log(`[PROJECT] POST /projects  →  name=${data.name}`);
    console.log('[PROJECT] Saved to projects table (simulated)');

    const event: ProjectCreatedEvent = {
      eventType: 'project.created',
      timestamp: new Date().toISOString(),
      ...data,
    };
    this.publisher.publishEvent(event);
  }

  createTask(data: { taskId: string; projectId: string; title: string; createdBy: string }): void {
    console.log(`[PROJECT] POST /tasks  →  title="${data.title}"`);
    console.log('[PROJECT] Saved to tasks table (simulated)');

    const event: ProjectTaskCreatedEvent = {
      eventType: 'project.task.created',
      timestamp: new Date().toISOString(),
      ...data,
    };
    this.publisher.publishEvent(event);
  }

  assignTask(data: {
    taskId: string;
    projectId: string;
    assigneeId: string;
    assigneeEmail: string;
    assignedBy: string;
  }): void {
    console.log(`[PROJECT] PATCH /tasks/${data.taskId}/assign  →  assignee=${data.assigneeEmail}`);
    console.log('[PROJECT] Updated tasks.assignee_id (simulated)');

    const event: ProjectTaskAssignedEvent = {
      eventType: 'project.task.assigned',
      timestamp: new Date().toISOString(),
      ...data,
    };
    this.publisher.publishEvent(event);
  }

  completeTask(data: { taskId: string; projectId: string; completedBy: string }): void {
    console.log(`[PROJECT] PATCH /tasks/${data.taskId}/complete  →  completedBy=${data.completedBy}`);
    console.log('[PROJECT] Updated tasks.status=completed (simulated)');

    const event: ProjectTaskCompletedEvent = {
      eventType: 'project.task.completed',
      timestamp: new Date().toISOString(),
      ...data,
    };
    this.publisher.publishEvent(event);
  }
}
