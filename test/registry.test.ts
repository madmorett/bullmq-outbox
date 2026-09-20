import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { MemoryOutboxStore } from '../src/memory-store';
import { createOutbox } from '../src/outbox';
import type { MinimalQueue, OutboxEntry } from '../src/types';

class FakeQueue implements MinimalQueue {
  readonly name: string;
  readonly added: unknown[] = [];
  closed = false;

  constructor(name: string) {
    this.name = name;
  }

  async add(jobName: string, data: unknown, opts?: unknown): Promise<unknown> {
    this.added.push({ jobName, data, opts });
    return {};
  }

  async addBulk(jobs: { name: string; data: unknown; opts?: unknown }[]): Promise<unknown> {
    this.added.push(...jobs);
    return [];
  }

  async close(): Promise<void> {
    this.closed = true;
  }
}

const pending = (queueName: string): OutboxEntry => ({
  id: `entry-${queueName}`,
  queueName,
  jobName: 'job',
  data: {},
  createdAt: new Date().toISOString(),
  attempts: 0,
});

/**
 * The registry decides which entries this process replays. A stale entry —
 * a queue that was closed, or a per-tenant queue built by name and thrown
 * away — turns `skipped` into `failed` and burns attempts on entries another
 * process owns. So closing must leave the registry.
 */
describe('registry', () => {
  it('a queue built by queueClass leaves the registry when closed', async () => {
    const store = new MemoryOutboxStore();
    await store.save(pending('emails'));
    const outbox = createOutbox({ store });
    const Queue = outbox.queueClass(FakeQueue);
    const queue = new Queue('emails') as FakeQueue;

    await queue.close();

    const result = await outbox.flush();
    assert.equal(result.skipped, 1, 'a closed queue is nobody\'s to drain');
    assert.equal(queue.added.length, 0);
    assert.equal(queue.closed, true, 'the real close still ran');
  });

  it('a wrapped queue leaves the registry when closed', async () => {
    const store = new MemoryOutboxStore();
    await store.save(pending('emails'));
    const outbox = createOutbox({ store });
    const raw = new FakeQueue('emails');
    const wrapped = outbox.wrapQueue(raw);

    await wrapped.close!();

    const result = await outbox.flush();
    assert.equal(result.skipped, 1);
    assert.equal(raw.closed, true);
  });

  it('closing an old instance does not evict a newer one under the same name', async () => {
    // Per-tenant queues are re-created by name. The registry must follow the
    // live instance, not the first one that happened to be constructed.
    const store = new MemoryOutboxStore();
    await store.save(pending('emails'));
    const outbox = createOutbox({ store });
    const Queue = outbox.queueClass(FakeQueue);
    const old = new Queue('emails') as FakeQueue;
    const current = new Queue('emails') as FakeQueue;

    await old.close();

    const result = await outbox.flush();
    assert.equal(result.requeued, 1, 'the live instance is still registered');
    assert.equal(current.added.length, 1);
    assert.equal(old.added.length, 0);
  });

  it('unregisterQueue makes entries skipped again', async () => {
    const store = new MemoryOutboxStore();
    await store.save(pending('emails'));
    const outbox = createOutbox({ store });
    const queue = new FakeQueue('emails');
    outbox.registerQueue(queue);

    outbox.unregisterQueue('emails');

    const result = await outbox.flush();
    assert.equal(result.skipped, 1);
    assert.equal(queue.added.length, 0);
  });

  it('a queue without close() still wraps and captures normally', async () => {
    const store = new MemoryOutboxStore();
    const outbox = createOutbox({ store });
    const minimal: MinimalQueue = {
      name: 'emails',
      async add() {
        throw new Error('OOM');
      },
      async addBulk() {
        return [];
      },
    };
    const wrapped = outbox.wrapQueue(minimal);

    await assert.rejects(() => wrapped.add('welcome', {}));
    assert.equal(store.pending().length, 1);
    assert.equal(wrapped.close, undefined, 'nothing is invented on the queue');
  });
});
