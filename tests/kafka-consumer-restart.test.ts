import { getEventListeners } from 'node:events';
import type { Consumer, Kafka } from 'kafkajs';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { startKafkaConsumer } from '../src/infrastructure/kafka/consumer.js';

const GROUP_JOIN = 'consumer.group_join';
const CRASH = 'consumer.crash';
const RESTART_DELAY_MS = 1000;
const JOIN_TIMEOUT_MS = 70_000;
const STOP_DURING_RESTART_MS = 2000;

type Listener = (event: { payload: Record<string, unknown> }) => void;

function deferred(): { promise: Promise<void>; resolve: () => void } {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

/** What a consumer does when started: join, wait without joining, or have KafkaJS give up. */
type Behaviour =
  'join' | 'hang' | 'slow-join' | 'late-join' | 'give-up' | 'slow-connect' | 'refuse-connect';

/** Follows KafkaJS 2.2: a crash disconnects the consumer first, then reports `restart`. */
class FakeConsumer {
  readonly events = { GROUP_JOIN, CRASH };
  readonly connecting = deferred();
  readonly joinAnswer = deferred();
  /** Set to keep disconnect() pending, as when KafkaJS waits for a message to finish. */
  disconnecting: Promise<void> | undefined;
  private internalRestart: NodeJS.Timeout | undefined;
  connected = false;
  runs = 0;
  disconnects = 0;
  private readonly listeners = new Map<string, Listener[]>();

  constructor(private readonly behaviour: Behaviour) {}

  on(name: string, listener: Listener): void {
    this.listeners.set(name, [...(this.listeners.get(name) ?? []), listener]);
  }

  private emit(name: string, payload: Record<string, unknown>): void {
    for (const listener of this.listeners.get(name) ?? []) {
      listener({ payload });
    }
  }

  async connect(): Promise<void> {
    if (this.behaviour === 'refuse-connect') {
      throw new Error('connect ECONNREFUSED');
    }
    if (this.behaviour === 'slow-connect') {
      await this.connecting.promise;
    }
    this.connected = true;
  }

  async subscribe(): Promise<void> {}

  async run(): Promise<void> {
    this.runs += 1;
    if (this.behaviour === 'give-up') {
      this.crash(false);
    } else if (this.behaviour === 'slow-join') {
      // KafkaJS does not abort a pending join on disconnect. When the join fails later, it plans
      // its own restart, which would revive a stopped consumer unless it is disconnected again.
      await this.joinAnswer.promise;
      this.emit(CRASH, { restart: true, error: new Error('Closed connection') });
      this.internalRestart = setTimeout(() => {
        this.connected = true;
      }, 300);
    } else if (this.behaviour === 'late-join') {
      await this.joinAnswer.promise;
      this.connected = true;
      this.join();
    } else if (this.behaviour !== 'hang') {
      this.join();
    }
  }

  async disconnect(): Promise<void> {
    this.disconnects += 1;
    await this.disconnecting;
    this.connected = false;
    clearTimeout(this.internalRestart);
  }

  join(): void {
    this.emit(GROUP_JOIN, {});
  }

  /** With restart=true KafkaJS reconnects the same consumer by itself. */
  crash(restart: boolean): void {
    this.connected = restart;
    this.emit(CRASH, { restart, error: new Error('no group coordinator'), groupId: 'group' });
  }
}

/** Creates consumers that follow `script` in order. An unplanned consumer fails the test. */
function fakeKafka(script: Behaviour[]) {
  const consumers: FakeConsumer[] = [];
  const kafka = {
    consumer: () => {
      const behaviour = script[consumers.length];
      if (!behaviour) {
        throw new Error(`Unexpected consumer number ${consumers.length + 1}`);
      }
      const consumer = new FakeConsumer(behaviour);
      consumers.push(consumer);
      return consumer as unknown as Consumer;
    },
  } as unknown as Kafka;
  return {
    consumers,
    running: () => consumers.filter((consumer) => consumer.connected),
    start: () =>
      startKafkaConsumer({ kafka, groupId: 'group', topic: 'topic', onMessage: async () => {} }),
  };
}

const advance = (ms: number) => vi.advanceTimersByTimeAsync(ms);

/** G1-01: a consumer that KafkaJS abandons must not leave the worker alive but idle. */
describe('Kafka consumer restart', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('rejects at once and disconnects when KafkaJS gives up before the join', async () => {
    const fake = fakeKafka(['give-up']);
    const outcome = vi.fn();
    void fake.start().then(() => outcome('started'), outcome);
    await advance(0);
    expect(outcome).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ message: 'no group coordinator' }),
    );
    expect(fake.consumers[0]!.disconnects).toBeGreaterThan(0);
    await advance(JOIN_TIMEOUT_MS * 2);
    expect(fake.consumers).toHaveLength(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  it('still times out a join that never happens', async () => {
    const fake = fakeKafka(['hang']);
    const outcome = vi.fn();
    void fake.start().then(() => outcome('started'), outcome);
    await advance(JOIN_TIMEOUT_MS - 1);
    expect(outcome).not.toHaveBeenCalled();
    await advance(1);
    expect(outcome).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ message: expect.stringContaining('timeout') }),
    );
    expect(fake.running()).toHaveLength(0);
  });

  it('leaves crashes that KafkaJS restarts itself alone, before and after the join', async () => {
    const fake = fakeKafka(['hang']);
    const starting = fake.start();
    await advance(0);
    fake.consumers[0]!.crash(true);
    await advance(5000);
    fake.consumers[0]!.join();
    const handle = await starting;
    fake.consumers[0]!.crash(true);
    await advance(JOIN_TIMEOUT_MS * 2);
    expect(fake.consumers).toHaveLength(1);
    expect(fake.running()).toHaveLength(1);
    await handle.stop();
    expect(fake.running()).toHaveLength(0);
  });

  it('creates exactly one replacement, after a delay, when KafkaJS gives up later', async () => {
    const fake = fakeKafka(['join', 'join', 'join']);
    const handle = await fake.start();
    // The first replacement can be abandoned too, so check two rounds.
    for (const round of [1, 2]) {
      fake.consumers[round - 1]!.crash(false);
      await advance(RESTART_DELAY_MS - 1);
      expect(fake.consumers).toHaveLength(round);
      await advance(1);
      expect(fake.consumers).toHaveLength(round + 1);
      await advance(JOIN_TIMEOUT_MS * 2);
      expect(fake.consumers).toHaveLength(round + 1);
      expect(fake.running()).toEqual([fake.consumers[round]]);
      expect(fake.consumers[round]!.runs).toBe(1);
    }
    await handle.stop();
    expect(fake.running()).toHaveLength(0);
  });

  it('keeps replacing until one works, and then runs only that one', async () => {
    const fake = fakeKafka(['join', 'give-up', 'refuse-connect', 'hang', 'give-up', 'join']);
    const handle = await fake.start();
    fake.consumers[0]!.crash(false);
    await advance(RESTART_DELAY_MS * 3);
    expect(fake.consumers).toHaveLength(4);
    await advance(JOIN_TIMEOUT_MS + RESTART_DELAY_MS * 2);
    expect(fake.consumers).toHaveLength(6);
    await advance(JOIN_TIMEOUT_MS * 2);
    expect(fake.running()).toEqual([fake.consumers[5]]);
    await handle.stop();
    expect(fake.running()).toHaveLength(0);
  });

  it('does not keep listeners for replacements that failed or finished joining', async () => {
    const addListener = vi.spyOn(AbortSignal.prototype, 'addEventListener');
    const failures = 25;
    const fake = fakeKafka([
      'join',
      ...Array.from({ length: failures }, (_, index) => (index % 2 ? 'refuse-connect' : 'give-up')),
      'join',
    ] as Behaviour[]);
    const handle = await fake.start();
    fake.consumers[0]!.crash(false);
    await advance(RESTART_DELAY_MS * (failures + 1));
    expect(fake.running()).toEqual([fake.consumers[failures + 1]]);

    const signals = new Set(addListener.mock.contexts as AbortSignal[]);
    expect(signals.size).toBeGreaterThan(0);
    for (const signal of signals) {
      expect(getEventListeners(signal, 'abort')).toHaveLength(0);
    }
    await handle.stop();
  });

  it('stop() during the delay cancels the replacement', async () => {
    const fake = fakeKafka(['join']);
    const handle = await fake.start();
    fake.consumers[0]!.crash(false);
    await advance(RESTART_DELAY_MS / 2);
    await handle.stop();
    expect(vi.getTimerCount()).toBe(0);
    await advance(JOIN_TIMEOUT_MS * 2);
    expect(fake.consumers).toHaveLength(1);
    expect(fake.running()).toHaveLength(0);
  });

  it('stop() while the replacement is connecting never runs it', async () => {
    const fake = fakeKafka(['join', 'slow-connect']);
    const handle = await fake.start();
    fake.consumers[0]!.crash(false);
    await advance(RESTART_DELAY_MS);
    const replacement = fake.consumers[1]!;
    const stopped = vi.fn();
    void handle.stop().then(stopped);
    await advance(0);
    expect(stopped).not.toHaveBeenCalled();

    replacement.connecting.resolve();
    await advance(0);
    expect(stopped).toHaveBeenCalledOnce();
    expect(replacement.runs).toBe(0);
    await advance(JOIN_TIMEOUT_MS * 2);
    expect(fake.consumers).toHaveLength(2);
    expect(fake.running()).toHaveLength(0);
  });

  it('stop() after the replacement started, but before it joined, ends at once', async () => {
    const fake = fakeKafka(['join', 'hang']);
    const handle = await fake.start();
    fake.consumers[0]!.crash(false);
    await advance(RESTART_DELAY_MS);
    expect(fake.consumers[1]!.runs).toBe(1);
    const stopped = vi.fn();
    void handle.stop().then(stopped);
    await advance(0);
    expect(stopped).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
    await advance(JOIN_TIMEOUT_MS * 2);
    expect(fake.consumers).toHaveLength(2);
    expect(fake.running()).toHaveLength(0);
  });

  it.each([
    ['fails', 'slow-join'],
    ['succeeds', 'late-join'],
  ] as const)(
    'stop() during a join request that later %s returns within its limit and leaves nothing running',
    async (_outcome, behaviour) => {
      const fake = fakeKafka(['join', behaviour]);
      const handle = await fake.start();
      fake.consumers[0]!.crash(false);
      await advance(RESTART_DELAY_MS);
      const replacement = fake.consumers[1]!;
      expect(replacement.runs).toBe(1);

      const stopped = vi.fn();
      void handle.stop().then(stopped);
      await advance(STOP_DURING_RESTART_MS);
      expect(stopped).toHaveBeenCalledOnce();
      expect(fake.running()).toHaveLength(0);

      await advance(30_000);
      const before = replacement.disconnects;
      replacement.joinAnswer.resolve();
      await advance(0);
      expect(replacement.disconnects).toBe(before + 1);
      expect(vi.getTimerCount()).toBe(0);
      await advance(JOIN_TIMEOUT_MS * 2);
      expect(fake.consumers).toHaveLength(2);
      expect(fake.running()).toHaveLength(0);
    },
  );

  it.each([
    ['was never replaced', 0],
    ['is a joined replacement', 1],
  ] as const)(
    'stop() waits for a slow disconnect when the consumer %s',
    async (_state, replacements) => {
      const fake = fakeKafka(['join', 'join']);
      const handle = await fake.start();
      if (replacements === 1) {
        fake.consumers[0]!.crash(false);
        await advance(RESTART_DELAY_MS);
      }
      expect(fake.consumers).toHaveLength(replacements + 1);
      const current = fake.consumers[replacements]!;
      const finished = deferred();
      current.disconnecting = finished.promise;

      const stopped = vi.fn();
      void handle.stop().then(stopped);
      await advance(STOP_DURING_RESTART_MS * 30);
      expect(stopped).not.toHaveBeenCalled();
      finished.resolve();
      await advance(0);
      expect(stopped).toHaveBeenCalledOnce();
      expect(fake.running()).toHaveLength(0);
    },
  );

  it('ignores a crash reported while or after stopping', async () => {
    const fake = fakeKafka(['join']);
    const handle = await fake.start();
    const stopping = handle.stop();
    fake.consumers[0]!.crash(false);
    await stopping;
    fake.consumers[0]!.crash(false);
    await advance(JOIN_TIMEOUT_MS * 2);
    expect(fake.consumers).toHaveLength(1);
    expect(vi.getTimerCount()).toBe(0);
  });
});
