import { randomUUID } from 'node:crypto';
import { KafkaClient, KafkaTransportError, type KafkaClientOptions } from 'kafka-platform/client';
import { defaultRegistryLogger, type RegistryLogger } from '../diagnostics.js';
import { SchemaRegistryError } from '../domain/errors.js';
import { createRegistryState, type RegistryState } from '../domain/types.js';
import { schemaGuid } from '../schema/identity.js';
import { upgradeLegacyProtobufSchema } from '../schema/protobuf.js';
import type { RegistryStore } from './store.js';
import {
  applyRegistryRecord,
  diffRegistryState,
  isNoopRecordKey,
  InvalidRegistryKeyError,
  InvalidRegistryRecordError,
  recordsForRegistryState,
  type KafkaRegistryRecord,
} from './kafka-format.js';

export interface KafkaRegistryStoreOptions {
  brokers: readonly string[];
  clientId?: string;
  topic?: string;
  legacyTopic?: string;
  replicationFactor?: number;
  transactionalId?: string;
  readConsistency?: 'committed' | 'local';
  kafkaClientOptions?: Omit<KafkaClientOptions, 'brokers' | 'clientId' | 'transactionalId' | 'idempotent'>;
  startupTimeoutMs?: number;
  bootstrapRetry?: {
    maxAttempts?: number;
    initialDelayMs?: number;
    maxDelayMs?: number;
    jitter?: boolean;
  };
  logger?: RegistryLogger;
  replayPolicy?: 'skip-invalid' | 'strict';
}

class RegistryReplayError extends Error {}
class RetryableCommitError extends Error {}
class RegistryBarrierTimeoutError extends Error {}

export class KafkaRegistryStore implements RegistryStore {
  private readonly brokers: readonly string[];
  private readonly topic: string;
  private readonly legacyTopic: string;
  private readonly replicationFactor: number;
  private readonly transactionalId: string;
  private readonly readConsistency: 'committed' | 'local';
  private readonly startupTimeoutMs: number;
  private readonly instanceId = randomUUID();
  private readonly kafkaClientOptions: KafkaRegistryStoreOptions['kafkaClientOptions'];
  private readonly clientId: string;
  private readonly logger: RegistryLogger;
  private readonly replayPolicy: 'skip-invalid' | 'strict';
  private readerClient!: KafkaClient;
  private barrierClient!: KafkaClient;
  private consumer!: ReturnType<KafkaClient['consumer']>;
  private producer: KafkaClient | undefined;
  private readonly offsetWaiters = new Map<number, Array<{
    offset: number;
    resolve: () => void;
    reject: (error: unknown) => void;
  }>>();
  private readonly lastConsumedOffsets = new Map<number, number>();
  private state = createRegistryState();
  private queue: Promise<void> = Promise.resolve();
  private connected = false;
  private closing = false;
  private kafkaClusterId: string | undefined;
  private consumerError: unknown;
  private consumerTask: Promise<void> | undefined;
  private consumerGeneration = 0;
  private recoveryTask: Promise<void> | undefined;
  private pendingReadBarrier: Promise<void> | undefined;
  private pendingWrite: { partition: number; offset: number; observed: boolean } | undefined;
  private replayFailed = false;
  private registryRecordCount = 0;

  private constructor(options: KafkaRegistryStoreOptions) {
    this.brokers = [...options.brokers];
    this.topic = options.topic ?? '_schema_registry_kafka_schemas';
    this.legacyTopic = options.legacyTopic ?? '__schema_registry_typescript';
    this.replicationFactor = options.replicationFactor ?? 3;
    this.transactionalId = options.transactionalId ?? `schema-registry-${this.topic}`;
    this.readConsistency = options.readConsistency ?? 'committed';
    if (this.readConsistency !== 'committed' && this.readConsistency !== 'local') {
      throw new Error('Kafka Registry readConsistency must be committed or local');
    }
    this.startupTimeoutMs = options.startupTimeoutMs ?? 30_000;
    this.kafkaClientOptions = options.kafkaClientOptions;
    this.clientId = options.clientId ?? 'schema-registry-typescript';
    this.logger = options.logger ?? defaultRegistryLogger;
    this.replayPolicy = options.replayPolicy ?? 'skip-invalid';
    if (this.replayPolicy !== 'skip-invalid' && this.replayPolicy !== 'strict') {
      throw new Error('Kafka Registry Store replayPolicy must be skip-invalid or strict');
    }
    this.createClients();
  }

  private createClients(): void {
    const clientOptions = { ...this.kafkaClientOptions, brokers: this.brokers };
    this.readerClient = new KafkaClient({ ...clientOptions, clientId: `${this.clientId}-reader` });
    this.barrierClient = new KafkaClient({
      ...clientOptions,
      clientId: `${this.clientId}-barrier`,
      idempotent: true,
      lingerMs: 0,
    });
    this.consumer = this.readerClient.consumer({
      autoOffsetReset: 'earliest',
      isolationLevel: 'read_committed',
      enableAutoCommit: false,
    });
  }

  static async connect(options: KafkaRegistryStoreOptions): Promise<KafkaRegistryStore> {
    if (options.brokers.length === 0) {throw new Error('Kafka Registry Store requires at least one broker');}
    const store = new KafkaRegistryStore(options);
    try {
      await store.initialize(options.bootstrapRetry);
      return store;
    } catch (error) {
      await store.closeClients();
      throw error;
    }
  }

  async read<T>(operation: (state: Readonly<RegistryState>) => T | Promise<T>): Promise<T> {
    const snapshot = await this.readState((state) => structuredClone(state));
    return operation(snapshot);
  }

  /** @internal */
  async readProjected<T>(operation: (state: Readonly<RegistryState>) => T): Promise<T> {
    return this.readState((state) => structuredClone(operation(state)));
  }

  private async readState<T>(operation: (state: Readonly<RegistryState>) => T): Promise<T> {
    await this.ensureConnected();
    if (this.readConsistency === 'committed') {
      if (!this.pendingReadBarrier) {
        const barrier = this.withLock(async () => {
          this.pendingReadBarrier = undefined;
          this.assertConnected();
          await this.synchronizeState();
        });
        this.pendingReadBarrier = barrier;
      }
      await this.pendingReadBarrier;
    }
    return this.withLock(() => {
      this.assertConnected();
      return operation(this.state);
    });
  }

  async transact<T>(operation: (draft: RegistryState) => T | Promise<T>): Promise<T> {
    await this.ensureConnected();
    return this.withLock(async () => {
      this.assertConnected();
      for (let attempt = 0; ; attempt += 1) {
        try {
          await this.acquireWriter();
          await this.synchronizeState();
          const draft = structuredClone(this.state);
          const result = await operation(draft);
          const records = diffRegistryState(this.state, draft);
          if (records.length > 0) {
            await this.writeRecords(records);
            await this.synchronizeState();
          }
          return result;
        } catch (error) {
          this.releaseWriter();
          if (!isProducerFenced(error) || attempt >= 31) {throw error;}
          await delay(writerRetryDelay(attempt));
        }
      }
    });
  }

  async close(): Promise<void> {
    if (this.closing) {return;}
    this.closing = true;
    this.connected = false;
    this.rejectOffsetWaiters(new Error('Kafka Registry Store is closed'));
    await this.closeClients();
    await this.recoveryTask?.catch(() => undefined);
  }

  async getKafkaClusterId(): Promise<string | undefined> {
    return this.kafkaClusterId;
  }

  private async initialize(retry: KafkaRegistryStoreOptions['bootstrapRetry']): Promise<void> {
    if (this.topic === this.legacyTopic) {
      throw new Error(`Kafka Schema Registry topic '${this.topic}' is a legacy snapshot topic; choose a standard topic and set legacyTopic to migrate it`);
    }
    const { maxAttempts = 1, initialDelayMs = 250, maxDelayMs = 5000, jitter = true } = retry ?? {};
    if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1 ||
      !Number.isSafeInteger(initialDelayMs) || initialDelayMs < 0 ||
      !Number.isSafeInteger(maxDelayMs) || maxDelayMs < initialDelayMs || maxDelayMs > 2_147_483_647 ||
      typeof jitter !== 'boolean') {
      throw new Error('Invalid Kafka bootstrapRetry attempts, delays or jitter');
    }
    let backoff = initialDelayMs;
    for (let attempt = 1; ; attempt++) {
      try {
        await this.readerClient.connect();
        break;
      } catch (error) {
        if (!(error instanceof KafkaTransportError) || attempt >= maxAttempts) {throw error;}
        const wait = jitter ? Math.floor(Math.random() * (backoff + 1)) : backoff;
        this.logger({ level: 'warn', message: `Kafka bootstrap attempt ${attempt}/${maxAttempts} failed, retrying in ${wait}ms`, error });
        await delay(wait);
        backoff = Math.min(maxDelayMs, backoff * 2);
      }
    }
    const brokerCount = this.readerClient.metadataSnapshot?.brokers.length;
    const replicationFactor = brokerCount ? Math.min(this.replicationFactor, brokerCount) : this.replicationFactor;
    if (replicationFactor < this.replicationFactor) {
      this.logger({ level: 'warn', message: `Requesting ${replicationFactor} replicas for '${this.topic}' instead of ${this.replicationFactor} to match the live broker count` });
    }
    const createResult = await this.readerClient.admin.topics.createTopics({
      topics: [{
        name: this.topic,
        numPartitions: 1,
        replicationFactor,
        configs: [{ name: 'cleanup.policy', value: 'compact' }],
      }],
    });
    const createTopicResult = createResult.topics.find((entry) => entry.name === this.topic);
    if (!createTopicResult) {throw new Error(`Kafka did not return a result for Schema Registry topic '${this.topic}'`);}
    if (createTopicResult.errorCode !== 0) {
      const metadata = await this.readerClient.fetchMetadata();
      const existingTopic = metadata.topics.find((entry) => entry.name === this.topic && entry.errorCode === 0);
      if (!existingTopic) {
        throw new Error(`Failed to create Schema Registry topic '${this.topic}' (Kafka error ${createTopicResult.errorCode})`);
      }
    }
    const topicMetadata = await this.waitForTopicReady();
    this.kafkaClusterId = (await this.readerClient.admin.cluster.describeCluster()).clusterId ?? undefined;
    if (topicMetadata.partitions.length !== 1) {
      throw new Error(`Kafka Registry topic '${this.topic}' must have exactly one partition`);
    }

    // Each instance rebuilds its own state from the beginning of this partition.
    await this.consumer.assign([{ topic: this.topic, partition: 0 }]);
    this.startConsumer();
    await this.barrierClient.connect();
    await this.synchronizeState();
    if (this.registryRecordCount === 0) {
      const legacyState = await this.readLegacySnapshot();
      if (legacyState) {
        await this.writeInitialRecords(recordsForRegistryState(legacyState));
      }
    }
    this.connected = true;
  }

  private async waitForTopicReady(): Promise<Awaited<ReturnType<KafkaClient['fetchMetadata']>>['topics'][number]> {
    const deadline = Date.now() + this.startupTimeoutMs;
    while (Date.now() < deadline) {
      const metadata = await this.readerClient.fetchMetadata([this.topic]);
      const topic = metadata.topics.find((entry) => entry.name === this.topic && entry.errorCode === 0);
      if (topic && topic.partitions.length > 0 && topic.partitions.every((partition) => partition.leaderId >= 0)) {
        return topic;
      }
      await delay(50);
    }
    throw new Error(`Timed out waiting for Kafka Schema Registry topic '${this.topic}'`);
  }

  private startConsumer(): void {
    const generation = ++this.consumerGeneration;
    this.consumerTask = this.consumeRecords(this.consumer, generation).catch((error: unknown) => {
      if (this.closing || generation !== this.consumerGeneration) {return;}
      this.consumerError = error;
      this.rejectOffsetWaiters(error);
      if (error instanceof RegistryReplayError) {
        this.replayFailed = true;
        this.logger({ level: 'error', message: 'Kafka Schema Registry replay stopped', error });
      } else {
        this.scheduleRecovery(error);
      }
    });
  }

  private async consumeRecords(consumer: ReturnType<KafkaClient['consumer']>, generation: number): Promise<void> {
      while (!this.closing && generation === this.consumerGeneration) {
        const records = await consumer.poll();
        if (generation !== this.consumerGeneration) {return;}
        if (records.length === 0) {continue;}
        let nextState: RegistryState | undefined;
        for (const record of records) {
          const key = record.key === null ? undefined : Buffer.from(record.key).toString('utf8');
          if (key && !isNoopRecordKey(key)) {
            nextState ??= structuredClone(this.state);
            try {
              applyRegistryRecord(nextState, key,
                record.value === null ? undefined : Buffer.from(record.value).toString('utf8'),
                record.timestamp.toString(), { strict: true });
              this.registryRecordCount += 1;
            } catch (cause) {
              if (this.replayPolicy === 'skip-invalid' &&
                (cause instanceof InvalidRegistryKeyError || cause instanceof InvalidRegistryRecordError)) {
                this.logger({ level: 'warn', message: `Skipping invalid Kafka Schema Registry record at partition ${record.partition}, offset ${record.offset}`, error: cause });
                continue;
              }
              throw new RegistryReplayError(
                `Invalid Kafka Schema Registry record at partition ${record.partition}, offset ${record.offset}`, { cause },
              );
            }
          }
        }
        const offsets = records.map((record) => {
          try {return { partition: record.partition, offset: safeOffset(record.offset) };}
          catch (cause) {
            throw new RegistryReplayError('Invalid Kafka Schema Registry offset: ' +
              (cause instanceof Error ? cause.message : String(cause)), { cause });
          }
        });
        if (nextState) {this.state = nextState;}
        for (const record of offsets) {this.markOffsetConsumed(record.partition, record.offset);}
      }
  }

  private scheduleRecovery(error: unknown): void {
    if (!this.connected || this.closing || this.replayFailed || this.recoveryTask) {return;}
    this.consumerError = error;
    this.rejectOffsetWaiters(error);
    this.logger({ level: 'warn', message: 'Kafka Schema Registry connection lost, recovering', error });
    const task = this.withLock(() => this.recover());
    this.recoveryTask = task;
    void task.then(() => {
      if (this.recoveryTask === task) {
        this.recoveryTask = undefined;
        if (!this.closing && !this.replayFailed && !this.consumerError) {
          this.logger({ level: 'warn', message: 'Kafka Schema Registry connection restored' });
        }
      }
    }, (cause: unknown) => {
      this.consumerError = cause;
      if (this.recoveryTask === task) {this.recoveryTask = undefined;}
      this.logger({ level: 'error', message: 'Kafka Schema Registry recovery stopped', error: cause });
    });
  }

  private async recover(): Promise<void> {
    this.releaseWriter();
    await this.closeConnection();
    let attempt = 0;
    while (!this.closing && !this.replayFailed) {
      try {
        this.createClients();
        await this.readerClient.connect();
        await this.waitForTopicReady();
        await this.barrierClient.connect();
        if (this.closing) {await this.closeConnection(); return;}
        this.state = createRegistryState();
        this.lastConsumedOffsets.clear();
        this.registryRecordCount = 0;
        this.consumerError = undefined;
        await this.consumer.assign([{ topic: this.topic, partition: 0 }]);
        this.startConsumer();
        await this.synchronizeState();
        if (this.consumerError) {throw this.consumerError;}
        return;
      } catch (error) {
        this.consumerError = error;
        await this.closeConnection();
        if (this.closing || this.replayFailed) {return;}
        const delayMs = Math.min(5000, 100 * 2 ** Math.min(attempt++, 6));
        this.logger({ level: 'warn', message: `Kafka Schema Registry recovery retry in ${delayMs}ms`, error });
        await delay(delayMs);
      }
    }
  }

  private async closeConnection(): Promise<void> {
    this.consumerGeneration += 1;
    await this.consumer.close().catch(() => undefined);
    this.barrierClient.disconnect();
    this.readerClient.disconnect();
    await this.consumerTask?.catch(() => undefined);
    this.consumerTask = undefined;
  }

  private async acquireWriter(): Promise<void> {
    if (this.producer) {return;}
    const clientId = `schema-registry-${this.instanceId}-writer`;
    this.producer = new KafkaClient({
      ...this.kafkaClientOptions,
      brokers: this.brokers,
      clientId,
      transactionalId: this.transactionalId,
      idempotent: true,
    });
    await this.producer.connect();
    await this.producer.initTransactions();
  }

  private releaseWriter(): void {
    this.producer?.disconnect();
    this.producer = undefined;
  }

  private async synchronizeState(): Promise<void> {
    try {
      const metadata = await this.barrierClient.send({
        topic: this.topic,
        acks: -1,
        messages: [{ key: JSON.stringify({ keytype: 'NOOP', magic: 0 }), value: null }],
      });
      const record = metadata[0];
      if (!record || record.baseOffset === null) {throw new Error('Kafka did not return the Schema Registry barrier offset');}
      const offset = safeOffset(record.baseOffset);
      const started = Date.now();
      const stallTimeoutMs = Math.min(5000, Math.max(1, Math.floor(this.startupTimeoutMs / 2)));
      // An abandoned transaction can hold read_committed behind this acknowledged barrier.
      try {
        await this.waitForOffset(record.partition, offset, stallTimeoutMs);
      } catch (error) {
        if (!(error instanceof RegistryBarrierTimeoutError)) {throw error;}
        let stalled = false;
        try {stalled = await this.hasOpenTransactionBefore(record.partition, offset);}
        catch (cause) {
          this.logger({ level: 'warn', message: 'Could not inspect the Kafka Schema Registry stable offset', error: cause });
        }
        if (stalled) {
          this.logger({ level: 'warn', message: 'Kafka Schema Registry commit stream is stalled, refreshing the writer' });
          this.releaseWriter();
          try {await this.acquireWriter();}
          catch (cause) {this.releaseWriter(); throw cause;}
        }
        const remainingMs = Math.max(1, this.startupTimeoutMs - (Date.now() - started));
        await this.waitForOffset(record.partition, offset, remainingMs);
      }
    } catch (error) {
      this.scheduleRecovery(error);
      if (this.connected && !this.closing && !this.replayFailed) {
        throw new SchemaRegistryError(503, 50001, 'Kafka Schema Registry is recovering');
      }
      throw error;
    }
  }

  private async hasOpenTransactionBefore(partition: number, offset: number): Promise<boolean> {
    const response = await this.readerClient.admin.topics.listOffsets({
      partitions: [{ topic: this.topic, partition, timestamp: -1n }],
      isolationLevel: 'read_committed',
    });
    const result = response.topics.find((topic) => topic.name === this.topic)
      ?.partitions.find((entry) => entry.partitionIndex === partition);
    return result !== undefined && result.errorCode === 0 && result.offset >= 0n && result.offset < BigInt(offset);
  }

  isReady(): boolean {
    return this.connected && !this.closing && !this.recoveryTask && !this.consumerError && !this.replayFailed;
  }

  private async ensureConnected(): Promise<void> {
    this.assertConnected();
  }

  private assertConnected(): void {
    if (!this.connected) {throw new Error('Kafka Registry Store is not connected');}
    if (this.recoveryTask) {throw new SchemaRegistryError(503, 50001, 'Kafka Schema Registry is recovering');}
    if (this.consumerError) {throw new Error('Kafka Schema Registry consumer stopped', { cause: this.consumerError });}
  }

  private async closeClients(): Promise<void> {
    this.closing = true;
    this.connected = false;
    await this.closeConnection();
    this.releaseWriter();
  }

  private async readLegacySnapshot(): Promise<RegistryState | undefined> {
    if (this.legacyTopic === this.topic) {return undefined;}
    const metadata = await this.readerClient.fetchMetadata();
    if (!metadata.topics.some((entry) => entry.name === this.legacyTopic && entry.errorCode === 0)) {return undefined;}
    const legacyConsumer = this.readerClient.consumer({
      groupId: `schema-registry-legacy-${this.instanceId}`,
      autoOffsetReset: 'earliest',
      isolationLevel: 'read_committed',
      enableAutoCommit: false,
    });
    let snapshot: RegistryState | undefined;
    let resolveRead!: () => void;
    let rejectRead!: (error: unknown) => void;
    const reachedEnd = new Promise<void>((resolve, reject) => {
      resolveRead = resolve;
      rejectRead = reject;
    });
    legacyConsumer.subscribe([this.legacyTopic]);
    const readTask = (async () => {
      let consecutiveEmptyPolls = 0;
      while (consecutiveEmptyPolls < 2) {
        const records = await legacyConsumer.poll();
        if (records.length === 0) {
          consecutiveEmptyPolls += 1;
          continue;
        }
        consecutiveEmptyPolls = 0;
        for (const record of records) {
          const key = record.key === null ? undefined : Buffer.from(record.key).toString('utf8');
          if (key === 'registry-state' && record.value !== null) {
            snapshot = migrateSnapshot(JSON.parse(Buffer.from(record.value).toString('utf8')) as RegistryState);
          }
        }
      }
      resolveRead();
    })().catch(rejectRead);
    try {
      await withTimeout(reachedEnd, this.startupTimeoutMs, `Timed out reading legacy Schema Registry topic '${this.legacyTopic}'`);
      return snapshot;
    } finally {
      await legacyConsumer.close().catch(() => undefined);
      await readTask.catch(() => undefined);
    }
  }

  private async writeInitialRecords(records: readonly KafkaRegistryRecord[]): Promise<void> {
    if (records.length === 0) {return;}
    let failure: unknown;
    for (let attempt = 0; attempt < 32; attempt += 1) {
      try {
        await this.acquireWriter();
        await this.synchronizeState();
        if (this.registryRecordCount === 0) {
          await this.writeRecords(records);
          await this.synchronizeState();
        }
        return;
      } catch (error) {
        if (!isProducerFenced(error)) {throw error;}
        failure = error;
        if (attempt < 31) {await delay(writerRetryDelay(attempt));}
      } finally {
        this.releaseWriter();
      }
    }
    throw failure;
  }

  private async writeRecords(records: readonly KafkaRegistryRecord[]): Promise<void> {
    const producer = this.producer;
    if (!producer) {throw new Error('Kafka Schema Registry writer is not connected');}
    producer.beginTransaction();
    let metadata: Awaited<ReturnType<KafkaClient['send']>>;
    try {
      metadata = await producer.send({ topic: this.topic, acks: -1, messages: toKafkaMessages(records) });
    } catch (error) {
      await producer.abortTransaction().catch(() => undefined);
      throw error;
    }
    const first = metadata.find((entry) => entry.baseOffset !== null);
    if (!first || first.baseOffset === null) {
      await producer.abortTransaction().catch(() => undefined);
      throw new Error('Kafka did not return the Schema Registry write offset');
    }
    let offset: number;
    try {offset = safeOffset(first.baseOffset);}
    catch (error) {await producer.abortTransaction().catch(() => undefined); throw error;}
    this.pendingWrite = { partition: first.partition, offset, observed: false };
    try {
      await producer.commitTransaction();
    } catch (error) {
      await producer.abortTransaction().catch(() => undefined);
      this.releaseWriter();
      // A failed EndTxn response can arrive after the broker committed. Read through
      // a later barrier before deciding whether the operation can be retried.
      await this.synchronizeState();
      if (this.pendingWrite.observed) {return;}
      if (isRetryableCommitError(error)) {
        throw new RetryableCommitError('Kafka transaction was aborted', { cause: error });
      }
      throw error;
    } finally {
      this.pendingWrite = undefined;
    }
  }

  private markOffsetConsumed(partition: number, offset: number): void {
    if (this.pendingWrite?.partition === partition && this.pendingWrite.offset === offset) {
      this.pendingWrite.observed = true;
    }
    const previous = this.lastConsumedOffsets.get(partition) ?? -1;
    this.lastConsumedOffsets.set(partition, Math.max(previous, offset));
    const waiters = this.offsetWaiters.get(partition);
    if (!waiters) {return;}
    const remaining = waiters.filter((waiter) => {
      if (offset < waiter.offset) {return true;}
      waiter.resolve();
      return false;
    });
    if (remaining.length > 0) {this.offsetWaiters.set(partition, remaining);}
    else {this.offsetWaiters.delete(partition);}
  }

  private async waitForOffset(partition: number, offset: number, timeoutMs: number): Promise<void> {
    if (this.consumerError) {throw this.consumerError;}
    if ((this.lastConsumedOffsets.get(partition) ?? -1) >= offset) {return;}
    let resolve!: () => void;
    let reject!: (error: unknown) => void;
    const reached = new Promise<void>((resolvePromise, rejectPromise) => {
      resolve = resolvePromise;
      reject = rejectPromise;
    });
    const waiter = { offset, resolve, reject };
    const waiters = this.offsetWaiters.get(partition) ?? [];
    waiters.push(waiter);
    this.offsetWaiters.set(partition, waiters);
    try {
      await withTimeout(reached, timeoutMs,
        new RegistryBarrierTimeoutError('Timed out synchronizing Schema Registry state from Kafka'));
    } finally {
      const current = this.offsetWaiters.get(partition)?.filter((candidate) => candidate !== waiter) ?? [];
      if (current.length > 0) {this.offsetWaiters.set(partition, current);}
      else {this.offsetWaiters.delete(partition);}
    }
  }

  private rejectOffsetWaiters(error: unknown): void {
    for (const waiters of this.offsetWaiters.values()) {
      for (const waiter of waiters) {waiter.reject(error);}
    }
    this.offsetWaiters.clear();
  }

  private async withLock<T>(operation: () => T | Promise<T>): Promise<T> {
    const previous = this.queue;
    let release!: () => void;
    this.queue = new Promise<void>((resolve) => { release = resolve; });
    await previous;
    try {
      return await operation();
    } finally {
      release();
    }
  }
}

function migrateSnapshot(value: RegistryState): RegistryState {
  if (!value || !Number.isSafeInteger(value.nextSchemaId) || value.nextSchemaId < 1 ||
    !value.schemas || typeof value.schemas !== 'object' || !value.subjects || typeof value.subjects !== 'object' ||
    !value.fingerprints || typeof value.fingerprints !== 'object' || !value.globalConfig ||
    typeof value.globalConfig.compatibilityLevel !== 'string') {
    throw new Error('Kafka Schema Registry state record is invalid');
  }
  const migrated: RegistryState = {
    ...value,
    globalConfigExplicit: typeof value.globalConfigExplicit === 'boolean'
      ? value.globalConfigExplicit
      : value.globalConfig.compatibilityLevel !== 'BACKWARD' ||
        Object.keys(value.globalConfig).some((key) => key !== 'compatibilityLevel'),
    associations: value.associations ?? [],
    nextSchemaIds: value.nextSchemaIds ?? { '.': value.nextSchemaId },
    contexts: value.contexts ?? { '.': true },
    contextModes: value.contextModes ?? {},
    schemas: {},
    fingerprints: {},
  };
  migrated.contexts['.'] = true;
  migrateSchemas(value, migrated);
  migrateContexts(migrated);
  migrated.associations = migrated.associations.map((association) => ({
    ...association,
    guid: association.guid ?? randomUUID(),
  }));
  return migrated;
}

function migrateContexts(migrated: RegistryState): void {
  for (const [subject, versions] of Object.entries(migrated.subjects)) {
    const context = contextForSubject(subject);
    migrated.contexts[context] = true;
    for (const version of versions) {
      version.context ??= context;
      migrated.nextSchemaIds[version.context] = Math.max(migrated.nextSchemaIds[version.context] ?? 1, version.id + 1);
    }
  }
  for (const context of Object.keys(migrated.contextModes)) {migrated.contexts[context] = true;}
  for (const subject of [...Object.keys(migrated.subjectConfigs), ...Object.keys(migrated.subjectModes)]) {
    const context = contextForSubject(subject);
    migrated.contexts[context] = true;
  }
  for (const [context, nextId] of Object.entries(migrated.nextSchemaIds)) {
    if (!Number.isSafeInteger(nextId) || nextId < 1) {throw new Error('Kafka Schema Registry state record is invalid');}
    migrated.contexts[context] = true;
  }
}

function contextForSubject(subject: string): string {
    const match = /^:([^:]*):/u.exec(subject);
    if (!match) {return '.';}
    const context = match[1] ?? '';
    return context === '' || context === '.' ? '.' : `:${context}:`;
}

function migrateSchemas(value: RegistryState, migrated: RegistryState): void {
  for (const schema of Object.values(value.schemas)) {
    const context = schema.context ?? '.';
    const key = JSON.stringify([context, schema.id]);
    const legacySchema = schema.canonicalSchema ?? schema.schema;
    const canonicalSchema = schema.schemaType === 'PROTOBUF'
      ? upgradeLegacyProtobufSchema(legacySchema) ?? upgradeLegacyProtobufSchema(schema.schema) ?? legacySchema
      : legacySchema;
    const fingerprint = schemaGuid(canonicalSchema, schema.references ?? [], schema.metadata, schema.ruleSet);
    migrated.schemas[key] = {
      ...schema,
      schema: canonicalSchema,
      canonicalSchema,
      context,
      guid: fingerprint,
      fingerprint,
    };
    migrated.contexts[context] = true;
    migrated.nextSchemaIds[context] = Math.max(migrated.nextSchemaIds[context] ?? 1, schema.id + 1);
    migrated.fingerprints[JSON.stringify([context, fingerprint])] = schema.id;
  }
}

function toKafkaMessages(records: readonly KafkaRegistryRecord[]): Array<{ key: string; value: string | null }> {
  return records.map(({ key, value }) => ({ key, value }));
}

function withTimeout<T>(promise: Promise<T>, timeoutMs: number, error: string | Error): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(typeof error === 'string' ? new Error(error) : error), timeoutMs);
    promise.then((value) => {
      clearTimeout(timer);
      resolve(value);
    }, (error: unknown) => {
      clearTimeout(timer);
      reject(error);
    });
  });
}

function safeOffset(offset: bigint): number {
  const number = Number(offset);
  if (!Number.isSafeInteger(number)) {throw new Error('Kafka Schema Registry offset exceeds the safe integer range');}
  return number;
}

function isProducerFenced(error: unknown): boolean {
  if (error instanceof RetryableCommitError) {return true;}
  if (typeof error !== 'object' || error === null) {return false;}
  const candidate = error as { type?: unknown; code?: unknown; errorCode?: unknown; message?: unknown };
  if ([47, 48, 49, 51, 90].includes(Number(candidate.errorCode ?? candidate.code))) {return true;}
  const text = `${String(candidate.type ?? '')} ${String(candidate.code ?? '')} ${String(candidate.message ?? '')}`
    .toLowerCase().replaceAll('_', ' ');
  return text.includes('fenc') || text.includes('producer epoch') ||
    text.includes('invalid producer id mapping') || text.includes('invalid txn state') ||
    text.includes('invalid transaction state') || text.includes('concurrent transactions');
}

function isRetryableCommitError(error: unknown): boolean {
  if (error instanceof KafkaTransportError) {return true;}
  return typeof error === 'object' && error !== null &&
    (error as { errorCode?: unknown }).errorCode === -1;
}

function writerRetryDelay(attempt: number): number {
  return Math.min(400, 10 * 2 ** Math.min(attempt, 6)) + Math.floor(Math.random() * 40);
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
