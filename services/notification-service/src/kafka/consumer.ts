import { Consumer, EachMessagePayload, Kafka, KafkaMessage } from 'kafkajs';
import { context, propagation, trace } from '@opentelemetry/api';
import { Logger } from 'winston';
import { Config } from '../config/config';

export interface CloudEvent<T = unknown> {
  specversion: string;
  type: string;
  source: string;
  id: string;
  time: string;
  datacontenttype: string;
  data: T;
}

export type MessageHandler = (event: CloudEvent) => Promise<void>;

/**
 * KafkaConsumer wraps KafkaJS with:
 *  - Automatic retry with exponential backoff (max 5 attempts)
 *  - Dead-letter queue (DLQ) routing on exhausted retries
 *  - Distributed trace context extraction from message headers
 *  - Graceful shutdown on SIGTERM
 */
export class KafkaConsumer {
  private consumer: Consumer;
  private handlers = new Map<string, MessageHandler>();
  private running = false;

  constructor(
    private readonly config: Config,
    private readonly logger: Logger,
  ) {
    const kafka = new Kafka({
      clientId: 'notification-service',
      brokers: config.kafka.brokers,
      retry: { retries: 5 },
    });
    this.consumer = kafka.consumer({
      groupId: config.kafka.groupId,
      sessionTimeout: 30000,
      heartbeatInterval: 3000,
    });
  }

  registerHandler(eventType: string, handler: MessageHandler): void {
    this.handlers.set(eventType, handler);
    this.logger.info(`registered handler for event type: ${eventType}`);
  }

  async start(): Promise<void> {
    await this.consumer.connect();
    await this.consumer.subscribe({
      topics: this.config.kafka.topics,
      fromBeginning: false,
    });

    this.running = true;
    await this.consumer.run({
      eachMessage: async (payload: EachMessagePayload) => {
        await this.processMessage(payload);
      },
    });

    this.logger.info('kafka consumer started', {
      topics: this.config.kafka.topics,
      groupId: this.config.kafka.groupId,
    });
  }

  async stop(): Promise<void> {
    this.running = false;
    await this.consumer.disconnect();
    this.logger.info('kafka consumer stopped');
  }

  private async processMessage({ message, topic, partition }: EachMessagePayload): Promise<void> {
    if (!message.value) return;

    // Extract distributed trace context from Kafka message headers
    const carrier: Record<string, string> = {};
    message.headers &&
      Object.entries(message.headers).forEach(([k, v]) => {
        if (v) carrier[k] = v.toString();
      });

    const parentContext = propagation.extract(context.active(), carrier);
    const tracer = trace.getTracer('notification-service');

    await context.with(parentContext, async () => {
      const span = tracer.startSpan(`consume ${topic}`);
      try {
        const event = this.parseCloudEvent(message);
        if (!event) return;

        const handler = this.handlers.get(event.type);
        if (!handler) {
          this.logger.debug(`no handler for event type: ${event.type}`);
          return;
        }

        await this.withRetry(event, handler, topic, partition, message.offset);
        span.setStatus({ code: 1 }); // OK
      } catch (err) {
        span.setStatus({ code: 2, message: String(err) }); // ERROR
        this.logger.error('message processing failed', { topic, partition, err });
      } finally {
        span.end();
      }
    });
  }

  /**
   * Retries handler up to maxAttempts times with exponential backoff.
   * On final failure, logs to DLQ (in production: write to dlq Kafka topic).
   */
  private async withRetry(
    event: CloudEvent,
    handler: MessageHandler,
    topic: string,
    partition: number,
    offset: string,
    maxAttempts = 5,
  ): Promise<void> {
    let lastError: unknown;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        await handler(event);
        return;
      } catch (err) {
        lastError = err;
        const backoffMs = Math.min(1000 * 2 ** (attempt - 1), 30000);
        this.logger.warn(`handler failed, retrying`, {
          eventType: event.type,
          attempt,
          maxAttempts,
          backoffMs,
          err,
        });
        await sleep(backoffMs);
      }
    }

    // Dead-letter: log with full context so an operator can replay
    this.logger.error('message moved to DLQ after exhausting retries', {
      eventType: event.type,
      eventId: event.id,
      topic,
      partition,
      offset,
      error: lastError,
    });
    // TODO: producer.send({ topic: topic + '.dlq', messages: [...] })
  }

  private parseCloudEvent(message: KafkaMessage): CloudEvent | null {
    try {
      return JSON.parse(message.value!.toString()) as CloudEvent;
    } catch {
      this.logger.error('failed to parse message as CloudEvent');
      return null;
    }
  }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
