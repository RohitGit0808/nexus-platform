import { createLogger, format, transports } from 'winston';
import { loadConfig } from './config/config';
import { KafkaConsumer } from './kafka/consumer';
import { OrderConfirmedHandler } from './handlers/order-confirmed.handler';
import { PaymentFailedHandler } from './handlers/payment-failed.handler';
import { EmailService } from './services/email.service';

async function main(): Promise<void> {
  const config = loadConfig();

  const logger = createLogger({
    level: process.env.LOG_LEVEL ?? 'info',
    format: format.combine(format.timestamp(), format.json()),
    transports: [new transports.Console()],
    defaultMeta: { service: 'notification-service' },
  });

  logger.info('notification-service starting', { config: { ...config, smtp: { ...config.smtp, pass: '***' } } });

  const emailService = new EmailService(config, logger);
  const orderConfirmedHandler = new OrderConfirmedHandler(emailService, logger);
  const paymentFailedHandler = new PaymentFailedHandler(emailService, logger);

  const consumer = new KafkaConsumer(config, logger);

  // Register event type → handler mappings (CloudEvents type field)
  consumer.registerHandler('com.nexus.order.confirmed', (event) => orderConfirmedHandler.handle(event as any));
  consumer.registerHandler('com.nexus.order.payment_failed', (event) => paymentFailedHandler.handle(event as any));
  consumer.registerHandler('com.nexus.order.cancelled', async (event) => {
    logger.info('order cancelled — no notification configured yet', { orderId: (event.data as any).order_id });
  });

  // Graceful shutdown
  const shutdown = async (signal: string) => {
    logger.info(`received ${signal}, shutting down gracefully`);
    await consumer.stop();
    process.exit(0);
  };

  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('uncaughtException', (err) => {
    logger.error('uncaught exception', { err });
    process.exit(1);
  });
  process.on('unhandledRejection', (reason) => {
    logger.error('unhandled rejection', { reason });
    process.exit(1);
  });

  await consumer.start();
  logger.info('notification-service ready');
}

main().catch((err) => {
  console.error('Fatal startup error:', err);
  process.exit(1);
});
