import { Logger } from 'winston';
import { CloudEvent } from '../kafka/consumer';
import { EmailService } from '../services/email.service';

interface PaymentFailedData {
  order_id: string;
  user_id: string;
  reason: string;
  amount: string;
}

export class PaymentFailedHandler {
  constructor(
    private readonly emailService: EmailService,
    private readonly logger: Logger,
  ) {}

  async handle(event: CloudEvent<PaymentFailedData>): Promise<void> {
    const { order_id, user_id, reason, amount } = event.data;

    this.logger.info('processing payment failed notification', { order_id, user_id, reason });

    const reasonText: Record<string, string> = {
      insufficient_funds: 'Your card was declined due to insufficient funds.',
      card_expired: 'Your payment card has expired. Please update your payment method.',
      fraud_detected: 'This transaction was flagged by our fraud detection system.',
      gateway_error: 'A temporary error occurred with our payment processor.',
    };

    const message = reasonText[reason] ?? 'Your payment could not be processed.';

    await this.emailService.send({
      to: `${user_id}@customers.nexus.io`,
      subject: `Action required: Payment failed for order #${order_id.slice(0, 8).toUpperCase()}`,
      text: `
Hi,

Unfortunately, the payment of $${amount} for order #${order_id.slice(0, 8).toUpperCase()} could not be completed.

Reason: ${message}

Please visit your account to update your payment details and retry the order.

— The Nexus Team
      `.trim(),
    });
  }
}
