import { Logger } from 'winston';
import { CloudEvent } from '../kafka/consumer';
import { EmailService } from '../services/email.service';

interface OrderConfirmedData {
  order_id: string;
  user_id: string;
  payment_id: string;
  total_amount: string;
  items: Array<{ name: string; quantity: number; unit_price: string }>;
}

export class OrderConfirmedHandler {
  constructor(
    private readonly emailService: EmailService,
    private readonly logger: Logger,
  ) {}

  async handle(event: CloudEvent<OrderConfirmedData>): Promise<void> {
    const { order_id, user_id, total_amount, items } = event.data;

    this.logger.info('processing order confirmed notification', { order_id, user_id });

    const itemLines = items
      .map((i) => `  • ${i.name} × ${i.quantity} @ $${i.unit_price}`)
      .join('\n');

    await this.emailService.send({
      to: `${user_id}@customers.nexus.io`, // resolved from user-service in production
      subject: `Your order #${order_id.slice(0, 8).toUpperCase()} is confirmed! 🎉`,
      text: `
Hi there,

Your order has been confirmed and is being processed.

Order ID: ${order_id}
Total:    $${total_amount}

Items:
${itemLines}

You'll receive a shipping notification once your order is dispatched.

— The Nexus Team
      `.trim(),
      html: buildOrderConfirmedHtml(order_id, total_amount, items),
    });
  }
}

function buildOrderConfirmedHtml(
  orderId: string,
  total: string,
  items: Array<{ name: string; quantity: number; unit_price: string }>,
): string {
  const rows = items
    .map(
      (i) => `<tr>
      <td style="padding:8px;border-bottom:1px solid #eee">${i.name}</td>
      <td style="padding:8px;border-bottom:1px solid #eee;text-align:center">${i.quantity}</td>
      <td style="padding:8px;border-bottom:1px solid #eee;text-align:right">$${i.unit_price}</td>
    </tr>`,
    )
    .join('');

  return `
<!DOCTYPE html><html><body style="font-family:sans-serif;color:#333;max-width:600px;margin:0 auto">
  <h2 style="color:#2d6a4f">Order Confirmed ✓</h2>
  <p>Order <strong>#${orderId.slice(0, 8).toUpperCase()}</strong> — Total: <strong>$${total}</strong></p>
  <table style="width:100%;border-collapse:collapse">
    <thead><tr style="background:#f8f9fa">
      <th style="padding:8px;text-align:left">Item</th>
      <th style="padding:8px;text-align:center">Qty</th>
      <th style="padding:8px;text-align:right">Price</th>
    </tr></thead>
    <tbody>${rows}</tbody>
  </table>
</body></html>`;
}
