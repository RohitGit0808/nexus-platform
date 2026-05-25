import * as nodemailer from 'nodemailer';
import { Logger } from 'winston';
import { Config } from '../config/config';

export interface EmailOptions {
  to: string;
  subject: string;
  text: string;
  html?: string;
}

/**
 * EmailService wraps Nodemailer with:
 *  - Connection pooling (reuse SMTP connection for throughput)
 *  - Retry logic for transient SMTP errors
 *  - Structured logging for every send attempt
 */
export class EmailService {
  private transporter: nodemailer.Transporter;

  constructor(
    private readonly config: Config,
    private readonly logger: Logger,
  ) {
    this.transporter = nodemailer.createTransport({
      host: config.smtp.host,
      port: config.smtp.port,
      secure: config.smtp.port === 465,
      auth: { user: config.smtp.user, pass: config.smtp.pass },
      pool: true,       // keep connections alive for throughput
      maxConnections: 5,
      maxMessages: 100,
    });
  }

  async send(opts: EmailOptions): Promise<void> {
    const maxAttempts = 3;
    let lastError: unknown;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        const info = await this.transporter.sendMail({
          from: this.config.smtp.from,
          to: opts.to,
          subject: opts.subject,
          text: opts.text,
          html: opts.html,
        });

        this.logger.info('email sent', {
          messageId: info.messageId,
          to: opts.to,
          subject: opts.subject,
        });
        return;
      } catch (err) {
        lastError = err;
        this.logger.warn(`smtp send failed on attempt ${attempt}/${maxAttempts}`, { err });
        if (attempt < maxAttempts) {
          await sleep(500 * attempt);
        }
      }
    }

    throw new Error(`Failed to send email after ${maxAttempts} attempts: ${lastError}`);
  }

  async verifyConnection(): Promise<boolean> {
    try {
      await this.transporter.verify();
      return true;
    } catch {
      return false;
    }
  }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
