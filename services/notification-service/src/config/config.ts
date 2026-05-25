export interface Config {
  kafka: {
    brokers: string[];
    groupId: string;
    topics: string[];
  };
  smtp: {
    host: string;
    port: number;
    user: string;
    pass: string;
    from: string;
  };
  otel: {
    endpoint: string;
    serviceName: string;
  };
  port: number;
}

export function loadConfig(): Config {
  return {
    kafka: {
      brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
      groupId: process.env.KAFKA_GROUP_ID ?? 'notification-service',
      topics: ['nexus.orders', 'nexus.payments'],
    },
    smtp: {
      host: process.env.SMTP_HOST ?? 'smtp.mailtrap.io',
      port: parseInt(process.env.SMTP_PORT ?? '587', 10),
      user: process.env.SMTP_USER ?? '',
      pass: process.env.SMTP_PASS ?? '',
      from: process.env.SMTP_FROM ?? 'noreply@nexus.io',
    },
    otel: {
      endpoint: process.env.OTEL_EXPORTER_OTLP_ENDPOINT ?? 'http://localhost:4317',
      serviceName: 'notification-service',
    },
    port: parseInt(process.env.PORT ?? '8084', 10),
  };
}
