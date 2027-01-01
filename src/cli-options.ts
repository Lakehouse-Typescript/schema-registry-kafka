import { parseArgs } from 'node:util';

export const cliHelp = `Usage:
  schema-registry-kafka [options]

Options
  --listeners <url>             HTTP or HTTPS listener (default http://127.0.0.1:8081)
  --bootstrap-servers <list>    Kafka brokers, separated by commas
  --storage <kafka|memory>      Storage backend (default kafka)
  --topic <name>                Kafka registry topic
  --replication-factor <n>      Topic replication factor (default 3)
  -h, --help                    Show this help
  --version                     Print the installed version

Environment variables beginning with SCHEMA_REGISTRY_ configure authentication,
TLS and Kafka connections. Command line options take precedence.

Example:
  schema-registry-kafka --storage memory --listeners http://127.0.0.1:8081
`;

export function parseCliOptions(args: string[], env: NodeJS.ProcessEnv): {
  help: boolean;
  host: string;
  port: number;
  scheme?: 'http' | 'https';
  storage: 'kafka' | 'memory';
  brokers?: string;
  topic?: string;
  replicationFactor: number;
} {
  const { values } = parseArgs({
    args,
    options: {
      listeners: { type: 'string' },
      'bootstrap-servers': { type: 'string' },
      storage: { type: 'string' },
      topic: { type: 'string' },
      'replication-factor': { type: 'string' },
      help: { type: 'boolean', short: 'h' },
    },
  });
  const storage = values.storage ?? env['SCHEMA_REGISTRY_STORAGE'] ?? 'kafka';
  if (storage !== 'kafka' && storage !== 'memory') throw new Error('Storage must be kafka or memory');
  const replicationFactor = Number(values['replication-factor'] ?? env['SCHEMA_REGISTRY_KAFKA_REPLICATION_FACTOR'] ?? 3);
  if (!Number.isSafeInteger(replicationFactor) || replicationFactor < 1) {
    throw new Error('Replication factor must be a positive integer');
  }
  let host = env['SCHEMA_REGISTRY_HOST'] ?? '127.0.0.1';
  let port = Number(env['SCHEMA_REGISTRY_PORT'] ?? 8081);
  let scheme: 'http' | 'https' | undefined;
  if (values.listeners !== undefined) {
    const url = new URL(values.listeners);
    if ((url.protocol !== 'http:' && url.protocol !== 'https:') || !url.hostname ||
      url.username || url.password || url.pathname !== '/' || url.search || url.hash) {
      throw new Error('Listener must be an HTTP or HTTPS origin');
    }
    scheme = url.protocol === 'https:' ? 'https' : 'http';
    host = url.hostname.replace(/^\[|\]$/gu, '');
    port = url.port ? Number(url.port) : scheme === 'https' ? 443 : 80;
  }
  if (!Number.isSafeInteger(port) || port < 0 || port > 65535) throw new Error('Listener port must be between 0 and 65535');
  const brokers = values['bootstrap-servers'] ?? env['SCHEMA_REGISTRY_KAFKA_BROKERS'];
  if (brokers !== undefined && !brokers.split(',').every((broker) => broker.trim())) {
    throw new Error('Bootstrap servers must be a comma-separated list of brokers');
  }
  const topic = values.topic ?? env['SCHEMA_REGISTRY_KAFKA_TOPIC'];
  if (topic !== undefined && !topic.trim()) throw new Error('Topic must be nonempty');
  return {
    help: values.help ?? false, host, port, storage, replicationFactor,
    ...(scheme === undefined ? {} : { scheme }),
    ...(brokers === undefined ? {} : { brokers }),
    ...(topic === undefined ? {} : { topic }),
  };
}
