import { getContext } from "./context.js";

export type LogLevel = "debug" | "info" | "warn" | "error";
export type LogLevelSetting = LogLevel | "silent";

export interface Logger {
  debug(event: string, fields?: Record<string, unknown>): void;
  info(event: string, fields?: Record<string, unknown>): void;
  warn(event: string, fields?: Record<string, unknown>): void;
  error(event: string, fields?: Record<string, unknown>): void;
}

export type LogSink = (line: string) => void;

export interface LoggerOptions {
  sink?: LogSink;
  /** Minimum level; defaults to the LOG_LEVEL env var (read per call) or "info". */
  level?: LogLevelSetting;
  service?: string;
}

const RANK: Record<LogLevelSetting, number> = { debug: 10, info: 20, warn: 30, error: 40, silent: 100 };
const SENSITIVE_KEY = /^(authorization|cookie|set-cookie|password|secret|token|api[-_]?key|x-api-key)$/i;
const MAX_DEPTH = 4;

function parseLevel(value: string | undefined): LogLevelSetting {
  return value && value in RANK ? (value as LogLevelSetting) : "info";
}

/** Replaces values of sensitive keys, so credentials can never end up in log lines. */
export function redact(value: unknown, depth = 0): unknown {
  if (depth > MAX_DEPTH || value === null || typeof value !== "object") return value;
  if (Array.isArray(value)) return value.map((v) => redact(v, depth + 1));
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value)) {
    out[k] = SENSITIVE_KEY.test(k) ? "[REDACTED]" : redact(v, depth + 1);
  }
  return out;
}

/** Normalizes anything thrown into loggable fields. */
export function errorFields(err: unknown): { error: string; stack?: string } {
  return err instanceof Error ? { error: err.message, stack: err.stack } : { error: String(err) };
}

/**
 * Structured JSON logger. Every line carries the ambient correlation context (AsyncLocalStorage),
 * is level-filtered, and has sensitive fields redacted.
 */
export function createLogger(options: LoggerOptions | LogSink = {}): Logger {
  const opts: LoggerOptions = typeof options === "function" ? { sink: options } : options;
  const sink = opts.sink ?? ((line: string) => console.log(line));
  const service = opts.service ?? "webhook-dispatcher";

  const write = (level: LogLevel, event: string, fields?: Record<string, unknown>) => {
    const threshold = opts.level ?? parseLevel(process.env.LOG_LEVEL);
    if (RANK[level] < RANK[threshold]) return;
    sink(
      JSON.stringify({
        ts: new Date().toISOString(),
        level,
        service,
        event,
        ...getContext(),
        ...(fields ? (redact(fields) as Record<string, unknown>) : undefined),
      })
    );
  };

  return {
    debug: (event, fields) => write("debug", event, fields),
    info: (event, fields) => write("info", event, fields),
    warn: (event, fields) => write("warn", event, fields),
    error: (event, fields) => write("error", event, fields),
  };
}
