import { createApp } from "./app.js";
import { StubWebhookHttpClient } from "./client/webhookHttpClient.js";
import { Dispatcher } from "./dispatcher/dispatcher.js";
import { createLogger } from "./observability/logger.js";
import { parseApiKeys } from "./security/apiKey.js";

const DEV_API_KEY = "dev-api-key";
const logger = createLogger();
const port = Number(process.env.PORT ?? 8080);

let apiKeys = parseApiKeys(process.env.API_KEYS);
if (apiKeys.length === 0) {
  if (process.env.NODE_ENV === "production") {
    logger.error("config.missing_api_keys", { hint: "set API_KEYS to a comma-separated list of keys" });
    process.exit(1);
  }
  apiKeys = [DEV_API_KEY];
  logger.warn("config.using_dev_api_key", { hint: `set API_KEYS; falling back to "${DEV_API_KEY}" outside production` });
}

const { app, store } = createApp({ apiKeys, logger });

const dispatcher = new Dispatcher({
  store,
  client: new StubWebhookHttpClient(),
  logger,
  workers: 3,
  concurrencyPerWorker: 2,
});

const server = app.listen(port, () => {
  console.log(`[webhook-dispatcher] listening on http://localhost:${port}`);
  dispatcher.start();
});

async function shutdown(): Promise<void> {
  server.close();
  await dispatcher.stop();
  process.exit(0);
}
process.once("SIGINT", () => void shutdown());
process.once("SIGTERM", () => void shutdown());
