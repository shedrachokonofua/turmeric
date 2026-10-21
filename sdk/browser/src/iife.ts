import { init, type Turmeric, type TurmericOptions } from "./index.ts";

type BrowserInit = ((options: TurmericOptions) => Promise<Turmeric>) & { instance?: Turmeric };

let initialized = false;
const turmeric: BrowserInit = async (options) => {
  initialized = true;
  const instance = await init(options);
  turmeric.instance = instance;
  return instance;
};

(window as unknown as { turmeric: BrowserInit }).turmeric = turmeric;

function bootstrap() {
  if (initialized) return;
  const script = document.getElementById("turmeric-config");
  if (!script?.textContent) return;
  try {
    const config = JSON.parse(script.textContent);
    if (typeof config.token !== "string" || typeof config.ingest_url !== "string") return;
    void turmeric({
      token: config.token,
      ingestUrl: config.ingest_url,
      renewUrl: config.renew_url,
      sessionId: config.session_id,
      release: config.release,
      flushIntervalMs: config.remote_config?.flush_interval_ms,
      navigation: config.remote_config?.navigation,
      autocapture: config.remote_config?.autocapture,
    }).catch(() => {});
  } catch {
    // Invalid injected JSON must not prevent the page from loading.
  }
}

if (document.readyState === "loading") {
  document.addEventListener("DOMContentLoaded", bootstrap, { once: true });
} else {
  bootstrap();
}
