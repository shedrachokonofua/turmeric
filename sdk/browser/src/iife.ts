import { init, recordedInit, type Turmeric, type TurmericOptions } from "./index.ts";
import { optionsFromInjected, readInjectedConfig } from "./bootstrap.ts";

type BrowserTurmeric = ((options?: TurmericOptions) => Promise<Turmeric>) & {
  ready?: Promise<Turmeric>;
  instance?: Turmeric;
};

// Each evaluation of this script installs its own wrapper; the shared init record
// in index.ts is what keeps a page from ending up with two instances.
const turmeric: BrowserTurmeric = (options) => {
  if (turmeric.ready !== undefined) return turmeric.ready;
  const started = resolveStart(options);
  if (started === null) return Promise.reject(new Error("turmeric: no options and no injected config"));
  turmeric.ready = started;
  void started.then((instance) => { turmeric.instance = instance; }, () => {});
  return started;
};

function resolveStart(options: TurmericOptions | undefined): Promise<Turmeric> | null {
  if (options !== undefined) return init(options);
  const existing = recordedInit();
  if (existing !== undefined) return existing;
  const injected = readInjectedConfig();
  return injected === null ? null : init(optionsFromInjected(injected));
}

(window as unknown as { turmeric: BrowserTurmeric }).turmeric = turmeric;

function bootstrap() {
  if (recordedInit() !== undefined) return;
  const injected = readInjectedConfig();
  if (injected === null) return;
  void turmeric(optionsFromInjected(injected)).catch(() => {});
}

if (document.readyState === "loading") {
  document.addEventListener("DOMContentLoaded", bootstrap, { once: true });
} else {
  bootstrap();
}
