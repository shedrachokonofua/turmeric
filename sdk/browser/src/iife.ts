import { init, recordedInit, type Turmeric, type TurmericOptions } from "./index.ts";
import { optionsFromInjected, readInjectedConfig } from "./bootstrap.ts";

type BrowserTurmeric = ((options?: TurmericOptions) => Promise<Turmeric>) & {
  ready?: Promise<Turmeric>;
  instance?: Turmeric;
};

// One wrapper per page. A later evaluation of this script finds it already
// installed and keeps it, so the page never gets a second instance.
const existingWrapper = (window as unknown as { turmeric?: BrowserTurmeric }).turmeric;
const turmeric: BrowserTurmeric = existingWrapper ?? createWrapper();

function createWrapper(): BrowserTurmeric {
  const wrapper: BrowserTurmeric = (options) => {
    if (wrapper.ready !== undefined) return wrapper.ready;
    const started = resolveStart(options);
    if (started === null) return Promise.reject(new Error("turmeric: no options and no injected config"));
    wrapper.ready = started;
    void started.then((instance) => { wrapper.instance = instance; }, () => {});
    return started;
  };
  return wrapper;
}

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
