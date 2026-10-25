import { init, recordedInit, type Turmeric, type TurmericOptions } from "./index.ts";
import { optionsFromInjected, readInjectedConfig, type InjectedConfig } from "./bootstrap.ts";
import { activeStoredSession } from "./session.ts";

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
  return injected === null ? null : init(fromInjected(injected));
}

// In full mode an active stored session outranks the injected one, so a reload
// keeps the visitor's session. Cookieless always takes the injected session.
function fromInjected(injected: InjectedConfig): TurmericOptions {
  const { sessionId, ...options } = optionsFromInjected(injected);
  if (injected.cookieless || activeStoredSession() === null) return { ...options, sessionId };
  return options;
}

(window as unknown as { turmeric: BrowserTurmeric }).turmeric = turmeric;

function bootstrap() {
  try {
    if (recordedInit() !== undefined) return;
    const injected = readInjectedConfig();
    if (injected === null) return;
    void turmeric(fromInjected(injected)).then(() => {
      document.documentElement.dataset.turmericReady = "1";
    }).catch(() => {});
  } catch {
    // The host page's load must not see an exception from the SDK.
  }
}

if (document.readyState === "loading") {
  document.addEventListener("DOMContentLoaded", bootstrap, { once: true });
} else {
  bootstrap();
}
