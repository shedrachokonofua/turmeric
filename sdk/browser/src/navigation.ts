import { enqueue } from "./capture.ts";
import { touchSession } from "./session.ts";

export interface NavigationOptions {
  enqueue?: (eventName: string, properties: Record<string, unknown>) => void;
  touchSession?: () => void;
  win?: Window;
}

interface HistoryPatchState {
  origPushState: History["pushState"];
  origReplaceState: History["replaceState"];
  wrappedPushState: History["pushState"];
  wrappedReplaceState: History["replaceState"];
  handlers: Set<() => void>;
}

const NAVIGATION_KEY = Symbol.for("turmeric.navigation.facts");

/**
 * Internal subscription for other capture modules (frustration suppression).
 * It fires after a same-document URL change is reconciled, whether or not the
 * navigation events themselves are enabled. Returns the unsubscribe function.
 */
export function onNavigate(listener: () => void): () => void {
  let listeners = Reflect.get(globalThis, NAVIGATION_KEY) as Set<() => void> | undefined;
  if (!listeners) Reflect.set(globalThis, NAVIGATION_KEY, listeners = new Set());
  listeners.add(listener);
  return () => { listeners.delete(listener); };
}

function notifyNavigate(): void {
  const listeners = Reflect.get(globalThis, NAVIGATION_KEY) as Set<() => void> | undefined;
  for (const listener of listeners ?? []) {
    try { listener(); } catch { /* Consumers cannot break navigation. */ }
  }
}

const historyPatches = new WeakMap<History, HistoryPatchState>();
function patchHistory(history: History, handler: () => void): () => void {
  let state = historyPatches.get(history);
  if (!state || history.pushState !== state.wrappedPushState || history.replaceState !== state.wrappedReplaceState) {
    const origPush = history.pushState;
    const origReplace = history.replaceState;
    const handlers = new Set<() => void>();

    const wrappedPushState = function (this: History, data: unknown, unused: string, url?: string | URL | null): void {
      origPush.call(this, data, unused, url);
      for (const handler of Array.from(handlers)) {
        try {
          handler();
        } catch {
          // Isolate SDK callback failures without swallowing native history errors
        }
      }
    };

    const wrappedReplaceState = function (this: History, data: unknown, unused: string, url?: string | URL | null): void {
      origReplace.call(this, data, unused, url);
      for (const handler of Array.from(handlers)) {
        try {
          handler();
        } catch {
          // Isolate SDK callback failures without swallowing native history errors
        }
      }
    };

    history.pushState = wrappedPushState;
    history.replaceState = wrappedReplaceState;

    state = {
      origPushState: origPush,
      origReplaceState: origReplace,
      wrappedPushState,
      wrappedReplaceState,
      handlers,
    };
    historyPatches.set(history, state);
  }
  const patch = state;
  patch.handlers.add(handler);
  return () => {
    patch.handlers.delete(handler);
    if (patch.handlers.size === 0) {
      if (history.pushState === patch.wrappedPushState) {
        history.pushState = patch.origPushState;
      }
      if (history.replaceState === patch.wrappedReplaceState) {
        history.replaceState = patch.origReplaceState;
      }
      if (historyPatches.get(history) === patch) historyPatches.delete(history);
    }
  };
}

function watchHistory(win: Window, handler: () => void): () => void {
  const history = win.history;
  if (!history || typeof history.pushState !== "function" || typeof history.replaceState !== "function") {
    return () => {};
  }
  return patchHistory(history, handler);
}

/**
 * Navigation facts for other capture modules (frustration) without installing
 * pageview/pageleave emission, scroll measurement or session activity.
 * Returns the unsubscribe function.
 */
export function initNavigationFacts(options: NavigationOptions = {}): () => void {
  const win = options.win ?? (typeof window !== "undefined" ? window : null);
  if (!win) {
    return () => {};
  }
  let currentHref = win.location.href;
  let handling = false;
  const handleUrlChange = () => {
    if (handling) return;
    handling = true;
    try {
      while (win.location.href !== currentHref) {
        currentHref = win.location.href;
        notifyNavigate();
      }
    } catch {
      // Ignore location access errors
    } finally {
      handling = false;
    }
  };
  const unwatchHistory = watchHistory(win, handleUrlChange);
  win.addEventListener("popstate", handleUrlChange);
  win.addEventListener("hashchange", handleUrlChange);
  return () => {
    unwatchHistory();
    win.removeEventListener("popstate", handleUrlChange);
    win.removeEventListener("hashchange", handleUrlChange);
  };
}

export function initNavigation(options: NavigationOptions = {}): () => void {
  const win = options.win ?? (typeof window !== "undefined" ? window : null);
  if (!win) {
    return () => {};
  }
  // Facts fire even when navigation events are disabled; this producer also
  // backs onNavigate for consumers such as frustration.
  const stopFacts = initNavigationFacts({ win });

  const emit = options.enqueue ?? enqueue;
  const touch = options.touchSession ?? touchSession;

  const safeTouch = () => {
    try {
      touch();
    } catch {
      // Isolate SDK touch callback failures (e.g. storage denied or quota exceeded)
    }
  };

  let currentHref = win.location.href;
  let maxDepthPx = 0;
  let maxScrollPct = 0;

  function updateScroll(): void {
    try {
      const doc = win!.document;
      const docHeight = Math.max(
        doc?.documentElement?.scrollHeight || 0,
        doc?.body?.scrollHeight || 0,
        doc?.documentElement?.offsetHeight || 0,
        doc?.body?.offsetHeight || 0,
        win!.innerHeight || 0,
      );
      const scrollY = Math.max(
        win!.scrollY || 0,
        win!.pageYOffset || 0,
        doc?.documentElement?.scrollTop || 0,
        doc?.body?.scrollTop || 0,
      );
      const viewportHeight = win!.innerHeight || 0;
      const currentDepthPx = docHeight > 0 ? Math.min(docHeight, Math.round(scrollY + viewportHeight)) : 0;
      const currentPct = docHeight > 0 ? Math.min(100, Math.max(0, Math.round((currentDepthPx / docHeight) * 100))) : 0;

      if (currentDepthPx > maxDepthPx) {
        maxDepthPx = currentDepthPx;
      }
      if (currentPct > maxScrollPct) {
        maxScrollPct = currentPct;
      }
    } catch {
      // Ignore scroll measurement errors
    }
  }

  function resetScroll(): void {
    maxDepthPx = 0;
    maxScrollPct = 0;
    updateScroll();
  }

  function emitPageleave(): void {
    updateScroll();
    safeTouch();
    try {
      emit("$pageleave", {
        $current_url: currentHref,
        $scroll_depth: maxScrollPct,
        $scroll_depth_px: maxDepthPx,
      });
    } catch {
      // Ignore
    }
  }

  function emitPageview(): void {
    safeTouch();
    resetScroll();
    try {
      emit("$pageview", { $current_url: currentHref });
    } catch {
      // Ignore
    }
  }

  let handlingUrlChange = true;

  const scrollListener = () => {
    safeTouch();
    updateScroll();
  };
  win.addEventListener("scroll", scrollListener, { passive: true });

  function handleUrlChange(): void {
    if (handlingUrlChange) return;
    handlingUrlChange = true;
    try {
      safeTouch();
      while (win!.location.href !== currentHref) {
        emitPageleave();
        // Hooks may navigate again; attribute the view to the reconciled URL.
        currentHref = win!.location.href;
        emitPageview();
      }
    } catch {
      // Ignore location access errors
    } finally {
      handlingUrlChange = false;
    }
  }

  const unwatchHistory = watchHistory(win, handleUrlChange);
  const popstateListener = handleUrlChange;
  const hashchangeListener = handleUrlChange;

  win.addEventListener("popstate", popstateListener);
  win.addEventListener("hashchange", hashchangeListener);

  const pagehideListener = () => {
    emitPageleave();
  };
  win.addEventListener("pagehide", pagehideListener);

  // Observe history before hooks run, but defer their transitions until emission ends.
  emitPageview();
  handlingUrlChange = false;
  handleUrlChange();

  return () => {
    win.removeEventListener("scroll", scrollListener);
    win.removeEventListener("popstate", popstateListener);
    win.removeEventListener("hashchange", hashchangeListener);
    win.removeEventListener("pagehide", pagehideListener);

    unwatchHistory();
    stopFacts();
  };
}
