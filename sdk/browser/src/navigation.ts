import { enqueue } from "./capture.ts";
import { touchSession } from "./session.ts";

export interface NavigationOptions {
  enqueue?: (eventName: string, properties: Record<string, unknown>) => void;
  touchSession?: () => void;
  win?: Window;
}

export function initNavigation(options: NavigationOptions = {}): () => void {
  const win = options.win ?? (typeof window !== "undefined" ? window : null);
  if (!win) {
    return () => {};
  }

  const emit = options.enqueue ?? enqueue;
  const touch = options.touchSession ?? touchSession;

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
    try {
      updateScroll();
      emit("$pageleave", {
        $scroll_depth: maxScrollPct,
        $scroll_depth_px: maxDepthPx,
      });
    } catch {
      // Ignore
    }
  }

  function emitPageview(): void {
    try {
      touch();
      resetScroll();
      emit("$pageview", {});
    } catch {
      // Ignore
    }
  }

  // Track initial scroll
  updateScroll();

  // 1. Initial $pageview
  emitPageview();

  // 2. Scroll listener
  const scrollListener = () => {
    touch();
    updateScroll();
  };
  win.addEventListener("scroll", scrollListener, { passive: true });

  // 3. Patch history.pushState and replaceState
  const origPushState = win.history?.pushState;
  const origReplaceState = win.history?.replaceState;

  function handleUrlChange(newUrl: string | URL | null | undefined): void {
    const currentHref = win!.location.href;
    let targetHref: string;
    try {
      targetHref = newUrl !== null && newUrl !== undefined && newUrl !== "" ? new URL(String(newUrl), currentHref).href : currentHref;
    } catch {
      targetHref = currentHref;
    }

    if (targetHref !== currentHref) {
      emitPageleave();
    }
  }

  if (win.history && typeof origPushState === "function") {
    win.history.pushState = function (data: unknown, unused: string, url?: string | URL | null): void {
      handleUrlChange(url);
      origPushState.call(this, data, unused, url);
      touch();
      emitPageview();
    };
  }

  if (win.history && typeof origReplaceState === "function") {
    win.history.replaceState = function (data: unknown, unused: string, url?: string | URL | null): void {
      handleUrlChange(url);
      origReplaceState.call(this, data, unused, url);
      touch();
      emitPageview();
    };
  }

  // 4. popstate and hashchange listeners
  const popstateListener = () => {
    emitPageleave();
    touch();
    emitPageview();
  };

  const hashchangeListener = () => {
    emitPageleave();
    touch();
    emitPageview();
  };

  win.addEventListener("popstate", popstateListener);
  win.addEventListener("hashchange", hashchangeListener);

  // 5. pagehide listener for $pageleave
  const pagehideListener = () => {
    emitPageleave();
  };
  win.addEventListener("pagehide", pagehideListener);

  return () => {
    win.removeEventListener("scroll", scrollListener);
    win.removeEventListener("popstate", popstateListener);
    win.removeEventListener("hashchange", hashchangeListener);
    win.removeEventListener("pagehide", pagehideListener);
    if (win.history && origPushState) {
      win.history.pushState = origPushState;
    }
    if (win.history && origReplaceState) {
      win.history.replaceState = origReplaceState;
    }
  };
}
