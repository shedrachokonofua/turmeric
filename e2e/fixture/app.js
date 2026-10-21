(async () => {
  const params = new URLSearchParams(location.search);
  // The IIFE exports the async init function; its result owns the session API.
  window.__turmeric = await window.turmeric({
    token: params.get("token"),
    ingestUrl: params.get("ingestUrl"),
    flushIntervalMs: 1000,
  });
  document.getElementById("spa-link").addEventListener("click", (event) => {
    event.preventDefault();
    history.pushState({}, "", "/spa-nav");
  });
  window.__ready = true;
})();
