<script lang="ts">
  import { onMount, untrack } from 'svelte';
  import * as echarts from 'echarts/core';
  import { LineChart } from 'echarts/charts';
  import { GridComponent, TooltipComponent, LegendComponent } from 'echarts/components';
  import { CanvasRenderer } from 'echarts/renderers';
  import { createApi, type EventPage, type Interval } from '$lib/api';
  import { appendPage, mergeEvents, pollEvents } from '$lib/events';
  import { chartOption } from '$lib/chart';

  echarts.use([LineChart, GridComponent, TooltipComponent, LegendComponent, CanvasRenderer]);
  const storageKey = 'turmeric_api_token';
  let token = $state('');
  let draft = $state('');
  let ready = $state(false);
  let page = $state<EventPage>({ events: [], next_cursor: null });
  let interval = $state<Interval>('minute');
  let eventError = $state('');
  let chartError = $state('');
  let loading = $state(false);
  let updated = $state('Waiting for events');
  let chartElement: HTMLDivElement;
  let chart: echarts.ECharts | undefined;
  let loadMore = async () => {};

  function forgetToken() {
    localStorage.removeItem(storageKey);
    token = '';
    draft = '';
    page = { events: [], next_cursor: null };
  }

  function connect(event: SubmitEvent) {
    event.preventDefault();
    if (!draft.trim()) return;
    localStorage.setItem(storageKey, draft.trim());
    token = draft.trim();
    draft = '';
  }

  onMount(() => {
    token = localStorage.getItem(storageKey) ?? '';
    ready = true;
    chart = echarts.init(chartElement);
    const observer = new ResizeObserver(() => chart?.resize());
    observer.observe(chartElement);
    return () => { observer.disconnect(); chart?.dispose(); };
  });

  $effect(() => {
    const currentToken = token;
    if (!ready || !currentToken) { chart?.clear(); return; }
    const controller = new AbortController();
    const api = createApi(currentToken, forgetToken);
    let polling = false;
    async function poll() {
      if (polling) return;
      polling = true;
      try {
        const snapshot = page;
        const incoming = await pollEvents(snapshot, (cursor) => api.events({ limit: 100, cursor }, controller.signal));
        if (controller.signal.aborted) return;
        page = { events: mergeEvents(page.events, incoming.events), next_cursor: page === snapshot ? incoming.next_cursor : page.next_cursor };
        eventError = '';
        updated = `Updated ${new Date().toLocaleTimeString()}`;
      } catch (error) {
        if (!controller.signal.aborted) eventError = String(error);
      } finally { polling = false; }
    }
    loadMore = async () => {
      if (!page.next_cursor || loading) return;
      loading = true;
      try {
        const incoming = await api.events({ limit: 100, cursor: page.next_cursor }, controller.signal);
        if (!controller.signal.aborted) { page = appendPage(page, incoming); eventError = ''; }
      } catch (error) {
        if (!controller.signal.aborted) eventError = String(error);
      } finally { loading = false; }
    };
    untrack(() => { void poll(); });
    const timer = setInterval(poll, 2000);
    return () => { controller.abort(); clearInterval(timer); };
  });

  $effect(() => {
    const currentInterval = interval;
    if (!ready || !token) return;
    const controller = new AbortController();
    const api = createApi(token, forgetToken);
    let pending = false;
    async function refresh() {
      if (pending) return;
      pending = true;
      const to = new Date();
      const windowMs = currentInterval === 'minute' ? 3600000 : currentInterval === 'hour' ? 86400000 : 2592000000;
      try {
        const counts = await api.counts(currentInterval, new Date(to.getTime() - windowMs).toISOString(), to.toISOString(), controller.signal);
        if (!controller.signal.aborted) { chart?.setOption(chartOption(counts), true); chartError = ''; }
      } catch (error) {
        if (!controller.signal.aborted) chartError = String(error);
      } finally { pending = false; }
    }
    void refresh();
    const timer = setInterval(refresh, 10000);
    return () => { controller.abort(); clearInterval(timer); };
  });
</script>

<svelte:head><title>Turmeric / Live events</title><meta name="description" content="Live event stream and event counts" /></svelte:head>

<main>
  <header>
    <a class="brand" href="/app">turmeric<span> / observatory</span></a>
    <div class="status"><span class:connected={!!token} class="dot"></span>{token ? 'LIVE / 2s' : 'DISCONNECTED'}{#if token}<button class="quiet" onclick={forgetToken}>Change token</button>{/if}</div>
  </header>
  <section class="intro"><p class="eyebrow">YOUR PRODUCT, IN MOTION</p><h1>Every event.<br /><em>One clear view.</em></h1><p class="subtitle">A live window into the signals that matter.</p></section>
  <section class="panel chart-panel" aria-label="Event counts">
    <div class="section-head"><div><p class="eyebrow">01 / VOLUME</p><h2>Event counts</h2></div><label>Interval <select bind:value={interval}><option value="minute">Minute / last hour</option><option value="hour">Hour / last day</option><option value="day">Day / last 30 days</option></select></label></div>
    {#if chartError}<p role="alert" class="error">{chartError}</p>{/if}
    <div class="chart" bind:this={chartElement}></div>
  </section>
  <section class="panel">
    <div class="section-head"><div><p class="eyebrow">02 / STREAM</p><h2>Live events <span class="count">{page.events.length}</span></h2></div><small aria-live="polite">{updated}</small></div>
    {#if eventError}<p role="alert" class="error">{eventError}</p>{/if}
    <div class="table-scroll"><table><thead><tr><th>Time</th><th>Event</th><th>Distinct ID</th><th>Session ID</th><th>Element / URL</th><th>Properties</th></tr></thead><tbody>
      {#each page.events as event (event.uuid)}<tr><td class="time">{new Date(event.ts).toLocaleString()}</td><td class="event-name">{event.event}</td><td>{event.distinct_id}</td><td>{event.session_id || '—'}</td><td><div>{String(event.properties.$el_name ?? '—')}</div><div class="url">{String(event.properties.$current_url ?? '')}</div></td><td><details><summary>Inspect JSON</summary><pre>{JSON.stringify(event.properties, null, 2)}</pre></details></td></tr>{:else}<tr><td colspan="6" class="empty">{token ? 'Listening for your first event…' : 'Connect with an API token to see your event stream.'}</td></tr>{/each}
    </tbody></table></div>
    {#if page.next_cursor}<footer><button onclick={() => loadMore()} disabled={loading}>{loading ? 'Loading…' : 'Load more events'}</button></footer>{/if}
  </section>
  <p class="footnote">TURMERIC / Events poll every 2 seconds · Counts refresh every 10 seconds</p>
</main>
{#if ready && !token}
  <div class="scrim"><section class="token-panel" aria-labelledby="token-title"><p class="eyebrow">A PRIVATE WINDOW</p><h2 id="token-title">Connect your stream.</h2><p>Enter your API token to start watching events. It stays in this browser and is sent only to this server.</p><form onsubmit={connect}><label for="token">API token</label><input id="token" type="password" bind:value={draft} required autocomplete="off" placeholder="Paste your API token" /><button type="submit">Connect →</button></form></section></div>
{/if}
