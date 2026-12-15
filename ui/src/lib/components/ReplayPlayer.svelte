<script lang="ts">
  import { onDestroy } from 'svelte';
  import { Code2, FastForward, Pause, Play, RotateCcw, Tv } from '@lucide/svelte';

  let { events,seekAt }: { events: unknown[];seekAt?:number } = $props();

  type ReplayerInstance = {
    play: (timeOffset?: number) => void;
    pause: (timeOffset?: number) => void;
    getCurrentTime: () => number;
    getMetaData: () => { startTime: number; endTime: number; totalTime: number };
    setConfig: (config: Record<string, unknown>) => void;
    on: (event: string, handler: (...args: unknown[]) => void) => void;
    destroy: () => void;
  };

  let stageHost = $state<HTMLDivElement | null>(null);
  let viewportBox = $state<HTMLDivElement | null>(null);
  let replayer = $state.raw<ReplayerInstance | null>(null);
  let playing = $state(false);
  let speed = $state(2);
  let skipInactive = $state(true);
  let currentMs = $state(0);
  let totalMs = $state(0);
  let recordedW = $state(1280);
  let recordedH = $state(720);
  let scale = $state(0.6);
  let mode = $state<'visual' | 'raw'>('visual');
  let rawIdx = $state(0);
  let initError = $state('');
  let rafId = 0;

  $effect(()=>{
    if(replayer && seekAt){
      const offset = Math.max(0, Math.min(totalMs, seekAt - replayer.getMetaData().startTime));
      replayer.pause(offset);
      currentMs = offset;
      playing=false;
    }
  });

  function fmtTime(ms: number): string {
    const totalSec = Math.max(0, Math.floor(ms / 1000));
    const m = Math.floor(totalSec / 60);
    const s = totalSec % 60;
    return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
  }

  function updateScale() {
    if (!viewportBox || recordedW <= 0) return;
    const availW = Math.max(320, viewportBox.clientWidth - 16);
    const maxH = 540;
    const scaleW = availW / recordedW;
    const scaleH = maxH / Math.max(320, recordedH);
    scale = Math.min(1, scaleW, scaleH);
  }

  function startClock() {
    cancelAnimationFrame(rafId);
    const tick = () => {
      if (replayer && playing) {
        currentMs = Math.min(totalMs, Math.max(0, replayer.getCurrentTime()));
        rafId = requestAnimationFrame(tick);
      }
    };
    rafId = requestAnimationFrame(tick);
  }

  function destroyReplayer() {
    cancelAnimationFrame(rafId);
    playing = false;
    if (replayer) {
      try {
        replayer.destroy();
      } catch {
        // ignore
      }
      replayer = null;
    }
    if (stageHost) {
      stageHost.innerHTML = '';
    }
  }

  async function mountReplayer(evList: unknown[]) {
    destroyReplayer();
    initError = '';
    currentMs = 0;
    totalMs = 0;
    if (!stageHost || evList.length < 2) return;

    // Extract viewport dimensions from Meta event (type === 4) if present
    for (const ev of evList) {
      const rec = ev as { type?: number; data?: { width?: number; height?: number } };
      if (rec?.type === 4 && rec.data?.width && rec.data?.height) {
        recordedW = rec.data.width;
        recordedH = rec.data.height;
        break;
      }
    }
    updateScale();

    try {
      const [{ Replayer }] = await Promise.all([
        import('rrweb'),
        import('rrweb/dist/style.css'),
      ]);
      if (!stageHost) return;
      const inst = new Replayer(evList as never[], {
        root: stageHost,
        speed,
        skipInactive,
        showWarning: false,
        showDebug: false,
        mouseTail: { duration: 400, strokeStyle: '#f59e0b' },
        UNSAFE_replayCanvas: false,
      }) as unknown as ReplayerInstance;

      replayer = inst;
      const meta = inst.getMetaData();
      totalMs = Math.max(0, meta.totalTime || 0);

      inst.on('finish', () => {
        playing = false;
        currentMs = totalMs;
        cancelAnimationFrame(rafId);
      });
      inst.on('resize', (dim: unknown) => {
        const d = dim as { width?: number; height?: number };
        if (d?.width && d?.height) {
          recordedW = d.width;
          recordedH = d.height;
          updateScale();
        }
      });

      // Render initial frame paused at t=0
      inst.pause(0);
    } catch (e) {
      initError = e instanceof Error ? e.message : String(e);
    }
  }

  function togglePlay() {
    if (!replayer) return;
    if (playing) {
      replayer.pause();
      playing = false;
      cancelAnimationFrame(rafId);
    } else {
      const startAt = currentMs >= totalMs - 50 ? 0 : currentMs;
      replayer.play(startAt);
      playing = true;
      startClock();
    }
  }

  function restart() {
    if (!replayer) return;
    currentMs = 0;
    replayer.play(0);
    playing = true;
    startClock();
  }

  function setSpeed(next: number) {
    speed = next;
    replayer?.setConfig({ speed: next });
  }

  function toggleSkipInactive() {
    skipInactive = !skipInactive;
    replayer?.setConfig({ skipInactive });
  }

  function onScrub(e: Event) {
    const val = Number((e.currentTarget as HTMLInputElement).value);
    currentMs = val;
    if (!replayer) return;
    if (playing) {
      replayer.play(val);
    } else {
      replayer.pause(val);
    }
  }

  $effect(() => {
    const list = events;
    const m = mode;
    const host = stageHost;
    if (m === 'visual' && host && list.length >= 2) {
      void mountReplayer(list);
    }
    return () => {
      destroyReplayer();
    };
  });

  $effect(() => {
    if (!viewportBox || typeof ResizeObserver === 'undefined') return;
    const ro = new ResizeObserver(() => updateScale());
    ro.observe(viewportBox);
    return () => ro.disconnect();
  });

  onDestroy(() => destroyReplayer());
</script>

<div class="space-y-3">
  <div class="flex flex-wrap items-center justify-between gap-2">
    <div class="flex items-center gap-2 flex-wrap">
      {#if mode === 'visual'}
        <button
          type="button"
          class="btn btn-primary text-xs py-1.5 px-3"
          onclick={togglePlay}
          disabled={!replayer}
        >
          {#if playing}
            <Pause size={13} /> Pause
          {:else}
            <Play size={13} /> Play
          {/if}
        </button>
        <button
          type="button"
          class="btn text-xs py-1.5 px-2.5"
          onclick={restart}
          disabled={!replayer}
          title="Restart from beginning"
        >
          <RotateCcw size={13} />
        </button>

        <div class="seg-group" role="group" aria-label="Playback speed">
          {#each [1, 2, 4, 8] as sp}
            <button
              type="button"
              onclick={() => setSpeed(sp)}
              class="seg-btn {speed === sp ? 'seg-btn-active' : ''}"
            >
              {sp}×
            </button>
          {/each}
        </div>

        <button
          type="button"
          onclick={toggleSkipInactive}
          class="pill flex items-center gap-1.5 {skipInactive ? 'pill-active' : ''}"
          title="Automatically fast-forward through idle gaps"
        >
          <FastForward size={12} /> Skip idle
        </button>
      {/if}
    </div>

    <div class="flex items-center gap-2">
      <span class="font-mono text-xs text-muted">{events.length.toLocaleString()} frames</span>
      <div class="seg-group" role="group" aria-label="Replay view mode">
        <button
          type="button"
          onclick={() => (mode = 'visual')}
          class="seg-btn {mode === 'visual' ? 'seg-btn-active' : ''}"
        >
          <Tv size={12} /> Player
        </button>
        <button
          type="button"
          onclick={() => (mode = 'raw')}
          class="seg-btn {mode === 'raw' ? 'seg-btn-active' : ''}"
        >
          <Code2 size={12} /> Raw JSON
        </button>
      </div>
    </div>
  </div>

  {#if initError}
    <div class="alert-danger">Replay player error: {initError}</div>
  {/if}

  {#if mode === 'visual'}
    {#if events.length < 2}
      <div class="card-subtle p-8 text-center text-sm text-muted">
        Not enough rrweb frames ({events.length}) to render a visual playback yet — switch to Raw JSON to inspect.
      </div>
    {:else}
      <div class="space-y-2">
        <div class="flex items-center gap-3">
          <span class="font-mono text-xs text-muted w-12 text-right">{fmtTime(currentMs)}</span>
          <input
            type="range"
            min="0"
            max={Math.max(1, totalMs)}
            value={currentMs}
            oninput={onScrub}
            class="flex-1 accent-amber-500 cursor-pointer"
          />
          <span class="font-mono text-xs text-muted w-12">{fmtTime(totalMs)}</span>
        </div>

        <div
          bind:this={viewportBox}
          class="rounded-lg border border-theme bg-surface-2 p-2 overflow-hidden flex items-center justify-center"
          style="min-height: 360px;"
        >
          <div
            class="relative overflow-hidden rounded border border-theme bg-white shadow-sm"
            style="width: {Math.round(recordedW * scale)}px; height: {Math.round(recordedH * scale)}px;"
          >
            <div
              bind:this={stageHost}
              style="width: {recordedW}px; height: {recordedH}px; transform: scale({scale}); transform-origin: top left;"
            ></div>
          </div>
        </div>
      </div>
    {/if}
  {:else}
    <div class="space-y-3">
      <div class="flex items-center gap-3">
        <input
          type="range"
          min="0"
          max={Math.max(0, events.length - 1)}
          bind:value={rawIdx}
          class="flex-1 accent-amber-500"
        />
        <span class="font-mono text-xs text-muted">
          Frame {rawIdx + 1} / {events.length}
        </span>
      </div>
      <pre class="code-block max-h-[420px]">{JSON.stringify(events[rawIdx], null, 2)}</pre>
    </div>
  {/if}
</div>
