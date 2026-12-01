<script lang="ts">
  import type { TurmericApi, PersonSummary, SessionSummary } from '../api';

  let {
    api,
    projectId,
    onOpenSession,
  }: {
    api: TurmericApi;
    projectId: string;
    onOpenSession: (sessionId: string) => void;
  } = $props();

  let search = $state('');
  let people = $state<PersonSummary[]>([]);
  let selected = $state<{ person: PersonSummary; sessions: SessionSummary[] } | null>(null);
  let loading = $state(false);
  let errMsg = $state('');

  async function load() {
    if (!projectId) return;
    loading = true;
    errMsg = '';
    try {
      const res = await api.people(projectId, search.trim());
      people = res.people;
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      loading = false;
    }
  }

  async function openPerson(did: string) {
    try {
      selected = await api.personDetail(projectId, did);
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    }
  }

  $effect(() => {
    void projectId;
    selected = null;
    void load();
  });
</script>

<div class="space-y-4">
  <div class="panel p-4 flex items-center gap-3">
    <input
      type="text"
      bind:value={search}
      placeholder="Search distinct_id or person properties…"
      class="w-72 text-sm"
      onkeydown={(e) => e.key === 'Enter' && load()}
    />
    <button onclick={load} disabled={loading}>{loading ? 'Loading…' : 'Search'}</button>
    <span class="font-mono text-xs text-[var(--muted)] ml-auto">{people.length} people</span>
  </div>

  {#if errMsg}
    <div class="panel error">{errMsg}</div>
  {/if}

  <div class="grid grid-cols-1 lg:grid-cols-12 gap-4">
    <div class="lg:col-span-5 panel overflow-hidden">
      <div class="p-3 border-b border-[var(--line)] font-bold text-sm">People & Profiles</div>
      {#if people.length === 0}
        <div class="empty">No identified or active users recorded yet.</div>
      {:else}
        <div class="divide-y divide-[var(--line)] max-h-[620px] overflow-y-auto">
          {#each people as p}
            <button
              type="button"
              onclick={() => openPerson(p.distinct_id)}
              class="w-full text-left p-3 border-0 rounded-none {selected?.person.distinct_id === p.distinct_id
                ? 'bg-[#e9eddf] text-[var(--ink)]'
                : 'bg-transparent text-[var(--ink)] hover:bg-[#f7f7ee]'}"
            >
              <div class="font-mono text-xs font-bold truncate">{p.distinct_id}</div>
              <div class="text-[11px] font-mono text-[var(--muted)] mt-1">
                {p.session_count} sessions · {p.event_count} events · last {new Date(p.last_seen).toLocaleDateString()}
              </div>
            </button>
          {/each}
        </div>
      {/if}
    </div>

    <div class="lg:col-span-7 panel p-4 space-y-4">
      {#if !selected}
        <div class="empty">Select a person to inspect their properties and session history.</div>
      {:else}
        <div>
          <div class="eyebrow">PERSON PROFILE</div>
          <h2 class="text-xl font-mono">{selected.person.distinct_id}</h2>
          <div class="text-xs font-mono text-[var(--muted)] mt-1">
            {selected.person.session_count} sessions · {selected.person.event_count} events
          </div>
        </div>

        <div>
          <div class="eyebrow">PROPERTIES</div>
          <pre class="max-w-full max-h-48 text-xs font-mono">{JSON.stringify(selected.person.properties, null, 2)}</pre>
        </div>

        <div>
          <div class="eyebrow">RECENT SESSIONS ({selected.sessions.length})</div>
          {#if selected.sessions.length === 0}
            <div class="empty py-4">No recent sessions.</div>
          {:else}
            <div class="space-y-2">
              {#each selected.sessions as s}
                <div class="p-2.5 rounded border border-[var(--line)] flex items-center justify-between gap-2">
                  <div>
                    <div class="font-mono text-xs font-bold">{s.session_id.slice(0, 14)}… · score {s.notability}</div>
                    <div class="text-xs text-[var(--muted)]">
                      {s.event_count} events · {s.error_count} errors · {s.exit_url}
                    </div>
                  </div>
                  <button type="button" onclick={() => onOpenSession(s.session_id)} class="py-1 px-2 text-xs">
                    Inspect
                  </button>
                </div>
              {/each}
            </div>
          {/if}
        </div>
      {/if}
    </div>
  </div>
</div>
