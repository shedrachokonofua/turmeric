<script lang="ts">
  import type { TurmericApi, PersonSummary, SessionSummary } from '../api';

  let {
    api,
    projectId,
    initialDistinctId = '',
    onSelectPerson,
    onOpenSession,
  }: {
    api: TurmericApi;
    projectId: string;
    initialDistinctId?: string;
    onSelectPerson?: (id: string, replace?: boolean) => void;
    onOpenSession: (sid: string) => void;
  } = $props();

  let people = $state<PersonSummary[]>([]);
  let search = $state('');
  let selectedId = $state('');
  let profile = $state<{
    person: PersonSummary;
    sessions: SessionSummary[];
  } | null>(null);
  let loading = $state(false);
  let errMsg = $state('');

  async function loadPeople() {
    if (!projectId) return;
    loading = true;
    errMsg = '';
    try {
      const res = await api.people(projectId, search.trim());
      people = res.people;
      if (initialDistinctId) {
        await selectPerson(initialDistinctId, true, true);
      } else if (res.people.length > 0) {
        const keep = res.people.find((p) => p.distinct_id === selectedId);
        await selectPerson(keep ? keep.distinct_id : res.people[0].distinct_id, true, true);
      } else {
        selectedId = '';
        profile = null;
      }
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    } finally {
      loading = false;
    }
  }

  async function selectPerson(did: string, syncUrl = true, replace = false) {
    selectedId = did;
    if (syncUrl) {
      onSelectPerson?.(did, replace);
    }
    try {
      profile = await api.personDetail(projectId, did);
    } catch (e) {
      errMsg = e instanceof Error ? e.message : String(e);
    }
  }

  $effect(() => {
    void projectId;
    void loadPeople();
  });

  $effect(() => {
    if (initialDistinctId && initialDistinctId !== selectedId && projectId) {
      void selectPerson(initialDistinctId, false);
    }
  });
</script>

<div class="grid grid-cols-1 lg:grid-cols-12 gap-5 items-start">
  <div class="lg:col-span-5 space-y-3">
    <div class="card p-3 flex gap-2">
      <input
        class="input flex-1 text-xs"
        placeholder="Search distinct_id or email…"
        bind:value={search}
        onkeydown={(e) => e.key === 'Enter' && loadPeople()}
      />
      <button class="btn text-xs" onclick={loadPeople} disabled={loading}>Search</button>
    </div>

    {#if errMsg}
      <div class="alert-danger">{errMsg}</div>
    {/if}

    <div class="card divide-theme max-h-[75vh] overflow-y-auto">
      {#if people.length === 0}
        <div class="p-8 text-center text-xs text-muted">No visitors recorded yet.</div>
      {:else}
        {#each people as p (p.distinct_id)}
          <button
            type="button"
            onclick={() => selectPerson(p.distinct_id)}
            class="w-full text-left p-3.5 border-0 cursor-pointer block transition-colors {selectedId === p.distinct_id
              ? 'list-row-active border-l-2'
              : 'bg-transparent hover-surface'}"
          >
            <div class="flex items-center justify-between gap-2">
              <span class="font-mono text-xs text-ink truncate">{p.distinct_id}</span>
              <span class="badge font-mono shrink-0">{p.session_count} sess · {p.event_count} ev</span>
            </div>
            <div class="text-[11px] font-mono text-muted mt-1">
              Last seen {new Date(p.last_seen).toLocaleString()}
            </div>
          </button>
        {/each}
      {/if}
    </div>
  </div>

  <div class="lg:col-span-7">
    {#if profile}
      <div class="card p-5 space-y-4">
        <div>
          <div class="eyebrow">Person Profile</div>
          <div class="font-mono text-sm font-semibold text-ink mt-1 break-all">{profile.person.distinct_id}</div>
        </div>

        {#if Object.keys(profile.person.properties ?? {}).length > 0}
          <div class="space-y-1.5">
            <div class="eyebrow">Traits</div>
            <pre class="code-block max-h-48">{JSON.stringify(profile.person.properties, null, 2)}</pre>
          </div>
        {/if}

        <div class="space-y-2">
          <div class="eyebrow">Sessions ({profile.sessions.length})</div>
          <div class="divide-theme border border-theme rounded-lg overflow-hidden">
            {#each profile.sessions as s}
              <div class="p-3 flex items-center justify-between gap-3 bg-surface-2">
                <div class="min-w-0">
                  <div class="font-mono text-xs text-ink truncate">{s.entry_url || s.session_id}</div>
                  <div class="font-mono text-[11px] text-muted mt-0.5">
                    {new Date(s.start).toLocaleString()} · {s.event_count} events · {s.error_count} errors
                  </div>
                </div>
                <button class="btn text-xs shrink-0" onclick={() => onOpenSession(s.session_id)}>
                  Inspect
                </button>
              </div>
            {/each}
          </div>
        </div>
      </div>
    {:else}
      <div class="card p-12 text-center text-sm text-muted">
        Select a person on the left to view their traits and sessions.
      </div>
    {/if}
  </div>
</div>
EOF'