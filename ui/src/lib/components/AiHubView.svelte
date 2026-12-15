<script lang="ts">
  import type { TurmericApi } from '../api';
  let {api,projectId,projectSlug,onOpenSession}:{
    api:TurmericApi; projectId:string; projectSlug:string; onOpenSession:(sid:string,at?:number)=>void
  }=$props();
  let inbox=$state<Awaited<ReturnType<TurmericApi['findings']>>>();
  let report=$state<Awaited<ReturnType<TurmericApi['investigation']>>>();
  let error=$state('');
  let busy=$state(false);
  let question=$state('What explains this regression? Cite the evidence and identify missing data.');
  let generation=0;
  $effect(()=>{
    const id=projectId;
    inbox=undefined;report=undefined;busy=false;error='';
    let live=true;
    api.findings(id).then(v=>{if(live)inbox=v}).catch(e=>{if(live)error=String(e)});
    return ()=>{live=false;generation++};
  });
  async function dismiss(id: string) {
    const token = generation;
    try {
      await api.dismissFinding(projectId, id);
      const row = inbox?.findings.find(item => item.id === id);
      if (row && token === generation) row.status = 'dismissed';
    } catch (e) {
      if (token === generation) error = String(e);
    }
  }
  async function investigate(sid:string,fid:string){
    const token=generation,id=projectId;
    busy=true;error='';report=undefined;
    try{
      const run=await api.aiInvestigate(id,question,sid,fid);
      for(let i=0;i<90 && token===generation;i++){
        const next=await api.investigation(id,run.id);
        if(token!==generation)return;
        report=next;
        if(!['queued','running'].includes(next.status))return;
        await new Promise(resolve=>setTimeout(resolve,2000));
      }
      if(token===generation)error='Polling stopped. Investigation ID '+run.id;
    }catch(e){if(token===generation)error=String(e)}
    finally{if(token===generation)busy=false}
  }
</script>
<section class="space-y-5">
  <header>
    <div class="eyebrow">{projectSlug} / Agent runtime · {inbox?.capabilities.runtime ?? 'Loading…'}</div>
    <h1 class="text-2xl font-semibold">Findings inbox</h1>
  </header>
  {#if error}<p role="alert" class="alert-warn">{error}</p>{/if}
  {#if inbox}
    {#if inbox.capabilities.enabled}
      <label>Investigation question<input class="input w-full" maxlength="4096" bind:value={question} /></label>
    {:else}
      <p>Deterministic detection is active. Connect an MCP client to <code>/mcp</code> with a scoped bearer token to inspect evidence.</p>
    {/if}
    {#if report}
      <article class="panel p-4" aria-live="polite">
        <h2>Investigation · {report.status}</h2>
        {#if report.status==='completed'}
          <p>{report.report_json?.report?.summary ?? 'No summary returned.'}</p>
          <strong>{report.verified?'Citations verified':'Citations missing or unsupported'}</strong>
          {#each Array.isArray(report.report_json?.report?.citations) ? report.report_json.report.citations : [] as ref}
            <div class="font-mono text-xs">{ref?.channel} · {ref?.uuid}</div>
          {/each}
          {#each report.report_json?.unsupported_citations ?? [] as ref}
            <p class="alert-warn">Unsupported citation {JSON.stringify(ref)}</p>
          {/each}
        {/if}
      </article>
    {/if}
    {#each inbox.findings as f (f.id)}
      <article class="panel p-4 space-y-2">
        <div class="eyebrow">{f.status} · {f.release || 'Release unknown'}</div>
        <h2 class="font-semibold">{f.category.replaceAll('_',' ')}</h2>
        <p>{f.impact.affected} of {f.impact.exposed} sessions affected · baseline {f.impact.baseline_affected} of {f.impact.baseline_exposed}</p>
        {#if f.status !== 'dismissed'}
          <button class="btn" onclick={()=>dismiss(f.id)}>Dismiss</button>
        {/if}
        {#if f.session_id}
          <button class="btn" onclick={()=>onOpenSession(f.session_id!,f.impact.at_ms)}>Open session replay</button>
          {#if inbox.capabilities.enabled}
            <button class="btn" disabled={busy || !question.trim()} onclick={()=>investigate(f.session_id!,f.id)}>Investigate</button>
          {/if}
        {/if}
      </article>
    {:else}
      <p>No findings yet. Detection requires at least 30 sessions in both windows.</p>
    {/each}
  {/if}
</section>
