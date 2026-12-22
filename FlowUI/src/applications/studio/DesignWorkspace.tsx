import { useState } from 'react';
import { Alert, Box, Button, Checkbox, Dialog, DialogActions, DialogContent, DialogTitle, FormControlLabel, MenuItem, Stack, TextField, Typography } from '@mui/material';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { request } from '../../core/api';

type Kind = 'WORKFLOW' | 'MESSAGE' | 'CONNECTION' | 'MAPPING';
type Artifact = { id: string; kind: Kind; name: string; latestRevision: number };
type Revision = { artifactId: string; revision: number; content: string; createdAt: string };
type Item = { artifactId: string; revision: number };
type Release = { id: string; name: string; environment: string; status: string; reviewReason: string | null; reviewedAt: string | null; items: Item[] };
const templates: Record<Kind,string> = {
  WORKFLOW: JSON.stringify({ bpmnXml: '' },null,2),
  MESSAGE: JSON.stringify({ version: 1, description: '', sample: {} },null,2),
  CONNECTION: JSON.stringify({ transport: 'KAFKA', cluster: '', topic: '', groupId: '', messageName: '', workflow: '' },null,2),
  MAPPING: JSON.stringify({ language: 'JSLT', expression: '' },null,2),
};
const errorText = (e: unknown) => e instanceof Error ? e.message : String(e);
export default function DesignWorkspace({ base, close, currentXml, openWorkflow }: { base: string; close: () => void; currentXml: string | null; openWorkflow: (xml: string) => void }) {
  const client=useQueryClient();
  const [artifactOffset,setArtifactOffset]=useState(0), [releaseOffset,setReleaseOffset]=useState(0);
  const artifacts=useQuery({ queryKey:['design-artifacts',base,artifactOffset],queryFn:()=>request<Artifact[]>(base+'/artifacts?offset='+artifactOffset) });
  const releases=useQuery({ queryKey:['design-releases',base,releaseOffset],queryFn:()=>request<Release[]>(base+'/releases?offset='+releaseOffset) });
  const [editing,setEditing]=useState<Artifact|null>(null);
  const [revision,setRevision]=useState<number|null>(null);
  const [kind,setKind]=useState<Kind>('WORKFLOW'), [name,setName]=useState('');
  const [content,setContent]=useState(currentXml ? JSON.stringify({bpmnXml:currentXml},null,2) : templates.WORKFLOW);
  const [items,setItems]=useState<Item[]>([]), [releaseName,setReleaseName]=useState(''),[environment,setEnvironment]=useState('local');
  const [review,setReview]=useState<Release|null>(null),[reason,setReason]=useState('');
  const [inspected,setInspected]=useState<string[]>([]),[preview,setPreview]=useState<Revision|null>(null);
  const revisionKey=(item:Item)=>item.artifactId+':'+item.revision;
  const allInspected=!!review&&review.items.every(item=>inspected.includes(revisionKey(item)));
  const [busy,setBusy]=useState(false),[error,setError]=useState(''),[notice,setNotice]=useState('');
  const refresh=async()=>{await Promise.all([client.invalidateQueries({queryKey:['design-artifacts',base]}),client.invalidateQueries({queryKey:['design-releases',base]})]);};
  async function run(job:()=>Promise<void>){
    if(busy)return;setBusy(true);setError('');setNotice('');
    try{await job();}catch(e){setError(errorText(e));}finally{setBusy(false);}
  }
  function reset(next:Kind='WORKFLOW'){setEditing(null);setRevision(null);setKind(next);setName('');setContent(next==='WORKFLOW'&&currentXml?JSON.stringify({bpmnXml:currentXml},null,2):templates[next]);}
  async function open(a:Artifact){
    const r=await request<Revision>(base+'/artifacts/'+a.id+'/revisions/'+a.latestRevision);
    setEditing(a);setRevision(r.revision);setKind(a.kind);setName(a.name);setContent(JSON.stringify(JSON.parse(r.content),null,2));
  }
  async function save(){
    const parsed:unknown=JSON.parse(content);
    if(!parsed||typeof parsed!=='object'||Array.isArray(parsed))throw new Error('Draft content must be a JSON object.');
    const r=editing
      ? await request<Revision>(base+'/artifacts/'+editing.id+'/revisions',{method:'POST',data:{expectedRevision:revision,content:parsed}})
      : await request<Revision>(base+'/artifacts',{method:'POST',data:{kind,name:name.trim(),content:parsed}});
    setEditing({id:r.artifactId,name:name.trim(),kind,latestRevision:r.revision});setRevision(r.revision);
    setNotice('Saved immutable design revision '+r.revision+'. Runtime configuration is unchanged.');await refresh();
  }
  function toggle(a:Artifact,checked:boolean){setItems(previous=>checked?[...previous.filter(i=>i.artifactId!==a.id),{artifactId:a.id,revision:a.latestRevision}]:previous.filter(i=>i.artifactId!==a.id));}
  async function submit(){
    await request<Release>(base+'/releases',{method:'POST',data:{name:releaseName.trim(),environment:environment.trim(),items}});
    setItems([]);setReleaseName('');setNotice('Release submitted for review. Nothing has been deployed.');await refresh();
  }
  async function inspect(item:Item){
    const exact=await request<Revision>(base+'/artifacts/'+item.artifactId+'/revisions/'+item.revision);
    if(exact.artifactId!==item.artifactId||exact.revision!==item.revision)throw new Error('Unexpected revision returned.');
    setPreview(exact);setInspected(previous=>[...new Set([...previous,revisionKey(item)])]);
  }
  async function decide(decision:'APPROVE'|'REJECT'){
    if(!review)return;
    if(decision==='APPROVE'&&!allInspected)throw new Error('Inspect every pinned revision before approving.');
    await request<Release>(base+'/releases/'+review.id+'/review',{method:'POST',data:{decision,reason:reason.trim()}});
    setReview(null);setReason('');setPreview(null);setInspected([]);setNotice('Review recorded. No engine deployment or runtime promotion has occurred.');await refresh();
  }
  return <Dialog fullScreen open onClose={()=>{if(!busy)close();}}>
    <DialogTitle>Flow Studio · Design library and release review</DialogTitle>
    <DialogContent dividers>
      <Stack spacing={2}>
        <Alert severity="info">Local development only. Drafts and review decisions do not deploy BPMN, modify Gateway profiles or start listeners. Do not store credentials in draft JSON.</Alert>
        {(error||artifacts.error||releases.error)&&<Alert severity="error">{error||errorText(artifacts.error||releases.error)}. Enable the Studio management bridge and start Flow Manager if unavailable.</Alert>}
        {notice&&<Alert severity="success">{notice}</Alert>}
        <Box sx={{display:'grid',gridTemplateColumns:{xs:'1fr',md:'minmax(250px,1fr) minmax(380px,2fr)'},gap:3}}>
          <Stack spacing={1}>
            <Typography variant="h6">Design artifacts</Typography>
            <Button disabled={busy} onClick={()=>reset()}>New draft</Button>
            {artifacts.data?.map(a=><Box key={a.id} sx={{border:1,borderColor:'divider',p:1,borderRadius:1}}>
              <Button disabled={busy} onClick={()=>void run(()=>open(a))}>{a.name} · {a.kind} · r{a.latestRevision}</Button>
              <FormControlLabel control={<Checkbox checked={items.some(i=>i.artifactId===a.id&&i.revision===a.latestRevision)} disabled={busy}
                onChange={e=>toggle(a,e.target.checked)}/>} label="Include displayed revision in release"/>
            </Box>)}
            {artifacts.data?.length===0&&<Typography>No design artifacts yet.</Typography>}
            <Stack direction="row"><Button disabled={!artifactOffset||busy} onClick={()=>setArtifactOffset(n=>n-100)}>Previous</Button><Button disabled={artifacts.data?.length!==100||busy} onClick={()=>setArtifactOffset(n=>n+100)}>Next</Button></Stack>
          </Stack>
          <Stack component="form" spacing={2} onSubmit={e=>{e.preventDefault();void run(save);}}>
            <Typography variant="h6">{editing?'Edit revision '+revision:'Create design draft'}</Typography>
            <TextField select label="Artifact type" value={kind} disabled={busy||!!editing} onChange={e=>reset(e.target.value as Kind)}>
              {Object.keys(templates).map(k=><MenuItem key={k} value={k}>{k}</MenuItem>)}
            </TextField>
            <TextField label="Name" required value={name} disabled={busy||!!editing} onChange={e=>setName(e.target.value)} slotProps={{htmlInput:{maxLength:100}}}/>
            {kind==='WORKFLOW'&&currentXml&&<Button disabled={busy} onClick={()=>setContent(JSON.stringify({bpmnXml:currentXml},null,2))}>Use current BPMN canvas</Button>}
            {kind==='WORKFLOW'&&<Button disabled={busy} onClick={()=>{try{const value=JSON.parse(content);if(typeof value.bpmnXml!=='string'||!value.bpmnXml.trim())throw new Error('Draft has no BPMN XML.');openWorkflow(value.bpmnXml);}catch(e){setError(errorText(e));}}}>Open draft in BPMN editor</Button>}
            <TextField multiline minRows={10} maxRows={24} label="Design JSON" value={content} required disabled={busy} onChange={e=>setContent(e.target.value)}
              helperText="Initial raw draft format; type-specific validation and mapping preview will follow."/>
            <Button variant="contained" type="submit" disabled={busy||!name.trim()}>Save new revision</Button>
          </Stack>
        </Box>
        <Typography variant="h6">Prepare release manifest</Typography>
        <Stack component="form" spacing={1} onSubmit={e=>{e.preventDefault();void run(submit);}}>
          {items.map(i=><Stack direction="row" key={i.artifactId} alignItems="center"><Typography variant="body2">{artifacts.data?.find(a=>a.id===i.artifactId)?.name||i.artifactId} · r{i.revision}</Typography><Button disabled={busy} onClick={()=>setItems(previous=>previous.filter(x=>x.artifactId!==i.artifactId))}>Remove</Button></Stack>)}
          <TextField required label="Release name" value={releaseName} onChange={e=>setReleaseName(e.target.value)} disabled={busy} slotProps={{htmlInput:{maxLength:100}}}/>
          <TextField required label="Target environment (label only)" value={environment} onChange={e=>setEnvironment(e.target.value)} disabled={busy} slotProps={{htmlInput:{maxLength:100}}}/>
          <Button type="submit" variant="contained" disabled={busy||!items.length||!releaseName.trim()||!environment.trim()}>Submit for review</Button>
        </Stack>
        <Typography variant="h6">Release review journal</Typography>
        {releases.data?.map(r=><Stack key={r.id} spacing={1} sx={{border:1,borderColor:'divider',borderRadius:1,p:2}}>
          <Typography>{r.name} · {r.environment} · {r.status}</Typography>
          {r.items.map(i=><Typography variant="caption" key={i.artifactId}>{artifacts.data?.find(a=>a.id===i.artifactId)?.name||i.artifactId} · r{i.revision}</Typography>)}
          {r.reviewReason&&<Typography variant="body2">{r.reviewReason} · {r.reviewedAt}</Typography>}
          {r.status==='PENDING_REVIEW'&&<Button disabled={busy} onClick={()=>{setReview(r);setReason('');setPreview(null);setInspected([]);}}>Review</Button>}
        </Stack>)}
        <Stack direction="row"><Button disabled={!releaseOffset||busy} onClick={()=>setReleaseOffset(n=>n-100)}>Previous</Button><Button disabled={releases.data?.length!==100||busy} onClick={()=>setReleaseOffset(n=>n+100)}>Next</Button></Stack>
        {review&&<Stack spacing={1} sx={{border:1,borderColor:'divider',p:2}}><Typography>Review {review.name}</Typography>
          <Typography variant="body2">Inspect the exact pinned revisions before approving; newer drafts are not part of this release.</Typography>
          {review.items.map(i=><Stack key={revisionKey(i)} direction="row" alignItems="center" spacing={1}>
            <Typography variant="caption">{artifacts.data?.find(a=>a.id===i.artifactId)?.name||i.artifactId} · r{i.revision}</Typography>
            <Button disabled={busy} onClick={()=>void run(()=>inspect(i))}>{inspected.includes(revisionKey(i))?'View again':'Inspect pinned revision'}</Button>
          </Stack>)}
          {preview&&<Box sx={{border:1,borderColor:'divider',p:1,borderRadius:1}}>
            <Typography variant="subtitle2">{preview.artifactId} · r{preview.revision}</Typography>
            <Box component="pre" sx={{whiteSpace:'pre-wrap',overflowWrap:'anywhere',maxHeight:320,overflow:'auto'}}>{JSON.stringify(JSON.parse(preview.content),null,2)}</Box>
          </Box>}
          <TextField required label="Reason" value={reason} onChange={e=>setReason(e.target.value)} disabled={busy} slotProps={{htmlInput:{maxLength:500}}}/>
          <Stack direction="row"><Button disabled={busy||!reason.trim()||!allInspected} onClick={()=>void run(()=>decide('APPROVE'))}>Approve manifest</Button><Button color="error" disabled={busy||!reason.trim()} onClick={()=>void run(()=>decide('REJECT'))}>Reject</Button><Button disabled={busy} onClick={()=>{setReview(null);setPreview(null);setInspected([]);}}>Cancel</Button></Stack>
        </Stack>}
      </Stack>
    </DialogContent>
    <DialogActions><Button disabled={busy} onClick={close}>Back to BPMN editor</Button></DialogActions>
  </Dialog>;
}
