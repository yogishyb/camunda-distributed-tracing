import {useState} from 'react';
import {useQuery,useQueryClient} from '@tanstack/react-query';
import {Alert,Button,Dialog,DialogTitle,DialogContent,DialogActions,Stack,TextField,MenuItem,Typography} from '@mui/material';
import {request} from '../../core/api';
type Definition={id:number;name:string;version:number;description:string;sample:string};
type Metadata={topics:string[];groups:string[]};
export default function ProfileForms({base,transport,showProfile}:{base:string;transport:string;showProfile:boolean}){
 const client=useQueryClient();
 const [kind,setKind]=useState<'profile'|'message'|null>(null);
 const [cluster,setCluster]=useState(''),[topic,setTopic]=useState(''),[mode,setMode]=useState('DIRECT');
 const [busy,setBusy]=useState(false),[error,setError]=useState('');
 const kafka=transport==='profiles',direct=kafka||mode==='DIRECT';
 const defs=useQuery({queryKey:['definitions',base],queryFn:()=>request<Definition[]>(base+'messages'),enabled:kind==='profile'});
 const clusters=useQuery({queryKey:['clusters',base],queryFn:()=>request<Record<string,string>>(base+'clusters'),enabled:kind==='profile'&&kafka});
 const metadata=useQuery({queryKey:['metadata',base,cluster],queryFn:()=>request<Metadata>(base+'metadata?cluster='+encodeURIComponent(cluster)),enabled:kind==='profile'&&kafka&&!!cluster});
 function open(next:'profile'|'message'){setCluster('');setTopic('');setMode('DIRECT');setError('');setKind(next);}
 async function submit(e:React.FormEvent<HTMLFormElement>){
  e.preventDefault();if(busy)return;setBusy(true);setError('');
  const data=new FormData(e.currentTarget), value=(name:string)=>String(data.get(name)??'').trim();
  try{
   let payload:Record<string,unknown>;
   if(kind==='message'){
    const sample:unknown=JSON.parse(value('sample'));
    if(sample===null)throw new Error('Sample must not be null');
    payload={name:value('name'),version:Number(value('version')),description:value('description'),sample};
   }else{
    payload={name:value('name'),messageId:Number(value('messageId'))};
    if(kafka)Object.assign(payload,{cluster,topic,groupId:value('groupId'),concurrency:Number(value('concurrency'))});
    else payload.mode=mode;
    if(direct)Object.assign(payload,{workflow:value('workflow'),workflowVersion:value('workflowVersion')?Number(value('workflowVersion')):null});
   }
   await request<void>(base+(kind==='message'?'messages':transport),{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
   await Promise.all(['definitions','kafka','http'].map(key=>client.invalidateQueries({queryKey:[key]})));
   setKind(null);
  }catch(err){setError(err instanceof SyntaxError?'Enter a valid JSON sample.':err instanceof Error?err.message:String(err));}
  finally{setBusy(false);}
 }
 return <><Stack direction="row" spacing={1}>{showProfile&&<Button variant="contained" onClick={()=>open('profile')}>New {kafka?'Kafka':'HTTP'} profile</Button>}<Button variant="outlined" onClick={()=>open('message')}>New message definition</Button></Stack>
 <Dialog open={kind!==null} onClose={()=>{if(!busy)setKind(null);}} fullWidth maxWidth="sm"><form onSubmit={submit}><DialogTitle>{kind==='message'?'New message definition':'New connection profile'}</DialogTitle><DialogContent><Stack spacing={2} sx={{pt:1}}>
 {error&&<Alert severity="error">{error}</Alert>}
 <TextField key={kind} name="name" label="Name" required slotProps={{htmlInput:{maxLength:100,pattern:kind==='message'?'[A-Za-z_][A-Za-z0-9_]{0,99}':kafka?undefined:'[A-Za-z0-9_-]{1,100}'}}}/>
 {kind==='message'?<><TextField name="version" label="Version" type="number" defaultValue={1} required slotProps={{htmlInput:{min:1,step:1}}}/><TextField name="description" label="Description" slotProps={{htmlInput:{maxLength:500}}}/><TextField name="sample" label="JSON sample" multiline minRows={5} defaultValue="{}" required slotProps={{htmlInput:{maxLength:262144}}}/></>:<>
 {defs.error&&<Alert severity="error">{defs.error.message}</Alert>}
 {defs.data?.length===0&&<Alert severity="warning">Create a message definition first.</Alert>}
 <TextField select name="messageId" label="Message definition" defaultValue="" required disabled={!defs.data?.length}>{defs.data?.map(d=><MenuItem key={d.id} value={d.id}>{d.name} · v{d.version}</MenuItem>)}</TextField>
 {kafka?<>{clusters.error&&<Alert severity="error">{clusters.error.message}</Alert>}<TextField select label="Kafka cluster" value={cluster} onChange={e=>{setCluster(e.target.value);setTopic('');}} required>{Object.keys(clusters.data??{}).map(c=><MenuItem key={c} value={c}>{c}</MenuItem>)}</TextField>
 {metadata.error&&<Alert severity="error">{metadata.error.message}</Alert>}
 <TextField select label="Topic" value={topic} onChange={e=>setTopic(e.target.value)} required disabled={!metadata.data?.topics.length}>{metadata.data?.topics.map(t=><MenuItem key={t} value={t}>{t}</MenuItem>)}</TextField>
 <TextField name="groupId" label="Consumer group" required slotProps={{htmlInput:{maxLength:200}}}/><TextField name="concurrency" label="Consumers per pod" type="number" defaultValue={1} required slotProps={{htmlInput:{min:1,max:64,step:1}}}/></>:<TextField select label="Mode" value={mode} onChange={e=>setMode(e.target.value)}>{['DIRECT','MESSAGE_START','CALLBACK'].map(m=><MenuItem key={m} value={m}>{m}</MenuItem>)}</TextField>}
 {direct&&<><TextField name="workflow" label="BPMN process ID" required slotProps={{htmlInput:{maxLength:200}}}/><TextField name="workflowVersion" label="Workflow version (blank = latest)" type="number" slotProps={{htmlInput:{min:1,step:1}}}/></>}
 <Typography variant="body2">Profiles are created inactive. Kafka activation starts consumers on the receiving pod only.</Typography></>}
 </Stack></DialogContent><DialogActions><Button disabled={busy} onClick={()=>setKind(null)}>Cancel</Button><Button type="submit" variant="contained" disabled={busy||(kind==='profile'&&(!defs.data?.length||(kafka&&!topic)))}>{busy?'Saving…':'Save'}</Button></DialogActions></form></Dialog></>;
}
