import {useState} from 'react';
import {useQuery,useMutation,useQueryClient} from '@tanstack/react-query';
import {Alert,AppBar,Box,Button,Chip,Container,Dialog,DialogTitle,DialogContent,FormControl,InputLabel,MenuItem,Select,Stack,Tab,Tabs,Table,TableBody,TableCell,TableContainer,TableHead,TableRow,Paper,Toolbar,Typography,CircularProgress} from '@mui/material';
import ProfileForms from './ProfileForms';
import {Config,request} from '../../core/api';
type Profile={id:number;name:string;topic?:string;groupId?:string;workflow?:string;workflowVersion?:number;active:boolean;concurrency?:number};
type Row={profile:Profile;status:string};
type Entry={id:string;status:string;instanceKey?:string;failureCode?:string;failureReason?:string;createdAt:string;reconciliationAttempts:number;nextCheckAt?:string};
type Page={records:Entry[];next?:string};
type Detail={ingestion:Entry;receipts:{topic:string;partition:number;offset:string}[]};
export default function Gateway({config}:{config:Config}){
 const base=config.apiBasePath+'/inbound/';
 const client=useQueryClient();
 const [tab,setTab]=useState(0),[profile,setProfile]=useState(''),[cursor,setCursor]=useState<string|undefined>(),[detail,setDetail]=useState('');
 const kafka=useQuery({queryKey:['kafka'],queryFn:()=>request<Row[]>(base+'profiles')});
 const http=useQuery({queryKey:['http'],queryFn:()=>request<Profile[]>(base+'http')});
 const ledgerPath=base+'profiles/'+encodeURIComponent(profile)+'/ingestions';
 const ledger=useQuery({queryKey:['ledger',profile,tab,cursor],enabled:tab>=2&&!!profile,queryFn:()=>request<Page>(ledgerPath+'?limit=25&failuresOnly='+(tab===3)+(cursor?'&before='+encodeURIComponent(cursor):''))});
 const record=useQuery({queryKey:['detail',profile,detail],enabled:!!detail&&!!profile,queryFn:()=>request<Detail>(ledgerPath+'/'+encodeURIComponent(detail))});
 const toggle=useMutation({mutationFn:({row,transport}:{row:Row;transport:string})=>request<void>(base+transport+'/'+row.profile.id+'/active',{method:'PUT',headers:{'Content-Type':'application/json'},body:JSON.stringify(transport==='profiles'?['Stopped','Inactive'].includes(row.status):!row.profile.active)}),onSuccess:()=>{void client.invalidateQueries({queryKey:['kafka']});void client.invalidateQueries({queryKey:['http']});}});
 const rows=tab===0?kafka.data:http.data?.map(profile=>({profile,status:profile.active?'Active':'Inactive'}));
 const query=tab===0?kafka:tab===1?http:ledger;
 return <><AppBar position="static"><Toolbar><Typography variant="h6" sx={{flexGrow:1}}>Flow Gateway</Typography><Button color="inherit" href={config.contextPath+'/'}>Legacy console</Button></Toolbar></AppBar><Container maxWidth="xl" sx={{py:3}}><Stack spacing={2}>
 <Typography variant="h4">Runtime operations</Typography><Alert severity="info">Kafka listener status and start/stop apply to the receiving pod only. Unknown outcomes are lookup-only; never resend based on missing indexed evidence.</Alert>
 <Tabs value={tab} onChange={(_,v:number)=>{setTab(v);setCursor(undefined);setDetail('');}}><Tab label="Kafka profiles"/><Tab label="HTTP profiles"/><Tab label="Ingestion ledger"/><Tab label="Failures"/></Tabs>
 {tab>=2&&<FormControl fullWidth><InputLabel id="profile-label">Kafka profile</InputLabel><Select labelId="profile-label" label="Kafka profile" value={profile} onChange={e=>{setProfile(e.target.value);setCursor(undefined);setDetail('');}}>{kafka.data?.map(r=><MenuItem key={r.profile.id} value={String(r.profile.id)}>{r.profile.name}</MenuItem>)}</Select></FormControl>}
 {kafka.error&&tab>=2&&<Alert severity="error">{kafka.error.message}</Alert>}
 {query.isFetching&&<CircularProgress size={24}/>}
 {query.error&&<Alert severity="error">{query.error.message}</Alert>}
 {toggle.error&&<Alert severity="error">{toggle.error.message}</Alert>}
 <ProfileForms base={base} transport={tab===1?'http':'profiles'} showProfile={tab<2}/>
 <Box><Button onClick={()=>void query.refetch()} disabled={tab>=2&&!profile}>Refresh</Button></Box>
 {tab<2?<TableContainer component={Paper}><Table><TableHead><TableRow>{['Profile','Source','Workflow','Status','Action'].map(x=><TableCell key={x}>{x}</TableCell>)}</TableRow></TableHead><TableBody>{rows?.map(row=><TableRow key={row.profile.id}><TableCell>{row.profile.name}</TableCell><TableCell>{row.profile.topic||'HTTP'} {row.profile.groupId}</TableCell><TableCell>{row.profile.workflow} {row.profile.workflowVersion??'Latest'}</TableCell><TableCell><Chip label={row.status}/></TableCell><TableCell><Button disabled={toggle.isPending} onClick={()=>toggle.mutate({row,transport:tab===0?'profiles':'http'})}>{tab===0?(['Stopped','Inactive'].includes(row.status)?'Start on this pod':'Stop on this pod'):(row.profile.active?'Deactivate':'Activate')}</Button>{tab===0&&<Button onClick={()=>{setProfile(String(row.profile.id));setCursor(undefined);setTab(2);}}>Ledger</Button>}</TableCell></TableRow>)}</TableBody></Table></TableContainer>:profile?<><TableContainer component={Paper}><Table><TableHead><TableRow>{['Ingestion ID','Status','Instance key','Failure','Lookup attempts','Created'].map(x=><TableCell key={x}>{x}</TableCell>)}</TableRow></TableHead><TableBody>{ledger.data?.records.map(e=><TableRow key={e.id}><TableCell><Button onClick={()=>setDetail(e.id)}>{e.id.slice(0,16)}…</Button></TableCell><TableCell>{e.status}</TableCell><TableCell>{e.instanceKey||'—'}</TableCell><TableCell>{e.failureCode||'—'}</TableCell><TableCell>{e.reconciliationAttempts}</TableCell><TableCell>{e.createdAt}</TableCell></TableRow>)}</TableBody></Table></TableContainer>{ledger.data?.records.length===0&&<Typography>No records found.</Typography>}<Stack direction="row"><Button disabled={!cursor} onClick={()=>setCursor(undefined)}>Newest</Button><Button disabled={!ledger.data?.next} onClick={()=>setCursor(ledger.data?.next)}>Older</Button></Stack></>:<Typography>Select a Kafka profile to inspect its ledger.</Typography>}
 <Dialog open={!!detail} onClose={()=>setDetail('')} fullWidth maxWidth="md"><DialogTitle>Ingestion details</DialogTitle><DialogContent>{record.isFetching&&<CircularProgress/>}{record.error&&<Alert severity="error">{record.error.message}</Alert>}{record.data&&<Box component="pre" sx={{whiteSpace:'pre-wrap',overflowWrap:'anywhere'}}>{JSON.stringify(record.data,null,2)}</Box>}<Button onClick={()=>setDetail('')}>Close</Button></DialogContent></Dialog>
 </Stack></Container></>;
}
