import {useEffect,useRef,useState} from 'react';
import {useQuery} from '@tanstack/react-query';
import {Autocomplete} from '@mui/material';
import {Config,request} from '../../core/api';
import DesignWorkspace from './DesignWorkspace';
type Worker={jobType:string;displayName:string;description:string};
import {Alert,AppBar,Box,Button,Stack,TextField,Toolbar,Typography} from '@mui/material';
import BpmnModeler from 'bpmn-js/lib/Modeler';
import zeebe from 'zeebe-bpmn-moddle/resources/zeebe.json';
import 'bpmn-js/dist/assets/diagram-js.css';
import 'bpmn-js/dist/assets/bpmn-font/css/bpmn.css';
import 'bpmn-js/dist/assets/bpmn-js.css';

type Element={id:string;type:string;businessObject:{name?:string;extensionElements?:{values?:Array<{$type:string;type?:string;retries?:string}>}}};
type Modeling={updateProperties:(element:Element,properties:Record<string,unknown>)=>void;updateModdleProperties:(element:Element,object:unknown,properties:Record<string,unknown>)=>void};
type Moddle={create:(type:string,properties:Record<string,unknown>)=>unknown};
type Canvas={zoom:(value:string)=>void};
const initial='<?xml version="1.0" encoding="UTF-8"?><bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" id="Definitions_1" targetNamespace="https://flow.example/bpmn"><bpmn:process id="Process_1" isExecutable="true"><bpmn:startEvent id="StartEvent_1"/></bpmn:process><bpmndi:BPMNDiagram id="Diagram_1"><bpmndi:BPMNPlane id="Plane_1" bpmnElement="Process_1"><bpmndi:BPMNShape id="StartShape_1" bpmnElement="StartEvent_1"><dc:Bounds x="180" y="160" width="36" height="36"/></bpmndi:BPMNShape></bpmndi:BPMNPlane></bpmndi:BPMNDiagram></bpmn:definitions>';
export default function Studio({config}:{config:Config}){
 const catalog=useQuery({queryKey:['worker-catalog',config.apiBasePath],queryFn:()=>request<Worker[]>(config.apiBasePath+'/workers'),staleTime:30000});
 const host=useRef<HTMLDivElement>(null),file=useRef<HTMLInputElement>(null),modeler=useRef<BpmnModeler|null>(null),dirty=useRef(false),busyRef=useRef(false);
 const [error,setError]=useState(''),[notice,setNotice]=useState(''),[selected,setSelected]=useState<Element|null>(null),[jobType,setJobType]=useState(''),[retries,setRetries]=useState('3'),[name,setName]=useState(''),[ready,setReady]=useState(false),[busy,setBusy]=useState(false);
 const [designOpen,setDesignOpen]=useState(false),[designXml,setDesignXml]=useState<string|null>(null);
 async function openDesign(){try{const result=await modeler.current?.saveXML({format:true});setDesignXml(result?.xml??null);setDesignOpen(true);}catch(e){setError(String(e));}}
 function select(element:Element|null){setSelected(element);setName(element?.businessObject.name??'');const task=element?.businessObject.extensionElements?.values?.find(v=>v.$type==='zeebe:TaskDefinition');setJobType(task?.type??'');setRetries(task?.retries??'3');}
 useEffect(()=>{
  if(!host.current)return;
  const m=new BpmnModeler({container:host.current,moddleExtensions:{zeebe}});modeler.current=m;let alive=true;
  m.on('selection.changed',(event:unknown)=>{if(alive)select((event as {newSelection:Element[]}).newSelection[0]??null);});
  m.on('commandStack.changed',()=>{dirty.current=true;});
  const unload=(e:BeforeUnloadEvent)=>{if(dirty.current){e.preventDefault();e.returnValue='';}};
  window.addEventListener('beforeunload',unload);
  void m.importXML(initial).then(()=>{if(alive){m.get<Canvas>('canvas').zoom('fit-viewport');dirty.current=false;setReady(true);}}).catch(e=>{if(alive)setError(String(e));});
  return ()=>{alive=false;window.removeEventListener('beforeunload',unload);m.destroy();modeler.current=null;};
 },[]);
 async function replace(xml:string){
  const m=modeler.current;if(!m||busyRef.current)return;
  if(dirty.current&&!window.confirm('Discard unsaved diagram changes?'))return;
  busyRef.current=true;setBusy(true);setError('');setNotice('');
  let previous:string|undefined;
  try{previous=(await m.saveXML({format:true})).xml;const result=await m.importXML(xml);m.get<Canvas>('canvas').zoom('fit-viewport');select(null);dirty.current=false;setNotice(result.warnings.length?'Imported with '+result.warnings.length+' warning(s).':'Diagram loaded.');}
  catch(e){setError(String(e));if(previous){try{await m.importXML(previous);m.get<Canvas>('canvas').zoom('fit-viewport');select(null);}catch{setError('Import failed and previous diagram could not be restored.');}}}
  finally{busyRef.current=false;setBusy(false);}
 }
 async function download(){try{const result=await modeler.current?.saveXML({format:true});if(!result?.xml)throw new Error('No diagram XML');const url=URL.createObjectURL(new Blob([result.xml],{type:'application/xml'}));const a=document.createElement('a');a.href=url;a.download='workflow.bpmn';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);dirty.current=false;setNotice('BPMN XML exported.');}catch(e){setError(String(e));}}
 function apply(){const m=modeler.current;if(!m||!selected)return;setError('');
  try{if(selected.type==='bpmn:ServiceTask'&&(!jobType.trim()||!retries.trim()))throw new Error('Job type and retries are required.');
   const modeling=m.get<Modeling>('modeling');modeling.updateProperties(selected,{name});
   if(selected.type==='bpmn:ServiceTask'){
    const moddle=m.get<Moddle>('moddle');const extensions=selected.businessObject.extensionElements;
    const task=extensions?.values?.find(v=>v.$type==='zeebe:TaskDefinition');
    if(task)modeling.updateModdleProperties(selected,task,{type:jobType.trim(),retries:retries.trim()});
    else{const created=moddle.create('zeebe:TaskDefinition',{type:jobType.trim(),retries:retries.trim()});
     if(extensions)modeling.updateModdleProperties(selected,extensions,{values:[...(extensions.values??[]),created]});
     else modeling.updateProperties(selected,{extensionElements:moddle.create('bpmn:ExtensionElements',{values:[created]})});}
   }
   setNotice('Properties applied to diagram.');
  }catch(e){setError(String(e));}
 }
 return <><AppBar position="static"><Toolbar><Typography variant="h6" sx={{flexGrow:1}}>Flow Studio</Typography><Button color="inherit" disabled={!ready||busy} onClick={()=>void openDesign()}>Design library</Button><Button color="inherit" disabled={!ready||busy} onClick={()=>void replace(initial)}>New</Button><Button color="inherit" disabled={!ready||busy} onClick={()=>file.current?.click()}>Import BPMN</Button><Button color="inherit" disabled={!ready||busy} onClick={()=>void download()}>Export BPMN</Button><input ref={file} type="file" accept=".bpmn,.xml" hidden onChange={async e=>{const f=e.target.files?.[0];e.target.value='';if(!f)return;if(f.size>5*1024*1024){setError('Maximum file size is 5 MiB');return;}try{await replace(await f.text());}catch(err){setError(String(err));}}}/></Toolbar></AppBar>
 <Stack spacing={1} sx={{p:2}}>{error&&<Alert severity="error">{error}</Alert>}{notice&&<Alert severity="info">{notice}</Alert>}<Alert severity="info">Design-time editor only. Export does not deploy or validate against a live Camunda engine.</Alert></Stack>
 <Box sx={{display:'flex',height:'calc(100vh - 190px)',minHeight:450}}><Box ref={host} sx={{flex:1,minWidth:0,border:1,borderColor:'divider'}}/><Stack spacing={2} sx={{width:300,p:2,overflow:'auto'}}><Typography variant="h6">Properties</Typography>{selected?<><Typography variant="body2">{selected.type} · {selected.id}</Typography><TextField label="Name" value={name} onChange={e=>setName(e.target.value)}/>{selected.type==='bpmn:ServiceTask'&&<><Autocomplete freeSolo options={catalog.data?.map(w=>w.jobType)??[]} inputValue={jobType} onInputChange={(_,value)=>setJobType(value)} onChange={(_,value)=>setJobType(value??'')} loading={catalog.isFetching} renderOption={(props,option)=>{const worker=catalog.data?.find(w=>w.jobType===option);return <li {...props}><Box><Typography>{option}</Typography><Typography variant="caption">{worker?.displayName} — {worker?.description}</Typography></Box></li>;}} renderInput={params=><TextField {...params} label="Zeebe job type" helperText="Select a registered type or enter a custom type."/>}/>{catalog.error&&<Alert severity="warning">Catalog unavailable. Existing and custom job types remain editable.</Alert>}<Button onClick={()=>void catalog.refetch()} disabled={catalog.isFetching}>Refresh worker catalog</Button>{jobType&&catalog.isSuccess&&!catalog.data.some(w=>w.jobType===jobType)&&<Alert severity="warning">Job type is not registered in the design catalog.</Alert>}<TextField label="Retries (literal or expression)" value={retries} onChange={e=>setRetries(e.target.value)}/></>}<Button variant="contained" disabled={busy} onClick={apply}>Apply properties</Button></>:<Typography>Select a BPMN element.</Typography>}</Stack></Box>{designOpen&&<DesignWorkspace base={config.apiBasePath+'/management'} currentXml={designXml} openWorkflow={xml=>{setDesignOpen(false);void replace(xml);}} close={()=>setDesignOpen(false)}/>}</>;
}
