'use strict';
const el = id => document.getElementById(id);
const modal = el('modal');
const historyDialog = el('history');
fetch('ui/config')
  .then(response => response.ok ? response.json() : {})
  .then(({kafkaAdminUrl}) => {
    if (!kafkaAdminUrl) return;
    el('kafkaAdmin').href = kafkaAdminUrl;
    el('kafkaAdmin').hidden = false;
  })
  .catch(() => console.warn('Gateway UI configuration unavailable'));

let kafka = [], http = [], messages = [], clusters = {}, busy = false;
const isHttp = () => location.hash === '#http';
const currentProfiles = () => isHttp() ? http : kafka;
const isProfiles = () => location.hash !== '#messages';
const esc = value => String(value ?? '').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');

function jaegerSearch(name, instance, service = 'flow-gateway') {
  const tags = {'inbound.profile': name};
  const startTime = instance && Date.parse(instance.startedAt);
  if (instance) tags['camunda.process.instance.key'] = instance.key;
  const end = (startTime ? startTime + 1800000 : Date.now()) * 1000; // Jaeger search timestamps are in microseconds.
  const url = new URL('http://localhost:16686/search');
  url.search = new URLSearchParams({
    service, tags: JSON.stringify(tags),
    lookback: '1h', limit: '20', start: String(end - 3600000000), end: String(end)
  });
  return url.href;
}

async function api(path, method = 'GET', data) {
  const response = await fetch('api/inbound/' + path, {
    method, headers: {'Content-Type':'application/json'}, body:JSON.stringify(data)
  });
  if (!response.ok) {
    const error = await response.json().catch(() => ({}));
    throw Error(error.message || (response.status === 503 ? 'Kafka unavailable. Check the broker.' :
      'Request failed (' + response.status + '). Check the fields and service logs.'));
  }
  if (method === 'GET') return response.json();
}

function profileCell(p, label) {
  return '<td><button class="historyLink" data-history="'+p.id+'" title="View workflow instances">'+esc(p.name)+
    '</button><small>'+esc(label)+'</small><a class="jaeger" data-traces="'+p.id+'" href="'+esc(jaegerSearch(p.name))+
    '" target="_blank" rel="noopener noreferrer" title="Last hour · up to 20 traces">View in Jaeger ↗</a></td>';
}

function render() {
  const mode = isProfiles();
  const profiles = currentProfiles();
  document.querySelectorAll('nav a').forEach((link,i) => link.classList.toggle('selected', i === (!mode ? 2 : isHttp() ? 1 : 0)));
  el('title').textContent = mode ? (isHttp() ? 'HTTP profiles' : 'Kafka profiles') : 'Message definitions';
  el('subtitle').textContent = mode ? (isHttp() ? 'Route requests to a workflow or a Zeebe message subscription.' : 'Route incoming Kafka records to Camunda workflows.') :
    'Define the message names and samples used by your profiles.';
  el('create').textContent = mode ? '+ New profile' : '+ New definition';
  const query = el('search').value.toLowerCase();
  const rows = (mode ? profiles : messages).filter(row => JSON.stringify(row).toLowerCase().includes(query));
  el('metrics').innerHTML = [['Profiles',kafka.length+http.length],['Active',[...kafka,...http].filter(x => x.profile.active).length],
    ['Message definitions',messages.length]].map(([key,value]) => '<div>'+key+'<strong>'+value+'</strong></div>').join('');
  if (!rows.length) {
    const first = mode && !messages.length;
    el('list').innerHTML = query ? '<div class="empty">No matches. Try another search.</div>' :
      '<div class="empty"><b>'+(first ? 'Start with a message definition' : mode ? 'Create your first profile' : 'No definitions yet')+
      '</b><p>'+(first ? 'Give the inbound payload a name before creating a profile.' : mode ? 'Select a source, message and destination.' : 'Add a message name, version and a sample payload.')+
      '</p><button id="first">'+(mode && !first ? 'Create profile':'Create definition')+'</button></div>';
    if (!query) el('first').onclick = () => openForm(mode && !first);
    return;
  }
  const headings = mode ? ['Profile',isHttp() ? 'POST route' : 'Topic / group','Message / workflow','Status',''] : ['Message','Version','Description',''];
  const body = rows.map(row => {
    if (!mode) return '<tr><td><b>'+esc(row.name)+'</b></td><td>v'+row.version+'</td><td>'+esc(row.description)+'</td><td><button class="secondary" data-view="'+row.id+'">View sample</button></td></tr>';
    const p = row.profile;
    if (isHttp()) {
      const route = (p.mode === 'DIRECT' ? 'ingestion/' : 'messages/') + p.name;
      return '<tr>'+profileCell(p,p.mode)+'<td>'+esc(new URL(route,location.href).pathname)+
        '</td><td>'+esc(p.message)+' · v'+p.messageVersion+'<small>'+(p.workflow ? esc(p.workflow)+' · '+(p.workflowVersion?'v'+p.workflowVersion:'Latest') : 'Zeebe subscription')+
        '</small></td><td><span>'+row.status+'</span></td><td>'+uploadButton(p)+'<button class="secondary" data-toggle="'+p.id+'">'+
        (p.active?'Deactivate':'Activate')+'</button></td></tr>';
    }
    return '<tr>'+profileCell(p,p.cluster)+'<td>'+esc(p.topic)+'<small>'+esc(p.groupId)+' · '+p.concurrency+' consumers/pod'+
      '</small></td><td>'+esc(p.message)+' · v'+p.messageVersion+'<small>'+esc(p.workflow)+' · '+(p.workflowVersion?'v'+p.workflowVersion:'Latest')+
      '</small></td><td><span class="'+row.status+'">'+row.status+'</span></td><td>'+uploadButton(p)+'<button class="secondary" data-toggle="'+p.id+'">'+
      (row.status==='Stopped'||row.status==='Inactive'?'Start on this pod':'Stop on this pod')+'</button></td></tr>';
  }).join('');
  el('list').innerHTML = '<table><thead><tr>'+headings.map(h=>'<th>'+h+'</th>').join('')+'</tr></thead><tbody>'+body+'</tbody></table>';
}

async function refresh() {
  if (busy) return;
  busy = true;
  try {
    const data = await Promise.all(['profiles','messages','clusters','http'].map(x=>api(x)));
    [kafka,messages,clusters] = data;
    http = data[3].map(profile=>({profile,status:profile.active?'Active':'Inactive'}));
    el('notice').textContent = '';
    render();
  } catch (e) { el('notice').textContent = e.message; }
  finally { busy = false; }
}
function options(id, values) {
  el(id).replaceChildren(...values.map(([v,t])=>new Option(t,v)));
}
let sequence = 0;
async function discover() {
  const current = ++sequence;
  el('discovery').textContent = 'Loading Kafka metadata…';
  options('topic',[]); options('groups',[]);
  try {
    const data = await api('metadata?cluster='+encodeURIComponent(el('cluster').value));
    if (current !== sequence) return;
    options('topic',data.topics.map(t=>[t,t]));
    options('groups',data.groups.map(t=>[t,t]));
    el('discovery').textContent = data.topics.length ? 'Use a distinct group for each independent workflow.' : 'Create a topic in Kafbat, then reload.';
  } catch(e) { if(current === sequence) el('discovery').textContent=e.message; }
}
function profileFields() {
  const form = el('profileForm').elements;
  const direct = !isHttp() || form.mode.value === 'DIRECT';
  for (const field of ['cluster','topic','groupId','concurrency','mode','workflow','workflowVersion']) {
    const hidden = field === 'mode' ? !isHttp() : field.startsWith('workflow') ? !direct : isHttp();
    form[field].closest('label').hidden = hidden;
    form[field].disabled = hidden;
  }
  form.topic.closest('.row').hidden = isHttp();
  form.workflow.closest('.row').hidden = !direct;
  el('discovery').hidden = isHttp();
  form.namedItem('name').pattern = isHttp() ? '[A-Za-z0-9_\\-]+' : '.*';
  form.namedItem('name').placeholder = isHttp() ? 'claim-intake' : 'Claims intake';
  el('help').textContent = isHttp() ? 'Use letters, digits, underscores or hyphens for the route. Activate it after saving.' +
    (direct ? '' : ' The definition name must match the Zeebe subscription.') :
    'Saved inactive. Starting creates consumers only on this pod. A new group starts from the earliest retained record.';
}
el('action').onchange = profileFields;
function openForm(profile, sample) {
  el('error').textContent = '';
  el('detail').hidden = !sample;
  el('messageForm').hidden = profile || !!sample;
  el('profileForm').hidden = !profile;
  el('heading').textContent = sample ? sample.name+' · v'+sample.version : profile ? 'New connection profile' : 'New message definition';
  if (sample) el('detail').textContent = JSON.stringify(JSON.parse(sample.sample),null,2);
  else if (profile) {
    el('profileForm').reset();
    options('cluster',Object.entries(clusters).map(([k,v])=>[k,k+' · '+v]));
    options('definition',messages.map(m=>[m.id,m.name+' · v'+m.version]));
    profileFields();
    if (!isHttp()) discover();
  } else el('messageForm').reset();
  modal.showModal();
}
el('list').onclick = async e => {
  const b = e.target;
  if (b.dataset.upload) {
    const row = currentProfiles().find(x => x.profile.id === Number(b.dataset.upload));
    if (row) openUpload(row.profile);
    return;
  }
  if (b.dataset.history) {
    const row = currentProfiles().find(x => x.profile.id === Number(b.dataset.history));
    if (row) showHistory(row.profile);
    return;
  }
  if (b.dataset.traces) {
    const row = currentProfiles().find(x => x.profile.id === Number(b.dataset.traces));
    if (row) b.href = jaegerSearch(row.profile.name);
    return;
  }
  if (b.dataset.view) openForm(false,messages.find(m=>m.id===Number(b.dataset.view)));
  if (!b.dataset.toggle) return;
  const row = currentProfiles().find(x=>x.profile.id===Number(b.dataset.toggle));
  const p = row.profile;
  const start = isHttp() ? !p.active : row.status==='Stopped'||row.status==='Inactive';
  b.disabled = true;
  try { await api((isHttp()?'http/':'profiles/')+p.id+'/active','PUT',start); await refresh(); }
  catch (error) { el('notice').textContent = error.message; b.disabled = false; }
};
for (const form of document.querySelectorAll("#messageForm,#profileForm")) form.onsubmit = async e => {
  e.preventDefault();
  const button = form.querySelector('button');
  button.disabled = true;
  try {
    const data = Object.fromEntries(new FormData(form));
    if (form.id === 'messageForm') {
      data.version = Number(data.version);
      data.sample = JSON.parse(data.sample);
      await api('messages','POST',data);
    } else {
      data.messageId = Number(data.messageId);
      data.workflowVersion = Number(data.workflowVersion) || null;
      if (!isHttp()) data.concurrency = Number(data.concurrency);
      await api(isHttp()?'http':'profiles','POST',data);
    }
    modal.close(); el('search').value=''; await refresh();
  } catch (error) { el('error').textContent = error instanceof SyntaxError ? 'Enter a valid JSON sample.' : error.message; }
  finally { button.disabled = false; }
};
el('create').onclick = () => openForm(isProfiles() && messages.length>0);
el('close').onclick = () => modal.close();
el('cluster').onchange = discover;
el('refresh').onclick = refresh;
el('search').oninput = render;
window.onhashchange = () => { modal.close(); historyDialog.close(); el('search').value = ''; render(); };
refresh();
setInterval(()=>{ if(!modal.open && !historyDialog.open && !document.hidden) refresh(); },5000);

let historyRequest = 0;
function showHistory(profile) {
  const path = (isHttp() ? 'http/' : 'profiles/') + profile.id + '/instances';
  el('profileTitle').textContent = profile.name;
  el('profileType').textContent = (isHttp() ? 'HTTP' : 'Kafka') + ' / Workflow instances';
  const traces = el('profileTraces');
  traces.onclick = () => { traces.href = jaegerSearch(profile.name); };
  traces.href = jaegerSearch(profile.name);
  el('instances').replaceChildren();
  el('more').hidden = true;
  const callback = profile.mode === 'CALLBACK';
  el('reloadHistory').hidden = callback;
  historyDialog.showModal();
  if (callback) {
    el('historyInfo').textContent = 'Callbacks signal existing instances. Open the original start profile for instance history.';
    return;
  }
  el('reloadHistory').onclick = () => loadHistory(profile, path);
  loadHistory(profile, path);
}

function instanceRow(profile, item) {
  const tr = document.createElement('tr');
  tr.insertCell().append(instanceLink(item.key));
  for (const value of [item.workflow + ' · v' + item.version, new Date(item.startedAt).toLocaleString(),
      item.state + (item.incident ? ' · Incident' : '')]) {
    tr.insertCell().textContent = value;
  }
  const links = tr.insertCell();
  function link(title, href) {
    const a = document.createElement('a');
    a.textContent = title + ' ↗';
    a.className = 'jaeger';
    a.target = '_blank';
    a.rel = 'noopener noreferrer';
    a.href = href;
    links.append(a);
  }
  link('Operate', 'http://localhost:8088/operate/processes/' + encodeURIComponent(item.key));
  const service = profile.mode === 'MESSAGE_START' ? 'data-validator-worker' : 'flow-gateway';
  link('Jaeger', jaegerSearch(profile.name, item, service));
  return tr;
}

async function loadHistory(profile, path, cursor = null) {
  const request = ++historyRequest;
  const body = el('instances'), info = el('historyInfo'), more = el('more');
  if (!cursor) body.replaceChildren();
  more.hidden = true;
  info.textContent = 'Searching Camunda…';
  try {
    // Skip sparse batches without an unbounded scan on a busy cluster.
    for (let i = 0; i < 4; i++) {
      const page = await api(path + (cursor ? '?after=' + encodeURIComponent(cursor) : ''));
      if (request !== historyRequest) return;
      for (const row of page.instances) body.append(instanceRow(profile, row));
      cursor = page.next;
      if (!cursor || page.instances.length) break;
    }
    info.textContent = body.rows.length ? body.rows.length + ' shown · newest first' :
        cursor ? 'No matches in this batch. Check older instances.' : 'No matching instances indexed yet.';
    more.textContent = 'Load older';
    more.hidden = !cursor;
  } catch {
    if (request !== historyRequest) return;
    info.textContent = 'Could not load history. Check the Camunda REST endpoint.';
    more.hidden = false;
    more.textContent = 'Retry';
  }
  more.onclick = () => loadHistory(profile, path, cursor);
}
el('historyClose').onclick = () => historyDialog.close();
historyDialog.onclose = () => { historyRequest++; };

function uploadButton(p) {
  return p.active && (!isHttp() || p.mode === 'DIRECT')
    ? '<button class="secondary" data-upload="'+p.id+'">Send payload</button> ' : '';
}

function instanceLink(key) {
  const a = document.createElement('a');
  a.href = 'http://localhost:8088/operate/processes/' + encodeURIComponent(key);
  a.target = '_blank';
  a.rel = 'noopener noreferrer';
  a.className = 'jaeger';
  a.textContent = key + ' ↗';
  a.title = 'Open in Operate';
  return a;
}

const uploadDialog = el('upload');
const uploadForm = el('uploadForm');
const result = el('uploadResult');
el('dismissUpload').onclick = () => uploadDialog.close();
uploadDialog.oncancel = e => { if (el('send').disabled) e.preventDefault(); };
el('uploadMode').onchange = () => {
  const file = el('uploadMode').value === 'file';
  el('pasteLabel').style.display = file ? 'none' : '';
  el('fileLabel').hidden = !file;
};

function openUpload(p) {
  const endpoint = 'api/inbound/' + (isHttp() ? 'http/' : 'profiles/') + p.id + '/upload';
  el('uploadRoute').textContent = p.name+' · '+p.message+' → '+p.workflow+' · '+(p.workflowVersion?'v'+p.workflowVersion:'Latest');
  uploadForm.reset();
  uploadForm.hidden = false;
  el('uploadMode').onchange();
  result.textContent = '';
  uploadDialog.showModal();
  uploadForm.onsubmit = async event => {
    event.preventDefault();
    if (el('send').disabled) return;
    const file = el('uploadMode').value === 'file' ? el('payloadFile').files[0]
      : new Blob([el('paste').value], {type:'text/plain'});
    if (!file?.size || file.size > 262144) {
      result.textContent = 'Provide a nonempty payload up to 256 KiB.';
      return;
    }
    const body = new FormData();
    body.append('payload', file, file.name || 'payload.txt');
    el('send').disabled = el('dismissUpload').disabled = true;
    result.textContent = 'Starting workflow…';
    try {
      const response = await fetch(endpoint, {method:'POST', body});
      if (response.status === 409) return result.textContent = 'This profile is no longer active for direct starts.';
      if (response.status === 400) return result.textContent = 'Provide nonblank UTF-8 text.';
      if (!response.ok) throw Error();
      const {instanceId} = await response.json();
      if (!instanceId) throw Error();
      uploadForm.hidden = true;
      result.replaceChildren('Workflow started. Open instance ', instanceLink(instanceId));
    } catch {
      result.textContent = 'Start could not be confirmed. Check instance history before retrying.';
    } finally {
      el('send').disabled = el('dismissUpload').disabled = false;
    }
  };
}
