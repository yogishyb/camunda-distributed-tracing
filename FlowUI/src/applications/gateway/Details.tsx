import { useState } from 'react';
import { Link, useLocation, useParams, useSearchParams } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import {
  Alert,
  Button,
  Dialog,
  DialogTitle,
  DialogContent,
  DialogActions,
  LinearProgress,
} from '@mui/material';
import { ArrowLeft, ChevronRight, Info, Play } from 'lucide-react';
import { request } from '../../core/api';
import { Connection, action, endpoint, pathFor, source, target, useGateway } from './model';
import { ErrorNotice, PageTitle, Refresh, Status } from './Controls';

type Entry = {
  id: string;
  status: string;
  instanceKey?: string;
  failureCode?: string;
  failureReason?: string;
  createdAt: string;
  reconciliationAttempts: number;
  nextCheckAt?: string;
};
type Page = { records: Entry[]; next?: string };
type Detail = { ingestion: Entry; receipts: { topic: string; partition: number; offset: string }[] };
type History = {
  instances: {
    key: string;
    workflow: string;
    version: number | null;
    state: string;
    incident: boolean;
    startedAt: string;
  }[];
  next?: string;
};
type Recovery = {
  deduplication: string;
  idSource: string | null;
  idSelector: string | null;
  initialDelayMs: number;
  maxDelayMs: number;
  reviewAfterMs: number;
};
const titles = { instances: 'Instances', ledger: 'Ingestion ledger', failures: 'Failures' };
type View = keyof typeof titles;
const date = (s: string) => new Date(s).toLocaleString();
function Fields({ fields }: { fields: Record<string, string | number | null | undefined> }) {
  return (
    <dl className="fields">
      {Object.entries(fields).map(([key, value]) => (
        <div key={key}>
          <dt>{key}</dt>
          <dd>{value ?? '—'}</dd>
        </div>
      ))}
    </dl>
  );
}
function Policy({ path }: { path: string }) {
  const policy = useQuery({
    queryKey: ['policy', path],
    queryFn: () => request<Recovery>(path + '/recovery-policy'),
  });
  const p = policy.data;
  return (
    <>
      <ErrorNotice error={policy.error} retry={policy.refetch} />
      {policy.isPending && <LinearProgress />}
      {p && (
        <Fields
          fields={{
            Deduplication: p.deduplication,
            'ID source': p.idSource,
            'ID selector': p.idSelector,
            'Initial delay (ms)': p.initialDelayMs,
            'Maximum delay (ms)': p.maxDelayMs,
            'Review after (ms)': p.reviewAfterMs,
          }}
        />
      )}
    </>
  );
}

function IngestionDialog({ path, close }: { path: string; close: () => void }) {
  const detail = useQuery({ queryKey: ['ingestion', path], queryFn: () => request<Detail>(path) });
  const entry = detail.data?.ingestion;
  return (
    <Dialog open fullWidth maxWidth="md" onClose={close}>
      <DialogTitle>Ingestion details</DialogTitle>
      <DialogContent dividers>
        <ErrorNotice error={detail.error} retry={detail.refetch} />
        {detail.isPending && <LinearProgress />}
        {entry && (
          <>
            <Fields
              fields={{
                'Ingestion ID': entry.id,
                Status: entry.status,
                'Instance key': entry.instanceKey,
                'Lookup attempts': entry.reconciliationAttempts,
                Failure: entry.failureReason || entry.failureCode,
                'Next check': entry.nextCheckAt && date(entry.nextCheckAt),
              }}
            />
            <h3>Kafka receipts</h3>
            {detail.data?.receipts.map((r) => (
              <p key={[r.topic, r.partition, r.offset].join('/')}>
                {r.topic} · Partition {r.partition} · Offset {r.offset}
              </p>
            ))}
            <details>
              <summary>Full record</summary>
              <pre className="gw-code">{JSON.stringify(detail.data, null, 2)}</pre>
            </details>
          </>
        )}
      </DialogContent>
      <DialogActions>
        <Button onClick={close}>Close</Button>
      </DialogActions>
    </Dialog>
  );
}

function ConnectionSimulation({ row, close }: { row: Connection; close: () => void }) {
  const { base, contextPath } = useGateway();
  const [payload, setPayload] = useState('');
  const [file, setFile] = useState<File | null>(null);
  const [dragging, setDragging] = useState(false);
  const [correlationKey, setCorrelationKey] = useState('simulation-' + Date.now());
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [result, setResult] = useState<Record<string, unknown> | null>(null);
  const messageStart = row.type === 'http' && row.profile.mode === 'MESSAGE_START';
  const callback = row.type === 'http' && row.profile.mode === 'CALLBACK';
  const useFile = async (selected: File) => {
    setError('');
    if (selected.size > 262144) { setError('Files must be 256 KiB or smaller.'); return; }
    try {
      const content = new TextDecoder('utf-8', { fatal: true }).decode(await selected.arrayBuffer());
      if (!content.trim()) { setError('Choose a nonempty file.'); return; }
      setFile(selected);
      setPayload(content);
    } catch {
      setFile(null);
      setError('This file is not valid UTF-8 text.');
    }
  };
  const submit = async () => {
    if (new TextEncoder().encode(payload).length > 262144) { setError('Payloads must be 256 KiB or smaller.'); return; }
    if (!payload.trim()) { setError('Payload cannot be empty.'); return; }
    setBusy(true);
    setError('');
    try {
      const response = messageStart
        ? await request<Record<string, unknown>>(contextPath + '/messages/' + encodeURIComponent(row.profile.name), {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            data: { correlationKey, ttlSeconds: 300, incomingMessage: { payload, attributes: {} } },
          })
        : await request<Record<string, unknown>>(base + endpoint(row) + '/simulate', {
            method: 'POST',
            data: (() => { const form = new FormData(); form.append('payload', new Blob([payload], { type: 'text/plain; charset=utf-8' }), file?.name || 'simulation.txt'); return form; })(),
          });
      setResult(response ?? {});
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : 'Simulation failed.');
    } finally {
      setBusy(false);
    }
  };
  return (
    <Dialog open fullWidth maxWidth="sm" onClose={busy ? undefined : close}>
      <DialogTitle>Simulate connection</DialogTitle>
      <DialogContent dividers>
        <p className="note">{callback ? 'Callback connections resume an existing workflow and cannot be tested with a new payload here.' : messageStart ? 'Publishes a text message and may start a waiting workflow. A matching workflow is not guaranteed.' : 'Sends UTF-8 text through this profile and starts a real workflow instance. Kafka tests use the profile mapping directly and do not publish a Kafka record. Maximum file size is 256 KiB.'}</p>
        {!callback && !result && <>
          {messageStart && <label className="simulation-label">Correlation key<input value={correlationKey} onChange={(event) => setCorrelationKey(event.target.value)} /></label>}
          <label className={'simulation-drop' + (dragging ? ' dragging' : '')} onDragOver={(event) => { event.preventDefault(); setDragging(true); }} onDragLeave={() => setDragging(false)} onDrop={(event) => { event.preventDefault(); setDragging(false); const dropped = event.dataTransfer.files[0]; if (dropped) void useFile(dropped); }}>
            <input type="file" onChange={(event) => { const selected = event.target.files?.[0]; if (selected) void useFile(selected); event.target.value = ''; }} />
            <strong>{file ? file.name : 'Drop a text file here or browse'}</strong>
            <span>{file ? `${file.size.toLocaleString()} bytes · UTF-8 text` : 'Any file extension · UTF-8 text up to 256 KiB'}</span>
          </label>
          <label className="simulation-label">Payload text<textarea className="simulation-payload" rows={10} placeholder="Paste any UTF-8 text payload…" value={payload} onChange={(event) => { setFile(null); setPayload(event.target.value); }} /></label>
          {error && <Alert severity="error">{error}</Alert>}
        </>}
        {callback && <Alert severity="info">Use a real callback operation with an existing instance to test this connection.</Alert>}
        {result && <><Alert severity="success">Simulation request accepted.</Alert><pre className="gw-code">{JSON.stringify(result, null, 2)}</pre></>}
      </DialogContent>
      <DialogActions>
        <Button onClick={close} disabled={busy}>{result || callback ? 'Close' : 'Cancel'}</Button>
        {!callback && !result && <Button variant="contained" startIcon={<Play size={16} />} onClick={submit} disabled={busy || !payload.trim() || (messageStart && !correlationKey.trim())}>{busy ? 'Sending…' : 'Send test payload'}</Button>}
      </DialogActions>
    </Dialog>
  );
}
function ActivityTable({ row, view }: { row: Connection; view: View }) {
  const { base } = useGateway();
  const [cursor, setCursor] = useState('');
  const [entry, inspect] = useState('');
  const history = view === 'instances';
  const path = base + endpoint(row);
  const ledger = path + '/ingestions';
  const query = useQuery<History | Page>({
    queryKey: ['activity', path, view, cursor],
    queryFn: () =>
      history
        ? request<History>(path + '/instances' + (cursor ? '?after=' + encodeURIComponent(cursor) : ''))
        : request<Page>(
            ledger +
              '?limit=25&failuresOnly=' +
              (view === 'failures') +
              (cursor ? '&before=' + encodeURIComponent(cursor) : ''),
          ),
  });
  const data = query.data;
  return (
    <>
      <div className="tools">
        <h2>
          {titles[view]} · {row.profile.name}
        </h2>
        <Refresh busy={query.isFetching} run={query.refetch} />
      </div>
      <ErrorNotice error={query.error} retry={query.refetch} />
      {query.isPending && <LinearProgress />}
      {data && (
        <>
          <div className="scroll">
            {'instances' in data ? (
              <table>
                <thead>
                  <tr>
                    <th>Instance key</th>
                    <th>Workflow</th>
                    <th>Version</th>
                    <th>Started</th>
                    <th>State</th>
                  </tr>
                </thead>
                <tbody>
                  {data.instances.map((item) => (
                    <tr key={item.key}>
                      <td>{item.key}</td>
                      <td>{item.workflow}</td>
                      <td>{item.version ?? '—'}</td>
                      <td>{date(item.startedAt)}</td>
                      <td>
                        <Status value={item.incident ? 'INCIDENT' : item.state} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            ) : (
              <table>
                <thead>
                  <tr>
                    <th>Ingestion ID</th>
                    <th>Status</th>
                    <th>Instance key</th>
                    <th>Failure</th>
                    <th>Lookups</th>
                    <th>Created</th>
                  </tr>
                </thead>
                <tbody>
                  {data.records.map((item) => (
                    <tr key={item.id}>
                      <td>
                        <button className="text-button" onClick={() => inspect(item.id)}>
                          {item.id.slice(0, 16)}…
                        </button>
                      </td>
                      <td>
                        <Status value={item.status} />
                      </td>
                      <td>{item.instanceKey || '—'}</td>
                      <td>{item.failureCode || item.failureReason || '—'}</td>
                      <td>{item.reconciliationAttempts}</td>
                      <td>{date(item.createdAt)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
          {('instances' in data ? data.instances : data.records).length === 0 && (
            <div className="empty">No records found.</div>
          )}
          {(cursor || data.next) && (
            <div className="pagination">
              <button className="btn" disabled={!cursor} onClick={() => setCursor('')}>
                Newest
              </button>
              <button className="btn" disabled={!data.next} onClick={() => setCursor(data.next || '')}>
                Older <ChevronRight size={15} />
              </button>
            </div>
          )}
        </>
      )}
      {!history && (
        <p className="note inset">
          <Info size={15} />
          Check uncertain outcomes in Camunda before taking action. A missing result does not establish
          that a workflow failed to start.
        </p>
      )}
      {entry && (
        <IngestionDialog path={ledger + '/' + encodeURIComponent(entry)} close={() => inspect('')} />
      )}
    </>
  );
}

export function ActivityPage({ view }: { view: View }) {
  const { rows, loading } = useGateway();
  const [params, setParams] = useSearchParams();
  const options = rows.filter(
    (r) => r.type === 'kafka' || (view === 'instances' && r.profile.mode !== 'CALLBACK'),
  );
  const row = options.find((r) => endpoint(r) === params.get('connection'));
  return (
    <>
      <PageTitle
        title={titles[view]}
        subtitle={
          view === 'instances'
            ? 'Inspect workflow instances for a connection.'
            : 'Inspect delivery outcomes for a Kafka connection.'
        }
      />
      <section className="panel">
        <div className="tools line">
          <select
            aria-label="Connection"
            value={row ? endpoint(row) : ''}
            onChange={(e) => setParams({ connection: e.target.value })}
          >
            <option value="">Select a connection</option>
            {options.map((r) => (
              <option key={endpoint(r)} value={endpoint(r)}>
                {r.profile.name} · {r.type === 'kafka' ? 'Kafka' : 'HTTP'}
              </option>
            ))}
          </select>
          {row && <Link to={pathFor(row)}>Connection details →</Link>}
        </div>
        {loading ? (
          <LinearProgress />
        ) : row ? (
          <ActivityTable key={endpoint(row) + view} row={row} view={view} />
        ) : (
          <div className="empty">
            {options.length ? 'Select a connection to view records.' : 'No eligible connections yet.'}
            <Link to="/connections">View connections</Link>
          </div>
        )}
      </section>
    </>
  );
}

export function ConnectionDetails() {
  const { type, id, view = 'overview' } = useParams();
  const { search } = useLocation();
  const { rows, loading, contextPath, base, toggle, pending } = useGateway();
  const [simulate, setSimulate] = useState(false);
  const row = rows.find((r) => r.type === type && String(r.profile.id) === id);
  const back = (
    <Link className="back" to={'/connections' + search}>
      <ArrowLeft size={16} />
      Connections
    </Link>
  );
  if (!row)
    return (
      <>
        {back}
        {loading ? <LinearProgress /> : <Alert severity="warning">Connection unavailable.</Alert>}
      </>
    );
  const p = row.profile;
  const tabs: Record<string, string> = { overview: 'Overview', configuration: 'Configuration' };
  if (row.type === 'kafka' || row.profile.mode !== 'CALLBACK') tabs.instances = 'Instances';
  if (row.type === 'kafka')
    Object.assign(tabs, {
      ledger: 'Ingestion history',
      failures: 'Failures',
      policy: 'Recovery policy',
    });
  return (
    <>
      {back}
      <PageTitle
        title={p.name}
        subtitle={
          row.type === 'kafka'
            ? 'Kafka connection · Listener status is local to this pod.'
            : 'HTTP connection'
        }
      >
        <div className="filters">
          <Status value={row.status} />
          <button className="btn primary" disabled={pending} onClick={() => toggle(row)}>
            {action(row)}
          </button>
          <button className="btn" onClick={() => setSimulate(true)}><Play size={15} /> Simulate</button>
        </div>
      </PageTitle>
      <div className="panel">
        <div className="tabs line">
          {Object.entries(tabs).map(([key, label]) => (
            <Link
              to={pathFor(row) + '/' + key + search}
              key={key}
              className={key === view ? 'selected' : ''}
            >
              {label}
            </Link>
          ))}
        </div>
        {!Object.hasOwn(tabs, view) ? (
          <div className="empty">This view is unavailable for this connection.</div>
        ) : view === 'overview' ? (
          <Fields
            fields={{
              Source: source(row),
              'Message definition': p.message + ' · v' + p.messageVersion,
              'Workflow or action': target(row),
              'Workflow version': p.workflow ? (p.workflowVersion ?? 'Latest') : '—',
            }}
          />
        ) : view === 'configuration' ? (
          <Fields
            fields={
              row.type === 'kafka'
                ? {
                    Cluster: row.profile.cluster,
                    Topic: row.profile.topic,
                    'Consumer group': row.profile.groupId,
                    'Consumers per pod': row.profile.concurrency,
                  }
                : {
                    Method: 'POST',
                    Endpoint: contextPath + source(row),
                    Action: row.profile.mode,
                    'Connection ID': p.id,
                  }
            }
          />
        ) : view === 'policy' ? (
          <Policy path={base + endpoint(row)} />
        ) : (
          <ActivityTable key={endpoint(row) + view} view={view as View} row={row} />
        )}
      </div>
      {simulate && <ConnectionSimulation row={row} close={() => setSimulate(false)} />}
    </>
  );
}
