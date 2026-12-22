import { useState, type FormEvent } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Alert,
  Button,
  Dialog,
  DialogTitle,
  DialogContent,
  DialogActions,
  Stack,
  TextField,
  MenuItem,
  Typography,
  LinearProgress,
} from '@mui/material';
import { Plus } from 'lucide-react';
import { request } from '../../core/api';
import { Definition, FormKind, useGateway, useDefinitions } from './model';
import { ErrorNotice, PageTitle, Refresh, SearchBox } from './Controls';

type Metadata = { topics: string[]; groups: string[] };
type Props = { kind: FormKind; close: () => void; saved: (text: string) => void };
function pretty(sample: string) {
  try {
    return JSON.stringify(JSON.parse(sample), null, 2);
  } catch {
    return sample;
  }
}
export function Messages() {
  const { openForm } = useGateway();
  const defs = useDefinitions();
  const [query, setQuery] = useState('');
  const [selected, select] = useState<Definition | null>(null);
  const rows = defs.data?.filter((d) =>
    (d.name + ' ' + d.description).toLowerCase().includes(query.trim().toLowerCase()),
  );
  return (
    <>
      <PageTitle
        title="Messages"
        subtitle="Define the message name, version and sample used by each connection."
      >
        <button className="btn primary" onClick={() => openForm('message')}>
          <Plus size={18} />
          New message definition
        </button>
      </PageTitle>
      <section className="panel">
        <div className="tools">
          <SearchBox placeholder="Search message definitions" value={query} change={setQuery} />
          <Refresh run={defs.refetch} busy={defs.isFetching} />
        </div>
        <ErrorNotice error={defs.error} retry={defs.refetch} />
        {defs.isPending && <LinearProgress />}
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th>Message name</th>
                <th>Version</th>
                <th>Description</th>
                <th>Sample</th>
              </tr>
            </thead>
            <tbody>
              {rows?.map((d) => (
                <tr key={d.id}>
                  <td>{d.name}</td>
                  <td>v{d.version}</td>
                  <td>{d.description || '—'}</td>
                  <td>
                    <button className="text-button" onClick={() => select(d)}>
                      View JSON
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {rows?.length === 0 && (
          <div className="empty">
            {query ? 'No matching definitions.' : 'Create a message definition to start routing events.'}
          </div>
        )}
      </section>
      <Dialog open={!!selected} onClose={() => select(null)} fullWidth maxWidth="sm">
        <DialogTitle>
          {selected?.name} · v{selected?.version}
        </DialogTitle>
        <DialogContent>
          <pre className="gw-code">{selected && pretty(selected.sample)}</pre>
        </DialogContent>
        <DialogActions>
          <Button onClick={() => select(null)}>Close</Button>
        </DialogActions>
      </Dialog>
    </>
  );
}

export default function ProfileForms({ kind, close, saved }: Props) {
  const { base, refresh } = useGateway();
  const client = useQueryClient();
  const kafka = kind === 'kafka',
    message = kind === 'message';
  const [cluster, setCluster] = useState(''),
    [topic, setTopic] = useState(''),
    [mode, setMode] = useState('DIRECT');
  const [adding, setAdding] = useState(false);
  const [busy, setBusy] = useState(false),
    [error, setError] = useState('');
  const [messageId, setMessageId] = useState('');
  const direct = kafka || mode === 'DIRECT';
  const defs = useDefinitions();
  const clusters = useQuery({
    queryKey: ['clusters', base],
    queryFn: () => request<Record<string, string>>(base + 'clusters'),
    enabled: kafka,
  });
  const metadata = useQuery({
    queryKey: ['metadata', base, cluster],
    queryFn: () => request<Metadata>(base + 'metadata?cluster=' + encodeURIComponent(cluster)),
    enabled: kafka && !!cluster,
  });
  async function submit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    if (busy) return;
    setBusy(true);
    setError('');
    const data = new FormData(e.currentTarget),
      value = (name: string) => String(data.get(name) ?? '').trim();
    try {
      let payload: Record<string, unknown>;
      if (message) {
        const sample: unknown = JSON.parse(value('sample'));
        if (sample === null) throw new Error('Sample must not be null');
        payload = {
          name: value('name'),
          version: Number(value('version')),
          description: value('description'),
          sample,
        };
      } else {
        payload = { name: value('name'), messageId: Number(messageId) };
        if (kafka)
          Object.assign(payload, {
            cluster,
            topic,
            groupId: value('groupId'),
            concurrency: Number(value('concurrency')),
          });
        else payload.mode = mode;
        if (direct)
          Object.assign(payload, {
            workflow: value('workflow'),
            workflowVersion: value('workflowVersion') ? Number(value('workflowVersion')) : null,
          });
      }
      await request<void>(base + (message ? 'messages' : kafka ? 'profiles' : 'http'), {
        method: 'POST',
        data: payload,
      });
      if (message) await client.invalidateQueries({ queryKey: ['definitions', base] });
      else await refresh();
      saved(message ? 'Message definition created' : 'Connection created · Inactive');
    } catch (err) {
      setError(
        err instanceof SyntaxError
          ? 'Enter a valid JSON sample.'
          : err instanceof Error
            ? err.message
            : String(err),
      );
    } finally {
      setBusy(false);
    }
  }
  return (
    <>
      <Dialog
        open
        onClose={() => {
          if (!busy) close();
        }}
        fullWidth
        maxWidth="sm"
      >
        <form onSubmit={submit}>
          <DialogTitle>
            {message ? 'New message definition' : kafka ? 'New Kafka connection' : 'New HTTP connection'}
          </DialogTitle>
          <DialogContent dividers>
            <Stack spacing={2.5} sx={{ py: 1 }}>
              {error && <Alert severity="error">{error}</Alert>}
              <TextField
                autoFocus
                name="name"
                label="Name"
                required
                helperText={
                  kind === 'http'
                    ? 'Use letters, digits, underscores and hyphens for the endpoint name.'
                    : undefined
                }
                slotProps={{
                  htmlInput: {
                    maxLength: 100,
                    pattern: message
                      ? '[A-Za-z_][A-Za-z0-9_]{0,99}'
                      : kafka
                        ? undefined
                        : '[A-Za-z0-9_\\-]{1,100}',
                  },
                }}
              />
              {message ? (
                <>
                  <TextField
                    name="version"
                    label="Version"
                    type="number"
                    defaultValue={1}
                    required
                    slotProps={{ htmlInput: { min: 1, step: 1 } }}
                  />
                  <TextField
                    name="description"
                    label="Description"
                    slotProps={{ htmlInput: { maxLength: 500 } }}
                  />
                  <TextField
                    name="sample"
                    label="JSON sample"
                    multiline
                    minRows={6}
                    defaultValue="{}"
                    required
                    helperText="Use test data. Saving a sample does not send it."
                    slotProps={{ htmlInput: { maxLength: 262144 } }}
                  />
                </>
              ) : (
                <>
                  <ErrorNotice error={defs.error} retry={defs.refetch} />
                  <div>
                    <TextField
                      select
                      label="Message definition"
                      value={messageId}
                      onChange={(e) => setMessageId(e.target.value)}
                      required
                      disabled={!defs.data?.length}
                      helperText={
                        defs.data?.length === 0
                          ? 'Create a message definition before saving.'
                          : undefined
                      }
                    >
                      {defs.data?.map((d) => (
                        <MenuItem key={d.id} value={String(d.id)}>
                          {d.name} · v{d.version}
                        </MenuItem>
                      )) ?? []}
                    </TextField>
                    <Button size="small" onClick={() => setAdding(true)}>
                      + New message definition
                    </Button>
                  </div>
                  {kafka ? (
                    <>
                      <ErrorNotice error={clusters.error} retry={clusters.refetch} />
                      <TextField
                        select
                        label="Kafka cluster"
                        value={cluster}
                        onChange={(e) => {
                          setCluster(e.target.value);
                          setTopic('');
                        }}
                        required
                      >
                        {Object.keys(clusters.data ?? {}).map((c) => (
                          <MenuItem key={c} value={c}>
                            {c}
                          </MenuItem>
                        ))}
                      </TextField>
                      <ErrorNotice error={metadata.error} retry={metadata.refetch} />
                      <TextField
                        select
                        label="Topic"
                        value={topic}
                        onChange={(e) => setTopic(e.target.value)}
                        required
                        disabled={!metadata.data?.topics.length}
                        helperText={
                          metadata.isFetching
                            ? 'Finding topics…'
                            : metadata.data?.topics.length === 0
                              ? 'No topics found on this cluster.'
                              : undefined
                        }
                      >
                        {metadata.data?.topics.map((t) => (
                          <MenuItem key={t} value={t}>
                            {t}
                          </MenuItem>
                        )) ?? []}
                      </TextField>
                      <TextField
                        name="groupId"
                        label="Consumer group"
                        required
                        slotProps={{ htmlInput: { maxLength: 200, list: 'group-suggestions' } }}
                      />
                      <datalist id="group-suggestions">
                        {metadata.data?.groups.map((g) => (
                          <option key={g} value={g} />
                        ))}
                      </datalist>
                      <TextField
                        name="concurrency"
                        label="Consumers per pod"
                        type="number"
                        defaultValue={1}
                        required
                        slotProps={{ htmlInput: { min: 1, max: 64, step: 1 } }}
                      />
                    </>
                  ) : (
                    <TextField
                      select
                      label="Action"
                      value={mode}
                      onChange={(e) => setMode(e.target.value)}
                    >
                      {Object.entries({
                        DIRECT: 'Start process',
                        MESSAGE_START: 'Publish start message',
                        CALLBACK: 'Publish callback',
                      }).map(([key, title]) => (
                        <MenuItem key={key} value={key}>
                          {title}
                        </MenuItem>
                      ))}
                    </TextField>
                  )}
                  {direct && (
                    <>
                      <TextField
                        name="workflow"
                        label="BPMN process ID"
                        required
                        slotProps={{ htmlInput: { maxLength: 200 } }}
                      />
                      <TextField
                        name="workflowVersion"
                        label="Workflow version (blank = latest)"
                        type="number"
                        slotProps={{ htmlInput: { min: 1, step: 1 } }}
                      />
                    </>
                  )}
                  <Typography variant="body2" color="text.secondary">
                    New connections are inactive.{kafka && ' Starting a listener affects this pod only.'}
                  </Typography>
                </>
              )}
            </Stack>
          </DialogContent>
          <DialogActions sx={{ p: 2 }}>
            <Button disabled={busy} onClick={close}>
              Cancel
            </Button>
            <Button
              type="submit"
              variant="contained"
              disabled={busy || (!message && (!messageId || (kafka && !topic)))}
            >
              {busy ? 'Saving…' : message ? 'Create definition' : 'Create connection'}
            </Button>
          </DialogActions>
        </form>
      </Dialog>
      {adding && (
        <ProfileForms kind="message" close={() => setAdding(false)} saved={() => setAdding(false)} />
      )}
    </>
  );
}
