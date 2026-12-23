import { useId, useState, type FormEvent } from 'react';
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
import {
  changeField, initialValues, requiresWorkflow, toProfilePayload,
  type Field, type Provider, type Schema,
} from './connectorSchema';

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

export default function ProfileForms(props: Props) {
  return props.kind === 'message' ? <MessageForm {...props} /> : <ConnectionForm {...props} />;
}

function MessageForm({ close, saved }: Props) {
  const { base } = useGateway();
  const client = useQueryClient();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  async function submit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    if (busy) return;
    setBusy(true);
    setError('');
    const data = new FormData(e.currentTarget);
    const value = (name: string) => String(data.get(name) ?? '').trim();
    try {
      const sample: unknown = JSON.parse(value('sample'));
      if (sample === null) throw new Error('Sample must not be null');
      await request<void>(base + 'messages', {
        method: 'POST',
        data: { name: value('name'), version: Number(value('version')), description: value('description'), sample },
      });
      await client.invalidateQueries({ queryKey: ['definitions', base] });
      saved('Message definition created');
    } catch (err) {
      setError(err instanceof SyntaxError ? 'Enter a valid JSON sample.' : err instanceof Error ? err.message : String(err));
    } finally { setBusy(false); }
  }
  return (
    <Dialog open onClose={() => !busy && close()} fullWidth maxWidth="sm">
      <form onSubmit={submit}>
        <DialogTitle>New message definition</DialogTitle>
        <DialogContent dividers>
          <Stack spacing={2.5} sx={{ py: 1 }}>
            {error && <Alert severity="error">{error}</Alert>}
            <TextField autoFocus name="name" label="Name" required
              slotProps={{ htmlInput: { maxLength: 100, pattern: '[A-Za-z_][A-Za-z0-9_]{0,99}' } }} />
            <TextField name="version" label="Version" type="number" defaultValue={1} required
              slotProps={{ htmlInput: { min: 1, step: 1 } }} />
            <TextField name="description" label="Description" slotProps={{ htmlInput: { maxLength: 500 } }} />
            <TextField name="sample" label="JSON sample" multiline minRows={6} defaultValue="{}" required
              helperText="Use test data. Saving a sample does not send it."
              slotProps={{ htmlInput: { maxLength: 262144 } }} />
          </Stack>
        </DialogContent>
        <DialogActions sx={{ p: 2 }}>
          <Button disabled={busy} onClick={close}>Cancel</Button>
          <Button type="submit" variant="contained" disabled={busy}>{busy ? 'Saving…' : 'Create definition'}</Button>
        </DialogActions>
      </form>
    </Dialog>
  );
}

function ConnectionForm({ kind, close, saved }: Props) {
  const { base } = useGateway();
  const [provider, setProvider] = useState<string>(kind === 'connection' ? '' : kind);
  const catalog = useQuery({
    queryKey: ['connector-catalog', base],
    queryFn: () => request<Provider[]>(base + 'connectors'),
  });
  const available = !!catalog.data?.some(item => item.id === provider);
  const schema = useQuery({
    queryKey: ['connector-schema', base, provider],
    queryFn: () => request<Schema>(base + 'connectors/' + encodeURIComponent(provider) + '/schema'),
    enabled: available,
  });
  function selection(disabled = false) {
    return (
      <TextField select label="Protocol / Provider" value={available ? provider : ''}
        onChange={event => setProvider(event.target.value)} required disabled={disabled || catalog.isPending}
        helperText="Select the messaging provider for this connection.">
        {(catalog.data ?? []).map(item => <MenuItem key={item.id} value={item.id}>{item.label}</MenuItem>)}
      </TextField>
    );
  }
  if (available && schema.data && !schema.isError && !catalog.isError) {
    // Remount the provider-specific fields so values never leak into a different connector.
    return <ConnectionEditor key={provider} schema={schema.data} selectProvider={selection} close={close} saved={saved} />;
  }
  return (
    <Dialog open onClose={close} fullWidth maxWidth="sm">
      <DialogTitle>Create connection profile</DialogTitle>
      <DialogContent dividers>
        <Stack spacing={2.5} sx={{ py: 1 }}>
          <ErrorNotice error={catalog.error} retry={catalog.refetch} />
          {selection()}
          {available && <ErrorNotice error={schema.error} retry={schema.refetch} />}
          {(catalog.isPending || (available && schema.isPending)) && <LinearProgress />}
          {catalog.data?.length === 0 && <Alert severity="info">No runtime connectors are available.</Alert>}
        </Stack>
      </DialogContent>
      <DialogActions><Button onClick={close}>Cancel</Button></DialogActions>
    </Dialog>
  );
}

function ConnectionEditor({ schema, selectProvider, close, saved }: {
  schema: Schema; selectProvider: (disabled?: boolean) => React.ReactNode;
  close: () => void; saved: (text: string) => void;
}) {
  const { base, refresh } = useGateway();
  const [values, setValues] = useState(() => initialValues(schema));
  const [messageId, setMessageId] = useState('');
  const [adding, setAdding] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const defs = useDefinitions();
  const listId = useId();
  const clusterField = schema.fields.find(field => field.source === 'KAFKA_CLUSTERS');
  const cluster = clusterField ? values[clusterField.name] : '';
  const clusters = useQuery({
    queryKey: ['clusters', base],
    queryFn: () => request<Record<string, string>>(base + 'clusters'),
    enabled: !!clusterField,
  });
  const metadata = useQuery({
    queryKey: ['metadata', base, cluster],
    queryFn: () => request<Metadata>(base + 'metadata?cluster=' + encodeURIComponent(cluster)),
    enabled: !!cluster,
  });
  function options(field: Field) {
    const discovered = field.source === 'KAFKA_CLUSTERS' ? Object.keys(clusters.data ?? {})
      : field.source === 'KAFKA_TOPICS' ? metadata.data?.topics ?? []
      : field.source === 'KAFKA_GROUPS' ? metadata.data?.groups ?? [] : null;
    return discovered ? discovered.map(value => ({ value, label: value })) : field.options;
  }
  function update(field: Field, value: string) {
    setValues(previous => changeField(schema, previous, field.name, value));
  }
  const workflowRequired = requiresWorkflow(schema, values);
  const missing = schema.fields.some(field => field.required && (!values[field.name]?.trim() ||
    (field.type === 'SELECT' && !options(field).some(option => option.value === values[field.name]))));
  async function submit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    if (busy || missing || !messageId) return;
    setBusy(true);
    setError('');
    const data = new FormData(e.currentTarget);
    const value = (name: string) => String(data.get(name) ?? '');
    try {
      const payload = toProfilePayload(schema, values, {
        name: value('name'), messageId, workflow: value('workflow'), workflowVersion: value('workflowVersion'),
      });
      await request<void>(base + schema.createPath, { method: 'POST', data: payload });
      await refresh();
      saved('Connection created · Inactive');
    } catch (err) { setError(err instanceof Error ? err.message : String(err)); }
    finally { setBusy(false); }
  }
  return (
    <>
      <Dialog open onClose={() => !busy && close()} fullWidth maxWidth="sm">
        <form onSubmit={submit}>
          <DialogTitle>Create connection profile</DialogTitle>
          <DialogContent dividers>
            <Stack spacing={2.5} sx={{ py: 1 }}>
              {error && <Alert severity="error">{error}</Alert>}
              {selectProvider(busy)}
              <TextField name="name" label="Name" required
                helperText={schema.namePattern ? 'Use letters, digits, underscores and hyphens for the endpoint name.' : undefined}
                slotProps={{ htmlInput: { maxLength: 100, pattern: schema.namePattern?.replace('-', '\\-') } }} />
              <Typography variant="subtitle2">{schema.provider.label} configuration</Typography>
              {clusterField && <ErrorNotice error={clusters.error} retry={clusters.refetch} />}
              {cluster && <ErrorNotice error={metadata.error} retry={metadata.refetch} />}
              {schema.fields.map(field => {
                const choices = options(field);
                const dependent = !!field.dependsOn && !values[field.dependsOn];
                const disabled = busy || dependent || (field.type === 'SELECT' && choices.length === 0);
                // A user-entered group remains editable; discovery is only a suggestion.
                const fieldValue = values[field.name] ?? '';
                const id = listId + '-' + field.name;
                return (
                  <div key={field.name}>
                    <TextField
                      select={field.type === 'SELECT'}
                      type={field.type === 'INTEGER' ? 'number' : 'text'}
                      label={field.label}
                      name={field.name}
                      value={field.type === 'SELECT' && !choices.some(option => option.value === fieldValue) ? '' : fieldValue}
                      onChange={event => update(field, event.target.value)}
                      required={field.required}
                      disabled={disabled}
                      helperText={field.source === 'KAFKA_TOPICS' && metadata.isFetching ? 'Finding topics…'
                        : field.source === 'KAFKA_TOPICS' && cluster && metadata.data?.topics.length === 0 ? 'No topics found on this cluster.'
                        : undefined}
                      slotProps={{ htmlInput: {
                        min: field.min ?? undefined, max: field.max ?? undefined,
                        maxLength: field.maxLength ?? undefined,
                        step: field.type === 'INTEGER' ? 1 : undefined,
                        list: field.source && field.type === 'TEXT' ? id : undefined,
                      } }}
                    >
                      {field.type === 'SELECT' && choices.map(option => <MenuItem key={option.value} value={option.value}>{option.label}</MenuItem>)}
                    </TextField>
                    {field.source && field.type === 'TEXT' &&
                      <datalist id={id}>{choices.map(option => <option key={option.value} value={option.value} />)}</datalist>}
                  </div>
                );
              })}
              <Typography variant="subtitle2">Workflow binding</Typography>
              <ErrorNotice error={defs.error} retry={defs.refetch} />
              <div>
                <TextField select label="Message definition" value={messageId}
                  onChange={event => setMessageId(event.target.value)} required disabled={!defs.data?.length || busy}
                  helperText={defs.data?.length === 0 ? 'Create a message definition before saving.' : undefined}>
                  {defs.data?.map(d => <MenuItem key={d.id} value={String(d.id)}>{d.name} · v{d.version}</MenuItem>) ?? []}
                </TextField>
                <Button size="small" disabled={busy} onClick={() => setAdding(true)}>+ New message definition</Button>
              </div>
              {workflowRequired && <>
                <TextField name="workflow" label="BPMN process ID" required slotProps={{ htmlInput: { maxLength: 200 } }} />
                <TextField name="workflowVersion" label="Workflow version (blank = latest)" type="number"
                  slotProps={{ htmlInput: { min: 1, max: 2147483647, step: 1 } }} />
              </>}
              <Typography variant="body2" color="text.secondary">
                New connections are inactive.{clusterField && ' Starting a listener affects this pod only.'}
              </Typography>
            </Stack>
          </DialogContent>
          <DialogActions sx={{ p: 2 }}>
            <Button disabled={busy} onClick={close}>Cancel</Button>
            <Button type="submit" variant="contained" disabled={busy || !messageId || missing}>
              {busy ? 'Saving…' : 'Create connection'}
            </Button>
          </DialogActions>
        </form>
      </Dialog>
      {adding && <MessageForm kind="message" close={() => setAdding(false)} saved={() => setAdding(false)} />}
    </>
  );
}
