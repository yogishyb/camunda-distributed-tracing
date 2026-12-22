import { useState, type FormEvent } from 'react';
import { Alert, Box, Button, LinearProgress, MenuItem, Stack, TextField, Typography } from '@mui/material';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { request } from '../../core/api';
import { ErrorNotice } from './Controls';
import { type Bounds, type Draft, type IdSource, type Mode, type RecoveryPolicy, resetDraft, toDraft, toPolicy } from './recoveryPolicy';

export default function RecoveryPolicyEditor({ path, active }: { path: string; active: boolean }) {
  const client = useQueryClient();
  const [draft, setDraft] = useState<Draft | null>(null);
  const [validation, setValidation] = useState('');
  const [notice, setNotice] = useState('');
  const policy = useQuery({ queryKey: ['policy', path], queryFn: () => request<RecoveryPolicy>(path + '/recovery-policy') });
  const limits = useQuery({ queryKey: ['policy-limits', path], queryFn: () => request<Bounds>(path + '/recovery-policy/limits') });
  const summary = useQuery({ queryKey: ['ingestion-summary', path + '/ingestions'], queryFn: () => request<{ total: number }>(path + '/ingestions/summary') });
  // When history cannot be checked, conservatively lock identity changes. Server remains authoritative.
  const identityLocked = !summary.isSuccess || summary.data.total > 0;
  const save = useMutation({
    mutationFn: (data: RecoveryPolicy) => request<void>(path + '/recovery-policy', { method: 'PUT', data }),
    onSuccess: async (_, saved) => {
      client.setQueryData(['policy', path], saved);
      setDraft(null);
      setNotice('Recovery policy saved.');
      await client.invalidateQueries({ queryKey: ['policy', path] });
    },
  });
  const current = policy.data;
  const bounds = limits.data;
  const value = draft ?? (current && toDraft(current));
  const disabled = active || save.isPending || !bounds;
  function update<K extends keyof Draft>(key: K, next: Draft[K]) {
    if (!value) return;
    setValidation(''); setNotice(''); save.reset();
    setDraft({ ...value, [key]: next });
  }
  function submit(event: FormEvent) {
    event.preventDefault();
    if (disabled || !value || !bounds || !current || !draft) return;
    setValidation(''); setNotice('');
    try {
      const next = toPolicy(value, bounds);
      if (identityLocked && (next.deduplication !== current.deduplication || next.idSource !== current.idSource || next.idSelector !== current.idSelector))
        throw new Error('Identity cannot be changed after ingestion, or while history is unavailable.');
      save.mutate(next);
    } catch (error) { setValidation(error instanceof Error ? error.message : String(error)); }
  }
  function discard() { setDraft(null); setValidation(''); setNotice(''); save.reset(); }
  return <Stack spacing={2} sx={{ p: 2, maxWidth: 860 }}>
    <Typography variant="h6">Recovery policy</Typography>
    <ErrorNotice error={policy.error} retry={policy.refetch} />
    <ErrorNotice error={limits.error} retry={limits.refetch} />
    <ErrorNotice error={summary.error} retry={summary.refetch} />
    {(policy.isPending || limits.isPending) && <LinearProgress />}
    {active && <Alert severity="info">Deactivate the connection before editing recovery settings.</Alert>}
    {identityLocked && <Alert severity="info">Deduplication identity is locked after the first ingestion, or while history is unavailable. Timing settings can still be edited on inactive connections.</Alert>}
    {(validation || save.error) && <Alert severity="error">{validation || save.error?.message}</Alert>}
    {notice && <Alert severity="success">{notice}</Alert>}
    {value && <Box component="form" onSubmit={submit}>
      <Stack spacing={2}>
        <TextField select label="Deduplication strategy" value={value.deduplication} disabled={disabled || identityLocked}
          onChange={e => { setValidation(''); setNotice(''); save.reset(); const mode = e.target.value as Mode;
            setDraft({ ...value, deduplication: mode, idSource: null, idSelector: null }); }}>
          <MenuItem value="RECORD">RECORD — physical Kafka record</MenuItem>
          <MenuItem value="TOPIC">TOPIC — stable business event identity</MenuItem>
        </TextField>
        <Typography variant="body2" color="text.secondary">{value.deduplication === 'RECORD'
          ? 'Deduplicate the same Kafka record by cluster, topic, partition and offset. A different offset is a different record.'
          : 'Deduplicate a stable business event ID across records/partitions within the profile’s identity scope. The producer must reuse the same ID for the same event.'}</Typography>
        {value.deduplication === 'TOPIC' && <>
          <TextField select required label="Identity source" value={value.idSource ?? ''} disabled={disabled || identityLocked}
            onChange={e => { setValidation(''); setNotice(''); save.reset(); setDraft({ ...value, idSource: (e.target.value || null) as IdSource | null, idSelector: null }); }}>
            <MenuItem value="">Choose identity source</MenuItem>
            <MenuItem value="JSON_POINTER">JSON pointer</MenuItem><MenuItem value="HEADER">Kafka header</MenuItem><MenuItem value="KAFKA_KEY">Kafka key</MenuItem>
          </TextField>
          {(value.idSource === 'HEADER' || value.idSource === 'JSON_POINTER') && <TextField required label={value.idSource === 'HEADER' ? 'Header name' : 'JSON pointer'} value={value.idSelector ?? ''} disabled={disabled || identityLocked}
            onChange={e => update('idSelector', e.target.value)} helperText={value.idSource === 'JSON_POINTER' ? 'Example: /paymentId' : 'Exact Kafka header name'} />}
        </>}
        {bounds && <Typography variant="body2" color="text.secondary">Server limits: retry delay {bounds.minDelayMs}–{bounds.maxDelayMs} ms; review deadline at most {bounds.maxReviewAfterMs} ms.</Typography>}
        {([['initialDelayMs', 'Initial reconciliation delay (ms)'], ['maxDelayMs', 'Maximum delay (ms)'], ['reviewAfterMs', 'Manual review deadline (ms)']] as const).map(([key,label]) =>
          <TextField key={key} label={label} type="number" required value={value[key]} disabled={disabled} onChange={e => update(key, e.target.value)}
            slotProps={{ htmlInput: { min: bounds?.minDelayMs, max: key === 'reviewAfterMs' ? bounds?.maxReviewAfterMs : bounds?.maxDelayMs, step: 1 } }} />)}
        <Stack direction="row" spacing={1} flexWrap="wrap">
          <Button type="submit" variant="contained" disabled={disabled || !draft}>{save.isPending ? 'Saving…' : 'Save'}</Button>
          <Button disabled={!draft || save.isPending} onClick={discard}>Cancel</Button>
          <Button disabled={disabled || !current} onClick={() => { if (current && bounds) { setDraft(resetDraft(current,bounds.defaults,identityLocked)); setValidation(''); setNotice(''); save.reset(); } }}>Reset to defaults</Button>
        </Stack>
      </Stack>
    </Box>}
  </Stack>;
}
