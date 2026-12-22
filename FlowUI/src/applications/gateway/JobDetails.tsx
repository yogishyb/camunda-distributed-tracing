import { useEffect, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Button, Dialog, DialogActions, DialogContent, DialogTitle, LinearProgress } from '@mui/material';
import { Clock3, ExternalLink, RefreshCw } from 'lucide-react';
import { request } from '../../core/api';
import { ErrorNotice } from './Controls';

type Job = {
  key: string;
  type: string;
  elementId: string;
  state: string;
  retries: number | null;
  incident: boolean;
  failure: string | null;
  lastFailureAt: string | null;
  backoffMs: number | null;
  estimatedRetryFrom: string | null;
};
type Jobs = { jobs: Job[]; next: string | null; observedAt: string };
const localTime = (value: string) => new Date(value).toLocaleString(undefined, {
  month: 'short', day: 'numeric', year: 'numeric',
  hour: 'numeric', minute: '2-digit', second: '2-digit', timeZoneName: 'short',
});

function duration(ms: number) {
  if (ms < 1000) return ms + ' ms';
  return ms % 60000 === 0 ? ms / 60000 + ' min' : ms / 1000 + ' s';
}

function Countdown({ until, observedAt, receivedAt }: { until: string; observedAt: string; receivedAt: number }) {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, []);
  // Use Gateway time for the reference point even when the browser clock is skewed.
  const seconds = Math.ceil((Date.parse(until) - Date.parse(observedAt) - Math.max(0, now - receivedAt)) / 1000);
  return (
    <div className="job-countdown">
      <Clock3 size={17} />
      <span>Estimated retry from <strong>{localTime(until)}</strong></span>
      <b role="timer">{seconds > 0
        ? Math.floor(seconds / 60) + ':' + String(seconds % 60).padStart(2, '0') + ' left'
        : 'Estimate passed'}</b>
    </div>
  );
}

function JobCard({ job, observedAt, receivedAt }: { job: Job; observedAt: string; receivedAt: number }) {
  const failed = job.state === 'FAILED';
  const reason = job.failure === 'MailAuthenticationException' ? 'SMTP authentication failed' : job.failure;
  return (
    <article className="job-card">
      <header>
        <strong>{job.type}</strong>
        <span className={job.incident || failed ? 'job-alert' : ''}>
          {job.incident ? 'Active incident' : job.state.replaceAll('_', ' ')}
        </span>
      </header>
      <div className="job-meta">{job.elementId} · Job {job.key}</div>
      <dl>
        <div><dt>Remaining retries</dt><dd>{job.retries ?? '—'}</dd></div>
        <div><dt>Incident</dt><dd>{job.incident ? 'Active' : 'None active'}</dd></div>
        {(failed || job.incident) && <>
          <div><dt>Last failure</dt><dd>{job.lastFailureAt ? localTime(job.lastFailureAt) : 'Unavailable'}</dd></div>
          <div><dt>Failure reason</dt><dd>{reason ?? 'Unavailable'}</dd></div>
          <div><dt>Retry backoff</dt><dd>{job.backoffMs == null ? '—' : duration(job.backoffMs)}</dd></div>
        </>}
      </dl>
      {job.incident || (failed && job.retries === 0) ? (
        <div className="job-stopped">No automatic retry. Review this job in Operate.</div>
      ) : failed && job.estimatedRetryFrom ? (
        <Countdown until={job.estimatedRetryFrom} observedAt={observedAt} receivedAt={receivedAt} />
      ) : failed && <div className="job-meta">Retry estimate unavailable for this failure.</div>}
    </article>
  );
}

export default function JobDetails({ path, instance, operate, close }: {
  path: string; instance: string; operate: string; close: () => void;
}) {
  const [pages, setPages] = useState(['']);
  const after = pages[pages.length - 1];
  const query = useQuery({
    queryKey: ['instance-jobs', path, after],
    queryFn: ({ signal }) => request<Jobs>(path, { signal, params: after ? { after } : {} }),
    refetchInterval: 10000,
    gcTime: 0,
  });
  const data = query.isError ? undefined : query.data;
  const next = data?.next;
  return (
    <Dialog open fullWidth maxWidth="sm" onClose={close} aria-labelledby="job-title">
      <DialogTitle id="job-title">Job details</DialogTitle>
      <DialogContent dividers className="job-details">
        <div className="job-toolbar">
          <a href={operate} target="_blank" rel="noopener noreferrer">Instance {instance} <ExternalLink size={14} /></a>
          <Button onClick={() => query.refetch()} disabled={query.isFetching} startIcon={<RefreshCw size={15} />}>
            Refresh
          </Button>
        </div>
        <p className="job-meta">Camunda controls retries. Worker estimates can differ from the actual start time. Refreshes every 10 seconds.</p>
        {query.isPending && <LinearProgress />}
        <ErrorNotice error={query.error} retry={query.refetch} title="Job details unavailable" />
        {data && data.jobs.length === 0 && <p>No jobs indexed for this instance yet.</p>}
        {data?.jobs.map(job => <JobCard key={job.key} job={job} observedAt={data.observedAt} receivedAt={query.dataUpdatedAt} />)}
      </DialogContent>
      <DialogActions>
        {(after || next) && <>
          <Button disabled={!after} onClick={() => setPages(pages.slice(0, -1))}>Newer</Button>
          <Button disabled={!next} onClick={() => next && setPages([...pages, next])}>Older</Button>
        </>}
        <Button onClick={close}>Close</Button>
      </DialogActions>
    </Dialog>
  );
}
