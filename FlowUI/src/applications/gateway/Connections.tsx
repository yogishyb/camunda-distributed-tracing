import { Link, useNavigate, useSearchParams } from 'react-router-dom';
import {
  Activity,
  ArrowDownAZ,
  ArrowUpDown,
  ChevronLeft,
  ChevronRight,
  CirclePause,
  Ellipsis,
  Eye,
  Info,
  ListFilter,
  Plus,
  Radio,
  SearchX,
  TriangleAlert,
  Workflow,
  Zap,
  Unplug,
  Filter,
  Boxes,
} from 'lucide-react';
import { LinearProgress } from '@mui/material';
import { Connection, Transport, action, pathFor, source, target, useGateway } from './model';
import { Dropdown, PageTitle, Refresh, SearchBox, Status, TransportIcon } from './Controls';

const names = { all: 'All', kafka: 'Kafka', http: 'HTTP' };
function Summary({ rows }: { rows: Connection[] }) {
  const count = (states: string[]) => rows.filter((row) => states.includes(row.status)).length;
  const metrics = [
    { label: 'Total connections', value: rows.length, icon: Boxes, color: 'blue' },
    { label: 'Active', value: count(['Active', 'Listening']), icon: Activity, color: 'green' },
    { label: 'Inactive', value: count(['Inactive']), icon: CirclePause, color: 'gray' },
    {
      label: 'Needs attention',
      value: count(['Waiting', 'Retrying', 'Stopped']),
      icon: TriangleAlert,
      color: 'amber',
    },
  ];
  return (
    <div className="metrics">
      {metrics.map(({ label, value, icon: Icon, color }) => (
        <div key={label}>
          <div>
            <span>{label}</span>
            <strong>{value}</strong>
          </div>
          <span className={'metric-icon ' + color}>
            <Icon size={21} />
          </span>
        </div>
      ))}
    </div>
  );
}

function RowActions({ row, link }: { row: Connection; link: string }) {
  const { toggle, pending } = useGateway();
  const navigate = useNavigate();
  const go = (view: string) => () => navigate(pathFor(row) + '/' + view + link);
  return (
    <Dropdown
      className="btn icon more"
      label={'Actions for ' + row.profile.name}
      arrow={false}
      disabled={pending}
      items={[
        { title: 'View details', icon: <Eye size={16} />, run: go('overview') },
        ...(row.type === 'kafka'
          ? [{ title: 'Ingestion ledger', icon: <ListFilter size={16} />, run: go('ledger') }]
          : []),
        { title: action(row), icon: <Zap size={16} />, run: () => toggle(row) },
      ]}
    >
      <Ellipsis size={20} />
    </Dropdown>
  );
}

function NewConnection() {
  const { openForm } = useGateway();
  return (
    <Dropdown
      className="btn primary"
      items={(['kafka', 'http'] as Transport[]).map((t) => ({
        title: names[t] + ' connection',
        icon: <TransportIcon type={t} />,
        run: () => openForm(t),
      }))}
    >
      <Plus size={18} />
      New connection
    </Dropdown>
  );
}

export default function Connections() {
  const { rows, loading, kafka, http, refresh, refreshing, openForm } = useGateway();
  const [params, setParams] = useSearchParams();
  const current = params.get('type');
  const type = current === 'kafka' || current === 'http' ? current : 'all';
  const query = params.get('q') || '',
    status = params.get('status') || '',
    workflow = params.get('workflow') || '';
  const sort = params.get('sort');
  const size = Number(params.get('size')) === 25 ? 25 : 10;
  function update(key: string, value: string) {
    const next = new URLSearchParams(params);
    if (key !== 'page') next.delete('page');
    if (value) next.set(key, value);
    else next.delete(key);
    setParams(next, { replace: true });
  }
  const reset = () => setParams(type === 'all' ? {} : { type }, { replace: true });
  const typed = rows.filter((r) => type === 'all' || r.type === type);
  const filtered = typed.filter(
    (r) =>
      (!status || r.status === status) &&
      (!workflow || target(r) === workflow) &&
      [
        r.profile.name,
        source(r),
        target(r),
        r.profile.message,
        r.type === 'kafka' ? r.profile.groupId : '',
      ]
        .join(' ')
        .toLowerCase()
        .includes(query.trim().toLowerCase()),
  );
  if (sort)
    filtered.sort((a, b) => (sort === 'desc' ? -1 : 1) * a.profile.name.localeCompare(b.profile.name));
  const total = filtered.length;
  const page = Math.min(
    Math.max(1, Math.floor(Number(params.get('page')) || 1)),
    Math.max(1, Math.ceil(total / size)),
  );
  const start = (page - 1) * size;
  const updated = Math.max(kafka.dataUpdatedAt, http.dataUpdatedAt);
  const hasFilters = !!(query || status || workflow);
  const listError = (type !== 'http' && kafka.isError) || (type !== 'kafka' && http.isError);
  const search = params.size ? '?' + params.toString() : '';
  return (
    <>
      <PageTitle
        title="Connections"
        subtitle="Manage inbound Kafka and HTTP connections to your workflows."
      >
        <NewConnection />
      </PageTitle>
      {!loading && !kafka.isError && !http.isError && <Summary rows={rows} />}
      <section className="panel" aria-label="Connection list">
        <div className="tabs line">
          {(['all', 'kafka', 'http'] as const).map((t) => (
            <button
              key={t}
              aria-pressed={type === t}
              className={type === t ? 'selected' : ''}
              onClick={() => setParams(t === 'all' ? {} : { type: t })}
            >
              {names[t]}
              <span>
                {t === 'all'
                  ? loading || kafka.isError || http.isError
                    ? '–'
                    : rows.length
                  : t === 'http'
                    ? (http.data?.length ?? '–')
                    : (kafka.data?.length ?? '–')}
              </span>
            </button>
          ))}
          <div className="updated">
            {updated > 0 && (
              <span>
                Updated{' '}
                {new Date(updated).toLocaleTimeString([], {
                  hour: '2-digit',
                  minute: '2-digit',
                  second: '2-digit',
                })}
              </span>
            )}
            <Refresh run={refresh} busy={refreshing} />
          </div>
        </div>
        {loading && <LinearProgress />}
        <div className="tools">
          <SearchBox
            value={query}
            change={(v) => update('q', v)}
            placeholder="Search connections, sources or workflows"
          />
          <div className="filters">
            <Dropdown
              className="btn"
              items={['', ...new Set(rows.map((r) => r.status))].map((s) => ({
                title: s || 'All statuses',
                run: () => update('status', s),
              }))}
            >
              <Filter size={15} />
              {status || 'Status'}
            </Dropdown>
            <Dropdown
              className="btn"
              items={['', ...new Set(rows.map(target))].map((w) => ({
                title: w || 'All workflows',
                run: () => update('workflow', w),
              }))}
            >
              <Workflow size={16} />
              <span className="clip">{workflow || 'Workflow'}</span>
            </Dropdown>
            {hasFilters && (
              <button className="text-button" onClick={reset}>
                Reset
              </button>
            )}
          </div>
        </div>
        <div className="scroll">
          <table className="connections">
            <thead>
              <tr>
                <th aria-sort={sort === 'asc' ? 'ascending' : sort === 'desc' ? 'descending' : 'none'}>
                  <button
                    onClick={() =>
                      update('sort', sort === 'asc' ? 'desc' : sort === 'desc' ? '' : 'asc')
                    }
                  >
                    Name{' '}
                    {sort ? (
                      <ArrowDownAZ
                        size={15}
                        style={{ transform: sort === 'desc' ? 'rotate(180deg)' : '' }}
                      />
                    ) : (
                      <ArrowUpDown size={14} />
                    )}
                  </button>
                </th>
                <th>Type</th>
                <th>Source</th>
                <th>Workflow</th>
                <th>Status</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {filtered.slice(start, start + size).map((row) => (
                <tr key={pathFor(row)}>
                  <td data-label="Name">
                    <Link to={pathFor(row) + search}>{row.profile.name}</Link>
                  </td>
                  <td data-label="Type">
                    <span className={'transport ' + row.type}>
                      <TransportIcon type={row.type} />
                      {names[row.type]}
                    </span>
                  </td>
                  <td data-label="Source">
                    <div>
                      {source(row)}
                      <small>
                        {row.type === 'kafka'
                          ? row.profile.cluster + ' · ' + row.profile.groupId
                          : 'POST'}
                      </small>
                    </div>
                  </td>
                  <td data-label="Workflow">
                    <div>
                      {target(row)}
                      {row.profile.workflow && (
                        <small>
                          {row.profile.workflowVersion
                            ? 'Version ' + row.profile.workflowVersion
                            : 'Latest version'}
                        </small>
                      )}
                    </div>
                  </td>
                  <td data-label="Status">
                    <Status value={row.status} />
                  </td>
                  <td data-label="Actions">
                    <RowActions row={row} link={search} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {!total && !loading && (
          <div className="empty">
            {hasFilters ? <SearchX /> : listError ? <Unplug /> : <Radio />}
            <h2>
              {listError
                ? 'Could not load connections'
                : hasFilters
                  ? 'No matching connections'
                  : 'No ' + (type === 'all' ? '' : names[type] + ' ') + 'connections yet'}
            </h2>
            {listError ? (
              <button className="text-button" onClick={refresh}>
                Try again
              </button>
            ) : hasFilters ? (
              <button className="text-button" onClick={reset}>
                Clear filters
              </button>
            ) : type === 'all' ? (
              <NewConnection />
            ) : (
              <button className="text-button" onClick={() => openForm(type)}>
                Create {names[type]} connection
              </button>
            )}
          </div>
        )}
        {total > 0 && (
          <div className="pagination">
            <span>
              Showing{' '}
              <b>
                {start + 1}–{Math.min(start + size, total)}
              </b>{' '}
              of <b>{total}</b>
            </span>
            <label>
              Rows per page{' '}
              <select value={size} onChange={(e) => update('size', e.target.value)}>
                <option>10</option>
                <option>25</option>
              </select>
            </label>
            <button
              className="btn icon"
              aria-label="Previous page"
              disabled={page === 1}
              onClick={() => update('page', String(page - 1))}
            >
              <ChevronLeft size={16} />
            </button>
            <span>
              {page} / {Math.ceil(total / size)}
            </span>
            <button
              className="btn icon"
              aria-label="Next page"
              disabled={start + size >= total}
              onClick={() => update('page', String(page + 1))}
            >
              <ChevronRight size={16} />
            </button>
          </div>
        )}
      </section>
      <p className="note">
        <Info size={15} />
        Kafka listener status and start/stop actions apply to this pod only.
      </p>
    </>
  );
}
