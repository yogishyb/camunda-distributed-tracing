import { useState, type ReactNode } from 'react';
import { Alert, Menu, MenuItem } from '@mui/material';
import { ChevronDown, Globe2, Network, RefreshCw, Search, X } from 'lucide-react';
import type { Transport } from './model';

export function Dropdown({
  children,
  label,
  items,
  className = '',
  arrow = true,
  disabled = false,
}: {
  children: ReactNode;
  label?: string;
  items: { title: string; icon?: ReactNode; run: () => void }[];
  className?: string;
  arrow?: boolean;
  disabled?: boolean;
}) {
  const [anchor, setAnchor] = useState<HTMLElement | null>(null);
  return (
    <>
      <button
        type="button"
        className={className}
        disabled={disabled}
        aria-label={label}
        aria-haspopup="menu"
        aria-expanded={!!anchor}
        onClick={(e) => setAnchor(e.currentTarget)}
      >
        {children}
        {arrow && <ChevronDown size={15} />}
      </button>
      <Menu
        anchorEl={anchor}
        open={!!anchor}
        onClose={() => setAnchor(null)}
        anchorOrigin={{ vertical: 'bottom', horizontal: 'right' }}
        transformOrigin={{ vertical: 'top', horizontal: 'right' }}
      >
        {items.map((item) => (
          <MenuItem
            key={item.title}
            onClick={() => {
              setAnchor(null);
              item.run();
            }}
          >
            {item.icon}
            {item.title}
          </MenuItem>
        ))}
      </Menu>
    </>
  );
}

export function Status({ value }: { value: string }) {
  const tone = ['Active', 'Listening', 'ACCEPTED', 'ACTIVE', 'COMPLETED'].includes(value)
    ? 'green'
    : [
          'Stopped',
          'Waiting',
          'Retrying',
          'MANUAL_REVIEW_REQUIRED',
          'RETRY_PENDING',
          'UNKNOWN_RETRY_SCHEDULED',
        ].includes(value)
      ? 'amber'
      : /REJECT|FAIL|INCIDENT/.test(value)
        ? 'red'
        : 'gray';
  return (
    <span className={'badge ' + tone}>
      <i />
      {value === 'Listening' ? 'Listening here' : value.replaceAll('_', ' ')}
    </span>
  );
}
export function TransportIcon({ type }: { type: Transport }) {
  return type === 'kafka' ? <Network size={17} /> : <Globe2 size={17} />;
}
export function Refresh({ busy, run }: { busy: boolean; run: () => void }) {
  return (
    <button className="btn icon" aria-label="Refresh" title="Refresh" disabled={busy} onClick={run}>
      <RefreshCw size={16} className={busy ? 'spin' : ''} />
    </button>
  );
}
export function SearchBox({
  value,
  change,
  placeholder,
}: {
  value: string;
  change: (v: string) => void;
  placeholder: string;
}) {
  return (
    <div className="search">
      <Search size={17} />
      <input
        aria-label={placeholder}
        placeholder={placeholder}
        value={value}
        onChange={(e) => change(e.target.value)}
      />
      {value && (
        <button aria-label="Clear search" onClick={() => change('')}>
          <X size={16} />
        </button>
      )}
    </div>
  );
}
export function ErrorNotice({
  error,
  retry,
  title,
}: {
  error: Error | null;
  retry: () => void;
  title?: string;
}) {
  return error ? (
    <Alert severity="error" action={<button onClick={retry}>Retry</button>}>
      {title && <strong>{title} · </strong>}
      {error.message}
    </Alert>
  ) : null;
}
export function PageTitle({
  title,
  subtitle,
  children,
}: {
  title: string;
  subtitle: string;
  children?: ReactNode;
}) {
  return (
    <div className="page-title">
      <div>
        <h1>{title}</h1>
        <p>{subtitle}</p>
      </div>
      {children}
    </div>
  );
}
