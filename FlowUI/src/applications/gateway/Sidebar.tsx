import { useState } from 'react';
import { Drawer, Tooltip, useMediaQuery } from '@mui/material';
import { useQuery } from '@tanstack/react-query';
import {
  ArrowUpRight,
  Boxes,
  Braces,
  Layers3,
  ListFilter,
  Menu,
  Monitor,
  Network,
  PanelLeftClose,
  PanelLeftOpen,
  PanelsTopLeft,
  TriangleAlert,
  Workflow,
  X,
  type LucideIcon,
} from 'lucide-react';
import { Link, NavLink } from 'react-router-dom';
import { Config, request } from '../../core/api';

const preference = 'flow.gateway.sidebar.collapsed';
function savedPreference() {
  try {
    return localStorage.getItem(preference) === 'true';
  } catch {
    return false;
  }
}

function Brand({ close, compact = false }: { close: () => void; compact?: boolean }) {
  return (
    <Link className="brand" to="/connections" onClick={close} aria-label="Flow Gateway">
      <span className="mark">
        <Workflow size={22} />
      </span>
      {!compact && 'Flow Gateway'}
    </Link>
  );
}

type Item = { label: string; icon: LucideIcon; to: string; external?: boolean };
const workspace: Item[] = [
  { label: 'Connections', icon: Boxes, to: '/connections' },
  { label: 'Messages', icon: Braces, to: '/messages' },
  { label: 'Instances', icon: Layers3, to: '/instances' },
];
const monitoring: Item[] = [
  { label: 'Ingestion ledger', icon: ListFilter, to: '/monitoring/ledger' },
  { label: 'Failures', icon: TriangleAlert, to: '/monitoring/failures' },
];

export default function Sidebar({ config, status }: { config: Config; status: string }) {
  const mobile = useMediaQuery('(max-width: 1040px)');
  const [open, setOpen] = useState(false);
  const [collapsed, setCollapsed] = useState(savedPreference);
  const compact = !mobile && collapsed;
  const close = () => setOpen(false);
  const local = ['localhost', '127.0.0.1', '[::1]'].includes(location.hostname);
  function toggle() {
    setCollapsed(!collapsed);
    try {
      localStorage.setItem(preference, String(!collapsed));
    } catch {
      // The control also works when the browser blocks storage.
    }
  }

  // Packaged builds already have the host config. Vite can start before the Gateway is up.
  const { data } = useQuery({
    queryKey: ['gateway-config', config.contextPath],
    queryFn: () => request<Config>(config.contextPath + '/ui/config'),
    enabled: import.meta.env.DEV,
    refetchInterval: (query) => (query.state.error ? 30000 : false),
    initialData: config,
  });
  const tools: Item[] = [];
  if (data.kafkaAdminUrl)
    tools.push({ label: 'Kafka Admin', icon: Network, to: data.kafkaAdminUrl, external: true });
  tools.push({
    label: 'Legacy console',
    icon: PanelsTopLeft,
    to: config.contextPath + '/legacy/',
    external: true,
  });

  function group(name: string, items: Item[]) {
    return (
      <div role="group" aria-label={name}>
        {!compact && <div className="group-title">{name}</div>}
        {items.map(({ label, icon: Icon, to, external }) => {
          const content = (
            <>
              <Icon />
              {!compact && label}
              {external && !compact && <ArrowUpRight className="external" />}
            </>
          );
          return (
            <Tooltip key={label} title={compact ? label : ''} placement="right" arrow>
              {external ? (
                <a
                  href={to}
                  target="_blank"
                  rel="noopener noreferrer"
                  aria-label={label}
                  onClick={close}
                >
                  {content}
                </a>
              ) : (
                <NavLink to={to} aria-label={label} onClick={close}>
                  {content}
                </NavLink>
              )}
            </Tooltip>
          );
        })}
      </div>
    );
  }

  const toggleLabel = compact ? 'Expand sidebar' : 'Collapse sidebar';
  const indicator = (
    <span className={'connection-state ' + status.toLowerCase()} aria-label={status} title={status}>
      <i />
      {!compact && status}
    </span>
  );
  const sidebar = (
    <aside className={compact ? 'sidebar compact' : 'sidebar'}>
      <div className="sidebar-heading">
        <Brand close={close} compact={compact} />
        {mobile ? (
          <button aria-label="Close navigation" onClick={close}>
            <X size={19} />
          </button>
        ) : (
          <Tooltip title={toggleLabel} placement="right">
            <button
              aria-label={toggleLabel}
              aria-expanded={!compact}
              aria-controls="gateway-nav"
              onClick={toggle}
            >
              {compact ? <PanelLeftOpen size={19} /> : <PanelLeftClose size={19} />}
            </button>
          </Tooltip>
        )}
      </div>
      <nav id="gateway-nav" aria-label="Gateway">
        {group('Workspace', workspace)}
        {group('Monitoring', monitoring)}
        {group('Tools', tools)}
      </nav>
      <div className="system">
        {indicator}
        {local && !compact && (
          <span className="env">
            <Monitor size={13} />
            Local
          </span>
        )}
      </div>
    </aside>
  );

  if (!mobile) return sidebar;
  return (
    <>
      <header className="mobile-bar">
        <button aria-label="Open navigation" aria-expanded={open} onClick={() => setOpen(true)}>
          <Menu size={22} />
        </button>
        <Brand close={close} />
        {indicator}
      </header>
      <Drawer open={open} onClose={close} slotProps={{ paper: { className: 'gw drawer' } }}>
        {sidebar}
      </Drawer>
    </>
  );
}
