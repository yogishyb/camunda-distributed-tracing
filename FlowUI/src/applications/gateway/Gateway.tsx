import { useEffect, useState } from 'react';
import { useMutation } from '@tanstack/react-query';
import { Alert, createTheme, Snackbar, ThemeProvider } from '@mui/material';
import {
  Activity,
  ArrowUpRight,
  Boxes,
  Braces,
  Layers3,
  ListFilter,
  Monitor,
  TriangleAlert,
  Workflow,
} from 'lucide-react';
import {
  HashRouter,
  Link,
  NavLink,
  Navigate,
  Route,
  Routes,
  useLocation,
  useNavigate,
} from 'react-router-dom';
import { Config, request } from '../../core/api';
import { Connection, FormKind, GatewayContext, endpoint, running, useProfiles } from './model';
import { Dropdown, ErrorNotice } from './Controls';
import Connections from './Connections';
import { ActivityPage, ConnectionDetails } from './Details';
import ProfileForms, { Messages } from './ProfileForms';
import '@fontsource-variable/inter';
import './gateway.css';

const theme = createTheme({
  palette: { primary: { main: '#245fe5' } },
  shape: { borderRadius: 9 },
  typography: {
    fontFamily: '"Inter Variable", sans-serif',
    fontSize: 14,
    button: { textTransform: 'none', fontWeight: 600 },
  },
  components: {
    MuiButton: { defaultProps: { disableElevation: true } },
    MuiTextField: { defaultProps: { size: 'small', fullWidth: true } },
    MuiMenuItem: { styleOverrides: { root: { fontSize: 14, gap: 10, minHeight: 38 } } },
    MuiMenu: {
      styleOverrides: {
        paper: { marginTop: 5, border: '1px solid #dae2ef', boxShadow: '0 8px 26px #17365d1c' },
      },
    },
    MuiDialogTitle: { styleOverrides: { root: { fontWeight: 650, letterSpacing: '-.03em' } } },
  },
});
function Header({ config, status }: { config: Config; status: string }) {
  const { pathname } = useLocation();
  const navigate = useNavigate();
  const local = ['localhost', '127.0.0.1', '[::1]'].includes(location.hostname);
  return (
    <header className="mast">
      <div className="top">
        <div className="wrap flex">
          <Link className="brand" to="/connections">
            <span className="mark">
              <Workflow size={23} strokeWidth={2.4} />
            </span>
            Flow Gateway
          </Link>
          <div className="system">
            <span className={'connection-state ' + status.toLowerCase()}>
              <i />
              {status}
            </span>
            {local && (
              <span className="env">
                <Monitor size={13} />
                Local
              </span>
            )}
            <a
              href={config.contextPath + '/'}
              target="_blank"
              rel="noreferrer"
              aria-label="Open legacy console"
            >
              <span>Legacy console</span>
              <ArrowUpRight size={16} />
            </a>
          </div>
        </div>
      </div>
      <nav className="wrap" aria-label="Gateway">
        <NavLink to="/connections">
          <Boxes />
          Connections
        </NavLink>
        <NavLink to="/messages">
          <Braces />
          Messages
        </NavLink>
        <NavLink to="/instances">
          <Layers3 />
          Instances
        </NavLink>
        <Dropdown
          className={pathname.startsWith('/monitoring') ? 'active' : ''}
          items={[
            {
              title: 'Ingestion ledger',
              icon: <ListFilter size={17} />,
              run: () => navigate('/monitoring/ledger'),
            },
            {
              title: 'Failures',
              icon: <TriangleAlert size={17} />,
              run: () => navigate('/monitoring/failures'),
            },
          ]}
        >
          <Activity />
          Monitoring
        </Dropdown>
      </nav>
    </header>
  );
}

function Workspace({ config }: { config: Config }) {
  const base = config.apiBasePath + '/inbound/';
  const profiles = useProfiles(base);
  const { kafka, http, loading, refresh } = profiles;
  const [form, setForm] = useState<FormKind | null>(null);
  const [notice, setNotice] = useState<{ error?: boolean; text: string } | null>(null);
  const { pathname } = useLocation();
  useEffect(() => {
    document.title = 'Flow Gateway';
    window.scrollTo(0, 0);
  }, [pathname]);
  const toggle = useMutation({
    mutationFn: (row: Connection) =>
      request<void>(base + endpoint(row) + '/active', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        data: !running(row),
      }),
    onSuccess: (_, row) =>
      setNotice({
        text:
          row.profile.name +
          ' · ' +
          (row.type === 'http'
            ? running(row)
              ? 'Deactivated'
              : 'Activated'
            : running(row)
              ? 'Stopped on this pod'
              : 'Started on this pod'),
      }),
    onError: (error) => setNotice({ text: error.message, error: true }),
    onSettled: async () => {
      await refresh();
    },
  });
  const status = loading
    ? 'Connecting'
    : kafka.isError && http.isError
      ? 'Offline'
      : kafka.isError || http.isError
        ? 'Degraded'
        : 'Connected';
  return (
    <GatewayContext.Provider
      value={{
        ...profiles,
        base,
        contextPath: config.contextPath,
        openForm: setForm,
        toggle: toggle.mutate,
        pending: toggle.isPending,
      }}
    >
      <div className="gw">
        <Header config={config} status={status} />
        <main className="wrap">
          <ErrorNotice title="Kafka" error={kafka.error} retry={kafka.refetch} />
          <ErrorNotice title="HTTP" error={http.error} retry={http.refetch} />
          <Routes>
            <Route path="/connections" element={<Connections />} />
            <Route path="/connections/:type/:id/:view?" element={<ConnectionDetails />} />
            <Route path="/messages" element={<Messages />} />
            <Route path="/instances" element={<ActivityPage view="instances" />} />
            <Route path="/monitoring/ledger" element={<ActivityPage view="ledger" />} />
            <Route path="/monitoring/failures" element={<ActivityPage view="failures" />} />
            <Route path="*" element={<Navigate to="/connections" replace />} />
          </Routes>
        </main>
      </div>
      {form && (
        <ProfileForms
          kind={form}
          close={() => setForm(null)}
          saved={(text) => {
            setForm(null);
            setNotice({ text });
          }}
        />
      )}
      <Snackbar
        open={!!notice}
        key={notice?.text}
        autoHideDuration={notice?.error ? null : 3800}
        onClose={() => setNotice(null)}
      >
        <Alert
          variant="filled"
          severity={notice?.error ? 'error' : 'success'}
          onClose={() => setNotice(null)}
        >
          {notice?.text}
        </Alert>
      </Snackbar>
    </GatewayContext.Provider>
  );
}
export default function Gateway({ config }: { config: Config }) {
  return (
    <ThemeProvider theme={theme}>
      <HashRouter>
        <Workspace config={config} />
      </HashRouter>
    </ThemeProvider>
  );
}
