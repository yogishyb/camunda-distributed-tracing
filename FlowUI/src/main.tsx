import React, { lazy, Suspense } from 'react';
import { createRoot } from 'react-dom/client';
import { Alert, CircularProgress, CssBaseline, ThemeProvider, createTheme } from '@mui/material';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { loadConfig, type Config } from './core/api';

const Studio = lazy(() => import('./applications/studio/Studio'));
const Gateway = lazy(() => import('./applications/gateway/Gateway'));
const Launcher = import.meta.env.DEV ? lazy(() => import('./DevLauncher')) : null;
const root = createRoot(document.getElementById('root')!);
const theme = createTheme({ palette: { primary: { main: '#17365d' } }, shape: { borderRadius: 8 } });
const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });

function Application({ config }: { config: Config | null }) {
  if (!config && Launcher) return <Launcher />;
  if (config?.application === 'gateway') return <Gateway config={config} />;
  if (config?.application === 'studio') return <Studio config={config} />;
  return <Alert severity="error">Unsupported application: {config?.application}</Alert>;
}

root.render(<CircularProgress />);
loadConfig()
  .then((config) =>
    root.render(
      <React.StrictMode>
        <ThemeProvider theme={theme}>
          <CssBaseline />
          <QueryClientProvider client={client}>
            <Suspense fallback={<CircularProgress />}>
              <Application config={config} />
            </Suspense>
          </QueryClientProvider>
        </ThemeProvider>
      </React.StrictMode>,
    ),
  )
  .catch((error) => root.render(<Alert severity="error">{String(error)}</Alert>));
