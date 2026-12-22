import { defineConfig, loadEnv, type ProxyOptions } from 'vite';
import { devApps } from './src/core/devApps';

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), 'FLOW_');
  const proxy: Record<string, ProxyOptions> = {};
  for (const app of devApps) {
    const { application, contextPath } = app;
    proxy[contextPath + '/'] = {
      target: env['FLOW_' + application.toUpperCase() + '_TARGET'] || app.target,
      changeOrigin: true,
      // Serve Vite's app shell locally. Preserve the full servlet path for API,
      // /ui/config, legacy console and other backend requests.
      bypass(req) {
        const path = req.url?.split('?')[0];
        if (
          path === contextPath + '/ui/' ||
          path === contextPath + '/ui' ||
          path === contextPath + '/ui/index.html'
        )
          return '/index.html';
      },
    };
  }
  return { base: './', server: { port: 5173, strictPort: true, proxy } };
});
