import { defineConfig, loadEnv, type ProxyOptions } from 'vite';
import { devApps } from './src/core/devApps';

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), 'FLOW_');
  const proxy: Record<string, ProxyOptions> = {};
  for (const app of devApps) {
    const { application, contextPath, backendContextPath } = app;
    proxy[contextPath + '/'] = {
      target: env['FLOW_' + application.toUpperCase() + '_TARGET'] || app.target,
      changeOrigin: true,
      rewrite(path) {
        if (application !== 'gateway') return path;
        const legacy = contextPath + '/legacy';
        if (path === legacy || path.startsWith(legacy + '/'))
          return backendContextPath + path.slice(legacy.length);
        return path;
      },
      bypass(req) {
        const path = req.url?.split('?')[0];
        if (
          application === 'gateway' &&
          (path === contextPath || path === contextPath + '/')
        ) return '/index.html';
        if (
          path === contextPath + '/ui/' ||
          path === contextPath + '/ui' ||
          path === contextPath + '/ui/index.html'
        )
          return '/index.html';
      },
    };
  }
  return { base: mode === 'development' ? '/' : './', server: { port: 5173, strictPort: true, proxy } };
});
