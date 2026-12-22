import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer as httpServer } from 'node:http';
import { createServer as viteServer } from 'vite';
import axios from 'axios';

test('one Vite server keeps the UI local and routes each servlet context to its own backend', async (t) => {
  for (const key of ['gateway', 'studio']) {
    const backend = httpServer(async (req, res) => {
      let body = '';
      for await (const chunk of req) body += chunk;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ key, path: req.url, method: req.method, body }));
    });
    await new Promise((resolve) => backend.listen(0, '127.0.0.1', resolve));
    const name = 'FLOW_' + key.toUpperCase() + '_TARGET';
    const old = process.env[name];
    process.env[name] = 'http://127.0.0.1:' + backend.address().port;
    t.after(() => {
      if (old === undefined) delete process.env[name];
      else process.env[name] = old;
      backend.close();
      backend.closeAllConnections();
    });
  }
  const server = await viteServer({
    server: { host: '127.0.0.1', port: 0, hmr: false },
    logLevel: 'error',
    optimizeDeps: { noDiscovery: true, include: [] },
  });
  t.after(() => server.close());
  await server.listen();
  const client = axios.create({
    baseURL: 'http://127.0.0.1:' + server.httpServer.address().port,
    proxy: false,
  });
  for (const path of [
    '/',
    '/flow-gateway',
    '/flow-gateway/',
    '/start-service/ui/',
    '/flow-studio/ui/',
    '/flow-studio/ui/index.html?preview=1',
  ]) {
    assert.match((await client.get(path)).data, /src\/main.tsx/);
  }
  for (const [key, path] of [
    ['gateway', '/flow-gateway/ui/config'],
    ['gateway', '/flow-gateway/api/inbound/profiles?before=one%7Ctwo'],
    ['studio', '/flow-studio/ui/config'],
    ['studio', '/flow-studio/api/workers'],
  ]) {
    const backendPath = path;
    assert.deepEqual((await client.get(path)).data, { key, path: backendPath, method: 'GET', body: '' });
  }
  const path = '/flow-gateway/api/inbound/http/1/active';
  const result = await client.put(path, false, { headers: { 'Content-Type': 'application/json' } });
  assert.deepEqual(result.data, { key: 'gateway', path, method: 'PUT', body: 'false' });
  assert.deepEqual((await client.get('/flow-gateway/legacy/ui/config')).data, {
    key: 'gateway', path: '/flow-gateway/ui/config', method: 'GET', body: '',
  });
});
