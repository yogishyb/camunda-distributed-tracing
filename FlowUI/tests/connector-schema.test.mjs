import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';
const source = await readFile(new URL('../src/applications/gateway/connectorSchema.ts', import.meta.url), 'utf8');
const compiled = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } }).outputText;
const { initialValues, changeField, requiresWorkflow, toProfilePayload } = await import('data:text/javascript;base64,' + Buffer.from(compiled).toString('base64'));

const field = (name, overrides = {}) => ({
  name, label: name, type: 'TEXT', required: true, defaultValue: null, min: null, max: null,
  maxLength: null, source: null, dependsOn: null, options: [], ...overrides,
});
const kafka = {
  provider: { id: 'kafka' }, createPath: 'profiles', namePattern: null, workflowRequiredWhen: null,
  fields: [
    field('cluster', { type: 'SELECT', source: 'KAFKA_CLUSTERS' }),
    field('topic', { type: 'SELECT', source: 'KAFKA_TOPICS', dependsOn: 'cluster', maxLength: 249 }),
    field('groupId', { source: 'KAFKA_GROUPS', dependsOn: 'cluster', maxLength: 200 }),
    field('concurrency', { type: 'INTEGER', defaultValue: '1', min: 1, max: 64 }),
  ],
};
const http = {
  provider: { id: 'http' }, createPath: 'http', namePattern: '[A-Za-z0-9_-]{1,100}',
  workflowRequiredWhen: { field: 'mode', value: 'DIRECT' },
  fields: [field('mode', { type: 'SELECT', defaultValue: 'DIRECT',
    options: ['DIRECT', 'MESSAGE_START', 'CALLBACK'].map(value => ({ value, label: value })) })],
};
const common = { name: 'payments', messageId: '42', workflow: 'payment-process', workflowVersion: '2' };

test('Kafka settings generate the existing typed create request', () => {
  const values = { ...initialValues(kafka), cluster: 'local', topic: 'payments', groupId: 'gateway' };
  assert.deepEqual(toProfilePayload(kafka, values, common), { name: 'payments', messageId: 42, cluster: 'local',
    topic: 'payments', groupId: 'gateway', concurrency: 1, workflow: 'payment-process', workflowVersion: 2 });
  assert.throws(() => toProfilePayload(kafka, { ...values, concurrency: '65' }, common));
  assert.throws(() => toProfilePayload(kafka, { ...values, concurrency: '1.5' }, common));
  assert.throws(() => toProfilePayload(kafka, { ...values, topic: '' }, common));
});
test('Changing cluster clears dependent fields but preserves unrelated fields', () => {
  const values = { cluster: 'local', topic: 'payments', groupId: 'gateway', concurrency: '3' };
  assert.deepEqual(changeField(kafka, values, 'cluster', 'other'),
    { cluster: 'other', topic: '', groupId: '', concurrency: '3' });
  assert.equal(changeField(kafka, values, 'cluster', 'local'), values);
});
test('HTTP message start and callback never submit stale workflow settings', () => {
  assert.equal(requiresWorkflow(http, initialValues(http)), true);
  assert.deepEqual(toProfilePayload(http, initialValues(http), common),
    { name: 'payments', messageId: 42, mode: 'DIRECT', workflow: 'payment-process', workflowVersion: 2 });
  for (const mode of ['MESSAGE_START', 'CALLBACK']) {
    assert.equal(requiresWorkflow(http, { mode }), false);
    assert.deepEqual(toProfilePayload(http, { mode }, common), { name: 'payments', messageId: 42, mode });
  }
  assert.throws(() => toProfilePayload(http, { mode: 'UNKNOWN' }, common));
  assert.throws(() => toProfilePayload(http, { mode: 'DIRECT' }, { ...common, name: 'with spaces' }));
  assert.throws(() => toProfilePayload(http, { mode: 'DIRECT' }, { ...common, workflow: '' }));
});
test('Unknown provider fields are rendered/serialized by metadata, not hardcoded names', () => {
  const nextSchema = { ...kafka, fields: [field('queueName'), field('port', { type: 'INTEGER',
    defaultValue: '1414', min: 1, max: 65535 })] };
  assert.deepEqual(toProfilePayload(nextSchema, { ...initialValues(nextSchema), queueName: 'PAYMENT.INBOUND', stale: 'ignore' }, common),
    { name: 'payments', messageId: 42, queueName: 'PAYMENT.INBOUND', port: 1414, workflow: 'payment-process', workflowVersion: 2 });
});
