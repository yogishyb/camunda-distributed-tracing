import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';
const source = await readFile(new URL('../src/applications/gateway/recoveryPolicy.ts', import.meta.url), 'utf8');
const compiled = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } }).outputText;
const { toPolicy, toDraft, resetDraft } = await import('data:text/javascript;base64,' + Buffer.from(compiled).toString('base64'));
const defaults = { deduplication: 'RECORD', idSource: null, idSelector: null, initialDelayMs: 5000, maxDelayMs: 60000, reviewAfterMs: 300000 };
const bounds = { defaults, minDelayMs: 1000, maxDelayMs: 60000, maxReviewAfterMs: 300000 };
test('record and topic identity produce correct payloads', () => {
  assert.deepEqual(toPolicy(toDraft(defaults), bounds), defaults);
  for (const idSource of ['KAFKA_KEY','HEADER','JSON_POINTER']) {
    const idSelector = idSource === 'KAFKA_KEY' ? null : idSource === 'HEADER' ? 'event-id' : '/paymentId';
    const policy = { ...defaults, deduplication: 'TOPIC', idSource, idSelector };
    assert.deepEqual(toPolicy(toDraft(policy), bounds), policy);
  }
});
test('rejects invalid delays, blank selectors and invalid pointers', () => {
  const draft = toDraft(defaults);
  for (const initialDelayMs of ['', '0','1.5','60001']) assert.throws(() => toPolicy({...draft,initialDelayMs}, bounds));
  assert.throws(() => toPolicy({...draft,reviewAfterMs:'5000'},bounds));
  assert.throws(() => toPolicy({...draft,deduplication:'TOPIC',idSource:'HEADER',idSelector:' '},bounds));
  assert.throws(() => toPolicy({...draft,deduplication:'TOPIC',idSource:'JSON_POINTER',idSelector:'/a~2'},bounds));
});
test('reset preserves established identity while restoring default timing', () => {
  const old = {...defaults,deduplication:'TOPIC',idSource:'HEADER',idSelector:'event-id',initialDelayMs:1000};
  assert.deepEqual(toPolicy(resetDraft(old,defaults,true),bounds),{...old,initialDelayMs:5000});
  assert.deepEqual(toPolicy(resetDraft(old,defaults,false),bounds),defaults);
});
