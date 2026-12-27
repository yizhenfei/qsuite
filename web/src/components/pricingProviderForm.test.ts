import assert from 'node:assert/strict';
import test from 'node:test';
import { buildProviderInput } from './pricingProviderForm.ts';

test('editing provider without toggling requires_approval omits field to preserve concurrent updates', () => {
  const payload = buildProviderInput(
    {
      id: 'codex',
      name: 'OpenAI Codex Renamed',
      protocol: 'codex_cli',
      endpoint: 'codex',
      sortOrder: 0,
      maxConcurrentRequests: 1,
      requiresApproval: false,
    },
    { requires_approval: false },
  );

  assert.equal(payload.name, 'OpenAI Codex Renamed');
  assert.equal('requires_approval' in payload, false);
  assert.equal(payload.requires_approval, undefined);
});

test('editing provider with toggled requires_approval sends explicit boolean value', () => {
  const flippedTrue = buildProviderInput(
    {
      id: 'codex',
      name: 'OpenAI Codex',
      protocol: 'codex_cli',
      endpoint: 'codex',
      sortOrder: 0,
      maxConcurrentRequests: 1,
      requiresApproval: true,
    },
    { requires_approval: false },
  );
  assert.equal(flippedTrue.requires_approval, true);

  const flippedFalse = buildProviderInput(
    {
      id: 'deepseek',
      name: 'DeepSeek',
      protocol: 'openai_compat',
      endpoint: 'https://api.deepseek.com/v1',
      sortOrder: 0,
      maxConcurrentRequests: 4,
      requiresApproval: false,
    },
    { requires_approval: true },
  );
  assert.equal(flippedFalse.requires_approval, false);
});

test('creating new provider sends explicit requires_approval value (default true or false)', () => {
  const createdDefault = buildProviderInput({
    id: 'new-provider',
    name: 'New Provider',
    protocol: 'openai_compat',
    endpoint: 'https://api.example.com/v1',
    sortOrder: 2,
    maxConcurrentRequests: 4,
    requiresApproval: true,
  });
  assert.equal(createdDefault.requires_approval, true);

  const createdExempt = buildProviderInput({
    id: 'new-exempt',
    name: 'New Exempt',
    protocol: 'codex_cli',
    endpoint: '',
    sortOrder: 3,
    maxConcurrentRequests: 1,
    requiresApproval: false,
  });
  assert.equal(createdExempt.requires_approval, false);
  assert.equal(createdExempt.endpoint, 'codex');
});
