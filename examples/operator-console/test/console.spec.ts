import type { APIRequestContext, Locator, Page } from '@playwright/test';
import { expect, startLauncher, test } from './console-fixture';

const partition = '/api/v1/partitions/sample/tenant/provider';

async function watchSamplePartition(page: Page) {
  await page.getByLabel('Namespace', { exact: true }).fill('sample');
  await page.getByLabel('Tenant', { exact: true }).fill('tenant');
  await page.getByLabel('Provider', { exact: true }).fill('provider');
  await page.getByRole('button', { name: 'Watch partition' }).click();
  await expect(page.getByText('Watching sample / tenant / Sample provider (provider)')).toBeVisible();
}

function view(page: Page, name: string) {
  return page.getByRole('navigation', { name: 'Console views' }).getByRole('button', { name, exact: true });
}

function panel(page: Page, name: string) {
  return page.locator('.panel').filter({ has: page.getByRole('heading', { name, exact: true }) });
}

function startsPerSecond(region: Locator) {
  return region.getByText('Starts per second', { exact: true }).locator('..').locator('dd');
}

async function submitCommand(page: Page, name: string, reason: string, field?: [label: string, value: string]) {
  await page.getByRole('button', { name, exact: true }).click();
  const dialog = page.getByRole('dialog');
  if (field) await dialog.getByLabel(field[0], { exact: true }).fill(field[1]);
  await dialog.getByLabel('Audit reason').fill(reason);
  await dialog.getByRole('button', { name: 'Confirm' }).click();
  const notice = page.locator('.notice');
  await expect(notice.getByText(/Target state read at/)).toBeVisible();
  return notice;
}

test('server-supplied dot segments cannot change the inspection scope', async ({ page, servers }) => {
  await page.route(url => url.pathname === `${partition}/queues`, route => route.fulfill({
    json: { queues: ['.', '..', 'user'].map(effective_user => ({
      effective_user, display_alias: 'Imports', held: false, pending_count: 1, weight: 1, deficit: 0,
    })) },
  }));
  await page.route(`**${partition}/queues/user/dispatch`, async route => {
    const response = await route.fetch();
    const data = await response.json();
    data.queue.head = { ...data.queue.head, id: '..' };
    await route.fulfill({ response, json: data });
  });
  await page.goto(servers.origin);
  await watchSamplePartition(page);
  await view(page, 'Queues & jobs').click();
  const queues = panel(page, 'Active queues');
  for (const id of ['.', '..']) {
    await expect(queues.getByRole('button', { name: `Imports (${id})`, exact: true })).toBeDisabled();
  }
  await queues.getByRole('button', { name: 'Imports (user)' }).click();
  await expect(page.getByRole('button', { name: 'Inspect head job' })).toBeDisabled();
  const check = page.waitForRequest(request => new URL(request.url()).pathname === `${partition}/queues/user/reconciliation`);
  await view(page, 'Reconciliation').click();
  await check;
  await expect(panel(page, 'Queue head and count')).toBeVisible();
});

test('filters literal aliases, pages scoped deliveries, and retains a stale observation', async ({ page, servers }) => {
  await page.goto(servers.origin);
  await watchSamplePartition(page);
  await view(page, 'Queues & jobs').click();
  const filter = page.getByLabel('Filter active queues');
  await filter.fill('Sample imports');
  await page.getByRole('button', { name: 'Filter', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Sample imports (repair-user)', exact: true })).toBeVisible();
  await page.getByRole('button', { name: 'Sample imports (user)', exact: true }).click();
  await expect(panel(page, 'Queue investigation')).toContainText('sample-job');

  const alias = 'Batch * imports + café';
  const notice = await submitCommand(page, 'Edit user alias', 'Synthetic alias test', ['Display alias', alias]);
  await expect(notice).toContainText(alias);

  await filter.fill(alias);
  await page.getByRole('button', { name: 'Filter', exact: true }).click();
  const queues = panel(page, 'Active queues');
  await expect(queues.getByRole('button', { name: `${alias} (user)`, exact: true })).toBeVisible();
  await expect(queues.getByRole('row')).toHaveCount(2);

  // Use a one-row budget to exercise the real API cursor against two fixture events.
  await page.route(url => url.pathname.endsWith('/sample-job/deliveries'), route => {
    const url = new URL(route.request().url());
    url.searchParams.set('limit', '1');
    return route.continue({ url: url.href });
  });
  await page.getByRole('button', { name: 'Inspect head job' }).click();
  const deliveries = panel(page, 'Job deliveries');
  await expect(deliveries.locator('summary').filter({ hasText: 'synthetic-delivery-1' })).toBeVisible();
  const nextPage = page.waitForRequest(request => new URL(request.url()).searchParams.get('after_transition_version') === '1');
  await deliveries.getByRole('button', { name: 'Next', exact: true }).click();
  await nextPage;
  await expect(deliveries.locator('summary').filter({ hasText: 'synthetic-delivery-3' })).toBeVisible();
  await expect(deliveries.getByText('Page 2')).toBeVisible();

  await page.route(`**${partition}/queues/user/dispatch`, route => route.fulfill({
    status: 502, json: { error: 'management_api_unreachable' },
  }));
  await page.getByRole('button', { name: 'Refresh now' }).click();
  await expect(panel(page, 'Queue investigation')).toContainText(/Stale.*HTTP 502/);
  await expect(panel(page, 'Queue investigation')).toContainText('sample-job');
});

test('repairs global capacity and updates a user rate with audited readback', async ({ page, servers }) => {
  await page.goto(servers.origin);
  await view(page, 'Reconciliation').click();
  const globalCapacity = panel(page, 'Global capacity');
  await expect(globalCapacity).toContainText('Drift detected');
  const repairResponse = page.waitForResponse(response => response.url().endsWith('/api/v1/capacity/repair'));
  const receipt = await submitCommand(page, 'Repair global capacity', 'Synthetic capacity repair');
  const repaired = await repairResponse;
  expect(repaired.ok()).toBe(true);
  expect(repaired.request().postDataJSON()).toMatchObject({ limit: 100, reason: 'Synthetic capacity repair' });
  await expect(receipt).toContainText('repaired');
  await expect(globalCapacity).toContainText('Consistent');

  await watchSamplePartition(page);
  await view(page, 'User rates').click();
  await page.getByLabel('Effective user', { exact: true }).fill('user');
  await page.getByRole('button', { name: 'Inspect', exact: true }).click();
  const rateResponse = page.waitForResponse(response =>
    response.url().includes('/api/v1/user-rates/') && response.request().method() === 'PUT');
  const rateReceipt = await submitCommand(page, 'Set user rate', 'Synthetic rate change', ['Start interval (µs)', '2500']);
  const updated = await rateResponse;
  expect(updated.ok()).toBe(true);
  expect(updated.request().postDataJSON()).toEqual({ start_interval_us: '2500', reason: 'Synthetic rate change' });
  await expect(rateReceipt).toContainText('changed');
  await expect(rateReceipt).toContainText('2500');
  await view(page, 'Session activity').click();
  await expect(page.getByText('Reason Synthetic capacity repair')).toBeVisible();
  await expect(page.getByText('Reason Synthetic rate change')).toBeVisible();
});

test('plans provider and user rates and reads the effective queue ceiling', async ({ page, servers }) => {
  await page.goto(servers.origin);
  await view(page, 'Rate calculator').click();
  const requests = page.getByLabel('Requests', { exact: true });
  await requests.fill('120');
  await page.getByLabel('Average time in flight (ms)', { exact: true }).fill('2000');
  const calculatedRate = panel(page, 'Calculated rate');
  const estimatedThroughput = panel(page, 'Estimated throughput');
  const slotsNeeded = estimatedThroughput.getByText('Slots needed at the calculated rate', { exact: true }).locator('..').locator('dd');
  await expect(calculatedRate).toContainText('500,000');
  await expect(startsPerSecond(calculatedRate)).toHaveText('2');
  await expect(slotsNeeded).toHaveText('4');
  await expect(estimatedThroughput).toContainText('Enter an in-flight limit to estimate throughput.');

  await watchSamplePartition(page);
  const slots = page.getByLabel('Maximum in flight', { exact: true });
  await expect(slots).toHaveValue('2');
  await expect(startsPerSecond(estimatedThroughput)).toHaveText('1');
  await expect(estimatedThroughput).toContainText('The in-flight limit is too low to sustain the calculated rate.');
  await expect(startsPerSecond(panel(page, 'Current provider estimate'))).toHaveText('1');
  await slots.fill('4');
  await expect(startsPerSecond(estimatedThroughput)).toHaveText('2');
  const singleQueue = page.getByRole('checkbox', { name: 'Plan for one user queue' });
  await singleQueue.check();
  await expect(slots).toHaveValue('1');
  await expect(startsPerSecond(estimatedThroughput)).toHaveText('0.5');
  await singleQueue.uncheck();
  await expect(slots).toHaveValue('4');
  await page.getByRole('button', { name: 'Use partition limit' }).click();
  await expect(slots).toHaveValue('2');

  await view(page, 'Partition overview').click();
  const providerEstimate = startsPerSecond(panel(page, 'Partition health'));
  await expect(providerEstimate).toHaveText('1,000');

  await page.getByRole('button', { name: 'Set provider rate', exact: true }).click();
  const dialog = page.getByRole('dialog');
  await dialog.getByLabel('Audit reason').fill('Synthetic provider rate plan');
  const interval = dialog.getByLabel('Start interval (µs)', { exact: true });
  await expect(interval).toHaveValue('1000');
  await dialog.getByRole('button', { name: 'Use calculated interval', exact: true }).click();
  await expect(interval).toHaveValue('500000');
  await expect(startsPerSecond(dialog)).toHaveText('2');
  await expect(providerEstimate).toHaveText('1,000');
  const providerResponse = page.waitForResponse(response =>
    response.url().endsWith(partition + '/provider-rate') && response.request().method() === 'PUT');
  await dialog.getByRole('button', { name: 'Confirm' }).click();
  const providerUpdate = await providerResponse;
  expect(providerUpdate.ok()).toBe(true);
  expect(providerUpdate.request().postDataJSON()).toEqual({ start_interval_us: '500000', reason: 'Synthetic provider rate plan' });
  await expect(providerEstimate).toHaveText('2');

  await view(page, 'Queues & jobs').click();
  await page.getByLabel('Effective user', { exact: true }).fill('user');
  await page.getByRole('button', { name: 'Inspect', exact: true }).click();
  const queueEstimate = startsPerSecond(panel(page, 'Queue investigation'));
  await expect(queueEstimate).toHaveText('2');

  await view(page, 'Rate calculator').click();
  await expect(requests).toHaveValue('120');
  await page.getByRole('combobox', { name: 'Time unit', exact: true }).selectOption('Seconds');
  await requests.fill('1000001');
  await expect(page.getByText('The fastest supported rate is one start per microsecond.')).toBeVisible();
  await requests.fill('3');
  await page.getByLabel('Window length', { exact: true }).fill('10');
  await expect(calculatedRate).toContainText('Rounded up to keep the configured rate at or below your target.');

  await view(page, 'User rates').click();
  const userEstimate = startsPerSecond(panel(page, 'User start rate'));
  await expect(userEstimate).toBeVisible();
  await page.getByRole('button', { name: 'Set user rate', exact: true }).click();
  await dialog.getByRole('button', { name: 'Use calculated interval', exact: true }).click();
  await expect(interval).toHaveValue('3333334');
  await dialog.getByLabel('Audit reason').fill('Synthetic user rate plan');
  const userResponse = page.waitForResponse(response =>
    response.url().includes('/api/v1/user-rates/') && response.request().method() === 'PUT');
  await dialog.getByRole('button', { name: 'Confirm' }).click();
  const userUpdate = await userResponse;
  expect(userUpdate.ok()).toBe(true);
  expect(userUpdate.request().postDataJSON()).toEqual({ start_interval_us: '3333334', reason: 'Synthetic user rate plan' });
  await expect(userEstimate).toHaveText('0.3');
  await view(page, 'Queues & jobs').click();
  await expect(queueEstimate).toHaveText('0.3');
});

test('labels retained rate estimates while partition health is unavailable', async ({ page, servers }) => {
  await page.clock.setFixedTime(new Date('2026-12-15T12:00:00Z'));
  await page.goto(servers.origin);
  await view(page, 'Rate calculator').click();
  await page.getByLabel('Average time in flight (ms)').fill('2000');

  const current = panel(page, 'Current provider estimate');
  const lastObserved = panel(page, 'Last observed provider estimate');
  const assumptions = panel(page, 'Capacity assumptions');
  const currentLimit = assumptions.getByText('Using the watched partition’s in-flight limit.', { exact: true });
  const lastObservedLimit = assumptions.getByText('Using the watched partition’s last observed in-flight limit.', { exact: true });
  await expect(current).toHaveCount(0);
  await expect(lastObserved).toHaveCount(0);
  await watchSamplePartition(page);
  await page.getByRole('checkbox', { name: 'Auto-refresh' }).uncheck();
  await expect(startsPerSecond(current)).toBeVisible();
  await expect(currentLimit).toBeVisible();
  const originalRate = await startsPerSecond(current).innerText();
  const fetched = assumptions.getByText(/^Fetched /);
  const originalTime = (await fetched.innerText()).replace(/^Fetched /, '');

  let finishRefresh = () => {};
  const pendingRefresh = new Promise<void>(resolve => { finishRefresh = resolve; });
  const healthPath = `**${partition}/health`;
  await page.route(healthPath, async route => {
    await pendingRefresh;
    await route.fulfill({ status: 502, json: { error: 'management_api_unreachable' } });
  });
  await page.clock.setFixedTime(new Date('2026-12-15T12:01:00Z'));
  const refresh = page.getByRole('button', { name: 'Refresh now' });
  try {
    await refresh.click();
    await expect(assumptions.getByText('Refreshing…')).toBeVisible();
    await expect(current).toHaveCount(0);
    await expect(lastObserved).toContainText(`Last observed at ${originalTime}`);
    await expect(lastObservedLimit).toBeVisible();
  } finally {
    finishRefresh();
  }

  await expect(assumptions).toContainText(/Stale.*HTTP 502/);
  await expect(lastObserved).toContainText(`Last observed at ${originalTime}`);
  await expect(startsPerSecond(lastObserved)).toHaveText(originalRate);
  await assumptions.getByLabel('Maximum in flight', { exact: true }).fill('4');
  await expect(lastObservedLimit).toHaveCount(0);
  await assumptions.getByRole('button', { name: 'Use partition limit' }).click();
  await expect(lastObservedLimit).toBeVisible();

  await page.unroute(healthPath);
  await refresh.click();
  await expect(startsPerSecond(current)).toHaveText(originalRate);
  await expect(currentLimit).toBeVisible();
  await expect(lastObserved).toHaveCount(0);
  await expect(fetched).not.toHaveText(`Fetched ${originalTime}`);
});

test('explains calculator inputs and loads the worked example in read-only mode', async ({ page, servers }) => {
  await page.goto(servers.readOnlyOrigin);
  await view(page, 'Rate calculator').click();
  for (const [role, name, help] of [
    ['textbox', 'Requests', 'How many requests you want to start in the window.'],
    ['textbox', 'Window length', 'How much time the request target covers. Use 1 with Minutes for a one-minute window.'],
    ['combobox', 'Time unit', 'The unit for Window length, from milliseconds to weeks.'],
    ['textbox', 'Average time in flight (ms)', 'Average time from job claim until the scheduler records the outcome or releases the claim. Enter 2000 for two seconds.'],
    ['textbox', 'Maximum in flight', 'How many slots can be occupied at the same time.'],
    ['checkbox', 'Plan for one user queue', 'Uses one slot for a single user queue within a provider partition.'],
  ] as const) {
    await expect(page.getByRole(role, { name, exact: true })).toHaveAccessibleDescription(help);
  }

  const guide = panel(page, 'How the calculator works');
  await expect(guide.getByText('Worked example', { exact: true })).toBeVisible();
  const scenarios = guide.getByRole('region', { name: 'Common scenarios' });
  const fastScenario = scenarios.getByRole('row').filter({ hasText: '10 requests per second' });
  await expect(fastScenario.getByRole('cell', { name: '600', exact: true })).toBeVisible();
  await guide.getByRole('button', { name: 'Use example inputs' }).click();
  await expect(page.getByLabel('Requests', { exact: true })).toBeFocused();
  await expect(panel(page, 'Calculated rate')).toContainText('500,000');
  const estimate = panel(page, 'Estimated throughput');
  await expect(estimate.getByText('Slots needed at the calculated rate', { exact: true }).locator('..').locator('dd')).toHaveText('4');
  await expect(estimate.getByText('Starts per minute', { exact: true }).locator('..').locator('dd')).toHaveText('60');

  await page.getByRole('combobox', { name: 'Language', exact: true }).selectOption('pt-BR');
  await expect(page.getByRole('heading', { name: 'Como a calculadora funciona' })).toBeVisible();
  await expect(page.getByRole('textbox', { name: 'Duração do período', exact: true })).toBeVisible();
  await expect(page.getByRole('button', { name: 'Usar valores do exemplo' })).toBeVisible();
});

test('keeps fixture permissions separate and suppresses commands in read-only mode', async ({ page, request, servers }) => {
  await page.goto(servers.readOnlyOrigin);
  await expect(page.getByText('Read-only session')).toBeVisible();
  await expect(page.getByText('Restart the launcher to change the management URL or bearer token.')).toBeVisible();
  await watchSamplePartition(page);
  await view(page, 'Partition overview').click();
  await expect(panel(page, 'Partition health')).toContainText(/coordinator/i);
  await expect(startsPerSecond(panel(page, 'Partition health'))).toBeVisible();
  await expect(page.getByRole('button', { name: 'Edit provider alias' })).toHaveCount(0);

  const session = await page.locator('meta[name="console-session"]').getAttribute('content');
  expect(session).toBeTruthy();
  const blocked = await request.put(servers.readOnlyOrigin + partition + '/display-alias', {
    headers: { 'X-Console-Session': session ?? '', Origin: servers.readOnlyOrigin },
    data: { display_alias: 'Read-only refusal fixture', reason: 'Synthetic validation' },
  });
  expect(blocked.status()).toBe(403);
  expect(await blocked.json()).toEqual({ error: 'console_write_disabled' });

  const rate = '/v1/user-rates/namespaces/sample/tenants/tenant/providers/provider/users/user';
  const check = '/v1/capacity/reconciliation';
  async function readStatus(client: APIRequestContext, path: string, credential: string) {
    return (await client.get(servers.upstream + path, { headers: { Authorization: `Bearer ${credential}` } })).status();
  }
  expect(await readStatus(request, check, 'synthetic-capacity-reader')).toBe(200);
  expect(await readStatus(request, check, 'synthetic-capacity-operator')).toBe(403);
  expect(await readStatus(request, rate, 'synthetic-user-rate-reader')).toBe(200);
  expect(await readStatus(request, rate, 'synthetic-user-rate-operator')).toBe(403);
});

test('rechecks an uncertain command outcome without repeating the write', async ({ page, servers }) => {
  await page.goto(servers.origin);
  await watchSamplePartition(page);
  await view(page, 'Partition overview').click();

  let writes = 0;
  await page.route(`**${partition}/pause`, async route => {
    writes += 1;
    expect((await route.fetch()).ok()).toBe(true);
    await route.fulfill({ status: 502, json: { error: 'management_api_unreachable' } });
  });
  const receipt = await submitCommand(page, 'Pause partition', 'Synthetic lost response');
  await expect(receipt).toContainText('The command outcome is unknown');
  await expect(receipt).toContainText('paused');
  const readback = page.waitForResponse(response => response.url().endsWith(partition + '/health'));
  await receipt.getByRole('button', { name: 'Check target again' }).click();
  expect((await readback).ok()).toBe(true);
  await expect(receipt.getByText(/Target state read at/)).toBeVisible();
  expect(writes).toBe(1);
});

test('renders the simulator and retains language and theme preferences on reload', async ({ page, servers }) => {
  await page.goto(servers.origin);
  await view(page, 'Documentation').click();
  await page.getByRole('link', { name: 'Simulator', exact: true }).click();
  await page.getByRole('button', { name: 'Step simulation' }).click();
  await expect(page.getByText('Step 1', { exact: true })).toBeVisible();
  await expect(page.getByRole('status').getByText(/Queue A adds 1 credit and claims cost 1/)).toBeVisible();

  await page.getByRole('combobox', { name: 'Theme', exact: true }).selectOption('dark');
  await page.getByRole('combobox', { name: 'Language', exact: true }).selectOption('pt-BR');
  await expect(page.getByRole('heading', { name: 'Documentação', exact: true })).toBeVisible();
  await page.reload();
  await expect(page.locator('html')).toHaveAttribute('lang', 'pt-BR');
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark');
  await expect(page.getByRole('button', { name: 'Avançar uma etapa' })).toBeVisible();
});

test('reports future deliveries separately in both health views', async ({ page, servers }) => {
  const reader = startLauncher(servers.upstream, true, 'synthetic-global-reader');
  try {
    await page.goto(await reader.url());
    const health = panel(page, 'Outbox health');
    const future = health.getByText('not yet eligible', { exact: true }).locator('..').locator('dd');
    await expect(future).toHaveText('0');
    await view(page, 'Outbox').click();
    await expect(panel(page, 'Unpublished deliveries')).toBeVisible();
    await expect(future).toHaveText('0');
  } finally {
    await reader.stop();
  }
});
