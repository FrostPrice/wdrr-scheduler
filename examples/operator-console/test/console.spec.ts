import type { APIRequestContext, Page } from '@playwright/test';
import { expect, test } from './console-fixture';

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

test('keeps fixture permissions separate and suppresses commands in read-only mode', async ({ page, request, servers }) => {
  await page.goto(servers.readOnlyOrigin);
  await expect(page.getByText('Read-only session')).toBeVisible();
  await watchSamplePartition(page);
  await view(page, 'Partition overview').click();
  await expect(panel(page, 'Partition health')).toContainText(/coordinator/i);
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
