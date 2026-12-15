import { consoleCredential, expect, startLauncher, test } from './console-fixture';

test('configures the launcher from the browser and opens the console', async ({ page, servers }) => {
  const launcher = startLauncher();
  try {
    const origin = await launcher.url();
    const requested: string[] = [];
    page.on('request', request => requested.push(request.url()));
    await page.goto(origin);
    const url = page.getByLabel('Management API URL');
    const token = page.getByLabel('Bearer token');
    const connect = page.getByRole('button', { name: 'Connect', exact: true });
    await expect(page.getByRole('heading', { name: 'Connect to a scheduler' })).toBeVisible();
    await expect(token).toHaveAttribute('type', 'password');
    await expect(token).toHaveValue('');
    const secondTab = await page.context().newPage();
    await secondTab.goto(origin);
    await expect(secondTab.getByRole('heading', { name: 'Connect to a scheduler' })).toBeVisible();

    await url.fill('http://scheduler.example.com');
    await token.fill(consoleCredential);
    await connect.click();
    await expect(page.getByRole('alert')).toHaveText(/Enter an HTTPS management URL/);

    await url.fill(servers.upstream);
    await token.fill('invalid token with spaces');
    await connect.click();
    await expect(page.getByRole('alert')).toHaveText('Enter a valid bearer token.');
    expect(requested.some(target => target.startsWith(origin + '/api/'))).toBe(false);

    await token.fill(consoleCredential);
    const setup = page.waitForResponse(response =>
      response.url() === origin + '/connection' && response.request().method() === 'POST' && response.ok());
    await connect.click();
    const response = await setup;
    expect(await response.json()).toEqual({ url: servers.upstream, read_only: false });
    await expect(page.getByRole('heading', { name: 'Dashboard', exact: true })).toBeVisible();
    await expect(page.getByText('Restart the launcher to change the management URL or bearer token.')).toBeVisible();
    await expect(token).toHaveCount(0);

    // A late submit must not silently open a different, writable session.
    await secondTab.getByLabel('Management API URL').fill('http://127.0.0.1:1');
    await secondTab.getByLabel('Bearer token').fill('synthetic-second-tab-token');
    await secondTab.getByLabel('Read-only session').check();
    await secondTab.getByRole('button', { name: 'Connect', exact: true }).click();
    await expect(secondTab.getByRole('alert')).toContainText('Your settings were not applied');
    await expect(secondTab.getByText(servers.upstream, { exact: true })).toBeVisible();
    await expect(secondTab.getByText('Writable session')).toBeVisible();
    await expect(secondTab.getByRole('heading', { name: 'Dashboard', exact: true })).toHaveCount(0);
    await secondTab.getByRole('button', { name: 'Open existing session' }).click();
    await expect(secondTab.getByRole('heading', { name: 'Dashboard', exact: true })).toBeVisible();
    await expect(secondTab.getByText(servers.upstream, { exact: true })).toBeVisible();
    await secondTab.close();

    await page.getByLabel('Namespace', { exact: true }).fill('sample');
    await page.getByLabel('Tenant', { exact: true }).fill('tenant');
    await page.getByLabel('Provider', { exact: true }).fill('provider');
    await page.getByRole('button', { name: 'Watch partition' }).click();
    await expect(page.getByText('Watching sample / tenant / Sample provider (provider)')).toBeVisible();

    const reloadedConnection = page.waitForResponse(origin + '/connection');
    await page.reload();
    expect(await (await reloadedConnection).json()).toEqual({ url: servers.upstream, read_only: false });
    await expect(page.getByRole('heading', { name: 'Dashboard', exact: true })).toBeVisible();
    expect(requested.some(target => target.includes(consoleCredential))).toBe(false);
    const browserStorage = await page.evaluate(() => JSON.stringify({
      local: { ...localStorage }, session: { ...sessionStorage },
    }));
    expect(browserStorage).not.toContain(consoleCredential);
  } finally {
    await launcher.stop();
  }
});

test('can opt into read-only setup and respects a launcher that forces it', async ({ page, servers }) => {
  const normal = startLauncher();
  const forced = startLauncher(undefined, true);
  try {
    const [origin, forcedOrigin] = await Promise.all([normal.url(), forced.url()]);
    for (const target of [origin, forcedOrigin]) {
      await page.goto(target);
      const readOnly = page.getByRole('checkbox', { name: 'Read-only session' });
      if (target === forcedOrigin) {
        await expect(readOnly).toBeChecked();
        await expect(readOnly).toBeDisabled();
      } else {
        await expect(readOnly).not.toBeChecked();
        await readOnly.check();
      }
      await page.getByLabel('Management API URL').fill(servers.upstream);
      await page.getByLabel('Bearer token').fill(consoleCredential);
      await page.getByRole('button', { name: 'Connect', exact: true }).click();
      await expect(page.getByText('Read-only session', { exact: true })).toBeVisible();
      await expect(page.getByRole('heading', { name: 'Dashboard', exact: true })).toBeVisible();
      await expect(page.getByText('Restart the launcher to change the management URL or bearer token.')).toBeVisible();
    }
  } finally {
    await Promise.all([normal.stop(), forced.stop()]);
  }
});
