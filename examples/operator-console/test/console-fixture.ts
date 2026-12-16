import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { test as base } from '@playwright/test';

const exampleDir = fileURLToPath(new URL('../', import.meta.url));
const repository = fileURLToPath(new URL('../../../', import.meta.url));
export const consoleCredential = 'synthetic-console-operator';

function start(command: string, args: string[], cwd: string, env: NodeJS.ProcessEnv) {
  const child = spawn(command, args, { cwd, env, stdio: ['pipe', 'pipe', 'pipe'] });
  let errors = '';
  child.stderr.setEncoding('utf8').on('data', (chunk: string) => { errors = (errors + chunk).slice(-4_000); });
  child.on('error', error => { errors += error.message; });
  const closed = new Promise<void>(resolve => child.once('close', () => resolve()));

  return {
    async url() {
      const lines = createInterface({ input: child.stdout });
      const timer = setTimeout(() => lines.close(), 150_000);
      try {
        for await (const line of lines) {
          const url = line.match(/^(?:Open )?(http:\/\/127\.0\.0\.1:\d+)(?: in your browser)?$/)?.[1];
          if (url) return url;
        }
        throw new Error(`${command} did not report a loopback URL\n${errors.trim()}`);
      } finally {
        clearTimeout(timer);
        lines.close();
      }
    },
    async stop(graceful = false) {
      if (child.exitCode !== null || child.signalCode !== null) {
        await closed;
        return;
      }
      if (graceful) {
        // smoke_server drops its PostgreSQL container after an Enter on stdin.
        child.stdin.on('error', () => child.kill('SIGTERM'));
        child.stdin.end('\n');
      } else {
        child.kill('SIGTERM');
      }
      const timer = setTimeout(() => child.kill('SIGKILL'), 10_000);
      try {
        await closed;
      } finally {
        clearTimeout(timer);
      }
    },
  };
}

type Servers = { origin: string; readOnlyOrigin: string; upstream: string };

export function startLauncher(upstream?: string, readOnly = false, credential = consoleCredential) {
  const args = ['launcher/cli.mjs', '--no-browser'];
  if (upstream) args.push('--url', upstream);
  if (readOnly) args.push('--read-only');
  return start(process.execPath, args, exampleDir, { ...process.env, WDRR_MANAGEMENT_TOKEN: credential });
}

export const test = base.extend<object, { servers: Servers }>({
  servers: [async ({}, use) => {
    const env = { ...process.env };
    delete env.DATABASE_URL;
    delete env.WDRR_TEST_DATABASE_URL;
    const fixture = start('cargo', [
      'run', '--quiet', '--locked', '-p', 'wdrr-scheduler-management', '--example', 'smoke_server',
    ], repository, env);
    try {
      const upstream = await fixture.url();
      const launcher = startLauncher(upstream);
      const readOnly = startLauncher(upstream, true);
      try {
        const [origin, readOnlyOrigin] = await Promise.all([launcher.url(), readOnly.url()]);
        await use({ origin, readOnlyOrigin, upstream });
      } finally {
        await Promise.all([launcher.stop(), readOnly.stop()]);
      }
    } finally {
      await fixture.stop(true);
    }
  }, { scope: 'worker', timeout: 180_000 }],
});

export { expect } from '@playwright/test';
