import { spawn } from 'node:child_process';
import { parseArgs } from 'node:util';
import { launch } from './server.mjs';

const usage = `Usage: node launcher/cli.mjs --url <management-base-url> [--read-only] [--no-browser]

  --url          Management API base URL
  --read-only    Disable management commands
  --no-browser   Print the local URL without opening it
  --help         Show this help`;

function managementUrl(value) {
  const message = 'Use an HTTPS management URL or an explicit loopback HTTP URL';
  if (!value || !/^https?:\/\/[^/?#]+/.test(value) || /[\s\\?#\x00-\x1f\x7f]/.test(value)
    || value.split('/')[2].includes('@')) throw new Error(message);
  let url;
  try {
    url = new URL(value);
  } catch {
    throw new Error(message);
  }
  // Compare the original authority as URL normalizes alternate IPv4 spellings.
  const loopback = /^(127\.0\.0\.1|\[::1\]|localhost)(?::[0-9]+)?$/i.test(value.split('/')[2]);
  if (!url.hostname || url.port === '0' || (url.protocol !== 'https:' && !loopback)) throw new Error(message);
  return url;
}

async function promptToken() {
  const { stdin, stderr } = process;
  if (!stdin.isTTY || !stderr.isTTY) throw new Error('Use an interactive terminal or set WDRR_MANAGEMENT_TOKEN');
  const raw = stdin.isRaw;
  stderr.write('Management bearer token: ');
  stdin.setRawMode(true);
  try {
    return await new Promise((resolve, reject) => {
      let token = '';
      function finish() {
        stdin.off('data', input);
        stdin.off('end', cancel);
      }
      function cancel() {
        finish();
        reject(new Error('Token entry cancelled'));
      }
      function input(chunk) {
        for (const character of chunk.toString('utf8')) {
          if (character === '\x03' || character === '\x04') return cancel();
          if (character === '\r' || character === '\n') {
            finish();
            return resolve(token);
          }
          if (character === '\x7f' || character === '\b') token = token.slice(0, -1);
          else token += character;
        }
      }
      stdin.once('end', cancel);
      stdin.on('data', input);
      stdin.resume();
    });
  } finally {
    stdin.setRawMode(raw);
    stdin.pause();
    stderr.write('\n');
  }
}

function openBrowser(origin) {
  const [command, ...args] = process.platform === 'darwin' ? ['open']
    : process.platform === 'win32' ? ['rundll32.exe', 'url.dll,FileProtocolHandler']
      : ['xdg-open'];
  const browser = spawn(command, [...args, origin], { detached: true, stdio: 'ignore' });
  browser.on('error', () => {});
  browser.unref();
}

async function main() {
  let values;
  try {
    ({ values } = parseArgs({
      options: {
        url: { type: 'string' },
        'read-only': { type: 'boolean' },
        'no-browser': { type: 'boolean' },
        help: { type: 'boolean', short: 'h' },
      },
    }));
  } catch {
    throw new Error(usage);
  }
  if (values.help) {
    process.stdout.write(`${usage}\n`);
    return;
  }

  const upstream = managementUrl(values.url);
  const supplied = process.env.WDRR_MANAGEMENT_TOKEN;
  delete process.env.WDRR_MANAGEMENT_TOKEN;
  const token = supplied || await promptToken();
  if (!token || /[^A-Za-z0-9._~+/=-]/.test(token)) throw new Error('Enter a valid bearer token');

  const origin = await launch(upstream, token, Boolean(values['read-only']));
  process.stdout.write(`Open ${origin} in your browser\n`);
  if (!values['no-browser']) openBrowser(origin);
}

main().catch(error => {
  process.stderr.write(`${error.message}\n`);
  process.exitCode = 1;
});
