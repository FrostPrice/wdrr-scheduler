import { spawn } from 'node:child_process';
import { parseArgs } from 'node:util';
import { managementUrl, validToken } from './connection.mjs';
import { launch } from './server.mjs';

const usage = `Usage: npm start -- [--url <management-base-url>] [--read-only] [--no-browser]

  --url          Management API base URL for terminal setup
  --read-only    Disable management commands
  --no-browser   Print the local URL without opening it
  --help         Show this help`;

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

  const supplied = process.env.WDRR_MANAGEMENT_TOKEN;
  delete process.env.WDRR_MANAGEMENT_TOKEN;
  const readOnly = Boolean(values['read-only']);
  let connection;
  if (values.url !== undefined) {
    const upstream = managementUrl(values.url);
    const token = supplied || await promptToken();
    if (!validToken(token)) throw new Error('Enter a valid bearer token');
    connection = { upstream, token };
  }

  const origin = await launch(connection, readOnly);
  process.stdout.write(`Open ${origin} in your browser\n`);
  if (!values['no-browser']) openBrowser(origin);
}

main().catch(error => {
  process.stderr.write(`${error.message}\n`);
  process.exitCode = 1;
});
