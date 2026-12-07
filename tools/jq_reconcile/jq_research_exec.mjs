#!/usr/bin/env node
import { existsSync } from 'node:fs';
import { readFile, writeFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { isAbsolute, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const usage = `Usage: jq_research_exec.mjs <script.py> [local_out_file]
  --upload <local_in_file>
  --storage-state <path>
  --chrome <path>
  --timeout <sec>       Default: 900
  --help`;

const chromePaths = [
  '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
  '/usr/bin/google-chrome',
  '/usr/bin/google-chrome-stable',
  '/usr/bin/chromium',
  '/usr/bin/chromium-browser',
];

class CliError extends Error {
  constructor(message, exitCode) {
    super(message);
    this.exitCode = exitCode;
  }
}

function parseArgs(args) {
  const options = {};
  const positionals = [];
  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    if (!arg.startsWith('--')) {
      positionals.push(arg);
    } else {
      if (!['--upload', '--storage-state', '--chrome', '--timeout'].includes(arg)) {
        throw new Error('Unknown option ' + arg);
      }
      if (!args[i + 1] || args[i + 1].startsWith('--') || arg in options) {
        throw new Error('Expected one value for ' + arg);
      }
      options[arg] = args[++i];
    }
  }
  if (positionals.length < 1 || positionals.length > 2) throw new Error(usage);
  const timeout = Number(options['--timeout'] ?? 900);
  if (!Number.isFinite(timeout) || timeout <= 0 || timeout * 1000 > 2147483647) {
    throw new Error('--timeout must be positive and fit in a WebSocket timer');
  }
  return {
    scriptPath: positionals[0],
    localOutPath: positionals[1],
    uploadPath: options['--upload'],
    storageState: options['--storage-state'] || process.env.JQ_STORAGE_STATE ||
      join(homedir(), '.antigravity-chrome-profile/storage-state.json'),
    executablePath: options['--chrome'] || process.env.CHROME_PATH || chromePaths.find(existsSync),
    timeoutMs: timeout * 1000,
  };
}

async function loadPlaywright() {
  const modules = [
    'playwright',
    process.env.PLAYWRIGHT_MODULE,
    join(homedir(), '.local/node/lib/node_modules/@playwright/mcp/node_modules/playwright/index.mjs'),
  ].filter(Boolean);
  const errors = [];
  for (const name of modules) {
    try {
      const ref = isAbsolute(name) || name.startsWith('.') ? pathToFileURL(resolve(name)).href : name;
      const module = await import(ref);
      const playwright = module.chromium ? module : module.default;
      if (playwright?.chromium) return playwright;
      errors.push(name + ' has no chromium export');
    } catch (error) {
      errors.push(name + ': ' + (error.code || error.message));
    }
  }
  throw new Error('Unable to load Playwright. ' + errors.join(', '));
}

async function run({ scriptPath, localOutPath, uploadPath, storageState, executablePath, timeoutMs }) {
  if (!existsSync(storageState)) throw new CliError('LOGIN_REQUIRED: storage state file missing at ' + storageState, 2);
  const playwright = await loadPlaywright();
  const workDir = `_qsuite_tmp_${process.pid}_${Date.now()}`;
  const scriptContent = await readFile(scriptPath, 'utf8');
  const uploadB64 = uploadPath ? (await readFile(uploadPath)).toString('base64') : null;

  const browser = await playwright.chromium.launch({
    ...(executablePath ? { executablePath } : {}), headless: true,
  });

  let rest = null;
  let kernelId = null;
  let createdDir = false;
  let executionError;

  try {
    const ctx = await browser.newContext({
      storageState,
    });
    const page = await ctx.newPage();
    page.on('dialog', async d => {
      if (/资源|优化/.test(d.message())) await d.accept();
      else await d.dismiss();
    });
    await page.goto('https://www.joinquant.com/research', { waitUntil: 'domcontentloaded', timeout: 60000 });

    let frame = null, base = null;
    const deadline = Date.now() + 90000;
    while (Date.now() < deadline) {

      const frames = page.frames();
      if (frames.some(f => /captcha|geetest/i.test(f.url().split('/')[2] || ''))) {
        throw new CliError('CAPTCHA_REQUIRED', 3);
      }
      if (frames.some(f => /\/user\/login(?:[/?#]|$)/.test(f.url()))) {
        throw new CliError('LOGIN_REQUIRED', 2);
      }
      for (const f of frames) {
        const u = f.url() || '';
        if (!u || new URL(u).origin !== 'https://www.joinquant.com') continue;
        const hasCap = await f.locator('iframe[src*="captcha" i]:visible, .geetest_panel:visible').first().isVisible().catch(() => false);
        if (hasCap) throw new CliError('CAPTCHA_REQUIRED', 3);
        const btn = f.getByRole('button', { name: '确定', exact: true }).first();
        if (await f.getByText(/资源优化|优化资源/).first().isVisible().catch(() => false) &&
            await btn.isVisible().catch(() => false)) {
          await btn.click({ timeout: 2000 }).catch(() => {});
        }
        const m = new URL(u).pathname.match(/^\/user\/([^/]+)(?:\/|$)/);
        if (m && !['login', 'logout', 'register'].includes(m[1])) {
          frame = f;
          base = `https://www.joinquant.com/user/${m[1]}/`;
          break;
        }
      }
      if (frame) break;
      await new Promise(r => setTimeout(r, 400));
    }
    if (!frame) throw new Error('Timed out waiting for JoinQuant Research frame');

    page.on('console', m => {
      if (m.text().startsWith('jq-exec ')) process.stderr.write(m.text().slice(8) + '\n');
    });

    rest = async (path, { method = 'GET', body, allowMissing = false } = {}) => {
      const url = new URL(path, base).href;
      const res = await frame.evaluate(async ({ url, method, body }) => {
        const headers = {};
        const xsrf = document.cookie.split(/;\s*/).find(c => c.startsWith('_xsrf='));
        if (xsrf) headers['X-XSRFToken'] = decodeURIComponent(xsrf.slice(6));
        if (body !== undefined) headers['Content-Type'] = 'application/json';
        const r = await fetch(url, {
          method, headers, credentials: 'same-origin', signal: AbortSignal.timeout(30000),
          body: body === undefined ? undefined : JSON.stringify(body),
        });
        return { status: r.status, ok: r.ok, login: new URL(r.url).pathname.startsWith('/user/login'), text: await r.text() };
      }, { url, method, body });
      if (allowMissing && res.status === 404) return null;
      if (res.status === 401 || res.login) throw new CliError('LOGIN_REQUIRED', 2);
      if (!res.ok) throw new Error(`${method} ${path} returned HTTP ${res.status}`);
      return res.text ? JSON.parse(res.text) : null;
    };

    await rest(`api/contents/${workDir}`, { method: 'PUT', body: { type: 'directory' } });
    createdDir = true;
    if (uploadB64 !== null) {
      await rest(`api/contents/${workDir}/input.dat`, {
        method: 'PUT',
        body: { type: 'file', format: 'base64', content: uploadB64 },
      });
    }
    await rest(`api/contents/${workDir}/job.py`, {
      method: 'PUT',
      body: { type: 'file', format: 'text', content: scriptContent },
    });

    const kernel = await rest('api/kernels', { method: 'POST', body: { name: 'python3' } });
    kernelId = kernel.id;

    const wsUrl = base.replace(/^https:/, 'wss:') + `api/kernels/${encodeURIComponent(kernelId)}/channels`;
    const bootCode = `WORK_DIR = ${JSON.stringify(workDir)}\nexec(open(${JSON.stringify(workDir + '/job.py')}, encoding='utf-8').read(), globals())\n`;
    await frame.evaluate(({ wsUrl, code, timeoutMs }) => new Promise((resolve, reject) => {
      const session = crypto.randomUUID();
      const msgId = crypto.randomUUID();
      const ws = new WebSocket(`${wsUrl}?session_id=${session}`);
      const timer = setTimeout(() => { ws.close(); reject(new Error('Execution timed out')); }, timeoutMs);
      let errText = '';
      ws.onopen = () => ws.send(JSON.stringify({
        header: { msg_id: msgId, username: 'qsuite', session, date: new Date().toISOString(), msg_type: 'execute_request', version: '5.3' },
        parent_header: {}, metadata: {}, channel: 'shell', buffers: [],
        content: { code, silent: false, store_history: false, user_expressions: {}, allow_stdin: false, stop_on_error: true },
      }));
      ws.onmessage = ev => {
        let msg;
        try {
          msg = JSON.parse(ev.data);
        } catch {
          return;
        }
        if (msg.parent_header?.msg_id !== msgId) return;
        const t = msg.header?.msg_type;
        if (t === 'stream') console.log('jq-exec ' + msg.content.text.trimEnd());
        if (t === 'error') {
          errText = (msg.content.traceback || []).join('\n') || msg.content.evalue;
          console.log('jq-exec ' + errText);
        }
        if (t === 'execute_reply') {
          clearTimeout(timer);
          ws.close();
          if (msg.content.status === 'ok') resolve();
          else reject(new Error(msg.content.evalue || errText || 'Kernel error'));
        }
      };
      ws.onerror = () => {
        clearTimeout(timer);
        ws.close();
        reject(new Error('WebSocket error'));
      };
      ws.onclose = () => {
        clearTimeout(timer);
        reject(new Error('WebSocket closed before execution completed'));
      };
    }), { wsUrl, code: bootCode, timeoutMs });

    if (localOutPath) {
      const outObj = await rest(`api/contents/${workDir}/output.dat?type=file&format=base64`);
      if (outObj?.format !== 'base64' || typeof outObj.content !== 'string') {
        throw new Error('Unexpected format for output.dat');
      }
      await writeFile(localOutPath, Buffer.from(outObj.content, 'base64'));
    }
  } catch (error) {
    executionError = error;
    throw error;
  } finally {
    const remove = async (item) => rest(item, { method: 'DELETE', allowMissing: true });
    const cleanupErrors = [];
    try {
      if (kernelId) {
        await remove(`api/kernels/${encodeURIComponent(kernelId)}`).catch(error => cleanupErrors.push(error));
      }
      if (createdDir) {
        for (const file of ['output.dat', 'input.dat', 'job.py']) {
          await remove(`api/contents/${workDir}/${file}`).catch(() => {});
        }
        await remove(`api/contents/${workDir}`).catch(error => cleanupErrors.push(error));
      }
    } finally {
      await browser.close().catch(error => cleanupErrors.push(error));
    }
    if (cleanupErrors.length) {
      const message = 'Cleanup failed: ' + cleanupErrors.map(error => error.message).join(', ');
      if (executionError) console.error(message);
      else throw new Error(message);
    }
  }
}

try {
  const args = process.argv.slice(2);
  if (args.includes('--help')) console.log(usage);
  else await run(parseArgs(args));
} catch (error) {
  console.error(error.message);
  process.exitCode = error.exitCode ?? 1;
}
