const byId = id => document.getElementById(id);
const session = document.querySelector('meta[name="console-session"]').content;
const scopeForm = byId('scope');
const dialog = byId('hold-dialog');
const holdForm = byId('hold-form');
const manage = byId('manage');
let connection;
let watch;
let command;

const segment = value => encodeURIComponent(value).replace(/[!'()*]/g,
  char => '%' + char.charCodeAt(0).toString(16).toUpperCase());
const words = value => String(value).replaceAll('_', ' ');
const time = value => value ? new Date(value).toLocaleString() : '—';
const blockers = values => values.length ? values.map(words).join(', ') : 'None observed';

async function request(path, options = {}) {
  const response = await fetch(path, {
    ...options,
    headers: { 'X-Console-Session': session, ...options.headers },
    cache: 'no-store',
  });
  if (!response.ok) {
    const descriptions = {
      400: 'Invalid request or audit reason',
      401: 'Credentials rejected',
      403: 'Permission denied',
      404: 'Route or target unavailable',
      409: 'Command refused by scheduler',
      502: 'Management API unreachable or returned an unexpected response',
      503: 'Management API temporarily unavailable',
    };
    throw new Error(`${descriptions[response.status] ?? 'Request failed'} (HTTP ${response.status})`);
  }
  return response.json();
}

function fields(id, rows) {
  const list = document.createElement('dl');
  for (const [label, value] of rows) {
    const row = document.createElement('div');
    const title = document.createElement('dt');
    const detail = document.createElement('dd');
    title.textContent = label;
    detail.textContent = value ?? '—';
    row.append(title, detail);
    list.append(row);
  }
  byId(id).replaceChildren(list);
}

function message(id, content, warning = false) {
  const element = byId(id);
  element.textContent = content;
  element.classList.toggle('warning', warning);
}

function reset(id, status = 'Loading…') {
  byId(id).replaceChildren();
  message(`${id}-status`, status);
}

async function observe(id, path, current, render, onFailure) {
  try {
    const data = await request(path);
    if (!current()) return;
    render(data);
    const received = new Date().toLocaleTimeString();
    message(`${id}-status`, data.observed_at
      ? `Observed ${time(data.observed_at)} · Fetched ${received}`
      : `Fetched ${received}`);
  } catch (error) {
    if (!current()) return;
    const stale = byId(id).hasChildNodes() ? 'Stale · ' : '';
    message(`${id}-status`, `${stale}${error.message}`, true);
    onFailure?.();
  }
}

function renderHealth(health) {
  const partition = health.partition;
  fields('health', [
    ['Mode', words(partition.mode)],
    ['Coordinator', words(health.coordinator_status)],
    ['Pending / limit', `${partition.pending_count} / ${partition.max_pending}`],
    ['In flight / limit', `${partition.in_flight} / ${partition.max_in_flight}`],
    ['Unstarted / limit', `${partition.unstarted} / ${partition.max_unstarted}`],
    ['Partition blockers', blockers(health.dispatch_blockers)],
  ]);
}

function renderEligibility(data) {
  fields('eligibility', [
    ['Sample', `${data.sampled_count} of ${data.sample_limit} budget · ${data.complete ? 'Complete' : 'Partial'}`],
    ['Eligible in sample', data.eligible_count],
    ['Oldest sampled eligible readiness', time(data.oldest_eligible_ready_at)],
    ['Sampled blockers (counts may overlap)', data.blockers.length
      ? data.blockers.map(item => `${words(item.blocker)} (${item.count})`).join(', ')
      : 'None observed'],
  ]);
}

function renderQueues(state, page) {
  byId('queues').replaceChildren();
  if (!page.queues.length) {
    const empty = byId('queues').insertRow().insertCell();
    empty.colSpan = 4;
    empty.textContent = 'No active queues on this page.';
  }
  for (const queue of page.queues) {
    const row = byId('queues').insertRow();
    const button = document.createElement('button');
    button.className = 'queue-link';
    button.textContent = queue.effective_user;
    button.addEventListener('click', () => selectQueue(state, queue.effective_user));
    row.insertCell().append(button);
    row.insertCell().textContent = queue.held ? 'Held' : 'Open';
    row.insertCell().textContent = queue.pending_count;
    row.insertCell().textContent = queue.head ? words(queue.head.state) : '—';
  }
  highlightQueue(state);
  state.next = page.next_after_ring_position;
  byId('next').disabled = !state.next;
}

function highlightQueue(state) {
  for (const button of byId('queues').querySelectorAll('button')) {
    const selected = button.textContent === state.selected?.user;
    button.setAttribute('aria-pressed', selected);
    button.closest('tr').classList.toggle('selected', selected);
  }
}

function loadPage(state, clear = false) {
  if (clear) reset('queues');
  const page = state.cursors.length;
  byId('page').textContent = `Page ${page}`;
  byId('previous').disabled = page === 1;
  const cursor = state.cursors.at(-1);
  const query = cursor === null ? '' : `&after_ring_position=${encodeURIComponent(cursor)}`;
  const pending = Symbol();
  state.pageRequest = pending;
  return observe('queues', `${state.path}/queues?limit=50${query}`,
    () => watch === state && state.pageRequest === pending,
    data => renderQueues(state, data),
    () => { byId('next').disabled = true; });
}

function renderJob(job) {
  fields('job', [
    ['Job ID', job.id],
    ['State', words(job.state)],
    ['Current queue head', job.is_queue_head ? 'Yes' : 'No'],
    ['Ready at', time(job.ready_at)],
    ['Deadline', time(job.expires_at)],
    ['Attempt count', job.attempt_count],
    ['Lease expires', time(job.lease?.expires_at)],
  ]);
}

function loadQueue(state) {
  const selected = state.selected;
  if (!selected) return;
  const pending = Symbol();
  selected.request = pending;
  const current = () => watch === state && state.selected === selected && selected.request === pending;
  let jobRequest;
  return observe('queue', `${selected.path}/dispatch`, current, data => {
    const queue = data.queue;
    selected.held = queue.held;
    fields('queue', [
      ['User', queue.effective_user],
      ['Hold state', queue.held ? 'Held' : 'Open'],
      ['Pending', queue.pending_count],
      ['Weight', queue.weight],
      ['Deficit', queue.deficit],
      ['Dispatch blockers', blockers(data.blockers)],
      ['Head job ID', queue.head?.id],
      ['Next provider slot', time(data.provider_next_slot_at)],
      ['Next user slot', time(data.user_next_allowed_at)],
    ]);
    manage.textContent = queue.held ? 'Release queue' : 'Hold queue';
    manage.hidden = connection.read_only;
    manage.disabled = Boolean(command);
    const job = queue.head?.id;
    if (job !== selected.job) reset('job');
    selected.job = job;
    byId('job-panel').hidden = !job;
    if (job) {
      jobRequest = observe('job', `${selected.path}/jobs/${segment(job)}`, current, renderJob);
    }
  }, () => {
    manage.disabled = true;
    if (!byId('job-panel').hidden) message('job-status', 'Stale · Queue refresh failed', true);
  }).then(() => jobRequest);
}

function selectQueue(state, user) {
  if (command) return;
  state.selected = { user, path: `${state.path}/queues/${segment(user)}` };
  manage.hidden = true;
  byId('command-status').hidden = true;
  byId('job-panel').hidden = true;
  reset('queue');
  reset('job');
  highlightQueue(state);
  loadQueue(state);
}

async function refresh(state) {
  if (state.refreshing) return;
  state.refreshing = true;
  const current = () => watch === state;
  try {
    await Promise.all([
      observe('health', `${state.path}/health`, current, renderHealth),
      observe('eligibility', `${state.path}/eligibility?limit=100`, current, renderEligibility),
      loadPage(state),
      loadQueue(state),
    ]);
  } finally {
    state.refreshing = false;
  }
}

scopeForm.addEventListener('submit', event => {
  event.preventDefault();
  if (command) return;
  const ids = [...new FormData(scopeForm).values()];
  for (const input of scopeForm.querySelectorAll('input')) {
    const invalid = input.value === '.' || input.value === '..'
      || new TextEncoder().encode(input.value).length > 255;
    input.setCustomValidity(invalid ? 'Use an identifier of at most 255 UTF-8 bytes.' : '');
    if (!input.reportValidity()) return;
  }
  watch = { path: `/api/v1/partitions/${ids.map(segment).join('/')}`, ids, cursors: [null] };
  byId('dashboard').hidden = false;
  byId('target').textContent = ids.join(' / ');
  for (const id of ['health', 'eligibility', 'queues', 'job']) reset(id);
  reset('queue', 'Select an active queue to inspect it.');
  for (const id of ['manage', 'command-status', 'job-panel']) byId(id).hidden = true;
  byId('next').disabled = true;
  refresh(watch);
});
scopeForm.addEventListener('input', event => event.target.setCustomValidity(''));

byId('previous').addEventListener('click', () => {
  watch.cursors.pop();
  byId('next').disabled = true;
  loadPage(watch, true);
});
byId('next').addEventListener('click', () => {
  watch.cursors.push(watch.next);
  byId('next').disabled = true;
  loadPage(watch, true);
});
byId('refresh').addEventListener('click', () => { if (!command) refresh(watch); });
setInterval(() => {
  if (watch && !command && !dialog.open && !document.hidden && byId('auto').checked) refresh(watch);
}, 15000);

manage.addEventListener('click', () => {
  const selected = watch.selected;
  command = { selected, state: watch, held: !selected.held };
  holdForm.reset();
  const action = command.held ? 'Hold queue' : 'Release queue';
  byId('hold-title').textContent = action;
  byId('hold-target').textContent = `${connection.url} · ${[...watch.ids, selected.user].join(' / ')}`;
  byId('confirm').textContent = action;
  dialog.showModal();
});
byId('cancel').addEventListener('click', () => dialog.close());
dialog.addEventListener('close', () => {
  if (!command?.submitted) command = undefined;
});
holdForm.addEventListener('submit', async event => {
  event.preventDefault();
  const active = command;
  if (!active || active.submitted) return;
  const reason = holdForm.elements.reason.value.trim();
  if (!reason) return;
  active.submitted = true;
  dialog.close();
  manage.disabled = true;
  byId('watch').disabled = true;
  byId('command-status').hidden = false;
  message('command-status', 'Sending queue command…');
  try {
    const result = await request(`${active.selected.path}/hold`, {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ held: active.held, reason }),
    });
    message('command-status', result.outcome === 'changed'
      ? (active.held ? 'Queue held.' : 'Queue released.')
      : 'Queue was already in the requested state.');
  } catch (error) {
    message('command-status', `${error.message}. Check the refreshed queue state.`, true);
  } finally {
    // Refresh even after a transport failure because the setter may have committed.
    command = undefined;
    byId('watch').disabled = false;
    await Promise.all([loadQueue(active.state), loadPage(active.state)]);
  }
});

try {
  connection = await request('/connection');
  byId('connection').textContent = `${connection.url} · ${connection.read_only ? 'Read only' : 'Local session'}`;
  byId('watch').disabled = false;
} catch (error) {
  message('connection', error.message, true);
}
