import { useEffect, useId, useState } from 'react';
import { Panel } from '../../components/Observations';
import { Glossary, GlossaryText, glossaryAnchor } from './Glossary';
import { Simulator } from './Simulator';
import { useLocale } from '../../i18n';

function Flow({ caption, steps }: { caption: string; steps: [string, string][] }) {
  const { t } = useLocale();
  const [selected, setSelected] = useState(0);
  const id = useId();
  const [title, description] = steps[selected];
  return <figure className="guide-flow" aria-labelledby={`${id}-caption`}>
    <figcaption id={`${id}-caption`}>{t(caption)}</figcaption>
    <ol role="list">
      {steps.map(([label], index) => <li key={label}>
        <button type="button" aria-current={index === selected ? 'step' : undefined}
          aria-controls={`${id}-detail`} onClick={() => setSelected(index)}>
          {t(label)}
        </button>
      </li>)}
    </ol>
    <div className="guide-flow-detail" id={`${id}-detail`} aria-live="polite" aria-atomic="true">
      <strong>{t(title)}</strong>
      <p><GlossaryText>{t(description)}</GlossaryText></p>
    </div>
    <div className="guide-flow-controls">
      <button type="button" disabled={selected === 0} onClick={() => setSelected(selected - 1)}>{t('Previous')}</button>
      <span className="status">{t('Step {step} of {total}', { step: selected + 1, total: steps.length })}</span>
      <button type="button" disabled={selected === steps.length - 1} onClick={() => setSelected(selected + 1)}>{t('Next')}</button>
    </div>
  </figure>;
}

function CreditExample() {
  const { t } = useLocale();
  const [base, setBase] = useState(1);
  const [weight, setWeight] = useState(1);
  const [cost, setCost] = useState(3);
  const maxDeficit = 8;
  const quantum = base * weight;
  const visits = Math.ceil(cost / quantum);
  const steps = Array.from({ length: visits }, (_, index): [string, string] => {
    const before = index * quantum;
    const credit = Math.min(before + quantum, maxDeficit);
    const canClaim = credit >= cost;
    return [
      t('Visit {number}', { number: index + 1 }),
      t(canClaim
        ? '{before} + {quantum} gives {credit} credit. The claim costs {cost}, leaving {remaining}.'
        : '{before} + {quantum} gives {credit} credit. Cost {cost} is still too high, so the cursor advances.',
      { before, quantum, credit, cost, remaining: credit - cost }),
    ];
  });
  return <>
    <h3>{t('Try a WDRR credit example')}</h3>
    <p><GlossaryText>{t('Start with deficit 0 and a maximum deficit of 8. The queue stays eligible and has no other claim blockers. These controls change only the example.')}</GlossaryText></p>
    <div className="guide-example-settings">
      {[
        { label: 'Base quantum', value: base, setValue: setBase, max: 2 },
        { label: 'Queue weight', value: weight, setValue: setWeight, max: 4 },
        { label: 'Job cost', value: cost, setValue: setCost, max: 8 },
      ].map(({ label, value, setValue, max }) => <label key={label}>{t(label)}
        <select value={value} onChange={event => setValue(Number(event.target.value))}>
          {Array.from({ length: max }, (_, index) => <option key={index + 1}>{index + 1}</option>)}
        </select>
      </label>)}
    </div>
    <p className="status" role="status">{t('Quantum per visit: {quantum}. First affordable visit: {visits}.', { quantum, visits })}</p>
    <Flow key={`${base}/${weight}/${cost}`} caption="Credit across eligible visits" steps={steps} />
  </>;
}

function Basics() {
  const { t } = useLocale();
  return <>
    <Panel title={t('How WDRR schedules work')}>
      <p><GlossaryText>{t('Weighted Deficit Round Robin shares dispatch opportunities among user queues within a partition. A partition is one namespace, tenant, and provider. Each user queue runs in FIFO order, so only its first job can be chosen.')}</GlossaryText></p>
      <ol>
        <li><GlossaryText>{t('An eligible queue gets credit once per visit. Its quantum is base quantum × queue weight, capped by the maximum deficit when added to its existing credit.')}</GlossaryText></li>
        <li><GlossaryText>{t('A committed claim subtracts the job cost from the queue’s deficit. If the next head is eligible and affordable, the scheduler can keep its place on that queue. Otherwise it advances around the ring.')}</GlossaryText></li>
        <li><GlossaryText>{t('A held queue or a head waiting for its retry time is skipped. Provider and user rate limits, concurrency, leases, and deadlines still apply. An empty queue resets its credit.')}</GlossaryText></li>
      </ol>
      <p><GlossaryText>{t('Example: with base quantum 1, unit-cost jobs, and two continuously eligible queues of weights 1 and 2, a round funds one job for the first queue and two for the second. A cost-3 head in a weight-1 queue accumulates enough credit over three eligible visits starting from zero. Actual throughput depends on demand and the dispatch gates.')}</GlossaryText></p>
    </Panel>
    <Panel title={t('Following a job from admission to delivery')}>
      <Flow caption="Successful path" steps={[
        ['Admit', 'Store the job and assign its place in the user FIFO.'],
        ['Claim', 'A fenced coordinator reserves an eligible head and spends its credit.'],
        ['Start attempt', 'The worker rechecks its lease and obtains provider and user rate permission.'],
        ['Complete and publish', 'Commit the job outcome and outbox event together. A publisher sends the event separately.'],
      ]} />
      <p><GlossaryText>{t('A retryable failure leaves the job at the head with a future readiness time. Later jobs in that FIFO wait behind it. Other eligible queues can continue.')}</GlossaryText></p>
      <p><GlossaryText>{t('A leased job reserves capacity. The lease expiry is a recovery deadline, and the job deadline limits how long the work remains useful. Inspect both in the job view when work appears stuck.')}</GlossaryText></p>
    </Panel>
  </>;
}

function Simulations() {
  const { t } = useLocale();
  return <>
    <Panel title={t('How the cursor moves')}>
      <Flow caption="One visit to a user queue" steps={[
        ['Check the head', 'Skip this queue if the head is ineligible. Move to the next queue.'],
        ['Fund the visit', 'Add quantum once, capped by the maximum deficit.'],
        ['Compare cost', 'If credit falls short, carry it forward and advance the cursor.'],
        ['Spend on claim', 'Keep the cursor here only if the next head can use the remaining credit.'],
      ]} />
      <CreditExample />
    </Panel>
    <Simulator />
  </>;
}

function Configuration() {
  const { t } = useLocale();
  return <>
    <Panel title={t('Configuration examples')}>
      <h3>{t('Structural policy in the consuming Rust application')}</h3>
      <p><GlossaryText>{t('This synthetic policy permits weights up to 4 and costs up to 8. Maximum deficit 8 covers both the largest quantum (1 × 4) and the largest job cost (8). The application configures these bounds and provisions the partition before the console can inspect it.')}</GlossaryText></p>
      <pre>{`use wdrr_scheduler_core::WdrConfig;

let policy = WdrConfig::new(
    1, // base_quantum
    4, // max_weight
    8, // max_job_cost
    8, // max_deficit
)?;`}</pre>
      <h3>{t('Audited changes through the console')}</h3>
      <dl className="guide-settings">
        <div><dt><GlossaryText>{t('Set queue weight')}</GlossaryText></dt><dd><GlossaryText>{t('Set an existing queue to weight 2. With base quantum 1, its next funded visit grants 2 credits.')}</GlossaryText></dd></div>
        <div><dt><GlossaryText>{t('Set provider rate')}</GlossaryText></dt><dd><GlossaryText>{t('Enter 200000 µs for at least 200 ms between provider starts, roughly five starts per second when the provider is continuously busy and other gates allow it.')}</GlossaryText></dd></div>
        <div><dt><GlossaryText>{t('Set concurrency')}</GlossaryText></dt><dd><GlossaryText>{t('Set the in-flight ceiling to 3 to bound concurrent reservations. Existing reservations remain valid.')}</GlossaryText></dd></div>
        <div><dt><GlossaryText>{t('Set user rate')}</GlossaryText></dt><dd><GlossaryText>{t('Enter 1000000 µs for at least one second between starts for that exact existing user rate key. Provider, tenant, and namespace keys are distinct.')}</GlossaryText></dd></div>
      </dl>
    </Panel>
  </>;
}

function Operations() {
  const { t } = useLocale();
  return <>
    <Panel title={t('What happens when you send a command')}>
      <Flow caption="Console command and readback" steps={[
        ['Confirm the target', 'Review the exact scope, proposed change, and audit reason.'],
        ['Authorize and apply', 'The application checks the bearer credential for this operation and scope.'],
        ['Read the target again', 'The console checks the resulting resource with a separate read.'],
        ['Interpret the result', 'Compare the command receipt and the observed state before deciding whether to retry.'],
      ]} />
      <p><GlossaryText>{t('An operator may have permission to change a resource and still lack permission to read it. If the command response is lost, use Check target again to repeat the read without sending a second command.')}</GlossaryText></p>
    </Panel>
  </>;
}

function Troubleshooting() {
  const { t } = useLocale();
  return <>
    <Panel title={t('Why a panel returns HTTP 404')}>
      <dl className="guide-settings">
        <div><dt><GlossaryText>{t('API route unavailable')}</GlossaryText></dt><dd><GlossaryText>{t('The application chooses which management routers to expose. A basic partition router can serve health and queues while job inspection, eligibility, outbox, reconciliation, user rates, or metrics are absent. Check the application’s router configuration or profile.')}</GlossaryText></dd></div>
        <div><dt><GlossaryText>{t('Target absent from the requested scope')}</GlossaryText></dt><dd><GlossaryText>{t('Verify namespace, tenant, and provider first. Then check the effective user and job ID. A job under a different user or partition returns 404. For user rates, choose the exact provider, tenant, or namespace key. The setter requires an already-provisioned rate row.')}</GlossaryText></dd></div>
        <div><dt><GlossaryText>{t('Management base URL or launcher route')}</GlossaryText></dt><dd><GlossaryText>{t('Use the URL up to the management mount point. The console appends /v1/... or /metrics. If every panel fails, check that mount point first. A message saying “unsupported console route” comes from the local launcher’s route list.')}</GlossaryText></dd></div>
      </dl>
      <p><GlossaryText>{t('The API can send the same not_found response for a missing route and a missing target. A 401 indicates a missing or rejected credential. A 403 indicates that the operation or scope was denied. A successful empty collection is a normal 200 response.')}</GlossaryText></p>
    </Panel>
    <Panel title={t('Investigating stalled dispatch')}>
      <p><GlossaryText>{t('Choose a partition and inspect its capacity and eligibility. Open an affected queue to check its dispatch blockers, head job’s deadline and readiness, and the next provider or user start. A partial eligibility sample describes the queues it inspected.')}</GlossaryText></p>
      <dl className="guide-settings">
        <div><dt><GlossaryText>{t('Head waiting to retry')}</GlossaryText></dt><dd><GlossaryText>{t('Check the readiness time and job deadline. Wake retry advances readiness for the inspected retry head. Other dispatch gates still apply.')}</GlossaryText></dd></div>
        <div><dt><GlossaryText>{t('Rate limit')}</GlossaryText></dt><dd><GlossaryText>{t('Check the next provider and user start times. Raising concurrency alone does not shorten a rate interval.')}</GlossaryText></dd></div>
        <div><dt><GlossaryText>{t('Capacity or lease')}</GlossaryText></dt><dd><GlossaryText>{t('Compare in-flight and unstarted counts with their separate limits. Check the lease and worker before changing a limit.')}</GlossaryText></dd></div>
        <div><dt><GlossaryText>{t('Stored counters disagree')}</GlossaryText></dt><dd><GlossaryText>{t('Use reconciliation to compare stored counters with a bounded scan. Review any drift from a complete scan before requesting an audited repair.')}</GlossaryText></dd></div>
      </dl>
      <p><GlossaryText>{t('Use a manual hold for a single queue. Pause stops partition dispatch, while drain stops admission and lets accepted work continue. Check the command result and the subsequent target observation before retrying a command.')}</GlossaryText></p>
    </Panel>
  </>;
}

const glossarySection = { id: 'glossary', title: 'Glossary', tags: ['WDRR', 'FIFO', 'Reference'], content: Glossary };

const sections = [
  { id: 'basics', title: 'Scheduler basics', tags: ['WDRR', 'FIFO', 'Job lifecycle'], content: Basics },
  { id: 'simulator', title: 'Simulator', tags: ['WDRR', 'Credit', 'Cursor'], content: Simulations },
  { id: 'configuration', title: 'Configuration', tags: ['Policy', 'Rate limits', 'Capacity'], content: Configuration },
  { id: 'operations', title: 'Operations', tags: ['Commands', 'Audit', 'Readback'], content: Operations },
  { id: 'troubleshooting', title: 'Troubleshooting', tags: ['HTTP 404', 'Dispatch blockers', 'Reconciliation'], content: Troubleshooting },
  glossarySection,
];

function sectionFor(hash: string) {
  if (glossaryAnchor(hash)) return glossarySection;
  return sections.find(section => hash === `#docs-${section.id}`) ?? sections[0];
}

export function Guide() {
  const { t } = useLocale();
  const [hash, setHash] = useState(() => location.hash);
  const selected = sectionFor(hash);
  const Content = selected.content;
  useEffect(() => {
    const sync = () => setHash(location.hash);
    window.addEventListener('hashchange', sync);
    return () => window.removeEventListener('hashchange', sync);
  }, []);
  useEffect(() => {
    const anchor = glossaryAnchor(hash);
    if (anchor) {
      const entry = document.getElementById(anchor);
      entry?.focus({ preventScroll: true });
      entry?.scrollIntoView({ block: 'start' });
    }
  }, [hash]);
  return <div className="guide">
    <nav className="guide-nav" aria-label={t('Documentation sections')}>
      {sections.map(section => <a key={section.id} href={`#docs-${section.id}`}
        aria-current={section === selected ? 'page' : undefined} aria-controls="guide-content">
        {t(section.title)}
      </a>)}
    </nav>
    <section id="guide-content" className="guide-content" aria-label={t(selected.title)}>
      <ul className="guide-tags" aria-label={t('Topics')}>
        {selected.tags.map(tag => <li className="badge" key={tag}>{t(tag)}</li>)}
      </ul>
      <Content />
    </section>
  </div>;
}
