import type { ReactNode } from 'react';
import { Panel } from '../../components/Observations';
import { messages as portuguese } from '../../pt-BR';
import { useLocale } from '../../i18n';
import type { Language, Translations } from '../../i18n';

type Entry = [id: string, term: string, definition: string];

const groups: [title: string, entries: Entry[]][] = [
  ["Scheduling credit", [
    ["job-cost", "Job cost", "The credit a job spends when it is claimed. A cost-3 job needs at least 3 credits in its queue."],
    ["deficit", "Deficit", "The queue’s current credit balance. A visit adds credit, a committed claim spends it, and an empty queue resets it to zero."],
    ["base-quantum", "Base quantum", "The configured number of credits granted per funded visit for a weight-1 queue."],
    ["quantum", "Quantum", "The credit granted once per funded visit. Quantum equals base quantum × queue weight."],
    ["weight", "Weight", "A multiplier for the queue’s quantum. With the same base quantum, weight 2 earns twice the credit per funded visit as weight 1."],
    ["maximum-deficit", "Maximum deficit", "The cap on a queue’s credit balance. It must cover both the largest allowed job cost and the largest quantum."],
  ]],
  ["Queue selection", [
    ["partition", "Partition", "The scheduling scope identified by namespace, tenant, and provider. Each partition has its own WDRR ring."],
    ["fifo-head", "FIFO and head job", "FIFO means first in, first out. Only the head job can be claimed from a user queue, so a retrying or leased head can keep later jobs waiting."],
    ["ring-cursor", "Ring and cursor", "The ring is the order in which the scheduler visits queues. The cursor points to the current queue and may stay there if the next head is eligible and affordable."],
    ["dispatch-blocker", "Dispatch blocker", "An observed reason a job cannot dispatch at the time of inspection, such as a manual hold, a future readiness time, a rate limit, or exhausted capacity."],
  ]],
  ["Execution and operations", [
    ["claim-lease", "Claim and lease", "A claim reserves an eligible head for a worker. The lease records the worker’s time-limited authority over that job."],
    ["in-flight-unstarted", "In flight and unstarted", "In-flight work has a reservation. Unstarted work is the subset that has been claimed and has yet to start its provider attempt."],
    ["start-interval", "Start interval", "The minimum spacing between authorized starts, in microseconds, for the relevant provider or user rate key."],
    ["readiness-deadline", "Readiness and deadline", "Readiness is the earliest time a job can be considered for dispatch. The deadline marks when the work expires."],
    ["outbox", "Outbox", "Durable records of events the scheduler writes with job transitions. A publisher sends them separately."],
    ["reconciliation", "Reconciliation", "A bounded comparison of stored counters or a queue’s head with the underlying job records."],
  ]],
];

const aliases: Partial<Record<string, [string[], string[]]>> = {
  'job-cost': [['cost', 'costs', 'job costs'], ['custo', 'custos', 'custos das tarefas']],
  deficit: [['deficits'], ['déficits']],
  quantum: [['quanta'], []],
  weight: [['weights', 'queue weight'], ['pesos', 'peso da fila']],
  partition: [['partitions'], ['partições']],
  'fifo-head': [['FIFO', 'head job', 'head jobs', 'head', 'heads'], ['FIFO', 'primeira tarefa']],
  'ring-cursor': [['ring', 'cursor'], ['anel', 'cursor']],
  'dispatch-blocker': [['dispatch blockers', 'claim blockers'], ['bloqueios de despacho', 'bloqueios de reserva']],
  'claim-lease': [['claim', 'claims', 'lease', 'leases'], ['reserva', 'reservas', 'concessão', 'concessões']],
  'in-flight-unstarted': [['in flight', 'in-flight', 'unstarted'], ['em execução', 'ainda não iniciadas']],
  'start-interval': [['start intervals'], ['intervalos entre inícios']],
  'readiness-deadline': [['readiness', 'deadline', 'deadlines'], ['disponibilidade', 'prazo', 'prazos']],
};

const terms = groups.flatMap(([, entries]) => entries);
const glossaryPrefix = 'glossary-';
const escapePattern = (text: string) => text.replace(/[.*+?^{}$()|[\]\\]/g, '\\$&');

function makeIndex(language: Language) {
  const names = new Map<string, string>();
  for (const [id, term] of terms) {
    const translations: Translations = portuguese;
    const label = language === 'pt-BR' ? translations[term] ?? term : term;
    for (const name of [label, ...(aliases[id]?.[language === 'pt-BR' ? 1 : 0] ?? [])]) {
      names.set(name.toLowerCase(), id);
    }
  }
  const alternatives = [...names.keys()].sort((a, b) => b.length - a.length).map(escapePattern).join('|');
  return {
    names,
    pattern: new RegExp(`(?<![\\p{L}\\p{N}])(?:${alternatives})(?![\\p{L}\\p{N}])`, 'giu'),
  };
}

const indexes = { en: makeIndex('en'), 'pt-BR': makeIndex('pt-BR') };

export function glossaryAnchor(hash: string) {
  const anchor = hash.slice(1);
  return terms.some(([id]) => anchor === glossaryPrefix + id) ? anchor : null;
}

export function GlossaryText({ children }: { children: string }) {
  const { locale, t } = useLocale();
  const { names, pattern } = indexes[locale];
  const parts: ReactNode[] = [];
  let end = 0;
  for (const match of children.matchAll(pattern)) {
    const [word] = match;
    parts.push(children.slice(end, match.index));
    const id = names.get(word.toLowerCase());
    parts.push(<a className="glossary-link" href={`#${glossaryPrefix}${id}`} key={match.index}
      title={t('Glossary definition')}>{word}</a>);
    end = match.index + word.length;
  }
  parts.push(children.slice(end));
  return parts;
}

export function Glossary() {
  const { t } = useLocale();
  return <Panel title={t('Glossary')}>
    {groups.map(([title, terms]) => <section key={title}>
      <h3>{t(title)}</h3>
      <dl className="guide-settings">
        {terms.map(([id, term, definition]) => <div key={id} id={glossaryPrefix + id} tabIndex={-1} className="glossary-entry">
          <dt>{t(term)}</dt>
          <dd>{t(definition)}</dd>
        </div>)}
      </dl>
    </section>)}
  </Panel>;
}
