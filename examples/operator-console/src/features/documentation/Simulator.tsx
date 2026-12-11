import { useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { Panel } from '../../components/Observations';
import { useLocale } from '../../i18n';
import { defaultScenario, isFinished, startSimulation, stepSimulation } from './simulation';
import type { Scenario, SimulationEvent } from './simulation';

function describe(event: SimulationEvent, t: ReturnType<typeof useLocale>['t']) {
  if (event.kind === 'held') return t('Queue {queue} is held and earns no credit.', event);
  if (event.kind === 'credit') return t('Queue {queue} adds {quantum} credit. Its deficit {credit} is below head cost {cost}.', event);
  return t(event.quantum
    ? 'Queue {queue} adds {quantum} credit and claims cost {cost}. Remaining deficit: {deficit}.'
    : 'Queue {queue} uses its funded visit to claim cost {cost}. Remaining deficit: {deficit}.', event);
}

export function Simulator() {
  const { t } = useLocale();
  const [state, setState] = useState(() => startSimulation(defaultScenario));
  const [playing, setPlaying] = useState(false);
  const [error, setError] = useState('');
  const [applied, setApplied] = useState(defaultScenario);
  const finished = isFinished(state);
  const event = state.history[0];

  useEffect(() => {
    if (!playing || finished) return;
    const timer = setTimeout(() => setState(stepSimulation), 850);
    return () => clearTimeout(timer);
  }, [playing, state, finished]);

  function reset(scenario: Scenario) {
    setPlaying(false);
    setState(startSimulation(scenario));
  }

  function apply(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    const baseQuantum = Number(data.get('base'));
    const maxDeficit = Number(data.get('cap'));
    const queues = defaultScenario.queues.map(({ id }) => ({
      id, weight: Number(data.get(`weight-${id}`)), held: data.has(`held-${id}`),
      costs: String(data.get(`costs-${id}`) ?? '').split(',').map(value => value.trim()),
    }));
    if (queues.some(queue => queue.costs.length > 8 || queue.costs.some(cost => !/^[1-9][0-9]?$/.test(cost)))) {
      setError('Enter 1–8 comma-separated job costs from 1 to 99 per queue.');
      return;
    }
    const required = Math.max(...queues.flatMap(queue => [baseQuantum * queue.weight, ...queue.costs.map(Number)]));
    if (maxDeficit < required) {
      setError('Maximum deficit must cover the largest quantum and every job cost.');
      return;
    }
    const scenario = { baseQuantum, maxDeficit, queues: queues.map(queue => ({ ...queue, costs: queue.costs.map(Number) })) };
    setError('');
    setApplied(scenario);
    reset(scenario);
  }

  return <Panel title={t('WDRR simulator')}>
    <p>{t('Set up three FIFO queues and watch the dispatch cursor advance. The model assumes immediate completion after each claim and uses manual holds as its eligibility gate. It makes no API calls.')}</p>
    <form className="sim-form" onSubmit={apply}>
      <div className="guide-example-settings">
        <label>{t('Base quantum')}<input type="number" name="base" min="1" max="10" defaultValue={defaultScenario.baseQuantum} required /></label>
        <label>{t('Maximum deficit')}<input type="number" name="cap" min="1" max="100" defaultValue={defaultScenario.maxDeficit} required /></label>
      </div>
      <div className="sim-queues">
        {defaultScenario.queues.map(queue => <fieldset key={queue.id}>
          <legend>{t('Queue {queue}', { queue: queue.id })}</legend>
          <label>{t('Weight')}<input type="number" name={`weight-${queue.id}`} min="1" max="10" defaultValue={queue.weight} required /></label>
          <label>{t('FIFO job costs')}<input name={`costs-${queue.id}`} maxLength={39} defaultValue={queue.costs.join(', ')} required /></label>
          <label className="toggle"><input type="checkbox" name={`held-${queue.id}`} />{t('Held')}</label>
        </fieldset>)}
      </div>
      {error && <p className="warning" role="alert">{t(error)}</p>}
      <button type="submit" className="primary">{t('Apply scenario')}</button>
    </form>
    <div className="guide-flow-controls">
      <button disabled={finished} onClick={() => setPlaying(!playing)}>{t(playing && !finished ? 'Pause simulation' : 'Play simulation')}</button>
      <button disabled={finished || playing} onClick={() => setState(stepSimulation)}>{t('Step simulation')}</button>
      <button onClick={() => reset(applied)}>{t('Reset simulation')}</button>
      <span className="status">{t('Step {step}', { step: state.step })}</span>
    </div>
    <div className="sim-ring">
      {state.queues.map((queue, index) => {
        const current = !finished && state.cursor === index;
        return <section key={queue.id} className={`sim-node ${current ? 'sim-current' : ''}`} aria-current={current ? 'step' : undefined}>
          <h3>{t('Queue {queue}', { queue: queue.id })}{current && <span className="badge">{t('Cursor')}</span>}</h3>
          <span className="status">{queue.held ? t('Held') : t('Quantum {quantum}', { quantum: queue.weight * state.baseQuantum })}</span>
          <ol className="sim-jobs" aria-label={t('FIFO job costs')}>
            {queue.costs.map((cost, index) => <li className="badge" key={queue.claimed + index}>{cost}</li>)}
          </ol>
          {!queue.costs.length && <span className="status">{t('Queue empty')}</span>}
          <label>{t('Deficit {credit} / {limit}', { credit: queue.deficit, limit: state.maxDeficit })}
            <meter value={queue.deficit} min="0" max={state.maxDeficit} />
          </label>
          <p className="status">{t('Claims: {claimed} · Cost spent: {spent}', queue)}</p>
        </section>;
      })}
    </div>
    <div className="sim-result" role="status" aria-atomic="true">
      {event ? <>
        <p key={event.step} className="sim-event">{describe(event, t)}</p>
        {!finished && <p className="status">{t(event.retain ? 'Cursor stays on {next}.' : 'Next queue: {next}.', event)}</p>}
      </> : <p>{t('Step or play to start the simulation.')}</p>}
      {finished && <p className="status">{t(state.queues.some(queue => queue.costs.length)
        ? 'Only held jobs remain.' : 'All jobs have been claimed.')}</p>}
    </div>
    {state.history.length > 0 && <details>
      <summary>{t('Recent simulation steps')}</summary>
      <ol reversed start={state.step}>{state.history.map(event => <li key={event.step}>{describe(event, t)}</li>)}</ol>
    </details>}
  </Panel>;
}
