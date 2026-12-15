import { useCallback, useEffect, useState } from 'react';
import { segment } from '../api';
import type { Connection, ConnectionState, Schema } from '../api';
import { Panel, Status } from '../components/Observations';
import { Dashboard } from '../features/Dashboard';
import { Metrics } from '../features/Metrics';
import { Outbox } from '../features/Outbox';
import { PartitionView } from '../features/PartitionView';
import { Reconciliation } from '../features/Reconciliation';
import { UserRates } from '../features/UserRates';
import { Activity } from '../features/commands/Activity';
import { CommandDialog } from '../features/commands/CommandDialog';
import { CommandNotice } from '../features/commands/CommandReceipt';
import { useCommands } from '../features/commands/useCommands';
import { Guide } from '../features/documentation/Guide';
import { glossaryAnchor } from '../features/documentation/Glossary';
import { QueueView } from '../features/queues/QueueView';
import { identityLabel } from '../features/queues/aliases';
import { RateCalculator } from '../features/rates/RateCalculator';
import { intervalForTarget } from '../features/rates/rates';
import type { RatePlan } from '../features/rates/rates';
import { useAutoRefresh } from '../hooks/useAutoRefresh';
import { useObservation } from '../hooks/useObservation';
import { Locale, useLocale } from '../i18n';
import type { Scope } from '../scope';
import { Preferences, usePreferences } from './Preferences';
import type { PreferenceProps } from './Preferences';
import { ScopeForm } from './ScopeForm';
import { ConnectionSetup } from './ConnectionSetup';

const views = {
  dashboard: { title: 'Dashboard', icon: '⊞', scoped: false },
  partition: { title: 'Partition overview', icon: '◫', scoped: true },
  queues: { title: 'Queues & jobs', icon: '≡', scoped: true },
  rates: { title: 'User rates', icon: '↗', scoped: true },
  calculator: { title: 'Rate calculator', icon: '÷', scoped: false },
  reconciliation: { title: 'Reconciliation', icon: '◇', scoped: false },
  outbox: { title: 'Outbox', icon: '⇥', scoped: false },
  metrics: { title: 'Metrics', icon: '∿', scoped: false },
  guide: { title: 'Documentation', icon: '?', scoped: false },
  activity: { title: 'Session activity', icon: '◷', scoped: false },
};
type View = keyof typeof views;

const documentationHash = () => location.hash.startsWith('#docs-') || Boolean(glossaryAnchor(location.hash));

export function App() {
  const preferences = usePreferences();
  return <Locale.Provider value={preferences.language}>
    <ConsoleStartup preferences={preferences} />
  </Locale.Provider>;
}

function ConsoleStartup({ preferences }: { preferences: PreferenceProps }) {
  const { t } = useLocale();
  const [conflict, setConflict] = useState(false);
  const [connected, setConnected] = useState<Connection>();
  const [revision, setRevision] = useState(0);
  const result = useObservation<ConnectionState>('/connection', revision);
  const state = connected ?? result.data;
  const retry = () => setRevision(value => value + 1);

  if (state?.url != null && (!conflict || connected)) return <ConsoleShell preferences={preferences} connection={state} />;
  return <main className="startup">
    <div className="startup-content">
      {state && !result.loading && !result.error
        ? state.url != null
          ? <Panel title={t('Console connection')}>
            <p role="alert">{t('Another tab configured this launcher. Your settings were not applied.')}</p>
            <p>{state.url}</p>
            <p>{t(state.read_only ? 'Read-only session' : 'Writable session')}</p>
            <button className="primary" onClick={() => setConnected(state)}>{t('Open existing session')}</button>
          </Panel>
          : <ConnectionSetup readOnly={state.read_only} connected={setConnected} onConflict={() => {
            setConflict(true);
            retry();
          }} />
        : <Panel title={t('Console connection')}>
          <Status result={result} />
          {result.error && <button onClick={retry}>{t('Try again')}</button>}
        </Panel>}
      <Preferences {...preferences} />
    </div>
  </main>;
}

function ConsoleShell({ preferences, connection }: { preferences: PreferenceProps; connection: Connection }) {
  const { t } = useLocale();
  const [view, setView] = useState<View>(() => documentationHash() ? 'guide' : 'dashboard');
  const [scope, setScope] = useState<Scope | null>(null);
  const [user, setUser] = useState('');
  const [job, setJob] = useState('');
  const [ratePlan, setRatePlan] = useState<RatePlan>({
    requests: '', duration: '1', unit: 'Minutes', averageInFlight: '', singleQueue: false,
  });
  const [auto, setAuto] = useState(true);
  const [revision, setRevision] = useState(0);
  const refresh = useCallback(() => setRevision(value => value + 1), []);
  const commands = useCommands(connection, refresh);
  const { command, control, entries, phase } = commands;
  const sending = phase !== null;

  useEffect(() => {
    const openDocumentation = () => { if (documentationHash()) setView('guide'); };
    window.addEventListener('hashchange', openDocumentation);
    return () => window.removeEventListener('hashchange', openDocumentation);
  }, []);

  const live = view !== 'activity' && view !== 'guide' && (view !== 'calculator' || scope !== null);
  useAutoRefresh(auto && live && !command && !sending ? view : null, refresh);

  const path = scope && `/api/v1/partitions/${scope.map(segment).join('/')}`;
  const target = scope?.join(' / ') ?? '';
  const partitionHealth = useObservation<Schema['PartitionHealth']>(scope && `${path}/health`, revision);
  const rateTarget = ratePlan.requests.trim() && ratePlan.duration.trim()
    ? intervalForTarget(ratePlan.requests, ratePlan.duration, ratePlan.unit) : null;
  const providerAlias = partitionHealth.data?.partition.display_alias;
  const displayTarget = scope && providerAlias ? [scope[0], scope[1], identityLabel(scope[2], providerAlias)].join(' / ') : target;
  function selectUser(value: string) {
    if (value !== user) {
      setUser(value);
      setJob('');
    } else {
      refresh();
    }
  }

  function renderView() {
    if (view === 'guide') return <Guide />;
    if (views[view].scoped && !scope) {
      return <Panel title={t('Choose a partition')}>
        <p className="empty">{t('Enter the namespace, tenant, and provider to load partition data.')}</p>
      </Panel>;
    }

    const common = { revision, control };
    switch (view) {
      case 'dashboard':
        return <Dashboard {...{ path, revision }} health={partitionHealth} navigate={setView} latest={entries[0]} />;
      case 'partition':
        return path && <PartitionView key={path} {...common} {...{ path, target }} health={partitionHealth}
          openQueue={value => { selectUser(value); setView('queues'); }} />;
      case 'queues':
        return path && <QueueView key={path} {...common} {...{ path, target, displayTarget, user, job }} setUser={selectUser}
          setJob={value => value === job ? refresh() : setJob(value)} />;
      case 'rates':
        return scope && <UserRates key={path} {...common} {...{ scope, user }} setUser={selectUser} />;
      case 'calculator':
        return <RateCalculator plan={ratePlan} setPlan={setRatePlan} target={rateTarget} health={partitionHealth}
          canApply={!connection.read_only} />;
      case 'reconciliation':
        return <Reconciliation {...common} {...{ path, target, user }} setUser={selectUser} />;
      case 'outbox':
        return <Outbox revision={revision} />;
      case 'metrics':
        return <Metrics revision={revision} />;
      case 'activity':
        return <Activity entries={entries} />;
    }
  }

  return <div className="shell">
    <aside className="sidebar">
      <div className="brand"><span className="brand-mark" aria-hidden="true">W</span><div><strong>WDRR</strong><span>{t('Operator console')}</span></div></div>
      <nav aria-label={t('Console views')}>
        {(Object.keys(views) as View[]).map(key =>
          <button key={key} aria-current={view === key ? 'page' : undefined}
            onClick={() => {
              if (key !== 'guide' && documentationHash()) history.replaceState(null, '', location.pathname + location.search);
              setView(key);
            }} disabled={sending}>
            <span aria-hidden="true">{views[key].icon}</span>{t(views[key].title)}
          </button>)}
      </nav>
      <div className="sidebar-footer">
        <Preferences {...preferences} />
        <div className="connection">
          <span className="connection-mode"><i aria-hidden="true" />{t(connection.read_only ? 'Read-only session' : 'Local session')}</span>
          <small>{connection.url}</small>
          <small>{t('Restart the launcher to change the management URL or bearer token.')}</small>
        </div>
      </div>
    </aside>
    <main>
      <header className="page-header">
        <div><h1>{t(views[view].title)}</h1>{target && <p className="target">{t('Watching {target}', { target: displayTarget })}</p>}</div>
        {live && <div className="toolbar">
          <label className="toggle"><input type="checkbox" checked={auto} onChange={event => setAuto(event.target.checked)} />{t('Auto-refresh')}</label>
          <button disabled={sending} onClick={refresh}>{t('Refresh now')}</button>
        </div>}
      </header>
      <div hidden={view === 'guide'}><ScopeForm disabled={sending} apply={next => {
        if (!scope || next.some((value, index) => value !== scope[index])) {
          setScope(next);
          setUser('');
          setJob('');
        }
        refresh();
      }} /></div>
      <CommandNotice notice={commands.notice} phase={phase} recheck={commands.recheck} dismiss={commands.dismissNotice} />
      {renderView()}
    </main>
    {command && <CommandDialog command={command} server={connection.url}
      calculatedInterval={rateTarget?.interval} close={commands.closeCommand} send={commands.send} />}
  </div>;
}
