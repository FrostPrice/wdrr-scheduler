import { useEffect, useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { segment, sendCommand, toRequestError, validIdentifier } from './api';
import type { CommandBody, Connection, Schema } from './api';
import { CommandDialog, CommandErrorDetails, CommandObservation, CommandResult, Details, Panel, Status, useObservation } from './components';
import { Metrics, Outbox, PartitionView, QueueView, Reconciliation, UserRates } from './views';
import { Locale, readPreference, savePreference, useLocale } from './i18n';
import { Dashboard } from './dashboard';
import { Guide } from './guide';
import { glossaryAnchor } from './glossary';
import { identityLabel } from './aliases';
import type { Command, Receipt } from './commands';
import type { Language, Theme } from './i18n';
import type { Scope } from './scope';
import './console.css';

const views = {
  dashboard: { title: 'Dashboard', icon: '⊞', scoped: false },
  partition: { title: 'Partition overview', icon: '◫', scoped: true },
  queues: { title: 'Queues & jobs', icon: '≡', scoped: true },
  rates: { title: 'User rates', icon: '↗', scoped: true },
  reconciliation: { title: 'Reconciliation', icon: '◇', scoped: false },
  outbox: { title: 'Outbox', icon: '⇥', scoped: false },
  metrics: { title: 'Metrics', icon: '∿', scoped: false },
  guide: { title: 'Documentation', icon: '?', scoped: false },
  activity: { title: 'Session activity', icon: '◷', scoped: false },
};
type View = keyof typeof views;

function ScopeForm({ apply, disabled }: { apply: (scope: Scope) => void; disabled: boolean }) {
  const { t } = useLocale();
  const [error, setError] = useState('');
  return <form className="scope-form" onSubmit={event => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    const [namespace, tenant, provider] = ['namespace', 'tenant', 'provider'].map(name => data.get(name));
    if (!validIdentifier(namespace) || !validIdentifier(tenant) || !validIdentifier(provider)) {
      setError('Use identifiers of at most 255 UTF-8 bytes.');
      return;
    }
    setError('');
    apply([namespace, tenant, provider]);
  }}>
    <label>{t('Namespace')}<input name="namespace" placeholder="sample" required maxLength={255} /></label>
    <label>{t('Tenant')}<input name="tenant" placeholder="tenant" required maxLength={255} /></label>
    <label>{t('Provider')}<input name="provider" placeholder="provider" required maxLength={255} /></label>
    <button className="primary" disabled={disabled}>{t('Watch partition')}</button>
    {error && <p className="warning" role="alert">{t(error)}</p>}
  </form>;
}

function Activity({ entries }: { entries: Receipt[] }) {
  const { t, timestamp } = useLocale();
  return <Panel title={t('Command activity')}>
    {!entries.length && <p className="empty">{t('Commands sent from this session will appear here.')}</p>}
    <ol className="activity">{entries.map(entry => <li key={entry.id}>
      <div><strong>{t(entry.title)}</strong><time>{timestamp(entry.id)}</time></div>
      <p className="target">{entry.server} · {entry.target === 'Global capacity' ? t('Global capacity') : entry.target}</p>
      <p className={entry.error ? 'warning' : 'success'}><CommandResult entry={entry} /></p>
      <p className="status">{t('Reason {reason}', { reason: entry.reason })}</p>
      <CommandErrorDetails entry={entry} />
      <CommandObservation entry={entry} />
      {entry.data && <Details data={entry.data} />}
    </li>)}</ol>
  </Panel>;
}

const languages: readonly Language[] = ['en', 'pt-BR'];
const themes: readonly Theme[] = ['system', 'dark', 'light'];
type PreferenceProps = {
  language: Language;
  setLanguage: (language: Language) => void;
  theme: Theme;
  setTheme: (theme: Theme) => void;
};

function Console() {
  const [language, setLanguage] = useState(() => readPreference<Language>('language', languages,
    navigator.language.startsWith('pt') ? 'pt-BR' : 'en'));
  const [theme, setTheme] = useState(() => readPreference<Theme>('theme', themes, 'system'));
  useEffect(() => {
    document.documentElement.lang = language;
    document.title = language === 'pt-BR' ? 'Console de operações WDRR' : 'WDRR Operator Console';
    savePreference('language', language);
  }, [language]);
  useEffect(() => {
    const system = matchMedia('(prefers-color-scheme: dark)');
    const apply = () => {
      document.documentElement.dataset.theme = theme === 'system' ? (system.matches ? 'dark' : 'light') : theme;
    };
    apply();
    savePreference('theme', theme);
    if (theme === 'system') {
      system.addEventListener('change', apply);
      return () => system.removeEventListener('change', apply);
    }
  }, [theme]);
  return <Locale.Provider value={language}>
    <App {...{ language, setLanguage, theme, setTheme }} />
  </Locale.Provider>;
}

function Preferences({ language, setLanguage, theme, setTheme }: PreferenceProps) {
  const { t } = useLocale();
  return <div className="preferences">
    <label>{t('Language')}<select value={language} onChange={event => {
      const value = languages.find(item => item === event.currentTarget.value);
      if (value) setLanguage(value);
    }}>
      <option value="en" lang="en">English</option>
      <option value="pt-BR" lang="pt-BR">Português (Brasil)</option>
    </select></label>
    <label>{t('Theme')}<select value={theme} onChange={event => {
      const value = themes.find(item => item === event.currentTarget.value);
      if (value) setTheme(value);
    }}>
      <option value="system">{t('System')}</option>
      <option value="dark">{t('Dark')}</option>
      <option value="light">{t('Light')}</option>
    </select></label>
  </div>;
}

const documentationHash = () => location.hash.startsWith('#docs-') || Boolean(glossaryAnchor(location.hash));

function App(preferences: PreferenceProps) {
  const { t } = useLocale();
  const connection = useObservation<Connection>('/connection', 0);
  const [view, setView] = useState<View>(() => documentationHash() ? 'guide' : 'dashboard');
  const [scope, setScope] = useState<Scope | null>(null);
  const [user, setUser] = useState('');
  const [job, setJob] = useState('');
  const [auto, setAuto] = useState(true);
  const [revision, setRevision] = useState(0);
  const [command, setCommand] = useState<Command | null>(null);
  const [phase, setPhase] = useState<'send' | 'observe' | null>(null);
  const sending = phase !== null;
  const [entries, setEntries] = useState<Receipt[]>([]);
  const [notice, setNotice] = useState<Receipt | null>(null);
  const busy = useRef(false);
  const refresh = () => setRevision(value => value + 1);

  useEffect(() => {
    const openDocumentation = () => { if (documentationHash()) setView('guide'); };
    window.addEventListener('hashchange', openDocumentation);
    return () => window.removeEventListener('hashchange', openDocumentation);
  }, []);

  const live = view !== 'activity' && view !== 'guide';
  useEffect(() => {
    if (!auto || command || sending || !live) return;
    const timer = setInterval(() => { if (!document.hidden) refresh(); }, 15000);
    return () => clearInterval(timer);
  }, [auto, command, sending, view, live]);

  const path = scope && `/api/v1/partitions/${scope.map(segment).join('/')}`;
  const target = scope?.join(' / ') ?? '';
  const partitionHealth = useObservation<Schema['PartitionHealth']>(scope && `${path}/health`, revision);
  const providerAlias = partitionHealth.data?.partition.display_alias;
  const displayTarget = scope && providerAlias ? [scope[0], scope[1], identityLabel(scope[2], providerAlias)].join(' / ') : target;
  const control = connection.data && !connection.data.read_only && !sending ? setCommand : null;
  function selectUser(value: string) {
    if (value !== user) {
      setUser(value);
      setJob('');
    } else {
      refresh();
    }
  }

  async function observeTarget(entry: Receipt): Promise<Receipt> {
    setPhase('observe');
    try {
      const data = await entry.verify();
      return { ...entry, observation: { data, fetched: Date.now() } };
    } catch (error) {
      return { ...entry, observation: { error: toRequestError(error) } };
    }
  }

  async function send(active: Command, body: CommandBody) {
    if (busy.current || !connection.data) return;
    busy.current = true;
    setCommand(null);
    setPhase('send');
    setNotice(null);
    const entry: Receipt = {
      id: Date.now(), title: active.title, target: active.target,
      server: connection.data.url, reason: body.reason, verify: active.verify,
    };
    try {
      entry.data = await sendCommand(active.path, active.method, body);
    } catch (error) {
      entry.error = toRequestError(error);
    }
    const receipt = await observeTarget(entry);
    setEntries(previous => [receipt, ...previous].slice(0, 100));
    setNotice(receipt);
    refresh();
    busy.current = false;
    setPhase(null);
  }

  async function recheck(entry: Receipt) {
    if (busy.current) return;
    busy.current = true;
    const receipt = await observeTarget(entry);
    setEntries(previous => previous.map(item => item.id === entry.id ? receipt : item));
    setNotice(receipt);
    refresh();
    busy.current = false;
    setPhase(null);
  }

  const common = { revision, control };
  const scoped = path && { ...common, path, target, displayTarget, health: partitionHealth };
  const content = view === 'guide' ? <Guide /> : !connection.data
    ? <Panel title={t('Console connection')}><Status result={connection} /></Panel>
    : views[view].scoped && !scope
      ? <Panel title={t('Choose a partition')}><p className="empty">{t('Enter the namespace, tenant, and provider to load partition data.')}</p></Panel>
      : {
        dashboard: <Dashboard {...{ path, revision }} health={partitionHealth} navigate={setView} latest={entries[0]} />,
        partition: scoped && <PartitionView key={path} {...scoped} openQueue={value => { selectUser(value); setView('queues'); }} />,
        queues: scoped && <QueueView key={path} {...scoped} user={user} job={job} setUser={selectUser}
          setJob={value => value === job ? refresh() : setJob(value)} />,
        rates: scope && <UserRates key={path} {...common} {...{ scope, user }} setUser={selectUser} />,
        reconciliation: <Reconciliation {...common} path={path} target={target} user={user} setUser={selectUser} />,
        outbox: <Outbox revision={revision} />,
        metrics: <Metrics revision={revision} />,
        activity: <Activity entries={entries} />,
      }[view];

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
          <span className="connection-mode"><i aria-hidden="true" />{connection.data
            ? t(connection.data.read_only ? 'Read-only session' : 'Local session') : t('Local endpoint')}</span>
          <small>{connection.data?.url || '127.0.0.1'}</small>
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
      <div hidden={view === 'guide'}><ScopeForm disabled={!connection.data || sending} apply={next => {
        if (!scope || next.some((value, index) => value !== scope[index])) {
          setScope(next);
          setUser('');
          setJob('');
        }
        refresh();
      }} /></div>
      {(sending || notice) && <div className={`notice ${notice?.error ? 'warning' : ''}`} role="status">
        {sending ? t(phase === 'observe' ? 'Checking the command target…' : 'Sending management command…') : notice && <>
          <div>
            <strong>{t(notice.title)}</strong> · <CommandResult entry={notice} />
            <p className="target">{notice.target === 'Global capacity' ? t('Global capacity') : notice.target}</p>
            <CommandErrorDetails entry={notice} />
            <CommandObservation entry={notice} recheck={() => recheck(notice)} />
          </div>
          <button onClick={() => setNotice(null)} aria-label={t('Dismiss command result')}>×</button>
        </>}
      </div>}
      {content}
    </main>
    {command && connection.data && <CommandDialog command={command} server={connection.data.url}
      close={() => setCommand(null)} send={send} />}
  </div>;
}

const root = document.getElementById('root');
if (!root) throw new Error('Console root is missing');
createRoot(root).render(<Console />);
