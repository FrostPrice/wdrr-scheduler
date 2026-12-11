import { useEffect, useState } from 'react';
import { readPreference, savePreference, useLocale } from '../i18n';
import type { Language, Theme } from '../i18n';

const languages: readonly Language[] = ['en', 'pt-BR'];
const themes: readonly Theme[] = ['system', 'dark', 'light'];
export type PreferenceProps = {
  language: Language;
  setLanguage: (language: Language) => void;
  theme: Theme;
  setTheme: (theme: Theme) => void;
};

export function usePreferences(): PreferenceProps {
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
  return { language, setLanguage, theme, setTheme };
}

export function Preferences({ language, setLanguage, theme, setTheme }: PreferenceProps) {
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
