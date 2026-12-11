import { createContext, useContext } from 'react';
import * as portuguese from './pt-BR';

import type { RequestError } from './api';

export type Language = 'en' | 'pt-BR';
export type Theme = 'system' | 'dark' | 'light';
export type Translations = Record<string, string>;
export const Locale = createContext<Language>('en');

const humanize = (value: unknown) => String(value).replaceAll('_', ' ');
const lookup = (dictionary: Translations, key: string, fallback: string) => Object.hasOwn(dictionary, key) ? dictionary[key] : fallback;

export function useLocale() {
  const locale = useContext(Locale);
  const translations = locale === 'pt-BR' ? portuguese : { messages: {}, labels: {}, fields: {}, errors: {} };
  return {
    locale,
    t: (message: string, values: Record<string, unknown> = {}) => lookup(translations.messages, message, message)
      .replace(/\{(\w+)\}/g, (_, name) => String(values[name])),
    words: (value: string) => lookup(translations.labels, value, humanize(value)),
    fieldName: (name: string) => lookup(translations.fields, name, humanize(name)),
    timestamp: (value: string | number) => new Date(value).toLocaleString(locale),
    errorText: (error: RequestError) => {
      if (!error.code) return lookup(translations.messages, 'Browser request failed', 'Browser request failed');
      const message = lookup(translations.errors, error.code, humanize(error.code));
      return error.status ? `${message} (HTTP ${error.status})` : message;
    },
  };
}

export function readPreference<T extends string>(key: string, choices: readonly T[], fallback: T): T {
  try {
    const value = localStorage.getItem(`wdrr.${key}`);
    return choices.find(choice => choice === value) ?? fallback;
  } catch {
    return fallback;
  }
}

export function savePreference(key: string, value: string) {
  try {
    localStorage.setItem(`wdrr.${key}`, value);
  } catch {
    // Preferences still apply for the current tab when storage is unavailable.
  }
}
