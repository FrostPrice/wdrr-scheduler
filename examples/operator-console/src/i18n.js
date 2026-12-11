import { createContext, useContext } from 'react';
import * as portuguese from './pt-BR';

export const Locale = createContext('en');

const humanize = value => String(value).replaceAll('_', ' ');
const lookup = (dictionary, key, fallback) => Object.hasOwn(dictionary, key) ? dictionary[key] : fallback;

export function useLocale() {
  const locale = useContext(Locale);
  const translations = locale === 'pt-BR' ? portuguese : { messages: {}, labels: {}, fields: {}, errors: {} };
  return {
    locale,
    t: (message, values = {}) => lookup(translations.messages, message, message)
      .replace(/\{(\w+)\}/g, (_, name) => values[name]),
    words: value => lookup(translations.labels, value, humanize(value)),
    fieldName: name => lookup(translations.fields, name, humanize(name)),
    timestamp: value => new Date(value).toLocaleString(locale),
    errorText: error => {
      if (!error.code) return lookup(translations.messages, 'Browser request failed', 'Browser request failed');
      const message = lookup(translations.errors, error.code, humanize(error.code));
      return error.status ? `${message} (HTTP ${error.status})` : message;
    },
  };
}

export function readPreference(key, choices, fallback) {
  try {
    const value = localStorage.getItem(`wdrr.${key}`);
    return choices.includes(value) ? value : fallback;
  } catch {
    return fallback;
  }
}

export function savePreference(key, value) {
  try {
    localStorage.setItem(`wdrr.${key}`, value);
  } catch {
    // Preferences still apply for the current tab when storage is unavailable.
  }
}
