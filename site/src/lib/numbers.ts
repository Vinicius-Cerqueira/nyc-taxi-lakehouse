import numbers from '../data/numbers.json';

export type NumberId = keyof typeof numbers;

/** A number as data/build.py read it from the repository. */
export interface Entry {
  what: string;
  kind: string;
  value: number | string;
  text: string;
  forms: Record<string, string>;
  parts: { label: string; text: string }[];
  source: { path: string; anchor: string };
  files: { text: string; path: string }[];
  repeat: string;
}

const entries = numbers as Record<string, Entry>;

/** Some numbers wait for a page that is still being written. What needs them stays hidden until then. */
export const known = (id: string) => id in entries;

export function entry(id: string): Entry {
  const found = entries[id];
  if (!found) throw new Error(`numbers.json has no ${id}`);
  return found;
}

export function text(id: string, form?: string): string {
  const { text, forms } = entry(id);
  const found = form ? forms[form] : text;
  if (!found) throw new Error(`${id} has no form called ${form}`);
  return found;
}

export const value = (id: string) => Number(entry(id).value);
