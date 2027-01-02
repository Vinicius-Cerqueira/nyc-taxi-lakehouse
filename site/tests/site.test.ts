/** What a reader can trust on the built pages: every number, every link, and nothing that comes from another host.
 *
 * It reads dist/ as it will be published, and formats the values again with code of its own. Run: npm test */
import assert from 'node:assert/strict';
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import { posix, resolve } from 'node:path';
import { test } from 'node:test';
import { gzipSync } from 'node:zlib';

const HOST = 'https://vinicius-cerqueira.github.io';
const BASE = '/nyc-taxi-lakehouse/';
const GITHUB = 'https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse';
const site = resolve(import.meta.dirname, '..');
const dist = resolve(site, 'dist');
const repository = resolve(site, '..');

const files = readdirSync(dist, { recursive: true, encoding: 'utf8' }).map((name) => name.replaceAll('\\', '/'));
const pages = files
  .filter((name) => name.endsWith('.html'))
  .map((name) => ({ name, url: BASE + name.replace(/index\.html$/, ''), html: readFileSync(`${dist}/${name}`, 'utf8') }));

const data = <T>(name: string): T => JSON.parse(readFileSync(`${site}/src/data/${name}.json`, 'utf8'));
const decoded = (text: string) =>
  text.replace(/&(?:#(\d+)|#x([\da-f]+)|(\w+));/gi, (whole, decimal, hex, name) => {
    if (decimal || hex) return String.fromCodePoint(decimal ? Number(decimal) : Number.parseInt(hex, 16));
    return { amp: '&', lt: '<', gt: '>', quot: '"', nbsp: ' ' }[name as string] ?? whole;
  });
const tags = (html: string, name: string) => html.match(new RegExp(`<${name}\\b[^>]*>`, 'g')) ?? [];
const attribute = (tag: string, name: string) => {
  const found = new RegExp(`\\s${name}(?:="([^"]*)"|(?=[\\s>]))`).exec(tag);
  return found ? decoded(found[1] ?? '') : undefined;
};
const values = (html: string, tag: string, name: string) =>
  tags(html, tag).flatMap((found) => attribute(found, name) ?? []);
// None of the elements that are left out has another one of its kind inside.
const without = (html: string, ...starts: string[]) =>
  starts.reduce((rest, start) => rest.replace(new RegExp(`<${start}\\b.*?</${start.split(' ')[0]}>`, 'gs'), ' '), html);
// A changed digit is a <b> inside its number. Every other tag ends a word.
const words = (html: string) =>
  decoded(without(html, 'head', 'script', 'style').replace(/<\/?b\b[^>]*>/g, '').replace(/<[^>]+>/g, ' '));
const figures = (text: string) =>
  (text.match(/[+−-]?\d+(?:,\d{3})*(?:\.\d+)?%?/g) ?? []).filter((figure) => /[,.%]/.test(figure));

/** A file of dist/ that an address below the base path opens */
const published = (url: string) => {
  const name = url.slice(BASE.length);
  return name === '' || name.endsWith('/') ? `${name}index.html` : name;
};

test('every page says what it is, to a reader and to a link', () => {
  for (const { name, url, html } of pages) {
    const meta = (key: string) =>
      tags(html, 'meta')
        .filter((tag) => [attribute(tag, 'name'), attribute(tag, 'property')].includes(key))
        .map((tag) => attribute(tag, 'content'));
    const title = /<title>(.*?)<\/title>/.exec(html)?.[1];
    assert.ok(title, `${name} has no title`);
    assert.match(html, /^<!doctype html>\s*<html lang="en"/i, name);
    assert.equal(tags(html, 'h1').length, 1, `${name} needs one h1`);
    assert.equal(tags(html, 'main').length, 1, `${name} needs one main`);
    const [description = ''] = meta('description');
    assert.ok(description.length > 30 && description.length < 170, `${name} has a description of ${description.length}`);
    const canonical = tags(html, 'link').filter((tag) => attribute(tag, 'rel') === 'canonical');
    assert.deepEqual(canonical.map((tag) => attribute(tag, 'href')), [HOST + url]);
    assert.deepEqual(meta('og:url'), [HOST + url]);
    assert.deepEqual(meta('og:title'), [decoded(title)]);
    assert.deepEqual(meta('og:description'), [description]);
    assert.deepEqual(meta('og:image'), [`${HOST}${BASE}share.png`]);
    assert.ok(meta('og:image:alt')[0], `${name} does not describe its picture`);
  }
  assert.equal(new Set(pages.map(({ html }) => /<title>(.*?)<\/title>/.exec(html)?.[1])).size, pages.length);
  const picture = readFileSync(`${dist}/share.png`);
  assert.deepEqual([picture.readUInt32BE(16), picture.readUInt32BE(20)], [1200, 630]);
  assert.ok(picture.length < 300_000, 'Some services do not show a picture of more than 300 KB');
});

/** The names that GitHub gives to the headings of a page */
function headings(path: string): Set<string> {
  const page = readFileSync(`${repository}/${path}`, 'utf8').replace(/^```.*?^```/gms, '');
  const names = [...page.matchAll(/^#{1,6} (.+)$/gm)].map(([, title = '']) =>
    title
      .replace(/\[([^\]]+)\]\([^)]*\)/g, '$1')
      .toLowerCase()
      .replace(/[^\p{L}\p{N}_\- ]/gu, '')
      .trim()
      .replaceAll(' ', '-'),
  );
  return new Set(names);
}

test('every link opens something that exists', () => {
  const commits = new Set<string>();
  for (const { name, html } of pages) {
    const ids = new Map(pages.map((page) => [published(page.url), new Set(values(page.html, '[a-z][a-z0-9-]*', 'id'))]));
    for (const link of values(html, 'a', 'href')) {
      const [address = '', anchor = ''] = link.split('#');
      const [, kind, commit, path] = /^\/(blob|tree|commit)\/([0-9a-f]+)\/?(.*)$/.exec(address.replace(GITHUB, '')) ?? [];
      if (address === '' || address.startsWith(BASE)) {
        const target = address === '' ? name : published(address);
        assert.ok(files.includes(target), `${name} links to ${link}, which is not published`);
        assert.ok(!anchor || ids.get(target)?.has(anchor), `${name} links to ${link}, and nothing there has that name`);
      } else if (address.startsWith(GITHUB) && path !== undefined && kind !== 'commit') {
        commits.add(commit!);
        assert.ok(existsSync(`${repository}/${path}`), `${name} links to ${path}, which is not in the repository`);
        assert.ok(!anchor || headings(path).has(anchor), `${name} links to ${path}#${anchor}, and no heading has that name`);
      } else {
        assert.match(link, /^https:\/\/\w/, `${name} has the link ${link}`);
      }
    }
  }
  assert.equal(commits.size, 1, 'All receipts quote one commit');
  assert.match([...commits][0]!, /^[0-9a-f]{40}$/);
});

test('every number on a page is in the list of numbers, and opens its receipt', () => {
  type Entry = { text: string; forms: Record<string, string>; parts: { text: string }[] };
  const list = data<Record<string, Entry>>('numbers');
  const shown = ({ text, forms }: Entry) => [text, ...Object.values(forms)];
  const numbers = new Set(Object.values(list).flatMap((entry) => figures([...shown(entry), ...entry.parts.map(({ text }) => text)].join(' | '))));
  for (const { name, html } of pages) {
    const text = words(without(html, 'figure', 'table data-series'));
    for (const figure of figures(text)) assert.ok(numbers.has(figure), `${name} says ${figure}, which is not in numbers.json`);
    const opened = new Set<string>();
    for (const [, id = '', number = ''] of html.matchAll(/<button [^>]*class="number" popovertarget="receipt-(\w+)"[^>]*>(.*?)<\/button>/gs)) {
      opened.add(`receipt-${id}`);
      assert.ok(shown(list[id]!).includes(words(number).trim()), `${name} opens the receipt of ${id} from ${words(number)}`);
    }
    const receipts = tags(html, 'div').filter((tag) => attribute(tag, 'class') === 'receipt').map((tag) => attribute(tag, 'id')!);
    assert.deepEqual([...opened].sort(), receipts.sort(), `${name} has a receipt without a number, or a number without one`);
  }
  const home = pages.find(({ url }) => url === BASE)!;
  assert.ok(figures(words(without(home.html, 'figure', 'table data-series'))).length > 20, 'The test reads the page');
});

test('every value of a chart comes from the data behind it', () => {
  const thousands = (value: number) => String(value).replace(/\B(?=(\d{3})+$)/g, ',');
  const whole = (level: number) => `${Math.round(level * 100)}%`;
  const signed = (value: number) => (value < 0 ? '−' : '+') + Math.abs(value).toFixed(1) + '%';
  type Levels = Record<string, { yellow: number[]; green: number[] }>;
  const days = data<{ trips: number[]; months: { per_day: number; lowest: number }[]; windows: Levels; close: Levels }>('days');
  const levels = [...Object.values(days.windows), ...Object.values(days.close)];
  const numbers = Object.values(data<Record<string, { text: string; forms: Record<string, string> }>>('numbers'));
  const known = new Set([
    ...numbers.flatMap(({ text, forms }) => figures([text, ...Object.values(forms)].join(' | '))),
    ...days.months.flatMap(({ per_day, lowest }) => [thousands(per_day), thousands(lowest)]),
    ...levels.flatMap(({ yellow, green }) => [...yellow, ...green].map(whole)),
    ...data<{ change: number }[]>('months').map(({ change }) => signed(change)),
    ...data<{ all: number; counted: number; coverage: number }[]>('records').flatMap(({ all, counted, coverage }) => [
      thousands(all),
      thousands(counted),
      `${coverage.toFixed(1)}%`,
    ]),
    ...['100%', '50%'], // The two lines behind the bars of the question
  ]);
  for (const { name, html } of pages) {
    for (const [chart] of html.matchAll(/<figure\b.*?<\/figure>|<table data-series.*?<\/table>/gs)) {
      for (const figure of figures(words(chart))) assert.ok(known.has(figure), `A chart of ${name} says ${figure}`);
      if (chart.startsWith('<figure')) assert.match(chart, /<figcaption\b/, `A chart of ${name} has no caption`);
    }
    for (const label of values(html, '[a-z][a-z0-9-]*', 'aria-label')) assert.ok(label, `${name} has an empty label`);
    for (const tag of html.match(/<[^>]+role="img"[^>]*>/g) ?? []) assert.ok(attribute(tag, 'aria-label'), `${name}: ${tag}`);
    for (const tag of tags(html, 'img')) assert.ok(attribute(tag, 'alt') !== undefined, `${name}: ${tag}`);
  }
});

test('no page asks another host for anything', () => {
  for (const { name, html } of pages) {
    const loaded = [
      ...['img', 'script', 'source', 'iframe', 'video', 'audio', 'embed'].flatMap((tag) => values(html, tag, 'src')),
      ...tags(html, 'link').filter((tag) => attribute(tag, 'rel') !== 'canonical').flatMap((tag) => attribute(tag, 'href') ?? []),
    ];
    assert.ok(loaded.length > 2, `${name} loads its styles`);
    for (const url of loaded) assert.ok(url.startsWith(BASE) && files.includes(published(url)), `${name} loads ${url}`);
    for (const [, code = ''] of html.matchAll(/<script\b[^>]*>(.*?)<\/script>/gs)) assert.doesNotMatch(code, /https?:\/\//, name);
  }
  for (const name of files.filter((name) => /\.(css|js|svg)$/.test(name))) {
    const code = readFileSync(`${dist}/${name}`, 'utf8').replaceAll('http://www.w3.org/2000/svg', '');
    assert.doesNotMatch(code, /https?:\/\/|url\(["']?\/\//, name);
    for (const [, url = ''] of code.matchAll(/url\(["']?([^"')]+)/g)) {
      if (!url.startsWith('data:')) assert.ok(files.includes(published(posix.resolve(posix.dirname(BASE + name), url))), `${name} loads ${url}`);
    }
  }
});

test('the pages stay light', (context) => {
  const size = (content: string | Buffer) => gzipSync(content, { level: 9 }).length;
  const kilobytes = (bytes: number) => `${(bytes / 1024).toFixed(1)} KB`;
  const read = (url: string) => readFileSync(`${dist}/${published(url)}`);

  /** A script and everything that it imports */
  const scripts = (url: string, seen = new Set<string>()): Set<string> => {
    if (seen.has(url)) return seen;
    seen.add(url);
    const imports = read(url).toString().matchAll(/(?:from|import)\s*\(?["'`](\.[^"'`]+)["'`]/g);
    for (const [, path = ''] of imports) scripts(posix.resolve(posix.dirname(url), path), seen);
    return seen;
  };

  const fonts = files.filter((name) => name.endsWith('.woff2')).reduce((sum, name) => sum + statSync(`${dist}/${name}`).size, 0);
  assert.ok(fonts < 120 * 1024, `The fonts have ${kilobytes(fonts)}`);
  context.diagnostic(`fonts ${kilobytes(fonts)}`);
  for (const { name, url, html } of pages) {
    const written = [...html.matchAll(/<script\b(?![^>]*\ssrc=)[^>]*>(.*?)<\/script>/gs)].map(([, code = '']) => size(code));
    const loaded = new Set(values(html, 'script', 'src').flatMap((url) => [...scripts(url)]));
    const script = [...written, ...[...loaded].map((url) => size(read(url)))].reduce((sum, bytes) => sum + bytes, 0);
    const styles = tags(html, 'link').filter((tag) => attribute(tag, 'rel') === 'stylesheet').map((tag) => size(read(attribute(tag, 'href')!)));
    const style = styles.reduce((sum, bytes) => sum + bytes, 0);
    context.diagnostic(`${url.slice(BASE.length) || 'home'}: page ${kilobytes(size(html))}, styles ${kilobytes(style)}, scripts ${kilobytes(script)}`);
    assert.ok(script < (url === BASE ? 30 : 15) * 1024, `${name} has ${kilobytes(script)} of scripts`);
  }
});
