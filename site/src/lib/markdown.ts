import { posix } from 'node:path';
import { fileLink } from './repository';

export interface Section {
  id: string;
  title: string;
  html: string;
}

/** Give each cell the name of its column. On a small screen the cells stand below each other, without the header. */
function namedCells(table: string): string {
  const names = [...table.matchAll(/<th\b[^>]*>(.*?)<\/th>/gs)].map(([, name]) => name);
  return table.replace(/<tr>.*?<\/tr>/gs, (row) => {
    let column = 0;
    return row.replace(/<td\b/g, () => `<td data-name="${names[column++]}"`);
  });
}

/** Cut a page of the repository at its headings. Its links open the files as they were in the commit of the build. */
export function cut(page: string, path: string): { title: string; lead: string; sections: Section[] } {
  const folder = posix.dirname(path);
  const html = page
    .replace(/href="(?!https?:|#)([^"#]+)#?([^"]*)"/g, (_, file: string, anchor: string) => {
      return `href="${fileLink(posix.join(folder, file), anchor)}"`;
    })
    .replace(/<table>.*?<\/table>/gs, namedCells);
  const [first = '', ...parts] = html.split(/(?=<h2\b)/);
  const title = /<h1\b[^>]*>(.*?)<\/h1>/s.exec(first)?.[1];
  if (!title) throw new Error(`${path} has no title`);
  return {
    title,
    // The first line of a page links to its neighbors on GitHub. The site has its own header for that.
    lead: first.replace(/^.*?<\/h1>\s*(<p><a\b.*?<\/p>)?/s, ''),
    sections: parts.map((part) => {
      const [, id = '', title = '', html = ''] = /^<h2 id="([^"]*)">(.*?)<\/h2>(.*)$/s.exec(part) ?? [];
      return { id, title, html };
    }),
  };
}
