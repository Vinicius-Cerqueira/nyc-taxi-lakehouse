/** Draw public/share.png, the picture that a link to this site shows: npm run share
 *
 * It has the h1 of the home and the first year of its strip, from the same data. At this size 1,400 days would be thinner
 * than a pixel, and the gap would be gone in a small preview. sharp and fontkitten come with Astro. They cannot read the
 * weights of the variable font, so the outlines of the letters come from single weights of the same family. */
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { create } from 'fontkitten';
import sharp from 'sharp';
import { settings } from '../src/settings.ts';

const WIDTH = 1200;
const HEIGHT = 630;
const SIDE = 60;
const STRIP = 280;

const site = resolve(import.meta.dirname, '..');
const days: { first: string; trips: number[] } = JSON.parse(readFileSync(`${site}/src/data/days.json`, 'utf8'));
const year = days.trips.slice(0, (Date.parse('2024-01-01') - Date.parse(days.first)) / 864e5);
const top = Math.max(...year);
// Each line starts on a whole pixel and leaves one dark pixel before the next, or the yellow would look gray.
const edge = (n: number) => Math.round((WIDTH * n) / year.length);
const strip = year
  .map((trips, n) => `M${edge(n)} ${HEIGHT}V${HEIGHT - Math.round((STRIP * trips) / top)}h${edge(n + 1) - edge(n) - 1}V${HEIGHT}z`)
  .join('');

/** Draw a line of text as outlines, so the picture is the same on a computer without the font. */
function words(text: string, weight: 700 | 900, size: number, baseline: number): string {
  const font = create(readFileSync(`${site}/node_modules/@fontsource/overpass/files/overpass-latin-${weight}-normal.woff2`));
  if (!('glyphsForString' in font)) throw new Error('This file has more than one font');
  const scale = size / font.unitsPerEm;
  let left = SIDE;
  return font
    .glyphsForString(text)
    .map((glyph) => {
      const outline = glyph.path.scale(scale, -scale).translate(left, baseline).toSVG();
      left += glyph.advanceWidth * scale - 0.022 * size;
      return outline;
    })
    .join('');
}

const [first = '', second = ''] = settings.headline;
const letters = words(settings.name, 700, 28, 74) + words(first, 900, 95, 198) + words(second, 900, 95, 289);
const picture = `<svg xmlns="http://www.w3.org/2000/svg" width="${WIDTH}" height="${HEIGHT}">
<rect width="100%" height="100%" fill="#14171a"/><path fill="#fff" d="${letters}"/><path fill="#f5b800" d="${strip}"/></svg>`;
await sharp(Buffer.from(picture)).png({ palette: true }).toFile(`${site}/public/share.png`);
