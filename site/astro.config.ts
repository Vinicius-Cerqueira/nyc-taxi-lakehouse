import mdx from '@astrojs/mdx';
import { defineConfig } from 'astro/config';

export default defineConfig({
  site: 'https://vinicius-cerqueira.github.io',
  base: '/nyc-taxi-lakehouse',
  trailingSlash: 'always',
  integrations: [mdx()],
  // The default of Astro 7 drops the space between a word and a number on the next line.
  compressHTML: true,
  devToolbar: { enabled: false },
});
