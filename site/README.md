# The site

Static pages about this lakehouse, built with Astro. They need Node 24 and Python 3.12, and nothing of Databricks.

```bash
cd site
npm ci
npm run dev      # http://localhost:4321/nyc-taxi-lakehouse/
npm run check    # types
npm test         # builds the pages, then checks numbers, links, hosts and weight
```

## Where the numbers come from

No number is typed. [numbers.toml](data/numbers.toml) says where the repository has each one: a cell of a page, a sentence, a CSV or a JSON file. `npm run data` reads them and writes `src/data/`, which is committed. It stops when a source moved.

So after a change in `analysis/`, `docs/` or `config/`, run `npm run data` and commit the result. A test fails until then. `npm run share` draws `public/share.png` again from the same data.

The page "How it was built" shows `docs/how-this-was-built.md`, and exists when that file does.

## Publish

Run the [site workflow](../.github/workflows/site.yml) by hand from `main`, with its box checked. Nothing else publishes. GitHub Pages must take its pages from GitHub Actions.
