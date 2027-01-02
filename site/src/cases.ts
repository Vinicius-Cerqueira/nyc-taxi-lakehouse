/** The cases, in reading order. The home, the page of each case and the link to the next one use this list. */
export const cases = [
  {
    slug: 'missing-days',
    title: 'The file that passed every check',
    standfirst: 'A faithful copy of an incomplete source is still incomplete.',
  },
  {
    slug: 'the-filter',
    title: 'The filter you may have used',
    standfirst: 'A row can be useless for one question and right for another.',
  },
  {
    slug: 'two-dollars',
    title: 'Two dollars on March 31',
    standfirst: 'A correction in one file can change a month that was already closed.',
  },
] as const;

export type Slug = (typeof cases)[number]['slug'];

export function caseOf(slug: Slug) {
  const number = cases.findIndex((item) => item.slug === slug);
  return { ...cases[number]!, next: cases[(number + 1) % cases.length]! };
}
