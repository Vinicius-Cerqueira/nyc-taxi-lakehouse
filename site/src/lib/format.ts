/** Write the values of a series as data/build.py writes the numbers of the list. */
export const count = (value: number) => value.toLocaleString('en-US');
export const share = (level: number) => `${Math.round(level * 100)}%`;
export const change = (percent: number) => `${percent < 0 ? '−' : '+'}${Math.abs(percent).toFixed(1)}%`;
