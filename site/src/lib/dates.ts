const format = (options: Intl.DateTimeFormatOptions) => {
  const formatter = new Intl.DateTimeFormat('en-US', { timeZone: 'UTC', ...options });
  return (day: Date) => formatter.format(day);
};

/** The day that is some days after another one. */
export const dayAfter = (first: string, days: number) => new Date(Date.parse(first) + days * 864e5);

export const shortDay = format({ month: 'short', day: 'numeric' });
export const longDay = format({ month: 'long', day: 'numeric', year: 'numeric' });
const longMonth = format({ month: 'long', year: 'numeric' });

/** Write 2023-09 as September 2023. */
export const monthOf = (month: string) => longMonth(new Date(`${month}-01`));
