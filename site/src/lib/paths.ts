/** Link a page of the site below its base path. */
export const page = (path = '') => `${import.meta.env.BASE_URL.replace(/\/$/, '')}/${path}`;
