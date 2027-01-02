import { execFileSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { settings } from '../settings';

/** The commit of the build. A receipt without it could not say which version of a page it quotes. */
export const commit = process.env.GITHUB_SHA ?? execFileSync('git', ['rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
export const shortCommit = commit.slice(0, 7);

/** npm runs every command in site/, so the repository is one folder up. */
export const has = (path: string) => existsSync(resolve('..', path));

/** Link a file of the repository as it was in this commit. A file that is not there stops the build. */
export function fileLink(path: string, anchor = ''): string {
  if (!has(path)) throw new Error(`The site links to ${path}, which is not in the repository`);
  return `${settings.repository}/blob/${commit}/${path}${anchor && `#${anchor}`}`;
}
