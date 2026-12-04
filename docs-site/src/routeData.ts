// The HTTP API group (starlight-openapi's, built by its own route middleware) also holds the index's pages listed
// under "HTTP API" in docs/README.md (the full route list): this runs around the plugin's middleware and adds them
// after the group's "Overview", opening the groups above a page when it is the current one.
import { defineRouteMiddleware } from '@astrojs/starlight/route-data';
import site from '../generated/site.json';

type Entry = { type: 'link' | 'group'; label: string; href?: string; isCurrent?: boolean; collapsed?: boolean;
  entries?: Entry[]; badge?: undefined; attrs?: Record<string, string> };

const extra: { label: string; slug: string }[] = site.apiPages ?? [];

export const onRequest = defineRouteMiddleware(async (context, next) => {
  await next(); // the plugin's middleware has built the API group by now
  if (extra.length === 0) return;
  const here = context.url.pathname.replace(/\/?$/, '/');
  const visit = (entries: Entry[]): boolean => {
    let current = false;
    for (const entry of entries) {
      if (entry.type !== 'group') continue;
      const overview = entry.entries?.findIndex((e) => e.type === 'link' && e.label === 'Overview' && e.href?.endsWith('/api/'));
      if (entry.label === 'HTTP API' && overview !== undefined && overview >= 0) {
        const links: Entry[] = extra.map(({ label, slug }) => {
          const href = `${site.base}/${slug}/`;
          return { type: 'link', label, href, isCurrent: here === href, badge: undefined, attrs: {} };
        });
        entry.entries!.splice(overview + 1, 0, ...links);
      }
      if (visit(entry.entries ?? []) || entry.entries?.some((e) => e.type === 'link' && e.isCurrent)) {
        entry.collapsed = false;
        current = true;
      }
    }
    return current;
  };
  visit(context.locals.starlightRoute.sidebar as Entry[]);
});
