// The docs site (roadmap M6-04, decision 124): Starlight over the pages `prep.py` writes from docs/.
// `make docs-site` runs prep, then this build, into dist/.
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import mermaid from 'astro-mermaid';
import starlightLinksValidator from 'starlight-links-validator';
import starlightOpenAPI, { openAPISidebarGroups } from 'starlight-openapi';

// prep.py's output: the version, its base (/1.0) and the sidebar from docs/README.md
const site = JSON.parse(readFileSync(new URL('./generated/site.json', import.meta.url), 'utf8'));

// The HTTP API's stable reference opens the Reference group, collapsed; a version whose index has no Reference group
// (an older tag's docs) shows it last, as before
// (prep.py takes the index's "HTTP API" sub-group out of the sidebar as `apiPages`; src/routeData.ts puts them in
// the plugin's group, after its Overview)
const reference = site.sidebar.find((group) => group.label === 'Reference');
const sidebar = reference
  ? site.sidebar.map((group) => (group === reference ? { ...group, items: [...openAPISidebarGroups, ...group.items] } : group))
  : [...site.sidebar, ...openAPISidebarGroups];

// A merged or moved page's old URL (prep.py's REDIRECTS, under this version's base) gets a page that sends the reader
// on, keeping the old link's #anchor: the merged pages kept their headings, so /1.0/vs-vector-store/#using-both lands on
// the same section of What is ReceiptDB. Without one it goes to the target's own anchor; without script, a refresh.
const redirectPages = {
  name: 'receiptdb-redirects',
  hooks: {
    'astro:build:done': ({ dir }) => {
      for (const [from, to] of Object.entries(site.redirects ?? {})) {
        const [path, anchor = ''] = to.split('#');
        const fallback = anchor ? `#${anchor}` : '';
        const out = new URL(`.${from}`, dir);
        mkdirSync(out, { recursive: true });
        writeFileSync(new URL('index.html', out), `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Moved: ${path}</title><meta name="robots" content="noindex">
<link rel="canonical" href="https://docs.receiptdb.ai${path}">
<script>location.replace(${JSON.stringify(path)} + (location.hash || ${JSON.stringify(fallback)}));</script>
<noscript><meta http-equiv="refresh" content="0;url=${path}${fallback}"></noscript></head>
<body><a href="${path}${fallback}">This page moved to ${path}${fallback}</a></body></html>
`);
      }
    },
  },
};

export default defineConfig({
  site: 'https://docs.receiptdb.ai',
  base: site.base,
  integrations: [
    redirectPages,
    mermaid(),
    starlight({
      title: 'ReceiptDB',
      // receiptdb.ai's wordmark: the receipt mark (site/receiptdb/index.html's) beside the name
      logo: { dark: './src/assets/mark.svg', light: './src/assets/mark-light.svg', alt: '' },
      description: 'Every AI answer, with a receipt.',
      favicon: '/favicon.svg',
      customCss: ['./src/styles/receiptdb.css'],
      routeMiddleware: './src/routeData.ts',
      social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/counterfoillabs/receiptdb' }],
      plugins: [
        // the links validator gates the version being released; an older tag's docs (prep --lenient) build without it
        ...(site.strict === false ? [] : [starlightLinksValidator({ errorOnLocalLinks: false })]),
        starlightOpenAPI([{ base: 'api', schema: './generated/openapi.json', sidebar: { label: 'HTTP API', collapsed: true } }]),
      ],
      sidebar,
    }),
  ],
});
