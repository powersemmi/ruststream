import fs from 'node:fs';
import path from 'node:path';
import {describe, expect, it} from 'vitest';
import {redirects} from './redirects';

const docsRs = 'https://docs.rs/ruststream/0.8/';
const docsRoot = path.resolve(__dirname, '../docs');
const moved = redirects(docsRs);

// The page a site address is built from, if there is one: `a/b/` comes from `a/b.md` or
// `a/b/index.md`. A page no locale translated is served from the English file, so an address
// with an English page exists in every language.
function page(address: string): string | undefined {
  const relative = address.replace(/^\/|\/$/g, '');
  return [`${relative}.md`, `${relative}/index.md`, `${relative}.mdx`, `${relative}/index.mdx`]
    .map((file) => path.join(docsRoot, file))
    .find((file) => fs.existsSync(file));
}

describe('redirects', () => {
  it('sends the entry pages to their homes in Guides and Architecture', () => {
    expect(moved['getting-started/installation']).toBe('/guides/getting-started/installation/');
    expect(moved['getting-started/quickstart']).toBe('/guides/getting-started/quickstart/');
    expect(moved['getting-started/tutorial']).toBe('/guides/getting-started/tutorial/');
    expect(moved.benchmarks).toBe('/architecture/benchmarks/');
  });

  it('sends a component page that a category took over to the category', () => {
    expect(moved['components/application/app']).toBe('/components/application/');
  });

  it('sends the runtime pages to the Runtimes category', () => {
    const application = 'components/application';
    const compio = '/components/runtimes/compio';
    const embassy = '/components/runtimes/embassy';
    const runtimePages: Record<string, string> = {
      [`${application}/compio-runtime`]: `${compio}/`,
      [`${application}/compio-runtime/placement`]: `${compio}/subscribers/dispatch/threads/`,
      [`${application}/testing/compio-app`]: `${compio}/application/testing/`,
      [`${application}/embedded-runtime`]: `${embassy}/`,
      [`${application}/embedded-runtime/capacities`]: `${embassy}/capacities/`,
      [`${application}/embedded-runtime/retries`]: `${embassy}/subscribers/messages/retry-after/`,
      [`${application}/embedded-runtime/batches`]: `${embassy}/subscribers/batches/`,
      [`${application}/testing/embedded-app`]: `${embassy}/application/testing/`,
      'components/memory/local': `${embassy}/memory/local/`,
    };
    for (const [from, to] of Object.entries(runtimePages)) {
      expect(moved[from], from).toBe(to);
    }
  });

  it('sends the API reference page to the rustdoc of the version built', () => {
    expect(moved.reference).toBe('https://docs.rs/ruststream/0.8/ruststream/');
  });

  it('keeps the guides that moved to docs.rs where they went', () => {
    expect(moved['guides/routing']).toBe(
      'https://docs.rs/ruststream/latest/ruststream/runtime/index.html#routing',
    );
    expect(moved['guides/templates']).toBe(
      'https://docs.rs/ruststream/latest/ruststream/runtime/cli/index.html#templates-a-broker-crate-ships',
    );
  });

  it('sends the broker-author pages to their rustdoc homes on docs.rs', () => {
    const rustdoc = 'https://docs.rs/ruststream/latest/ruststream';
    expect(moved['broker-authors']).toBe(`${rustdoc}/trait.Broker.html`);
    expect(moved['broker-authors/conformance']).toBe(`${rustdoc}/conformance/index.html`);
    expect(moved['broker-authors/templates']).toBe(
      `${rustdoc}/runtime/cli/index.html#templates-a-broker-crate-ships`,
    );
    expect(moved['broker-authors/example-nats']).toBe(
      'https://docs.rs/ruststream-nats/latest/ruststream_nats/',
    );
  });

  it('points every address on the site at a page the build has', () => {
    const internal = Object.entries(moved).filter(([, to]) => to.startsWith('/'));
    expect(internal.length).toBeGreaterThan(0);
    for (const [from, to] of internal) {
      expect(page(to), `${from} -> ${to}`).toBeDefined();
    }
  });

  it('never writes over a page: an old address has no page of its own', () => {
    for (const from of Object.keys(moved)) {
      expect(page(from), from).toBeUndefined();
    }
  });
});
