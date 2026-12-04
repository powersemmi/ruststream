export const site = (crate: string) => `https://powersemmi.github.io/${crate}/`;

/** The documentation sites of every crate that implements the broker, the primary one first. */
export function brokerLinks(broker: {
  crate: string;
  deviceCrate?: string;
}): {crate: string; href: string}[] {
  const crates = broker.deviceCrate ? [broker.crate, broker.deviceCrate] : [broker.crate];
  return crates.map((crate) => ({crate, href: site(crate)}));
}
