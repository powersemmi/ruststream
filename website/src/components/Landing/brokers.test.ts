import {describe, expect, it} from 'vitest';
import {brokerLinks} from './brokerLinks';

describe('brokerLinks', () => {
  it('gives the MQTT card one documentation link per crate', () => {
    const mqtt = {crate: 'ruststream-rumqttc', deviceCrate: 'ruststream-rust-mqtt'};
    expect(brokerLinks(mqtt)).toEqual([
      {crate: 'ruststream-rumqttc', href: 'https://powersemmi.github.io/ruststream-rumqttc/'},
      {crate: 'ruststream-rust-mqtt', href: 'https://powersemmi.github.io/ruststream-rust-mqtt/'},
    ]);
  });

  it('gives a one-crate broker its single link', () => {
    const nats = {crate: 'ruststream-nats'};
    expect(brokerLinks(nats)).toHaveLength(1);
  });
});
