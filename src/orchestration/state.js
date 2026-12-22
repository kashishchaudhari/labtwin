// Campaign and run state machines (contracts/state_machine.json). Services publish
// every transition they own on lab.state; an illegal transition throws, because it
// means a service has lost track of what it is doing.
import SM from '../../contracts/state_machine.json' with { type: 'json' };

export { SM };

export function isLegal(entity, from, to) {
  return (SM[entity].transitions[from] ?? []).includes(to);
}

export function transition(bus, { entity, id, from, to, campaignId, tenant = null, eventTime, reason = null, extra = {} }) {
  if (!isLegal(entity, from, to)) throw new Error(`illegal ${entity} transition ${id}: ${from} -> ${to}`);
  bus.publish('lab.state', id, eventTime, {
    entity, id, campaign_id: campaignId, tenant, from, to, at_ms: Date.now(), reason, ...extra,
  });
  return to;
}
