import assert from 'node:assert/strict';
import { test } from 'node:test';
import { defaultScenario, isFinished, startSimulation, stepSimulation } from '../src/features/documentation/simulation';

test('retained cursor spends the rest of a funded visit without adding credit', () => {
  let state = startSimulation(defaultScenario);
  state = stepSimulation(state);
  assert.equal(state.history[0].queue, 'A');
  state = stepSimulation(state);
  assert.equal(state.history[0].queue, 'B');
  assert.equal(state.history[0].quantum, 2);
  assert.equal(state.history[0].retain, true);
  state = stepSimulation(state);
  assert.equal(state.history[0].queue, 'B');
  assert.equal(state.history[0].quantum, 0);
  assert.equal(state.history[0].next, 'C');
  state = stepSimulation(state);
  assert.equal(state.history[0].kind, 'credit');
  assert.equal(state.queues[2].deficit, 1);
});

test('held work gets no credit and does not prevent other queues from draining in FIFO order', () => {
  const scenario = {
    ...defaultScenario,
    queues: [
      { id: 'A', weight: 1, costs: [1], held: true },
      { id: 'B', weight: 1, costs: [3, 1], held: false },
    ],
  };
  let state = startSimulation(scenario);
  const claimed = [];
  for (let i = 0; i < 12 && !isFinished(state); i++) {
    state = stepSimulation(state);
    const event = state.history[0];
    if (event.kind === 'claim') claimed.push(event.cost);
  }
  assert.deepEqual(claimed, [3, 1]);
  assert.equal(state.queues[0].deficit, 0);
  assert.equal(state.queues[1].deficit, 0);
  assert.equal(isFinished(state), true);
});
