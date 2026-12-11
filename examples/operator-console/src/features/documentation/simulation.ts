type QueueScenario = { id: string; weight: number; costs: number[]; held: boolean };

export type Scenario = { baseQuantum: number; maxDeficit: number; queues: QueueScenario[] };

type SimulatedQueue = QueueScenario & { deficit: number; claimed: number; spent: number };

export type SimulationEvent = {
  step: number; queue: string; cost: number; quantum: number; credit: number;
  deficit: number; kind: 'held' | 'claim' | 'credit'; retain: boolean; next: string;
};

type Simulation = Omit<Scenario, 'queues'> & {
  queues: SimulatedQueue[]; cursor: number; funded: boolean; step: number; history: SimulationEvent[];
};

export const defaultScenario: Scenario = {
  baseQuantum: 1,
  maxDeficit: 8,
  queues: [
    { id: 'A', weight: 1, costs: [1, 1, 1, 1], held: false },
    { id: 'B', weight: 2, costs: [1, 1, 1, 1], held: false },
    { id: 'C', weight: 1, costs: [3, 1, 2], held: false },
  ],
};

export function startSimulation(scenario: Scenario): Simulation {
  const queues = scenario.queues.map(queue => ({
    ...queue, deficit: 0, claimed: 0, spent: 0,
  }));
  return { ...scenario, queues, cursor: 0, funded: false, step: 0, history: [] };
}

export function isFinished(state: { queues: readonly QueueScenario[] }): boolean {
  return !state.queues.some(queue => queue.costs.length && !queue.held);
}

export function stepSimulation(state: Simulation): Simulation {
  if (isFinished(state)) return state;
  const { cursor } = state;
  const queue = state.queues[cursor];
  const [cost, ...remaining] = queue.costs;
  const quantum = queue.held || state.funded ? 0 : state.baseQuantum * queue.weight;
  const credit = Math.min(state.maxDeficit, queue.deficit + quantum);
  const claimed = !queue.held && credit >= cost;
  const costs = claimed ? remaining : queue.costs;
  const deficit = costs.length ? credit - (claimed ? cost : 0) : 0;
  const retain = claimed && costs.length > 0 && deficit >= costs[0];
  const queues = state.queues.map((value, index) => index === cursor ? {
    ...queue, costs, deficit,
    claimed: queue.claimed + Number(claimed), spent: queue.spent + (claimed ? cost : 0),
  } : value);
  const step = state.step + 1;
  let next = cursor;
  if (!retain && !isFinished({ queues })) {
    do {
      next = (next + 1) % queues.length;
    } while (!queues[next].costs.length);
  }
  const event: SimulationEvent = {
    step, queue: queue.id, cost, quantum, credit, deficit,
    kind: queue.held ? 'held' : claimed ? 'claim' : 'credit',
    retain, next: queues[next].id,
  };
  return { ...state, queues, cursor: next, funded: retain, step, history: [event, ...state.history].slice(0, 12) };
}
