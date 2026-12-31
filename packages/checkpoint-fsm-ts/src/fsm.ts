import { ZERO_USAGE, type BudgetUsage } from "./budget.js";

export type TransitionMatrix<P extends string> = {
  readonly [K in P]: readonly P[];
};

export type NonTerminalPhase<M extends Record<string, readonly string[]>> = {
  [K in keyof M]: M[K] extends readonly [] ? never : K;
}[keyof M] &
  string;

export interface StepOutput<S, Ef> {
  readonly state: S;
  readonly effects: readonly Ef[];
}

export function stepOutput<S, Ef>(state: S, effects: readonly Ef[]): StepOutput<S, Ef> {
  return { state, effects };
}

export function assertNever(value: never): never {
  throw new Error(`Unhandled variant: ${JSON.stringify(value)}`);
}

export type PhaseHandlers<
  P extends string,
  S extends { readonly phase: P },
  Ev,
  Ef,
  M extends TransitionMatrix<P>,
> = {
  readonly [K in NonTerminalPhase<M>]: (
    state: Extract<S, { readonly phase: K }>,
    event: Ev,
  ) => StepOutput<Extract<S, { readonly phase: M[K][number] }>, Ef>;
};

export interface Workflow<
  P extends string = string,
  S extends { readonly phase: P } = { readonly phase: P },
  Ev = unknown,
  Ef = unknown,
> {
  readonly name: string;
  readonly stateSchemaVersion: number;
  readonly phases: readonly P[];
  readonly matrix: TransitionMatrix<P>;
  initialState(): S;
  isTerminal(phase: P): boolean;
  estimateEffect(effect: Ef): BudgetUsage;
  step(state: S, event: Ev): StepOutput<S, Ef>;
  checkInvariants(state: S): string | null;
}

export interface WorkflowDefinition<
  P extends string,
  S extends { readonly phase: P },
  Ev,
  Ef,
  M extends TransitionMatrix<P>,
> {
  readonly name: string;
  readonly stateSchemaVersion?: number;
  readonly phases: readonly P[];
  readonly matrix: M;
  initialState(): S;
  readonly handlers: PhaseHandlers<P, S, Ev, Ef, M>;
  estimateEffect?: (effect: Ef) => BudgetUsage;
  checkInvariants(state: S): string | null;
}

export class TransitionRejectedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "TransitionRejectedError";
  }
}

export class InvariantViolationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "InvariantViolationError";
  }
}

export function defineWorkflow<
  P extends string,
  S extends { readonly phase: P },
  Ev,
  Ef,
  M extends TransitionMatrix<P>,
>(def: WorkflowDefinition<P, S, Ev, Ef, M>): Workflow<P, S, Ev, Ef> {
  const stateSchemaVersion = def.stateSchemaVersion ?? 1;
  if (!Number.isInteger(stateSchemaVersion) || stateSchemaVersion < 1 || stateSchemaVersion > 0xffffffff) {
    throw new Error(`stateSchemaVersion must be an integer >= 1, got ${stateSchemaVersion}`);
  }
  const handlerMap = def.handlers as unknown as Record<string, (state: S, event: Ev) => StepOutput<S, Ef>>;
  return {
    name: def.name,
    stateSchemaVersion,
    phases: def.phases,
    matrix: def.matrix,
    initialState: () => def.initialState(),
    isTerminal: (phase: P) => (def.matrix[phase]?.length ?? 0) === 0,
    estimateEffect: (effect: Ef) => (def.estimateEffect ? def.estimateEffect(effect) : ZERO_USAGE),
    step: (state: S, event: Ev): StepOutput<S, Ef> => {
      const fn = Object.hasOwn(handlerMap, state.phase) ? handlerMap[state.phase] : undefined;
      if (!fn) {
        throw new TransitionRejectedError(`No transition handler for terminal phase '${state.phase}'`);
      }
      try {
        return fn(state, event);
      } catch (err) {
        if (err instanceof TransitionRejectedError) throw err;
        throw new TransitionRejectedError(err instanceof Error ? err.message : String(err));
      }
    },
    checkInvariants: (state: S) => def.checkInvariants(state),
  };
}

function bfs<P extends string>(seeds: readonly P[], adj: Map<P, P[]>): Set<P> {
  const seen = new Set<P>(seeds);
  const q: P[] = [...seeds];
  while (q.length > 0) {
    const cur = q.shift()!;
    for (const next of adj.get(cur) ?? []) {
      if (!seen.has(next)) {
        seen.add(next);
        q.push(next);
      }
    }
  }
  return seen;
}

export function validateGraph<P extends string, S extends { readonly phase: P }, Ev, Ef>(
  wf: Workflow<P, S, Ev, Ef>,
): void {
  if (!Number.isInteger(wf.stateSchemaVersion) || wf.stateSchemaVersion < 1 || wf.stateSchemaVersion > 0xffffffff) {
    throw new Error(`workflow stateSchemaVersion must be >= 1, got ${wf.stateSchemaVersion}`);
  }
  if (wf.phases.length === 0) throw new Error("workflow declares no phases");
  const terminals = wf.phases.filter((p) => wf.isTerminal(p));
  if (terminals.length === 0) throw new Error("workflow declares no terminal phases");

  const fwd = new Map<P, P[]>();
  const rev = new Map<P, P[]>();
  for (const from of wf.phases) {
    const targets = wf.matrix[from] ?? [];
    if (wf.isTerminal(from) && targets.length > 0) {
      throw new Error(`terminal phase '${from}' has outgoing edge`);
    }
    for (const to of targets) {
      fwd.set(from, [...(fwd.get(from) ?? []), to]);
      rev.set(to, [...(rev.get(to) ?? []), from]);
    }
  }

  const seenFwd = bfs([wf.initialState().phase], fwd);
  const seenRev = bfs(terminals, rev);
  for (const p of wf.phases) {
    if (!seenFwd.has(p)) throw new Error(`phase '${p}' unreachable from initial phase`);
    if (!wf.isTerminal(p) && !seenRev.has(p)) {
      throw new Error(`non-terminal phase '${p}' cannot reach any terminal phase`);
    }
  }
}

export function executePureStep<P extends string, S extends { readonly phase: P }, Ev, Ef>(
  wf: Workflow<P, S, Ev, Ef>,
  state: S,
  event: Ev,
): StepOutput<S, Ef> {
  const from = state.phase;
  const out = wf.step(state, event);
  const allowed = wf.matrix[from] ?? [];
  if (!allowed.includes(out.state.phase)) {
    throw new TransitionRejectedError(`illegal transition '${from}' -> '${out.state.phase}'`);
  }
  const invErr = wf.checkInvariants(out.state);
  if (invErr !== null) {
    throw new InvariantViolationError(invErr);
  }
  return out;
}
