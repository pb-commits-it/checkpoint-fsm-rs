import {
  assertNever,
  defineWorkflow,
  stepOutput,
  type TransitionMatrix,
} from "../src/index.js";

type Phase = "Intake" | "Working" | "Completed" | "Failed";

type State =
  | { readonly phase: "Intake"; readonly task: string }
  | { readonly phase: "Working"; readonly task: string; readonly attempt: number }
  | { readonly phase: "Completed"; readonly task: string; readonly output: string }
  | { readonly phase: "Failed"; readonly task: string; readonly reason: string };

type Event =
  | { readonly type: "Start"; readonly task: string }
  | { readonly type: "Done"; readonly output: string }
  | { readonly type: "Fail"; readonly reason: string };

type Effect = { readonly type: "Run"; readonly attempt: number };

const MATRIX = {
  Intake: ["Working"],
  Working: ["Working", "Completed", "Failed"],
  Completed: [],
  Failed: [],
} as const satisfies TransitionMatrix<Phase>;

// Positive case: every non-terminal phase returns ONLY phases in MATRIX[phase],
// and every event variant is exhaustively handled via assertNever.
export const validWorkflow = defineWorkflow<Phase, State, Event, Effect, typeof MATRIX>({
  name: "typecheck-valid",
  phases: ["Intake", "Working", "Completed", "Failed"],
  matrix: MATRIX,
  initialState: () => ({ phase: "Intake", task: "" }),
  handlers: {
    Intake: (_state, event) => {
      switch (event.type) {
        case "Start":
          return stepOutput({ phase: "Working", task: event.task, attempt: 1 }, [
            { type: "Run", attempt: 1 },
          ]);
        case "Done":
        case "Fail":
          throw new Error(`unexpected ${event.type}`);
        default:
          return assertNever(event);
      }
    },
    Working: (state, event) => {
      switch (event.type) {
        case "Start":
          return stepOutput(
            { phase: "Working", task: state.task, attempt: state.attempt + 1 },
            [{ type: "Run", attempt: state.attempt + 1 }],
          );
        case "Done":
          return stepOutput({ phase: "Completed", task: state.task, output: event.output }, []);
        case "Fail":
          return stepOutput({ phase: "Failed", task: state.task, reason: event.reason }, []);
        default:
          return assertNever(event);
      }
    },
  },
  checkInvariants: () => null,
});

// Negative case 1: Illegal transition from Intake directly to Completed MUST fail tsc!
export const illegalJumpWorkflow = defineWorkflow<Phase, State, Event, Effect, typeof MATRIX>({
  name: "illegal-jump",
  phases: ["Intake", "Working", "Completed", "Failed"],
  matrix: MATRIX,
  initialState: () => ({ phase: "Intake", task: "" }),
  handlers: {
    // @ts-expect-error Intake may only transition to Working, NOT Completed!
    Intake: () => stepOutput({ phase: "Completed", task: "x", output: "cheat" }, []),
    Working: (state) => stepOutput({ phase: "Failed", task: state.task, reason: "no" }, []),
  },
  checkInvariants: () => null,
});

// Negative case 2: Missing non-terminal phase handler (Working) MUST fail tsc!
export const missingPhaseWorkflow = defineWorkflow<Phase, State, Event, Effect, typeof MATRIX>({
  name: "missing-phase",
  phases: ["Intake", "Working", "Completed", "Failed"],
  matrix: MATRIX,
  initialState: () => ({ phase: "Intake", task: "" }),
  // @ts-expect-error Property 'Working' is missing in handlers!
  handlers: {
    Intake: () => stepOutput({ phase: "Working", task: "x", attempt: 1 }, []),
  },
  checkInvariants: () => null,
});

// Negative case 3: Unhandled event variant inside switch MUST fail assertNever!
export function nonExhaustiveEvent(event: Event): string {
  switch (event.type) {
    case "Start":
      return event.task;
    case "Done":
      return event.output;
    default:
      // @ts-expect-error 'Fail' variant is not handled before assertNever!
      return assertNever(event);
  }
}
