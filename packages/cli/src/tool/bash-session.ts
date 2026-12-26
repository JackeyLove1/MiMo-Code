import { randomUUID } from "node:crypto"
import { Cause, Effect, Exit, Fiber } from "effect"
import { registerDisposer } from "@/effect/instance-registry"
import { Instance } from "@/project/instance"
import { getToolResultMetadata } from "./result-error"
import { RecoverableError } from "./recoverable"
import type * as Tool from "./tool"

export type Result = Tool.ExecuteResult<{
  exit: number | null
  output: string
  description: string
  truncated: boolean
  outputPath?: string
  signal?: NodeJS.Signals
  emptyOutput?: boolean
  status?: "running" | "completed" | "terminated"
  session_id?: string
}>

export interface Session {
  signal: AbortSignal
  foreground: boolean
  terminating: boolean
  finishing: boolean
  notify: () => void
  drain: () => Pick<Result, "output" | "metadata">
}

interface Job {
  directory: string
  owner: string
  actor?: string
  describe: () => { command: string; status: string; exit: number | null } | undefined
  stop: () => void
  done: Effect.Effect<void>
  wait: (ms: number, terminate: boolean, signal: AbortSignal) => Effect.Effect<Result>
}

const jobs = new Map<string, Job>()

function stopAll(match: (job: Job) => boolean) {
  return Effect.gen(function* () {
    const pending = []
    for (const job of jobs.values()) {
      if (!match(job)) continue
      job.stop()
      pending.push(job.done)
    }
    yield* Effect.all(pending, { concurrency: "unbounded", discard: true })
  })
}

registerDisposer((directory) => Effect.runPromise(stopAll((job) => job.directory === directory)))

export function cancel(sessionID: string, actorID?: string) {
  return stopAll(
    (job) =>
      job.owner === sessionID &&
      job.directory === Instance.directory &&
      (actorID == null || (job.actor ?? "main") === actorID),
  )
}

export const start = Effect.fn("BashSession.start")(function* (
  ctx: Tool.Context,
  description: string,
  ms: number | undefined,
  run: (session: Session) => Effect.Effect<Result>,
) {
  if (ctx.abort.aborted) return yield* Effect.interrupt
  const directory = Instance.directory
  const id = randomUUID()
  const controller = new AbortController()
  const stop = () => controller.abort()
  let wake: (() => void) | undefined
  let unread = false
  let waiting = false
  let expiry: ReturnType<typeof setTimeout> | undefined
  const session: Session = {
    signal: controller.signal,
    foreground: true,
    terminating: false,
    finishing: false,
    notify() {
      unread = true
      wake?.()
    },
    drain() {
      return { output: "", metadata: { exit: null, description, output: "", truncated: false } }
    },
  }
  // The tool call may finish before the process. Ownership then passes to
  // this registry until wait collects it, the owner stops, or the instance closes.
  const fiber = yield* Effect.forkDetach(run(session), { startImmediately: true })
  const done = Fiber.await(fiber).pipe(Effect.asVoid)
  const forget = () => {
    clearTimeout(expiry)
    jobs.delete(id)
  }
  const wait = Effect.fn("BashSession.wait")(function* (duration: number, terminate: boolean, signal: AbortSignal) {
    if (waiting) return yield* Effect.die(new RecoverableError("Another wait is already reading this session."))
    if (!jobs.has(id)) return yield* Effect.die(new RecoverableError("Unknown or expired Bash session."))
    const first = session.foreground
    if (signal.aborted && !first) return yield* Effect.interrupt
    waiting = true
    if (terminate && !signal.aborted && !session.finishing && !fiber.pollUnsafe()) {
      session.terminating = true
      stop()
    }
    const changed = Effect.callback<void>((resume) => {
      const cleanup = () => {
        if (wake === ready) wake = undefined
        signal.removeEventListener("abort", abort)
      }
      const ready = () => {
        cleanup()
        resume(Effect.void)
      }
      const abort = () => {
        if (first) stop()
        else ready()
      }
      if (!first) wake = ready
      signal.addEventListener("abort", abort, { once: true })
      if (signal.aborted) abort()
      else if (!first && unread) ready()
      return Effect.sync(cleanup)
    })
    return yield* Effect.gen(function* () {
      if (terminate) yield* done
      else
        yield* Effect.raceAllFirst([done, changed, Number.isFinite(duration) ? Effect.sleep(duration) : Effect.never])
      if (first && signal.aborted) {
        stop()
        yield* done
      }
      if (session.finishing) yield* done
      // Recheck after suspension, then consume the result without yielding.
      if (!jobs.has(id) || (!first && signal.aborted)) return yield* Effect.interrupt
      const terminal = fiber.pollUnsafe()
      if (terminal) {
        forget()
        if (Exit.isFailure(terminal)) return yield* Effect.failCause(terminal.cause)
        const result = terminal.value
        if (first) return result
        return {
          ...result,
          metadata: {
            ...result.metadata,
            session_id: id,
            status: result.metadata.status ?? ("completed" as const),
          },
        }
      }
      if (signal.aborted) return yield* Effect.interrupt
      session.foreground = false
      unread = false
      const { output, metadata } = session.drain()
      const notice = `Command still running. Use wait with session_id="${id}" for more output.`
      return {
        title: metadata.description,
        output: output ? output + "\n\n" + notice : notice,
        metadata: { ...metadata, session_id: id, status: "running" as const },
      }
    }).pipe(
      Effect.onInterrupt(() =>
        first
          ? Effect.sync(() => {
              forget()
              stop()
            }).pipe(Effect.andThen(done))
          : Effect.void,
      ),
      Effect.ensuring(
        Effect.sync(() => {
          waiting = false
        }),
      ),
    )
  })
  jobs.set(id, {
    directory,
    owner: ctx.sessionID,
    actor: ctx.actorID,
    describe() {
      if (session.foreground) return
      const result = fiber.pollUnsafe()
      if (!result) return { command: description, status: "running", exit: null }
      if (Exit.isFailure(result)) {
        const metadata = getToolResultMetadata(Cause.squash(result.cause))
        return {
          command: description,
          status: metadata?.timedOut ? "timed_out" : "error",
          exit: typeof metadata?.exit === "number" ? metadata.exit : null,
        }
      }
      const { status, exit } = result.value.metadata
      return { command: description, status: status ?? "completed", exit }
    },
    stop: () => {
      forget()
      stop()
    },
    done,
    wait,
  })
  fiber.addObserver(() => {
    if (!jobs.has(id)) return
    expiry = setTimeout(forget, 10 * 60_000)
    expiry.unref()
  })
  return yield* wait(ms ?? Infinity, false, ctx.abort)
})

function owns(job: Job, ctx: Tool.Context) {
  return job.directory === Instance.directory && job.owner === ctx.sessionID && job.actor === ctx.actorID
}

export function list(ctx: Tool.Context) {
  return Effect.sync(() => {
    const sessions = []
    for (const [session_id, job] of jobs) {
      if (!owns(job, ctx)) continue
      const info = job.describe()
      if (info) sessions.push({ session_id, ...info })
    }
    return { title: "Bash sessions", output: JSON.stringify(sessions), metadata: { sessions } }
  })
}

export function poll(id: string, ms: number, terminate: boolean, ctx: Tool.Context) {
  return Effect.suspend(() => {
    const job = jobs.get(id)
    if (!job || !owns(job, ctx)) {
      return Effect.die(new RecoverableError("Unknown or expired Bash session. Use a session_id returned by bash."))
    }
    return job.wait(ms, terminate, ctx.abort)
  })
}
