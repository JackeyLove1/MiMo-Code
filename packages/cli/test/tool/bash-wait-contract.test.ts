import { expect, test } from "bun:test"
import { Deferred, Effect, Layer, ManagedRuntime } from "effect"
import { z } from "zod"
import { Agent } from "../../src/agent/agent"
import { Instance } from "../../src/project/instance"
import { MessageID, SessionID } from "../../src/session/schema"
import { Truncate } from "../../src/tool"
import * as BashSession from "../../src/tool/bash-session"
import { WaitTool } from "../../src/tool/wait"
import { tmpdir } from "../fixture/fixture"

const runtime = ManagedRuntime.make(Layer.mergeAll(Agent.defaultLayer, Truncate.defaultLayer))
const init = () => runtime.runPromise(WaitTool.pipe(Effect.flatMap((tool) => tool.init())))
const ctx = {
  sessionID: SessionID.make("ses_example"),
  actorID: "main",
  agent: "build",
  messageID: MessageID.make("msg_example"),
  abort: AbortSignal.any([]),
  metadata: () => Effect.void,
  ask: () => Effect.void,
  messages: [],
}

test("wait accepts exactly list, read and stop operations at argument boundaries", async () => {
  const wait = await init()
  const schema = z.toJSONSchema(wait.parameters)
  expect(wait.description).toContain("{}")
  expect(wait.description).toContain("terminate: true")
  expect(wait.description).toContain("10000")
  expect(schema.additionalProperties).toBe(false)
  for (const id of [undefined, "", "session", 1]) {
    for (const delay of [undefined, -1, 0, 1, 0.5, 10_000, 7_200_000, 7_200_001, "5"]) {
      for (const stop of [undefined, true, false, "true"]) {
        const args = JSON.parse(JSON.stringify({ session_id: id, yield_time_ms: delay, terminate: stop }))
        const list = Object.keys(args).length === 0
        const valid = (delay == null || (typeof delay === "number" && Number.isInteger(delay) && delay >= 0 && delay <= 7_200_000))
        const targeted = id === "session" && valid && (stop == null || typeof stop === "boolean")
        expect({ args, accepted: wait.parameters.safeParse(args).success }).toEqual({ args, accepted: list || targeted })
      }
    }
  }
})

// Exhaust all sequences over two writes, probes, reads and a terminal action.
// The child produces deterministic chunks; the registry, ownership checks,
// wait dispatch, effect races and result collection are production code.
test("bounded session traces preserve ownership, output order and terminal status", async () => {
  await using tmp = await tmpdir()
  await Instance.provide({
    directory: tmp.path,
    fn: async () => {
      const wait = await init()
      const poll = (session_id: string, terminate = false) =>
        Effect.runPromise(wait.execute({ session_id, terminate, yield_time_ms: 0 }, ctx))
      const list = (actorID: string) => Effect.runPromise(wait.execute({}, { ...ctx, actorID }))
      for (let path = 0; path < 3 ** 4; path++) {
        for (const end of ["exit", "terminate", "cancel"]) {
          let write = (_data: string) => {}
          const finish = Deferred.makeUnsafe<void>()
          const result = await Effect.runPromise(BashSession.start(ctx, "example", 0, (session) =>
            Effect.gen(function* () {
              let queue = ""
              const metadata = { description: "example", exit: null, output: "", truncated: false }
              write = (data) => {
                queue += data
                session.notify()
              }
              session.drain = () => {
                const output = queue
                queue = ""
                return { metadata, output }
              }
              session.signal.addEventListener("abort", () => Deferred.doneUnsafe(finish, Effect.void), { once: true })
              yield* Deferred.await(finish)
              return { title: "example", output: queue, metadata: { ...metadata, exit: session.signal.aborted ? 143 : 7 } }
            })))
          const id = result.metadata.session_id!
          expect(result.metadata.status).toBe("running")
          let written = ""
          let observed = ""
          for (let i = 0; i < 4; i++) {
            const op = Math.floor(path / 3 ** i) % 3
            if (op === 0) {
              written += i
              write(String(i))
            } else if (op === 1) {
              const out = await poll(id)
              expect(out.metadata.status).toBe("running")
              observed += out.output.split("Command still running.")[0].trim()
              expect(observed).toBe(written)
            } else {
              expect((await list("other")).output).toBe("[]")
              expect((await list("main")).output).toContain(id)
            }
          }
          if (end === "cancel") {
            await Effect.runPromise(BashSession.cancel(ctx.sessionID, ctx.actorID))
          } else {
            if (end === "exit") {
              await Effect.runPromise(Deferred.succeed(finish, undefined))
              await Bun.sleep(0)
            }
            const final = await poll(id, end === "terminate")
            expect(observed + final.output).toBe(written)
            expect(final.metadata.exit).toBe(end === "terminate" ? 143 : 7)
          }
          expect((await list("main")).output).toBe("[]")
        }
      }
    },
  })
}, 30_000)
