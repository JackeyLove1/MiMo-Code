import { Effect } from "effect"
import z from "zod"
import * as BashSession from "./bash-session"
import * as Tool from "./tool"

const Parameters = z
  .strictObject({
    session_id: z.string().min(1).optional(),
    yield_time_ms: z.number().int().min(0).max(7_200_000).optional(),
    terminate: z.boolean().optional(),
  })
  .refine((args) => args.session_id != null || (args.terminate == null && args.yield_time_ms == null), {
    message: "Pass session_id to wait or terminate, or use {} to list sessions.",
  })
  .meta({ dependentRequired: { terminate: ["session_id"], yield_time_ms: ["session_id"] } })

export const WaitTool = Tool.define(
  "wait",
  Effect.succeed({
    description:
      "List running and uncollected Bash sessions with {}. Pass session_id to read new output (yield_time_ms defaults to 10000, 0 to poll), or add terminate: true to stop it. Collect final results within 10 minutes.",
    parameters: Parameters,
    execute: (args: z.infer<typeof Parameters>, ctx: Tool.Context): Effect.Effect<Tool.ExecuteResult> => {
      if (args.session_id)
        return BashSession.poll(args.session_id, args.yield_time_ms ?? 10_000, args.terminate ?? false, ctx)
      return BashSession.list(ctx)
    },
  }),
)
