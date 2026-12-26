import z from "zod"
import { childProcessEnv } from "@/util/child-process-env"
import os from "os"
import { ProcessSignalError } from "@/effect/cross-spawn-spawner"
import { existsSync, realpathSync } from "node:fs"
import { appendFile } from "node:fs/promises"
import * as Tool from "./tool"
import * as BashSession from "./bash-session"
import path from "path"
import DESCRIPTION from "./bash.txt"
import { Log } from "../util"
import { Instance } from "../project/instance"
import { lazy } from "@/util/lazy"
import { Language, type Node } from "web-tree-sitter"

import { AppFileSystem } from "@mimo-ai/shared/filesystem"
import { fileURLToPath } from "url"
import { Flag } from "@/flag/flag"
import { Shell } from "@/shell/shell"

import { ToolResultError } from "./result-error"
import { SessionCwd } from "./session-cwd"
import * as MergeConflict from "./merge-conflict-notice"
import { BashArity } from "@/permission/arity"
import * as Truncate from "./truncate"
import { Plugin } from "@/plugin"
import { Git } from "@/git"
import { Effect, Fiber, Stream } from "effect"
import { ChildProcess } from "effect/unstable/process"
import { ChildProcessSpawner } from "effect/unstable/process/ChildProcessSpawner"
import * as BashTokenEfficient from "./bash_token_efficient_pipeline"
import * as BashTokenEfficientHeuristic from "./bash_token_efficient_heuristic"

const MAX_METADATA_LENGTH = 30_000
export const DEFAULT_MAX_OUTPUT_TOKENS = 30_000
const DEFAULT_TIMEOUT = Math.min(Flag.MIMOCODE_EXPERIMENTAL_BASH_DEFAULT_TIMEOUT_MS || 600_000, 7_200_000)
const PS = new Set(["powershell", "pwsh"])
// Delete targets under the OS temp dir are exempt from the forced-ask
// confirmation: scratch space is where an agent legitimately churns files, and
// nothing there is the user's durable work. The exemption is deliberately
// narrow — see `tmpOnlyDelete`, which grants it ONLY when every path argument
// of every delete command resolves, unambiguously, inside a temp root.
//
// macOS reports /tmp and /var as symlinks into /private, so containment must be
// checked on REALPATHS: a lexical check would reject the literal "/tmp/x" even
// though it lives inside the canonical os.tmpdir() jail. "/tmp" is listed
// alongside os.tmpdir() because on macOS they are DIFFERENT directories
// (/private/tmp vs /private/var/folders/...). Mirrors tool-script.ts's jail.
function tmpRoots() {
  return [os.tmpdir(), ...(process.platform === "win32" ? [] : ["/tmp"])]
}

function realpathBestEffort(p: string) {
  let cur = p
  let suffix = ""
  while (true) {
    try {
      return path.join(realpathSync.native(cur), suffix)
    } catch {
      suffix = suffix ? path.join(path.basename(cur), suffix) : path.basename(cur)
      const parent = path.dirname(cur)
      if (parent === cur) return p
      cur = parent
    }
  }
}

function insideTmp(resolved: string) {
  const abs = realpathBestEffort(resolved)
  return tmpRoots()
    .map(realpathBestEffort)
    .some((root) => abs !== root && abs.startsWith(root + path.sep))
}

const CWD = new Set(["cd", "push-location", "set-location"])
const FILES = new Set([
  ...CWD,
  "rm",
  "cp",
  "mv",
  "mkdir",
  "touch",
  "chmod",
  "chown",
  "cat",
  // Leave PowerShell aliases out for now. Common ones like cat/cp/mv/rm/mkdir
  // already hit the entries above, and alias normalization should happen in one
  // place later so we do not risk double-prompting.
  "get-content",
  "set-content",
  "add-content",
  "copy-item",
  "move-item",
  "remove-item",
  "new-item",
  "rename-item",
])
const FLAGS = new Set(["-destination", "-literalpath", "-path"])
const SWITCHES = new Set(["-confirm", "-debug", "-force", "-nonewline", "-recurse", "-verbose", "-whatif"])

// Irreversible file/directory removal commands. Names are matched
// case-insensitively for PowerShell; bash is case-sensitive.
const DELETE_COMMANDS = new Set([
  "rm",
  "rmdir",
  "unlink",
  "shred",
  // Windows / PowerShell removal verbs and their common aliases. `remove-item`
  // is the canonical verb; `ri`, `rd`, `del`, `erase` are aliases.
  "del",
  "erase",
  "rd",
  "remove-item",
  "ri",
])

// git subcommands that destroy history, working tree state, or remote branches.
// Value is the set of tokens (flag or subcommand keyword) that must appear
// anywhere in the argv for the invocation to count as destructive. An empty
// set means the subcommand is destructive on its own.
const GIT_DESTRUCTIVE = new Map<string, Set<string>>([
  ["reset", new Set(["--hard"])],
  ["clean", new Set(["-f", "-ff", "-fd", "-fdx", "-df", "-dfx", "-fx", "--force"])],
  ["branch", new Set(["-D", "--delete"])],
  ["tag", new Set(["-d", "--delete"])],
  ["worktree", new Set(["remove"])],
  ["push", new Set(["--force", "-f"])],
  ["stash", new Set(["drop", "clear"])],
])

const Parameters = z.strictObject({
  command: z.string().min(1),
  timeout: z.number().int().positive().max(7_200_000).optional(),
  yield_time_ms: z.number().int().min(0).max(7_200_000).optional(),
  max_output_tokens: z.number().int().positive().optional(),
})

type Part = {
  type: string
  text: string
}

type Scan = {
  dirs: Set<string>
  patterns: Set<string>
  always: Set<string>
  deletes: Set<string>
}

type Chunk = {
  text: string
  size: number
}

export const log = Log.create({ service: "bash-tool" })

const resolveWasm = (asset: string) => {
  if (asset.startsWith("file://")) return fileURLToPath(asset)
  if (asset.startsWith("/") || /^[a-z]:/i.test(asset)) return asset
  const url = new URL(asset, import.meta.url)
  return fileURLToPath(url)
}

function parts(node: Node) {
  const out: Part[] = []
  for (let i = 0; i < node.childCount; i++) {
    const child = node.child(i)
    if (!child) continue
    if (child.type === "command_elements") {
      for (let j = 0; j < child.childCount; j++) {
        const item = child.child(j)
        if (!item || item.type === "command_argument_sep" || item.type === "redirection") continue
        out.push({ type: item.type, text: item.text })
      }
      continue
    }
    if (
      child.type !== "command_name" &&
      child.type !== "command_name_expr" &&
      child.type !== "word" &&
      child.type !== "string" &&
      child.type !== "raw_string" &&
      child.type !== "concatenation"
    ) {
      continue
    }
    out.push({ type: child.type, text: child.text })
  }
  return out
}

function source(node: Node) {
  return (node.parent?.type === "redirected_statement" ? node.parent.text : node.text).trim()
}

function commands(node: Node) {
  return node.descendantsOfType("command").filter((child): child is Node => Boolean(child))
}

// Returns true when `tokens` (the flat argv of a single command node) invokes
// an irreversible deletion — either a direct removal command (rm, remove-item,
// …) or a destructive git subcommand (git reset --hard, git clean -f, …).
// `ps` toggles PowerShell case-insensitive matching.
function isDelete(tokens: string[], ps: boolean) {
  if (tokens.length === 0) return false
  const head = ps ? tokens[0].toLowerCase() : tokens[0]
  if (DELETE_COMMANDS.has(head)) return true
  if (head === "git" && tokens.length >= 2) {
    const sub = tokens[1]
    const flags = GIT_DESTRUCTIVE.get(sub)
    if (!flags) return false
    if (flags.size === 0) return true
    return tokens.slice(2).some((tok) => flags.has(tok))
  }
  return false
}

function unquote(text: string) {
  if (text.length < 2) return text
  const first = text[0]
  const last = text[text.length - 1]
  if ((first === '"' || first === "'") && first === last) return text.slice(1, -1)
  return text
}

function home(text: string) {
  if (text === "~") return os.homedir()
  if (text.startsWith("~/") || text.startsWith("~\\")) return path.join(os.homedir(), text.slice(2))
  return text
}

function envValue(key: string) {
  if (process.platform !== "win32") return process.env[key]
  const name = Object.keys(process.env).find((item) => item.toLowerCase() === key.toLowerCase())
  return name ? process.env[name] : undefined
}

function auto(key: string, cwd: string, shell: string) {
  const name = key.toUpperCase()
  if (name === "HOME") return os.homedir()
  if (name === "PWD") return cwd
  if (name === "PSHOME") return path.dirname(shell)
}

function expand(text: string, cwd: string, shell: string) {
  const out = unquote(text)
    .replace(/\$\{env:([^}]+)\}/gi, (_, key: string) => envValue(key) || "")
    .replace(/\$env:([A-Za-z_][A-Za-z0-9_]*)/gi, (_, key: string) => envValue(key) || "")
    .replace(/\$(HOME|PWD|PSHOME)(?=$|[\\/])/gi, (_, key: string) => auto(key, cwd, shell) || "")
  return home(out)
}

function provider(text: string) {
  const match = text.match(/^([A-Za-z]+)::(.*)$/)
  if (match) {
    if (match[1].toLowerCase() !== "filesystem") return
    return match[2]
  }
  const prefix = text.match(/^([A-Za-z]+):(.*)$/)
  if (!prefix) return text
  if (prefix[1].length === 1) return text
  return
}

function dynamic(text: string, ps: boolean) {
  if (text.startsWith("(") || text.startsWith("@(")) return true
  if (text.includes("$(") || text.includes("${") || text.includes("`")) return true
  if (ps) return /\$(?!env:)/i.test(text)
  return text.includes("$")
}

function prefix(text: string) {
  const match = /[?*[]/.exec(text)
  if (!match) return text
  if (match.index === 0) return
  return text.slice(0, match.index)
}

function pathArgs(list: Part[], ps: boolean) {
  if (!ps) {
    return list
      .slice(1)
      .filter((item) => !item.text.startsWith("-") && !(list[0]?.text === "chmod" && item.text.startsWith("+")))
      .map((item) => item.text)
  }

  const out: string[] = []
  let want = false
  for (const item of list.slice(1)) {
    if (want) {
      out.push(item.text)
      want = false
      continue
    }
    if (item.type === "command_parameter") {
      const flag = item.text.toLowerCase()
      if (SWITCHES.has(flag)) continue
      want = FLAGS.has(flag)
      continue
    }
    out.push(item.text)
  }
  return out
}

function preview(text: string) {
  if (text.length <= MAX_METADATA_LENGTH) return text
  return "...\n\n" + text.slice(-MAX_METADATA_LENGTH)
}

function headBytes(text: string, maxBytes: number) {
  const buf = Buffer.from(text, "utf-8")
  if (buf.length <= maxBytes) return text
  let end = maxBytes
  while (end > 0 && (buf[end] & 0xc0) === 0x80) end--
  return buf.subarray(0, end).toString("utf-8")
}

function tail(text: string, maxBytes: number) {
  if (Buffer.byteLength(text, "utf-8") <= maxBytes) {
    return {
      text,
      cut: false,
    }
  }

  const lines = text.split("\n")
  const out: string[] = []
  let bytes = 0
  for (let i = lines.length - 1; i >= 0; i--) {
    const size = Buffer.byteLength(lines[i], "utf-8") + (out.length > 0 ? 1 : 0)
    if (bytes + size > maxBytes) {
      // A final newline alone is not a useful tail. Keep the suffix of the long line.
      if (out.length === 0 || (out.length === 1 && out[0] === "")) {
        const buf = Buffer.from(lines[i].replace(/\r$/, ""), "utf-8")
        let start = Math.max(0, buf.length - maxBytes)
        out.length = 0
        while (start < buf.length && (buf[start] & 0xc0) === 0x80) start++
        out.unshift(buf.subarray(start).toString("utf-8"))
      }
      break
    }
    out.unshift(lines[i])
    bytes += size
  }
  return {
    text: out.join("\n"),
    cut: true,
  }
}

const parse = Effect.fn("BashTool.parse")(function* (command: string, ps: boolean) {
  const tree = yield* Effect.promise(() => parser().then((p) => (ps ? p.ps : p.bash).parse(command)))
  if (!tree) throw new Error("Failed to parse command")
  return tree.rootNode
})

const ask = Effect.fn("BashTool.ask")(function* (ctx: Tool.Context, scan: Scan) {
  if (scan.dirs.size > 0) {
    const globs = Array.from(scan.dirs).map((dir) => {
      if (process.platform === "win32") return AppFileSystem.normalizePathPattern(path.join(dir, "*"))
      return path.join(dir, "*")
    })
    yield* ctx.ask({
      permission: "external_directory",
      patterns: globs,
      always: globs,
      metadata: {},
    })
  }

  if (scan.patterns.size === 0) return
  yield* ctx.ask({
    permission: "bash",
    patterns: Array.from(scan.patterns),
    always: Array.from(scan.always),
    metadata: {},
  })
})

// Secondary confirmation for irreversible deletion commands. Uses its own
// permission type ("bash_delete"), which the Permission layer flags as
// forced-ask: no `allow` rule (not even a broad `"*": allow`) can silently
// pre-approve it — only an explicit `deny` blocks. `always` is empty because
// a persisted "allow all deletes" rule is exactly what forced-ask exists to
// prevent. The delete UI shows the full command, so this ask FULLY replaces
// the regular bash/external_directory prompts when it fires (see the caller
// below) — deletion is authorized in a single, unambiguous confirmation.
const askDelete = Effect.fn("BashTool.askDelete")(function* (ctx: Tool.Context, scan: Scan, command: string) {
  const patterns = Array.from(scan.deletes)
  yield* ctx.ask({
    permission: "bash_delete",
    patterns,
    always: [],
    metadata: { command, deletes: patterns },
  })
})

function pipelineCommand(command: string, name: string, root: Node) {
  if ((name !== "bash" && name !== "zsh") || !command.includes("|")) return command
  const pipelines = root.descendantsOfType("pipeline")
  if (!pipelines.length) return command

  // Keep explicit status inspection intact. Never edit a partially parsed script.
  const prefix = "set -o pipefail\n"
  if (root.hasError || /\$\{?(?:PIPESTATUS|pipestatus)\b/.test(command)) return prefix + command
  if (
    command.includes("pipefail") &&
    commands(root).some((node) => /^(?:set|setopt|unsetopt)\s.*\bpipefail\b/.test(node.text))
  ) return command

  // Filter expected statuses in the producing stage, before the shell evaluates
  // && / ||. Inspect $? after the stage. Putting it on the left of || disables
  // errexit inside functions and subshells, even when they set -e themselves.
  const edits: { at: number; text: string }[] = []
  const seen = new Set<number>()
  function stages(node: Node | null): Node[] {
    if (!node || node.type === "comment") return []
    // A redirect can group earlier stages or a leading "cd ... &&" into its body.
    if (node.type === "redirected_statement") return stages(node.childForFieldName("body"))
    if (node.type === "list") return stages(node.lastNamedChild)
    if (node.type !== "pipeline") return [node]
    seen.add(node.id)
    return node.namedChildren.flatMap(stages)
  }
  for (const pipeline of pipelines) {
    if (!pipeline || seen.has(pipeline.id)) continue
    let beforeHead = false
    const chain = stages(pipeline)
    for (let i = chain.length - 1; i >= 0; i--) {
      const stage = chain[i]
      if (stage.type !== "command" && stage.type !== "subshell") continue
      const tool = stage.childForFieldName("name")?.text.split("/").pop()
      const codes: number[] = []
      if (beforeHead) codes.push(141)
      if (tool === "grep" && i < chain.length - 1) codes.push(1)
      if (tool === "head") beforeHead = true
      if (!codes.length) continue
      edits.push({ at: stage.startIndex, text: "{ " })
      edits.push({ at: stage.endIndex, text: `; case $? in 0|${codes.join("|")}) : ;; *) exit $? ;; esac; }` })
    }
  }
  for (const edit of edits.sort((a, b) => b.at - a.at)) {
    command = command.slice(0, edit.at) + edit.text + command.slice(edit.at)
  }
  return prefix + command
}

function cmd(shell: string, name: string, command: string, cwd: string, env: NodeJS.ProcessEnv) {
  if (process.platform === "win32" && PS.has(name)) {
    const prefixed = `${Shell.POWERSHELL_UTF8_PREFIX}${command}`
    return ChildProcess.make(shell, ["-NoLogo", "-NoProfile", "-NonInteractive", "-Command", prefixed], {
      cwd,
      env,
      stdin: "ignore",
      detached: false,
    })
  }

  const finalCommand =
    process.platform === "win32" && name === "cmd" ? `${Shell.CMD_UTF8_PREFIX}${command}` : command

  return ChildProcess.make(finalCommand, [], {
    shell,
    cwd,
    env,
    stdin: "ignore",
    detached: process.platform !== "win32",
  })
}

const parser = lazy(async () => {
  const { Parser } = await import("web-tree-sitter")
  const { default: treeWasm } = await import("web-tree-sitter/tree-sitter.wasm" as string, {
    with: { type: "wasm" },
  })
  const treePath = resolveWasm(treeWasm)
  await Parser.init({
    locateFile() {
      return treePath
    },
  })
  const { default: bashWasm } = await import("tree-sitter-bash/tree-sitter-bash.wasm" as string, {
    with: { type: "wasm" },
  })
  const { default: psWasm } = await import("tree-sitter-powershell/tree-sitter-powershell.wasm" as string, {
    with: { type: "wasm" },
  })
  const bashPath = resolveWasm(bashWasm)
  const psPath = resolveWasm(psWasm)
  const [bashLanguage, psLanguage] = await Promise.all([Language.load(bashPath), Language.load(psPath)])
  const bash = new Parser()
  bash.setLanguage(bashLanguage)
  const ps = new Parser()
  ps.setLanguage(psLanguage)
  return { bash, ps }
})

// TODO: we may wanna rename this tool so it works better on other shells
export const BashTool = Tool.define(
  "bash",
  Effect.gen(function* () {
    const spawner = yield* ChildProcessSpawner
    const fs = yield* AppFileSystem.Service
    const trunc = yield* Truncate.Service
    const plugin = yield* Plugin.Service
    const gitSvc = yield* Git.Service

    // Layer-2 floor for git authorship: an agent may create a worktree/clone or
    // commit in an ad-hoc dir via this bash tool, bypassing Worktree.setup()'s
    // per-worktree local-config fix. Propagate the project repo's own identity so
    // those commits are attributed the same way a commit in the project repo is.
    //
    // Behavioral contract of this floor and its cache:
    //   - It only ever PROPAGATES an identity the repo itself already resolves.
    //     It never invents one: when the repo has no identity — or there is no
    //     repo at all — nothing is injected and git resolves authorship itself
    //     (config, then `EMAIL`, then its own `user@hostname` autodetect, then
    //     its own error). A hardcoded substitute would misattribute the commit
    //     AND pre-empt resolution paths `git config` cannot see.
    //   - It is delivered as GIT_AUTHOR_*/GIT_COMMITTER_* ENV, and git gives env
    //     vars precedence OVER `user.name`/`user.email` config — including the
    //     config of some OTHER repo the command happens to run in. That is
    //     exactly why an unresolved field must inject nothing rather than a
    //     placeholder: a placeholder would outrank that repo's correct config.
    //   - Because the resolved value is memoized per worktree path for the
    //     lifetime of the process, a `git config user.name ...` performed
    //     mid-session is NOT picked up until the process restarts.
    //   - Operator-set GIT_AUTHOR_*/GIT_COMMITTER_* still win: shellEnv only
    //     fills the vars that are absent from the child environment baseline (see below).
    //
    // resolveGitIdentity and gitIdentityCache live in this outer setup block,
    // not inside shellEnv, precisely so the cache persists across every bash
    // invocation instead of being rebuilt (and re-spawning two `git config`
    // subprocesses) on each call.
    const gitIdentityCache = new Map<string, { name?: string; email?: string }>()
    const resolveGitIdentity = Effect.fn("BashTool.resolveGitIdentity")(function* () {
      const worktree = Instance.worktree
      const cached = gitIdentityCache.get(worktree)
      if (cached) return cached
      // Non-git projects set worktree to "/". There is no project repo whose
      // identity we could propagate, and whatever repo a git command does run in
      // has its own config — which injected env would override. Inject nothing.
      if (worktree === "/") {
        const none: { name?: string; email?: string } = {}
        gitIdentityCache.set(worktree, none)
        return none
      }
      const name = (yield* gitSvc.run(["config", "user.name"], { cwd: worktree })).text().trim()
      const email = (yield* gitSvc.run(["config", "user.email"], { cwd: worktree })).text().trim()
      if (!name || !email)
        log.warn("git identity not fully resolved from repo config; leaving authorship to git", {
          worktree,
          name: name ? "resolved" : "unset",
          email: email ? "resolved" : "unset",
        })
      const identity = { ...(name ? { name } : {}), ...(email ? { email } : {}) }
      gitIdentityCache.set(worktree, identity)
      return identity
    })

    const cygpath = Effect.fn("BashTool.cygpath")(function* (shell: string, text: string) {
      const lines = yield* spawner
        .lines(ChildProcess.make(shell, ["-lc", 'cygpath -w -- "$1"', "_", text]))
        .pipe(Effect.catch(() => Effect.succeed([] as string[])))
      const file = lines[0]?.trim()
      if (!file) return
      return AppFileSystem.normalizePath(file)
    })

    const resolvePath = Effect.fn("BashTool.resolvePath")(function* (text: string, root: string, shell: string) {
      if (process.platform === "win32") {
        if (Shell.posix(shell) && text.startsWith("/") && AppFileSystem.windowsPath(text) === text) {
          const file = yield* cygpath(shell, text)
          if (file) return file
        }
        return AppFileSystem.normalizePath(path.resolve(root, AppFileSystem.windowsPath(text)))
      }
      return path.resolve(root, text)
    })

    const argPath = Effect.fn("BashTool.argPath")(function* (arg: string, cwd: string, ps: boolean, shell: string) {
      const text = ps ? expand(arg, cwd, shell) : home(unquote(arg))
      const file = text && prefix(text)
      if (!file || dynamic(file, ps)) return
      const next = ps ? provider(file) : file
      if (!next) return
      return yield* resolvePath(next, cwd, shell)
    })

    // Whether EVERY delete in this command line is a plain removal confined to a
    // temp root — the one case where the forced-ask confirmation is skipped.
    //
    // Fails closed on purpose, in four ways. Any single miss means "ask":
    //   1. Only DELETE_COMMANDS qualify. Destructive git subcommands
    //      (reset --hard, push --force, stash drop, …) act on repository state,
    //      not on a path in tmp, so they can never earn the exemption.
    //   2. A delete with no path arguments cannot be shown to be tmp-scoped.
    //   3. An argument `argPath` declines to resolve — a glob, a `$VAR`, a `$(…)`
    //      substitution (see `dynamic`) — is UNKNOWN, and unknown is not tmp.
    //      This is the load-bearing case: `rm -rf $BUILD_DIR/*` must still ask.
    //   4. A resolved path outside a temp root, including a root itself
    //      (`insideTmp` requires a strict descendant, so `rm -rf /tmp` asks).
    //   5. A path inside the PROJECT, even when the project itself lives under a
    //      temp root (a real configuration — the test fixtures do exactly this).
    //      Scratch space earns the exemption because it holds no durable work;
    //      a checkout's own files are durable wherever they happen to sit.
    const tmpOnlyDelete = Effect.fn("BashTool.tmpOnlyDelete")(function* (
      root: Node,
      cwd: string,
      ps: boolean,
      shell: string,
    ) {
      for (const node of commands(root)) {
        const command = parts(node)
        const tokens = command.map((item) => item.text)
        if (!isDelete(tokens, ps)) continue
        const head = ps ? tokens[0]?.toLowerCase() : tokens[0]
        if (!head || !DELETE_COMMANDS.has(head)) return false
        const args = pathArgs(command, ps)
        if (args.length === 0) return false
        for (const arg of args) {
          const resolved = yield* argPath(arg, cwd, ps, shell)
          if (!resolved || !insideTmp(resolved) || Instance.containsPath(resolved)) return false
        }
      }
      return true
    })

    const collect = Effect.fn("BashTool.collect")(function* (root: Node, cwd: string, ps: boolean, shell: string) {
      const scan: Scan = {
        dirs: new Set<string>(),
        patterns: new Set<string>(),
        always: new Set<string>(),
        deletes: new Set<string>(),
      }

      for (const node of commands(root)) {
        const command = parts(node)
        const tokens = command.map((item) => item.text)
        const cmd = ps ? tokens[0]?.toLowerCase() : tokens[0]

        if (cmd && FILES.has(cmd)) {
          for (const arg of pathArgs(command, ps)) {
            const resolved = yield* argPath(arg, cwd, ps, shell)
            log.info("resolved path", { arg, resolved })
            if (!resolved || Instance.containsPath(resolved)) continue
            const dir = (yield* fs.isDir(resolved)) ? resolved : path.dirname(resolved)
            scan.dirs.add(dir)
          }
        }

        if (tokens.length && (!cmd || !CWD.has(cmd))) {
          scan.patterns.add(source(node))
          scan.always.add(BashArity.prefix(tokens).join(" ") + " *")
        }

        if (isDelete(tokens, ps)) scan.deletes.add(source(node))
      }

      return scan
    })

    const shellEnv = Effect.fn("BashTool.shellEnv")(function* (ctx: Tool.Context, cwd: string) {
      const extra = yield* plugin.trigger(
        "shell.env",
        { cwd, sessionID: ctx.sessionID, callID: ctx.callID },
        { env: {} },
      )
      const identity = yield* resolveGitIdentity()
      const inherited = childProcessEnv()
      // Only fill vars the operator hasn't already set, so an explicit
      // GIT_AUTHOR_* in the environment still wins over our floor — and only
      // fields the repo itself resolved, so an unresolved field is left for git.
      const gitFloor: Record<string, string> = {}
      if (identity.name && !inherited["GIT_AUTHOR_NAME"]) gitFloor["GIT_AUTHOR_NAME"] = identity.name
      if (identity.email && !inherited["GIT_AUTHOR_EMAIL"]) gitFloor["GIT_AUTHOR_EMAIL"] = identity.email
      if (identity.name && !inherited["GIT_COMMITTER_NAME"]) gitFloor["GIT_COMMITTER_NAME"] = identity.name
      if (identity.email && !inherited["GIT_COMMITTER_EMAIL"]) gitFloor["GIT_COMMITTER_EMAIL"] = identity.email
      // childProcessEnv: this env goes to agent-authored commands.
      return {
        ...inherited,
        // Python ignores the console code page when stdout is a pipe and falls
        // back to the ANSI code page (GBK on zh-CN), producing mojibake. Force
        // UTF-8 for child Python processes on Windows.
        ...(process.platform === "win32" ? { PYTHONIOENCODING: "utf-8" } : {}),
        // Git authorship floor. Placed after process.env so the spread order
        // reads naturally, but it can never clobber an operator value: gitFloor
        // only ever holds keys that were absent from the child baseline. A plugin's
        // extra.env comes last and so can still override the floor.
        ...gitFloor,
        ...extra.env,
      }
    })

    const run = Effect.fn("BashTool.run")(function* (
      input: {
        shell: string
        name: string
        command: string
        root: Node
        cwd: string
        env: NodeJS.ProcessEnv
        timeout: number
        maxOutputTokens: number
        description: string
      },
      ctx: Tool.Context,
      session: BashSession.Session,
    ) {
      const bytes = input.maxOutputTokens * 4
      const keep = bytes * 2
      let full = ""
      let first = ""
      let last = ""
      const list: Chunk[] = []
      let used = 0
      let total = 0
      let file = ""
      let cut = false
      let expired = false
      let aborted = false
      let signal: NodeJS.Signals | undefined

      const progress = () => {
        session.notify()
        if (!session.foreground) return Effect.void
        return ctx.metadata({ metadata: { output: last, description: input.description } })
      }
      session.drain = () => {
        const raw = list.map((item) => item.text).join("")
        const suffix = tail(raw, bytes)
        const truncated = suffix.cut || total > bytes
        const output = truncated
          ? "Warning: truncated output\n\n" + suffix.text + (file ? "\n\nFull output saved to: " + file : "")
          : raw
        list.length = 0
        used = 0
        total = 0
        first = ""
        last = ""
        cut = false
        return {
          output,
          metadata: {
            description: input.description,
            exit: null,
            output: preview(output),
            truncated,
            ...(file ? { outputPath: file } : {}),
          },
        }
      }
      yield* ctx.metadata({
        metadata: {
          output: "",
          description: input.description,
        },
      })

      const code: number | null = yield* Effect.scoped(
        Effect.gen(function* () {
          const command = pipelineCommand(input.command, input.name, input.root)
          const handle = yield* spawner.spawn(cmd(input.shell, input.name, command, input.cwd, input.env))

          const output = yield* Effect.forkScoped(
            Stream.runForEach(Stream.decodeText(handle.all), (chunk) => {
              // A concurrent wait may drain while the archive is being written.
              // Publish the chunk and advance its cursor only after the write.
              return Effect.gen(function* () {
                if (file) {
                  yield* Effect.promise(() => appendFile(file, chunk))
                } else {
                  full += chunk
                  if (Buffer.byteLength(full, "utf-8") > bytes) {
                    const next = yield* trunc.write(full)
                    file = next
                    full = ""
                  }
                }
                const size = Buffer.byteLength(chunk, "utf-8")
                if (total < Math.floor(bytes / 2)) {
                  first = headBytes(first + chunk, Math.floor(bytes / 2))
                }
                total += size
                list.push({ text: chunk, size })
                used += size
                while (used > keep && list.length > 1) {
                  const item = list.shift()
                  if (!item) break
                  used -= item.size
                  cut = true
                }

                last = preview(last + chunk)
              }).pipe(Effect.uninterruptible, Effect.andThen(progress))
            }),
          )

          const abort = Effect.callback<void>((resume) => {
            if (session.signal.aborted) return resume(Effect.void)
            const handler = () => resume(Effect.void)
            session.signal.addEventListener("abort", handler, { once: true })
            return Effect.sync(() => session.signal.removeEventListener("abort", handler))
          })

          const timeout = Effect.sleep(input.timeout)

          // A failed exitCode must settle the race before the timeout can mask it.
          const exited = handle.exitCode.pipe(
            Effect.map((code) => ({ kind: "exit" as const, code })),
            Effect.catch((error) => {
              const cause = error.cause
              if (!(cause instanceof ProcessSignalError)) return Effect.fail(error)
              const number = os.constants.signals[cause.signal]
              if (number == null) return Effect.fail(error)
              return Effect.succeed({ kind: "signal" as const, code: 128 + number, signal: cause.signal })
            }),
          )
          // A descendant can inherit stdout after the shell exits. Keep the
          // timer and cancellation live until the output pipe has also closed.
          const exit = yield* Effect.raceAllFirst([
            exited.pipe(Effect.tap(() => Fiber.join(output))),
            abort.pipe(Effect.as({ kind: "abort" as const })),
            timeout.pipe(Effect.as({ kind: "timeout" as const })),
          ])
          if (exit.kind === "abort" || exit.kind === "timeout") {
            aborted = exit.kind === "abort"
            expired = exit.kind === "timeout"
            yield* handle.kill({ forceKillAfter: "3 seconds" }).pipe(Effect.orDie)
            if (!session.terminating) return null
            const stopped = yield* exited
            if (stopped.kind === "signal") signal = stopped.signal
            return stopped.code
          }
          if (exit.kind === "signal") signal = exit.signal
          return exit.code
        }),
      ).pipe(Effect.orDie)

      session.finishing = true
      const meta: string[] = []
      if (expired) {
        meta.push(
          `bash tool terminated command after exceeding timeout ${input.timeout} ms. If this command is expected to take longer and is not waiting for interactive input, retry with a larger timeout value in milliseconds.`,
        )
      }
      if (signal) meta.push(`Command terminated by signal ${signal}`)
      if (aborted) meta.push(session.terminating ? "Command terminated by wait" : "User aborted the command")
      const raw = list.map((item) => item.text).join("")
      const end = tail(raw, bytes)
      if (end.cut) cut = true
      if (!file && end.cut) {
        file = yield* trunc.write(raw)
      }

      // Token-efficient post-cleanse: RTK-style ANSI strip / progress fold /
      // secret redact / long-line elide. Only applied when no tool storage is
      // involved — once the output spills to a truncation file, the on-disk
      // archive stays raw and cleaning is skipped to keep the inline preview
      // consistent with the archive.
      const cleaned =
        !file && Flag.MIMOCODE_EXPERIMENTAL_TOKEN_EFFICIENCY
          ? BashTokenEfficient.clean(end.text, { command: input.command })
          : null
      if (cleaned && cleaned.bytesOut < cleaned.bytesIn) {
        log.info("bash output cleaned", {
          bytesIn: cleaned.bytesIn,
          bytesOut: cleaned.bytesOut,
          saved: cleaned.bytesIn - cleaned.bytesOut,
        })
      }

      // Heuristic (shape-based) pipeline runs AFTER the common pipeline and
      // only when both flags are on. Same never-worse contract — a shape that
      // doesn't shrink the bytes is discarded.
      const heuristic =
        !file &&
        Flag.MIMOCODE_EXPERIMENTAL_TOKEN_EFFICIENCY &&
        Flag.MIMOCODE_EXPERIMENTAL_TOKEN_EFFICIENCY_HEURISTIC
          ? BashTokenEfficientHeuristic.cleanHeuristic(cleaned?.text ?? end.text, { command: input.command })
          : null
      if (heuristic && heuristic.bytesOut < heuristic.bytesIn) {
        log.info("bash output heuristic cleaned", {
          shape: heuristic.shape,
          bytesIn: heuristic.bytesIn,
          bytesOut: heuristic.bytesOut,
          saved: heuristic.bytesIn - heuristic.bytesOut,
        })
      }

      let output = heuristic?.text ?? cleaned?.text ?? end.text
      const emptyOutput = !output
      if (emptyOutput) output = "(no output)"

      if (cut && file) {
        const suffix = tail(raw, bytes - Buffer.byteLength(first, "utf-8")).text
        const shown = Buffer.byteLength(first, "utf-8") + Buffer.byteLength(suffix, "utf-8")
        output = `Warning: truncated output (original token count: ${Math.ceil(total / 4)})\n\n${first}\n…${Math.ceil((total - shown) / 4)} tokens truncated…\n${suffix}`
      }

      if (meta.length > 0) {
        output += "\n\n<bash_metadata>\n" + meta.join("\n") + "\n</bash_metadata>"
      }

      // Conflict-ownership affordance. When this command left git mid-merge with
      // unmerged paths, the result itself carries the rule (the conflict belongs
      // to the branch's owner) and the two literal commands that follow it —
      // because the model reads a tool result before its next tool call, and does
      // not re-read a system prompt assembled requests ago. Appended after command
      // output and never blocking; a tool-storage pointer may follow it so a
      // truncated result always ends with the address of its complete output.
      output += yield* MergeConflict.annotate({
        git: gitSvc,
        cwd: input.cwd,
        command: input.command,
        output,
      })
      if (file) output += `\n\nFull output saved to: ${file}`

      const metadata = {
        output: last || preview(output),
        exit: code,
        ...(aborted && session.terminating ? { status: "terminated" as const } : {}),
        ...(signal ? { signal } : {}),
        ...(emptyOutput ? { emptyOutput: true } : {}),
        description: input.description,
        truncated: cut,
        ...(file ? { outputPath: file } : {}),
      }
      if (expired) {
        // Use the timeout utility's status only when our timer won the race.
        return yield* Effect.die(new ToolResultError(output, {
          ...metadata,
          exit: 124,
          timedOut: true,
          timeoutMs: input.timeout,
        }))
      }
      return { title: input.description, metadata, output }
    })

    return () =>
      Effect.sync(() => {
        const shell = Shell.acceptable()
        const name = Shell.name(shell)
        log.info("bash tool using shell", { shell })

        return {
          description: DESCRIPTION.trim()
            .replaceAll("${shell}", () => name)
            .replaceAll("${platform}", process.platform)
            .replaceAll("${arch}", process.arch)
            .replaceAll("${timeout}", String(DEFAULT_TIMEOUT)),
          parameters: Parameters,
          execute: (params: z.infer<typeof Parameters>, ctx: Tool.Context) =>
            Effect.gen(function* () {
              const cwd = SessionCwd.get(ctx.sessionID)
              const timeout = params.timeout ?? DEFAULT_TIMEOUT
              const ps = PS.has(name)
              const root = yield* parse(params.command, ps)
              const scan = yield* collect(root, cwd, ps, shell)
              if (!Instance.containsPath(cwd)) scan.dirs.add(cwd)
              // Delete-containing commands normally use askDelete alone — the
              // delete UI shows the full command, so another bash prompt would
              // duplicate the confirmation. Auto-approved deletes still pass
              // through askDelete so an explicit `bash_delete: deny` wins, then
              // fall back to the regular ask so `bash: deny` wins too.
              // `tmpOnlyDelete` trusts one whose every target is provably inside
              // a temp root; scratch space holds no durable user work, and that
              // check fails closed on anything it cannot resolve.
              // Instance-scoped, NOT a process-global: one server process serves
              // many directories with independent permission state, so a global
              // carrier would let a permissive directory silently auto-approve
              // deletes in a strict one. Absent accessor ⇒ not exempt (ask).
              const autoApproveDelete =
                scan.deletes.size > 0 && ctx.autoApproveDelete ? yield* ctx.autoApproveDelete() : false
              const skipDeleteAsk = scan.deletes.size === 0 || (yield* tmpOnlyDelete(root, cwd, ps, shell))
              if (!skipDeleteAsk) {
                yield* askDelete(ctx, scan, params.command)
                if (autoApproveDelete) yield* ask(ctx, scan)
              } else {
                yield* ask(ctx, scan)
              }

              const env = yield* shellEnv(ctx, cwd)
              const ms = ctx.extra?.bashWait === false ? undefined : params.yield_time_ms ?? 10_000
              const description = params.command.split("\n", 1)[0].slice(0, 80)
              const input = {
                shell,
                name,
                command: params.command,
                root,
                cwd,
                env,
                timeout,
                maxOutputTokens: params.max_output_tokens ?? DEFAULT_MAX_OUTPUT_TOKENS,
                description,
              }
              return yield* BashSession.start(ctx, description, ms, (session) => run(input, ctx, session))
            }),
        }
      })
  }),
)
