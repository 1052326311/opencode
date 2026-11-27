import { expect } from "bun:test"
import { OpenCode } from "@opencode/client"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Mcp } from "@opencode/core/mcp/index"
import { Global } from "@opencode/util/global"
import { isRecord } from "@opencode/util/record"
import { Location } from "@opencode/schema/location"
import { AbsolutePath } from "@opencode/schema/schema"
import { Context, Deferred, Effect, Fiber } from "effect"
import { tempGlobalLayer } from "../../core/test/fixture/global"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { it } from "../../core/test/lib/effect"
import { serveRoutes } from "./fixture/routes"

const gatedServer = Effect.gen(function* () {
  const entered = yield* Deferred.make<void>()
  const release = yield* Deferred.make<void>()
  const http = Bun.serve({
    port: 0,
    async fetch(request) {
      if (request.method === "DELETE") return new Response(null, { status: 200 })
      if (request.method !== "POST") return new Response(null, { status: 405 })
      const message: unknown = await request.json()
      if (!isRecord(message)) return new Response(null, { status: 400 })
      if (message.id === undefined) return new Response(null, { status: 202 })
      const result = async () => {
        if (message.method === "initialize")
          return {
            protocolVersion: "2025-11-25",
            capabilities: { tools: {} },
            serverInfo: { name: "gated", version: "1" },
          }
        if (message.method === "tools/list") {
          await Effect.runPromise(Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(release))))
          return { tools: [{ name: "echo", inputSchema: { type: "object" } }] }
        }
        if (message.method === "tools/call") return { content: [{ type: "text", text: "ready" }] }
      }
      const value = await result()
      return Response.json({
        jsonrpc: "2.0",
        id: message.id,
        ...(value ? { result: value } : { error: { code: -32601, message: "Method not found" } }),
      })
    },
  })
  yield* Effect.addFinalizer(() => Effect.promise(() => http.stop(true)))
  return { url: http.url.toString(), entered: Deferred.await(entered), release: Deferred.succeed(release, undefined) }
})

it.live("concurrent client MCP additions expose a ready server while another catalog is blocked", () =>
  Effect.gen(function* () {
    const directory = (yield* tmpdirScoped("opencode-mcp-concurrency-")).path
    const server = yield* serveRoutes(
      {
        app: { version: "test" },
        database: { path: ":memory:" },
        models: { fetch: false },
        config: { directory, project: false, content: "{}" },
        fs: { filewatcher: false },
      },
      [Global.node.replace(tempGlobalLayer)],
    )
    yield* server.pluginsLoaded(directory)
    const api = OpenCode.make({
      baseUrl: "http://opencode.local",
      fetch: Object.assign(
        (input: string | URL | Request, init?: RequestInit) => server.handler(new Request(input, init)),
        { preconnect: fetch.preconnect },
      ),
    })
    const slow = yield* gatedServer
    const fast = yield* gatedServer
    const location = { directory }
    yield* Effect.gen(function* () {
      const adding = yield* Effect.promise(() =>
        api.experimental.mcp.add({
          server: "slow",
          location,
          config: { type: "remote", url: slow.url, oauth: false, protocol: "legacy" },
        }),
      ).pipe(Effect.forkScoped({ startImmediately: true }))
      yield* slow.entered
      const other = yield* Effect.promise(() =>
        api.experimental.mcp.add({
          server: "fast",
          location,
          config: { type: "remote", url: fast.url, oauth: false, protocol: "legacy" },
        }),
      ).pipe(Effect.forkScoped({ startImmediately: true }))
      yield* fast.entered.pipe(Effect.timeout("2 seconds"))
      expect(other.pollUnsafe()).toBeUndefined()
      yield* fast.release
      yield* Fiber.join(other)
      expect(adding.pollUnsafe()).toBeUndefined()
      const listed = yield* Effect.promise(() => api.mcp.list({ location }))
      expect(listed.data.map((server) => [server.name, server.status.status])).toEqual([
        ["fast", "connected"],
        ["slow", "pending"],
      ])
      const services = Context.get(server.context, LocationServiceMap.Service)
      const result = yield* Mcp.Service.use((mcp) => mcp.callTool({ server: "fast", name: "echo" })).pipe(
        Effect.provide(services.get(Location.Ref.make({ directory: AbsolutePath.make(directory) }))),
        Effect.provideContext(server.context),
      )
      expect(result.content).toEqual([{ type: "text", text: "ready" }])
      yield* slow.release
      yield* Fiber.join(adding)
      expect(
        (yield* Effect.promise(() => api.mcp.list({ location }))).data.every(
          (server) => server.status.status === "connected",
        ),
      ).toBeTrue()
    }).pipe(Effect.ensuring(Effect.all([slow.release, fast.release])))
  }),
)
