import http from "node:http"
import https from "node:https"
import net from "node:net"
import {Readable} from "node:stream"
import tls from "node:tls"
import * as zlib from "node:zlib"
import {SnapReqIdleTimeoutError} from "snapreq/errors"
import {buildCapabilities} from "snapreq/capabilities"
import SnapReqResponse from "snapreq/response"
import {describe, expect, it} from "velocious/build/src/testing/test.js"
import DockerConnection, {DEFAULT_STREAM_IDLE_TIMEOUT_MS, DockerConnectionTimeoutError} from "../src/docker-connection.js"
import {TLS_CERT, TLS_KEY} from "./support/tls-fixture.js"

const supportedResponseContentEncodings = () => [
  "gzip",
  "deflate",
  "br",
  ...(typeof zlib.createZstdDecompress === "function" ? ["zstd"] : [])
]
const supportedRequestBodyCompressionEncodings = () => [
  "gzip",
  "deflate",
  "br",
  ...(typeof zlib.createZstdCompress === "function" && typeof zlib.zstdDecompressSync === "function" ? ["zstd"] : [])
]

const decodeRequestBody = (body, encodingHeader) => {
  const encoding = Array.isArray(encodingHeader) ? encodingHeader.join(",") : encodingHeader

  if (!encoding || encoding === "identity") {
    return body
  }

  if (encoding === "gzip") {
    return zlib.gunzipSync(body)
  }

  if (encoding === "deflate") {
    return zlib.inflateSync(body)
  }

  if (encoding === "br") {
    return zlib.brotliDecompressSync(body)
  }

  if (encoding === "zstd" && typeof zlib.zstdDecompressSync === "function") {
    return zlib.zstdDecompressSync(body)
  }

  throw new Error(`Unsupported request body encoding in spec: ${encoding}`)
}

/**
 * SnapReq transport stand-in that answers immediately and then delivers the
 * scripted body chunks, so the progress-resetting idle watchdog is observable
 * without a real socket: an empty script never makes progress and must hit the
 * deadline, a delayed script re-arms the watchdog on every delivered chunk.
 * @param {{chunks: Array<Buffer>, chunkDelayMs: number}} script
 * @returns {import("snapreq/transports/select").Transport}
 */
const scriptedStreamTransport = ({chunks, chunkDelayMs}) => ({
  capabilities: buildCapabilities({responseStreaming: true, abort: true}),
  async performRequest(request) {
    /** @type {Error | null} */
    let controlError = null
    /** @type {(() => void) | null} */
    let release = null

    return new SnapReqResponse({
      method: request.method,
      url: request.url,
      status: 200,
      stream: (async function* () {
        for (const chunk of chunks) {
          if (chunkDelayMs > 0) {
            await new Promise((resolve) => setTimeout(resolve, chunkDelayMs))
          }

          if (controlError) {
            throw controlError
          }

          yield chunk
        }

        if (chunks.length === 0) {
          // A stream that delivers nothing stays open until the control cancels it.
          await new Promise((resolve) => {
            release = resolve
          })

          if (controlError) {
            throw controlError
          }
        }
      })(),
      onBodyProgress: () => request.onProgress?.("response_body"),
      cancelBody: (error) => {
        controlError = error
        release?.()
      }
    })
  }
})

describe("DockerConnection", () => {
  it("creates an HTTP connection", () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375})

    try {
      expect(connection.host).toEqual("127.0.0.1")
      expect(connection.port).toEqual(2375)
      expect(connection.useTls).toEqual(false)
      expect(connection.socketPath).toEqual(undefined)
    } finally {
      connection.close()
    }
  })

  it("keeps direct Docker HTTP connections alive by default", async () => {
    let connectionCount = 0
    const server = http.createServer((_req, res) => {
      res.writeHead(200, {"Content-Type": "application/json"})
      res.end(JSON.stringify({ok: true}))
    })
    server.on("connection", () => {
      connectionCount += 1
    })

    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      await connection.request({method: "GET", path: "/first"})
      await connection.request({method: "GET", path: "/second"})

      expect(connection.client._nodeConfig.keepAlive).toEqual(true)
      expect(connectionCount).toEqual(1)
    } finally {
      connection.close()
      server.close()
    }
  })

  it("releases completed direct HTTP connections when keep-alive is disabled", async () => {
    const activeSockets = new Set()
    const closedSockets = []
    const server = http.createServer((_req, res) => {
      res.writeHead(200, {"Content-Type": "application/json"})
      res.end(JSON.stringify({ok: true}))
    })
    server.on("connection", (socket) => {
      activeSockets.add(socket)
      closedSockets.push(new Promise((resolve) => socket.once("close", resolve)))
      socket.once("close", () => activeSockets.delete(socket))
    })

    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port, keepAlive: false})

    try {
      await connection.request({method: "GET", path: "/first"})
      await closedSockets[0]
      await connection.request({method: "GET", path: "/second"})
      await closedSockets[1]

      expect(connection.client._nodeConfig.keepAlive).toEqual(false)
      expect(closedSockets).toHaveLength(2)
      expect(activeSockets.size).toEqual(0)
    } finally {
      connection.close()
      server.close()
    }
  })

  it("keeps an active custom-socket response open until its owner completes", async () => {
    const activeSockets = new Set()
    let finishResponse
    let responseStarted
    const responseStartedPromise = new Promise((resolve) => {
      responseStarted = resolve
    })
    const server = http.createServer((_req, res) => {
      res.writeHead(200, {"Content-Type": "application/json"})
      res.write('{"ok":')
      finishResponse = () => res.end("true}")
      responseStarted()
    })
    server.on("connection", (socket) => {
      activeSockets.add(socket)
      socket.once("close", () => activeSockets.delete(socket))
    })

    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve))
    const port = server.address().port
    const connection = new DockerConnection({
      host: "docker.invalid",
      port: 2375,
      keepAlive: false,
      createConnection(_options, callback) {
        return net.connect({host: "127.0.0.1", port}, callback)
      }
    })

    try {
      const resultPromise = connection.request({method: "GET", path: "/active"})

      await responseStartedPromise
      expect(activeSockets.size).toEqual(1)

      finishResponse()
      expect(await resultPromise).toEqual({ok: true})
      await new Promise((resolve) => [...activeSockets][0]?.once("close", resolve) ?? resolve())

      expect(activeSockets.size).toEqual(0)
    } finally {
      connection.close()
      server.close()
    }
  })

  it("releases repeated completed HTTPS socket-factory connections when keep-alive is disabled", async () => {
    const activeSockets = new Set()
    const closedSockets = []
    let createConnectionCalls = 0
    const server = https.createServer({cert: TLS_CERT, key: TLS_KEY}, (_req, res) => {
      res.writeHead(200, {"Content-Type": "application/json"})
      res.end(JSON.stringify({ok: true}))
    })
    server.on("connection", (socket) => {
      activeSockets.add(socket)
      closedSockets.push(new Promise((resolve) => socket.once("close", resolve)))
      socket.once("close", () => activeSockets.delete(socket))
    })

    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve))
    const port = server.address().port
    const connection = new DockerConnection({
      host: "docker.invalid",
      port: 2376,
      keepAlive: false,
      tls: {ca: TLS_CERT},
      createTlsConnection(options, callback) {
        createConnectionCalls += 1
        let settled = false
        const socket = tls.connect({...options, host: "127.0.0.1", port, servername: "localhost"})
        const settle = (error) => {
          if (settled) return
          settled = true
          socket.off("secureConnect", onConnect)
          socket.off("error", onError)
          callback?.(error, error ? undefined : socket)
        }
        const onConnect = () => settle(null)
        const onError = (error) => settle(error)

        socket.once("secureConnect", onConnect)
        socket.once("error", onError)
        return socket
      }
    })

    try {
      await connection.request({method: "GET", path: "/first"})
      await closedSockets[0]
      await connection.request({method: "GET", path: "/second"})
      await closedSockets[1]

      const transport = connection.client._transportPreference

      expect(transport.keepAlive).toEqual(false)
      expect(transport._httpsAgent.options.keepAlive).toEqual(false)
      expect(createConnectionCalls).toEqual(2)
      expect(activeSockets.size).toEqual(0)
      expect(Object.keys(transport._httpsAgent.sockets)).toHaveLength(0)
      expect(Object.keys(transport._httpsAgent.freeSockets)).toHaveLength(0)
    } finally {
      connection.close()
      server.close()
    }
  })

  it("recovers from a failed request without poisoning a long-lived connection object", async () => {
    let requestCount = 0
    const server = http.createServer((req, res) => {
      requestCount += 1

      if (requestCount === 1) {
        req.socket.destroy()
        return
      }

      res.writeHead(200, {"Content-Type": "application/json"})
      res.end(JSON.stringify({ok: true}))
    })

    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port, keepAlive: false})

    try {
      await expect(async () => await connection.request({method: "GET", path: "/failed"})).toThrow()
      expect(await connection.request({method: "GET", path: "/successful"})).toEqual({ok: true})
      expect(requestCount).toEqual(2)
    } finally {
      connection.close()
      server.close()
    }
  })

  it("brackets IPv6 hosts when composing the base URL", () => {
    const connection = new DockerConnection({host: "::1", port: 2375})

    try {
      expect(connection.client.baseUrl).toEqual("http://[::1]:2375")
    } finally {
      connection.close()
    }
  })

  it("creates a Unix-socket connection", () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375, socketPath: "/var/run/docker.sock"})

    try {
      expect(connection.socketPath).toEqual("/var/run/docker.sock")
      expect(connection.useTls).toEqual(false)
    } finally {
      connection.close()
    }
  })

  it("routes buffered requests through a custom HTTP agent", async () => {
    let createConnectionCalls = 0
    let capturedRequest = null

    const server = http.createServer((req, res) => {
      capturedRequest = {method: req.method, url: req.url, host: req.headers.host}
      res.writeHead(200, {"Content-Type": "application/json"})
      res.end(JSON.stringify({ApiVersion: "1.45"}))
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const agent = new http.Agent({keepAlive: false})

    agent.createConnection = (_options, callback) => {
      createConnectionCalls += 1
      return net.connect({host: "127.0.0.1", port}, callback)
    }
    const connection = new DockerConnection({host: "docker.invalid", port: 2375, agent})

    try {
      const result = await connection.request({method: "GET", path: "/version"})

      expect(result.ApiVersion).toEqual("1.45")
      expect(capturedRequest.method).toEqual("GET")
      expect(capturedRequest.url).toEqual("/version")
      expect(capturedRequest.host).toEqual("docker.invalid:2375")
      expect(createConnectionCalls).toEqual(1)
    } finally {
      connection.close()
      agent.destroy()
      server.close()
    }
  })

  it("routes buffered requests through a custom createConnection factory", async () => {
    let createConnectionCalls = 0

    const server = http.createServer((_req, res) => {
      res.writeHead(200, {"Content-Type": "application/json"})
      res.end(JSON.stringify({ApiVersion: "1.46"}))
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({
      host: "docker.invalid",
      port: 2375,
      createConnection(_options, callback) {
        createConnectionCalls += 1
        return net.connect({host: "127.0.0.1", port}, callback)
      }
    })

    try {
      const result = await connection.request({method: "GET", path: "/version"})

      expect(result.ApiVersion).toEqual("1.46")
      expect(createConnectionCalls).toEqual(1)
    } finally {
      connection.close()
      server.close()
    }
  })

  it("treats an HTTPS agent as a TLS connection", () => {
    const httpsAgent = new http.Agent({keepAlive: false})
    const connection = new DockerConnection({host: "docker.invalid", port: 2376, httpsAgent})

    try {
      expect(connection.useTls).toEqual(true)
      expect(connection.client.baseUrl).toEqual("https://docker.invalid:2376")
    } finally {
      connection.close()
      httpsAgent.destroy()
    }
  })

  it("treats a TLS socket factory as a TLS connection", () => {
    const connection = new DockerConnection({
      host: "docker.invalid",
      port: 2376,
      createTlsConnection() {
        return net.connect({host: "127.0.0.1", port: 9})
      }
    })

    try {
      expect(connection.useTls).toEqual(true)
      expect(connection.client.baseUrl).toEqual("https://docker.invalid:2376")
    } finally {
      connection.close()
    }
  })

  it("forwards an explicit SnapReq transport override", async () => {
    const transport = {
      capabilities: {},
      async performRequest() {
        throw new Error("not used")
      }
    }
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375, transport})

    try {
      expect(connection.client._transportPreference).toEqual(transport)
    } finally {
      connection.close()
    }
  })

  it("creates an HTTPS connection that forwards TLS options to the transport", () => {
    const tlsOptions = {
      ca: "fake-ca-cert",
      cert: "fake-client-cert",
      key: "fake-client-key"
    }
    const connection = new DockerConnection({host: "127.0.0.1", port: 2376, tls: tlsOptions})

    try {
      expect(connection.useTls).toEqual(true)
      expect(connection.tls).toEqual(tlsOptions)
    } finally {
      connection.close()
    }
  })

  it("forwards rejectUnauthorized=false to the transport so untrusted server certs are accepted", () => {
    const connection = new DockerConnection({
      host: "127.0.0.1",
      port: 2376,
      tls: {
        ca: "fake-ca-cert",
        cert: "fake-client-cert",
        key: "fake-client-key",
        rejectUnauthorized: false
      }
    })

    try {
      expect(connection.useTls).toEqual(true)
      expect(connection.tls.rejectUnauthorized).toEqual(false)
    } finally {
      connection.close()
    }
  })

  it("forwards rejectUnauthorized=true to the transport when explicitly requested", () => {
    const connection = new DockerConnection({
      host: "127.0.0.1",
      port: 2376,
      tls: {
        ca: "fake-ca-cert",
        cert: "fake-client-cert",
        key: "fake-client-key",
        rejectUnauthorized: true
      }
    })

    try {
      expect(connection.tls.rejectUnauthorized).toEqual(true)
    } finally {
      connection.close()
    }
  })

  it("makes a GET request and parses JSON response", async () => {
    let capturedRequest = null

    const server = http.createServer((req, res) => {
      capturedRequest = {method: req.method, url: req.url}
      res.writeHead(200, {"Content-Type": "application/json"})
      res.end(JSON.stringify({ApiVersion: "1.45"}))
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      const result = await connection.request({method: "GET", path: "/version"})

      expect(capturedRequest.method).toEqual("GET")
      expect(capturedRequest.url).toEqual("/version")
      expect(result.ApiVersion).toEqual("1.45")
    } finally {
      connection.close()
      server.close()
    }
  })

  it("times out a buffered request when the host accepts the connection but never responds", async () => {
    const server = http.createServer(() => {
      // Intentionally never respond, simulating an unreachable/wedged daemon.
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port, timeoutMs: 100})

    try {
      await expect(async () => await connection.request({method: "GET", path: "/_ping"}))
        .toThrow("Docker request timed out after 100ms: GET /_ping")
    } finally {
      connection.close()
      server.close()
    }
  })

  it("times out while buffering a response body", async () => {
    const server = http.createServer((req, res) => {
      res.writeHead(200, {"Content-Type": "application/json"})
      res.write("{")
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port, timeoutMs: 100})

    try {
      await expect(async () => await connection.request({method: "GET", path: "/version"}))
        .toThrow("Docker request timed out after 100ms: GET /version")
    } finally {
      connection.close()
      server.close()
    }
  })

  it("retries a timed-out buffered request when retry is enabled", async () => {
    let attempts = 0

    const server = http.createServer((req, res) => {
      attempts += 1

      // First attempt never responds (stalled connection); the retry succeeds.
      if (attempts === 1) return

      res.writeHead(200, {"Content-Type": "application/json"})
      res.end(JSON.stringify({Id: "sha256:timeout-retry-success"}))
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port, timeoutMs: 100})

    try {
      const result = await connection.request({method: "POST", path: "/commit", retry: {tries: 2, waitMs: 1}})

      expect(attempts).toEqual(2)
      expect(result.Id).toEqual("sha256:timeout-retry-success")
    } finally {
      connection.close()
      server.close()
    }
  })

  it("maps raw ETIMEDOUT buffered request errors to DockerConnectionTimeoutError", async () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375, timeoutMs: 120_000})

    connection.client = {
      async request() {
        const error = /** @type {Error & {code: string}} */ (new Error("read ETIMEDOUT"))

        error.code = "ETIMEDOUT"
        throw error
      },
      close() {}
    }

    try {
      await expect(async () => await connection.request({
        method: "GET",
        path: "/containers/tensorbuzz-build/stats",
        query: {stream: false}
      })).toThrow("Docker request timed out after 120000ms: GET /containers/tensorbuzz-build/stats?stream=false")
    } finally {
      connection.close()
    }
  })

  it("preserves SnapReq idle timeout classification", () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375})
    const error = new SnapReqIdleTimeoutError({
      method: "GET",
      url: "http://127.0.0.1:2375/containers/abc/archive",
      idleTimeoutMs: 8_765,
      phase: "response_body"
    })

    try {
      const mapped = connection.mapSnapReqTimeoutError(error, "GET", "/containers/abc/archive", 0)

      expect(mapped).toBeInstanceOf(DockerConnectionTimeoutError)
      expect(mapped.message).toEqual("Docker request made no progress for 8765ms during response_body: GET /containers/abc/archive")
      expect(mapped.timeoutKind).toEqual("idle")
      expect(mapped.timeoutMs).toEqual(8_765)
      expect(mapped.idleTimeoutMs).toEqual(8_765)
      expect(mapped.phase).toEqual("response_body")
    } finally {
      connection.close()
    }
  })

  it("requests supported response content encodings by default", async () => {
    let acceptEncoding = null

    const server = http.createServer((req, res) => {
      acceptEncoding = req.headers["accept-encoding"]
      res.writeHead(200, {"Content-Type": "application/json"})
      res.end(JSON.stringify({ApiVersion: "1.45"}))
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      await connection.request({method: "GET", path: "/version"})

      expect(acceptEncoding).toEqual(supportedResponseContentEncodings().join(", "))
    } finally {
      connection.close()
      server.close()
    }
  })

  it("does not overwrite an explicit Accept-Encoding header", async () => {
    let acceptEncoding = null

    const server = http.createServer((req, res) => {
      acceptEncoding = req.headers["accept-encoding"]
      res.writeHead(200, {"Content-Type": "application/json"})
      res.end(JSON.stringify({ApiVersion: "1.45"}))
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      await connection.request({
        method: "GET",
        path: "/version",
        headers: {"Accept-Encoding": "identity"}
      })

      expect(acceptEncoding).toEqual("identity")
    } finally {
      connection.close()
      server.close()
    }
  })

  it("decodes gzip and deflate buffered responses", async () => {
    let requestCount = 0
    const gzipBody = zlib.gzipSync(Buffer.from(JSON.stringify({encoding: "gzip"})))
    const deflateBody = zlib.deflateSync(Buffer.from(JSON.stringify({encoding: "deflate"})))

    const server = http.createServer((_req, res) => {
      requestCount += 1

      if (requestCount === 1) {
        res.writeHead(200, {"Content-Encoding": "gzip", "Content-Type": "application/json"})
        res.end(gzipBody)
      } else {
        res.writeHead(200, {"Content-Encoding": "deflate", "Content-Type": "application/json"})
        res.end(deflateBody)
      }
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      const gzipResult = await connection.request({method: "GET", path: "/gzip"})
      const deflateResult = await connection.request({method: "GET", path: "/deflate"})

      expect(gzipResult).toEqual({encoding: "gzip"})
      expect(deflateResult).toEqual({encoding: "deflate"})
    } finally {
      connection.close()
      server.close()
    }
  })

  it("decodes brotli and zstd buffered responses when Node supports them", async () => {
    const responseBodies = [
      {
        body: zlib.brotliCompressSync(Buffer.from(JSON.stringify({encoding: "br"}))),
        encoding: "br"
      }
    ]

    if (typeof zlib.zstdCompressSync === "function") {
      responseBodies.push({
        body: zlib.zstdCompressSync(Buffer.from(JSON.stringify({encoding: "zstd"}))),
        encoding: "zstd"
      })
    }

    let requestIndex = 0
    const server = http.createServer((_req, res) => {
      const responseBody = responseBodies[requestIndex]

      requestIndex += 1
      res.writeHead(200, {"Content-Encoding": responseBody.encoding, "Content-Type": "application/json"})
      res.end(responseBody.body)
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      for (const responseBody of responseBodies) {
        const result = await connection.request({method: "GET", path: `/${responseBody.encoding}`})

        expect(result).toEqual({encoding: responseBody.encoding})
      }
    } finally {
      connection.close()
      server.close()
    }
  })

  it("decodes gzip streaming responses before returning the stream", async () => {
    const payload = zlib.gzipSync(Buffer.from("compressed stream output"))

    const server = http.createServer((_req, res) => {
      res.writeHead(200, {"Content-Encoding": "gzip", "Content-Type": "application/vnd.docker.raw-stream"})
      res.end(payload)
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      const {stream} = await connection.requestStream({method: "GET", path: "/stream"})
      const chunks = []

      for await (const chunk of stream) {
        chunks.push(chunk)
      }

      expect(Buffer.concat(chunks).toString("utf8")).toEqual("compressed stream output")
    } finally {
      connection.close()
      server.close()
    }
  })

  it("times out an explicitly bounded streaming response body", async () => {
    const server = http.createServer((_req, res) => {
      res.writeHead(200, {"Content-Type": "application/vnd.docker.raw-stream"})
      res.write("partial stream output")
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      const {stream} = await connection.requestStream({method: "GET", path: "/stream", timeoutMs: 50})

      await expect(async () => {
        const chunks = []

        for await (const chunk of stream) {
          chunks.push(chunk)
        }
      }).toThrow("Docker request timed out after 50ms: GET /stream")
    } finally {
      connection.close()
      server.close()
    }
  })

  it("releases the socket error listener when a streamed response is destroyed before its first read", async () => {
    const server = http.createServer((_req, res) => {
      res.writeHead(200, {"Content-Type": "application/vnd.docker.raw-stream"})
      res.write("partial stream output")
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const sockets = []
    const listenerCountAtConnect = []
    const connection = new DockerConnection({
      host: "127.0.0.1",
      port,
      createConnection(options, oncreate) {
        const socket = net.connect(options, () => {
          sockets.push(socket)
          listenerCountAtConnect.push(socket.listenerCount("error"))
          oncreate?.(null, socket)
        })

        return socket
      }
    })

    try {
      const {stream} = await connection.requestStream({method: "POST", path: "/exec/exec-123/start"})
      const socket = sockets[0]
      const baseline = listenerCountAtConnect[0]

      expect(socket.listenerCount("error")).toEqual(baseline + 1)

      stream.destroy()

      await new Promise((resolve) => stream.once("close", resolve))

      expect(socket.listenerCount("error")).toEqual(baseline)
    } finally {
      connection.close()
      server.close()
    }
  })

  it("maps raw ETIMEDOUT streaming response errors to DockerConnectionTimeoutError", async () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375, timeoutMs: 120_000})

    connection.client = {
      async requestStream() {
        return {
          status: 200,
          streamable: true,
          stream() {
            return (async function* () {
              yield Buffer.from("partial output")

              const error = /** @type {Error & {code: string}} */ (new Error("read ETIMEDOUT"))

              error.code = "ETIMEDOUT"
              throw error
            })()
          }
        }
      },
      close() {}
    }

    try {
      const {stream} = await connection.requestStream({method: "POST", path: "/exec/exec-123/start"})

      await expect(async () => {
        const chunks = []

        for await (const chunk of stream) {
          chunks.push(chunk)
        }
      }).toThrow("Docker request timed out after 120000ms: POST /exec/exec-123/start")
    } finally {
      connection.close()
    }
  })

  it("maps idle timeouts while buffering streaming error responses", async () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375})

    connection.client = {
      async requestStream() {
        return {
          status: 500,
          async buffer() {
            throw new SnapReqIdleTimeoutError({
              method: "GET",
              url: "http://127.0.0.1:2375/containers/abc/archive",
              idleTimeoutMs: 8_765,
              phase: "response_body"
            })
          }
        }
      },
      close() {}
    }

    try {
      let thrownError

      try {
        await connection.requestStream({method: "GET", path: "/containers/abc/archive", idleTimeoutMs: 8_765, timeoutMs: 0})
      } catch (error) {
        thrownError = error
      }

      expect(thrownError).toBeInstanceOf(DockerConnectionTimeoutError)
      expect(thrownError.timeoutKind).toEqual("idle")
      expect(thrownError.timeoutMs).toEqual(8_765)
      expect(thrownError.idleTimeoutMs).toEqual(8_765)
      expect(thrownError.phase).toEqual("response_body")
    } finally {
      connection.close()
    }
  })

  it("fails clearly for unsupported response content encodings", async () => {
    const server = http.createServer((_req, res) => {
      res.writeHead(200, {"Content-Encoding": "compress", "Content-Type": "application/json"})
      res.end(JSON.stringify({ApiVersion: "1.45"}))
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})
    let thrownError = null

    try {
      await connection.request({method: "GET", path: "/version"})
    } catch (error) {
      thrownError = error
    } finally {
      connection.close()
      server.close()
    }

    expect(thrownError).not.toEqual(null)
    expect(thrownError.message).toMatch(/response content-encoding "compress"/)
  })

  it("makes a POST request with JSON body", async () => {
    let capturedRequest = null

    const server = http.createServer((req, res) => {
      let body = ""

      req.on("data", (chunk) => { body += chunk })
      req.on("end", () => {
        capturedRequest = {
          method: req.method,
          url: req.url,
          body,
          contentType: req.headers["content-type"]
        }
        res.writeHead(201, {"Content-Type": "application/json"})
        res.end(JSON.stringify({Id: "abc123"}))
      })
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      const result = await connection.request({
        method: "POST",
        path: "/containers/create",
        query: {name: "test-container"},
        body: {Image: "ubuntu:24.04"}
      })

      expect(capturedRequest.method).toEqual("POST")
      expect(capturedRequest.url).toEqual("/containers/create?name=test-container")
      expect(capturedRequest.contentType).toEqual("application/json")
      expect(JSON.parse(capturedRequest.body)).toEqual({Image: "ubuntu:24.04"})
      expect(result.Id).toEqual("abc123")
    } finally {
      connection.close()
      server.close()
    }
  })

  it("compresses request bodies when bodyCompression is set", async () => {
    const capturedRequests = []

    const server = http.createServer((req, res) => {
      const chunks = []

      req.on("data", (chunk) => {
        chunks.push(chunk)
      })
      req.on("end", () => {
        const decodedBody = decodeRequestBody(Buffer.concat(chunks), req.headers["content-encoding"])

        capturedRequests.push({
          contentEncoding: req.headers["content-encoding"],
          contentLength: req.headers["content-length"],
          parsedBody: JSON.parse(decodedBody.toString("utf-8"))
        })
        res.writeHead(200, {"Content-Type": "application/json"})
        res.end(JSON.stringify({ok: true}))
      })
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})
    const encodings = supportedRequestBodyCompressionEncodings()

    try {
      for (const encoding of encodings) {
        const result = await connection.request({
          method: "POST",
          path: `/containers/create/${encoding}`,
          body: {Image: `ubuntu:${encoding}`},
          bodyCompression: encoding
        })

        expect(result).toEqual({ok: true})
      }

      expect(capturedRequests.map((request) => request.contentEncoding)).toEqual(encodings)
      expect(capturedRequests.map((request) => request.contentLength)).toEqual(encodings.map(() => undefined))
      expect(capturedRequests.map((request) => request.parsedBody)).toEqual(encodings.map((encoding) => ({Image: `ubuntu:${encoding}`})))
    } finally {
      connection.close()
      server.close()
    }
  })

  it("does not combine bodyCompression with an explicit Content-Encoding header", async () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375})
    let thrownError = null

    try {
      await connection.request({
        method: "POST",
        path: "/containers/create",
        body: {Image: "ubuntu:24.04"},
        bodyCompression: "gzip",
        headers: {"Content-Encoding": "gzip"}
      })
    } catch (error) {
      thrownError = error
    } finally {
      connection.close()
    }

    expect(thrownError).not.toEqual(null)
    expect(thrownError.message).toMatch(/cannot combine bodyCompression with an explicit Content-Encoding header/i)
  })

  it("handles 404 error responses by throwing with status and message", async () => {
    const server = http.createServer((_req, res) => {
      res.writeHead(404, {"Content-Type": "application/json"})
      res.end(JSON.stringify({message: "No such container"}))
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      let thrownError = null

      try {
        await connection.request({method: "GET", path: "/containers/missing/json"})
      } catch (error) {
        thrownError = error
      }

      expect(thrownError).not.toEqual(null)
      expect(thrownError.message).toMatch(/404/)
      expect(thrownError.message).toMatch(/No such container/)
    } finally {
      connection.close()
      server.close()
    }
  })

  it("handles 500 error responses by throwing with status and message", async () => {
    const server = http.createServer((_req, res) => {
      res.writeHead(500, {"Content-Type": "application/json"})
      res.end(JSON.stringify({message: "server error"}))
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      let thrownError = null

      try {
        await connection.request({method: "DELETE", path: "/containers/abc123"})
      } catch (error) {
        thrownError = error
      }

      expect(thrownError).not.toEqual(null)
      expect(thrownError.message).toMatch(/500/)
      expect(thrownError.message).toMatch(/server error/)
    } finally {
      connection.close()
      server.close()
    }
  })

  it("retries retryable Docker API errors when retry is enabled", async () => {
    let attempts = 0

    const server = http.createServer((_req, res) => {
      attempts += 1

      if (attempts === 1) {
        res.writeHead(500, {"Content-Type": "application/json"})
        res.end(JSON.stringify({message: "failed to export layer: CreateDiff: failed to commit: no such file or directory"}))
      } else {
        res.writeHead(200, {"Content-Type": "application/json"})
        res.end(JSON.stringify({Id: "sha256:retry-success"}))
      }
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      const result = await connection.request({
        method: "POST",
        path: "/commit",
        retry: {tries: 2, waitMs: 1}
      })

      expect(attempts).toEqual(2)
      expect(result.Id).toEqual("sha256:retry-success")
    } finally {
      connection.close()
      server.close()
    }
  })

  it("preserves explicit zero retry options", () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375})

    try {
      expect(connection.normalizedRetryOptions({tries: 0, waitMs: 0})).toEqual({tries: 0, waitMs: 0})
    } finally {
      connection.close()
    }
  })

  it("passes explicit zero retry wait through to the retry delay", async () => {
    let attempts = 0
    const retryWaits = []

    const server = http.createServer((_req, res) => {
      attempts += 1

      if (attempts === 1) {
        res.writeHead(500, {"Content-Type": "application/json"})
        res.end(JSON.stringify({message: "failed to export layer: CreateDiff: failed to commit: no such file or directory"}))
      } else {
        res.writeHead(200, {"Content-Type": "application/json"})
        res.end(JSON.stringify({Id: "sha256:retry-success"}))
      }
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    connection.wait = async (waitMs) => {
      retryWaits.push(waitMs)
    }

    try {
      const result = await connection.request({
        method: "POST",
        path: "/commit",
        retry: {tries: 2, waitMs: 0}
      })

      expect(attempts).toEqual(2)
      expect(retryWaits).toEqual([0])
      expect(result.Id).toEqual("sha256:retry-success")
    } finally {
      connection.close()
      server.close()
    }
  })

  it("does not retry persistent Docker API 500 errors when retry is enabled", async () => {
    let attempts = 0

    const server = http.createServer((_req, res) => {
      attempts += 1
      res.writeHead(500, {"Content-Type": "application/json"})
      res.end(JSON.stringify({message: "server error"}))
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      let thrownError = null

      try {
        await connection.request({
          method: "POST",
          path: "/commit",
          retry: {tries: 2, waitMs: 0}
        })
      } catch (error) {
        thrownError = error
      }

      expect(attempts).toEqual(1)
      expect(thrownError).not.toEqual(null)
      expect(thrownError.message).toMatch(/server error/)
    } finally {
      connection.close()
      server.close()
    }
  })

  it("does not retry Docker API errors when retry is disabled", async () => {
    let attempts = 0

    const server = http.createServer((_req, res) => {
      attempts += 1
      res.writeHead(500, {"Content-Type": "application/json"})
      res.end(JSON.stringify({message: "server error"}))
    })

    await new Promise((resolve) => server.listen(0, resolve))
    const port = server.address().port
    const connection = new DockerConnection({host: "127.0.0.1", port})

    try {
      let thrownError = null

      try {
        await connection.request({method: "POST", path: "/commit"})
      } catch (error) {
        thrownError = error
      }

      expect(attempts).toEqual(1)
      expect(thrownError).not.toEqual(null)
      expect(thrownError.message).toMatch(/server error/)
    } finally {
      connection.close()
      server.close()
    }
  })

  it("forwards buffered request options including idleTimeoutMs to SnapReq", async () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375, timeoutMs: 120_000})
    const signal = new AbortController().signal
    const body = Buffer.from("request body")
    let captured = null

    connection.client = {
      async request(options) {
        captured = options

        return {status: 200, async buffer() { return Buffer.from("{}") }}
      },
      close() {}
    }

    try {
      await connection.requestRaw({
        method: "POST",
        path: "/_ping",
        body,
        headers: {"X-Request-Test": "buffered"},
        idleTimeoutMs: 8_765,
        retry: {tries: 1, waitMs: 0},
        signal,
        timeoutMs: 4_321
      })

      expect(captured.method).toEqual("POST")
      expect(captured.path).toEqual("/_ping")
      expect(captured.body).toEqual(body)
      expect(captured.headers["X-Request-Test"]).toEqual("buffered")
      expect(captured.signal).toEqual(signal)
      expect(captured.timeoutMs).toEqual(4_321)
      expect(captured.idleTimeoutMs).toEqual(8_765)
    } finally {
      connection.close()
    }
  })

  it("forwards streaming request options including idleTimeoutMs to SnapReq", async () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375, timeoutMs: 120_000})
    const signal = new AbortController().signal
    const body = Readable.from([Buffer.from("request stream")])
    let captured = null

    connection.client = {
      async requestStream(options) {
        captured = options

        return {
          status: 200,
          streamable: true,
          stream() {
            return (async function* () {})()
          }
        }
      },
      close() {}
    }

    try {
      await connection.requestStream({
        method: "POST",
        path: "/stream",
        body,
        headers: {"X-Request-Test": "streaming"},
        idleTimeoutMs: 8_765,
        retry: true,
        signal,
        timeoutMs: 4_321
      })

      expect(captured.method).toEqual("POST")
      expect(captured.path).toEqual("/stream")
      expect(captured.body).toEqual(body)
      expect(captured.headers["X-Request-Test"]).toEqual("streaming")
      expect(captured.signal).toEqual(signal)
      expect(captured.timeoutMs).toEqual(4_321)
      expect(captured.idleTimeoutMs).toEqual(8_765)
    } finally {
      connection.close()
    }
  })

  it("applies the connection stream idle default when a streaming request omits idleTimeoutMs", async () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375})
    let captured = null

    connection.client = {
      async requestStream(options) {
        captured = options

        return {status: 200, streamable: true, stream() { return (async function* () {})() }}
      },
      close() {}
    }

    try {
      await connection.requestStream({method: "GET", path: "/containers/abc/logs"})

      expect(captured.idleTimeoutMs).toEqual(DEFAULT_STREAM_IDLE_TIMEOUT_MS)
    } finally {
      connection.close()
    }
  })

  it("keeps buffered requests without an idle timeout when the caller omits one", async () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375})
    let captured = null

    connection.client = {
      async request(options) {
        captured = options

        return {status: 200, async buffer() { return Buffer.from("{}") }}
      },
      close() {}
    }

    try {
      await connection.requestRaw({method: "GET", path: "/version"})

      expect(captured.idleTimeoutMs).toEqual(undefined)
      expect(captured.timeoutMs).toEqual(120_000)
    } finally {
      connection.close()
    }
  })

  it("fails a stream that delivers nothing at its idle deadline", async () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375, transport: scriptedStreamTransport({chunks: [], chunkDelayMs: 0})})

    /** @type {unknown | null} */
    let thrownError = null

    try {
      const {stream} = await connection.requestStream({method: "GET", path: "/containers/abc/logs", idleTimeoutMs: 60})

      try {
        for await (const _chunk of stream) {
          // Consuming nothing is the point: the watchdog must fire on inactivity.
        }
      } catch (error) {
        thrownError = error
      }

      expect(thrownError).toBeInstanceOf(DockerConnectionTimeoutError)
      expect(thrownError.timeoutKind).toEqual("idle")
      expect(thrownError.idleTimeoutMs).toEqual(60)
    } finally {
      connection.close()
    }
  })

  it("keeps a stream that keeps making progress past its idle deadline", async () => {
    const connection = new DockerConnection({
      host: "127.0.0.1",
      port: 2375,
      transport: scriptedStreamTransport({chunks: [Buffer.from("a"), Buffer.from("b"), Buffer.from("c"), Buffer.from("d")], chunkDelayMs: 20})
    })

    try {
      const {stream} = await connection.requestStream({method: "GET", path: "/containers/abc/logs", idleTimeoutMs: 60})
      /** @type {string[]} */
      const chunks = []

      for await (const chunk of stream) {
        chunks.push(Buffer.from(chunk).toString("utf8"))
      }

      expect(chunks).toEqual(["a", "b", "c", "d"])
    } finally {
      connection.close()
    }
  })

  it("applies the connection streamIdleTimeoutMs override to a stream that omits the per-request idle timeout", async () => {
    const connection = new DockerConnection({
      host: "127.0.0.1",
      port: 2375,
      streamIdleTimeoutMs: 60,
      transport: scriptedStreamTransport({chunks: [], chunkDelayMs: 0})
    })

    /** @type {unknown | null} */
    let thrownError = null

    try {
      const {stream} = await connection.requestStream({method: "GET", path: "/containers/abc/logs"})

      try {
        for await (const _chunk of stream) {
          // The watchdog must fire on inactivity, not on the caller having passed a value.
        }
      } catch (error) {
        thrownError = error
      }

      expect(thrownError).toBeInstanceOf(DockerConnectionTimeoutError)
      expect(thrownError.timeoutKind).toEqual("idle")
      expect(thrownError.idleTimeoutMs).toEqual(60)
    } finally {
      connection.close()
    }
  })

  it("lets a stream that is expected to stay quiet opt out of the idle watchdog with idleTimeoutMs 0", async () => {
    const connection = new DockerConnection({
      host: "127.0.0.1",
      port: 2375,
      streamIdleTimeoutMs: 40,
      transport: scriptedStreamTransport({chunks: [Buffer.from("late")], chunkDelayMs: 80})
    })

    try {
      const {stream} = await connection.requestStream({method: "GET", path: "/containers/abc/logs", idleTimeoutMs: 0})
      /** @type {string[]} */
      const chunks = []

      for await (const chunk of stream) {
        chunks.push(Buffer.from(chunk).toString("utf8"))
      }

      // The single chunk arrives after the connection's 40ms bound was already exceeded.
      expect(chunks).toEqual(["late"])
    } finally {
      connection.close()
    }
  })

  it("close() closes the underlying transport", () => {
    const connection = new DockerConnection({host: "127.0.0.1", port: 2375})
    let closeCalled = false
    const originalClose = connection.client.close.bind(connection.client)

    connection.client.close = () => {
      closeCalled = true
      originalClose()
    }

    connection.close()

    expect(closeCalled).toEqual(true)
  })
})
