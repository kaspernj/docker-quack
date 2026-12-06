import {Readable} from "node:stream"
import * as zlib from "node:zlib"
import SnapReq from "snapreq"
import {SnapReqIdleTimeoutError, SnapReqTimeoutError} from "snapreq/errors"
import CustomNodeTransport from "./custom-node-transport.js"

/**
 * @typedef {string | number | boolean | null} DockerJsonScalar
 */

/**
 * @typedef {DockerJsonScalar | DockerJsonArray | DockerJsonObject} DockerJsonValue
 */

/**
 * @typedef {DockerJsonValue[]} DockerJsonArray
 */

/**
 * @typedef {{[key: string]: DockerJsonValue}} DockerJsonObject
 */

/**
 * @typedef {Record<string, Array<string | number | boolean>>} DockerFilters
 */

/**
 * @typedef {Record<string, string | number | boolean | null | undefined>} DockerQuery
 */

/**
 * @typedef {Record<string, string>} DockerRequestHeaders
 */

/**
 * @typedef {object} TlsOptions
 * @property {string | Buffer} ca - CA certificate
 * @property {string | Buffer} cert - Client certificate
 * @property {string | Buffer} key - Client key
 * @property {boolean} [rejectUnauthorized] - When false, accept the daemon's
 *   server certificate without verifying its CA chain or `serverAuth` purpose.
 *   Mirrors `tls.connect`'s option of the same name. Defaults to true. Set to
 *   false when talking to a Docker daemon whose TLS material does not satisfy
 *   strict server-cert checks (for example, daemons that present the CA cert
 *   itself as the server cert) but is still trusted because it lives behind
 *   client-certificate auth.
 */

/**
 * @typedef {object} ConnectionBehaviorOptions
 * @property {TlsOptions} [tls] - TLS options for HTTPS connections
 * @property {boolean} [keepAlive] - Reuse HTTP connections across requests. Defaults to true.
 * @property {number} [timeoutMs] - Per-request timeout for buffered requests. An unreachable host that accepts the connection but never responds would otherwise hang forever. Defaults to 120000ms. Set to 0 to disable.
 * @property {number} [streamIdleTimeoutMs] - Inactivity timeout for streaming requests, reset by transport progress, so a long healthy transfer survives while a stream that stops delivering anything fails. Defaults to 600000ms. Set to 0 to disable. A stream that is expected to stay quiet on purpose (a followed log stream for a container that may produce no output for longer than this) must pass `idleTimeoutMs: 0` per request.
 * @property {import("node:http").Agent} [agent] - Custom HTTP agent for callers that need to supply their own socket transport.
 * @property {import("node:https").Agent} [httpsAgent] - Custom HTTPS agent for callers that need to supply their own socket transport.
 * @property {import("./custom-node-transport.js").CreateConnection} [createConnection] - Custom HTTP socket factory used to build an internal agent.
 * @property {import("./custom-node-transport.js").CreateConnection} [createTlsConnection] - Custom HTTPS socket factory used to build an internal agent.
 * @property {import("snapreq/transports/select").TransportName | import("snapreq/transports/select").Transport} [transport] - SnapReq transport override for advanced integrations.
 * @typedef {object} NetworkConnectionEndpoint
 * @property {string} host - Docker host.
 * @property {number} port - Docker port.
 * @property {never} [socketPath] - Network connections do not use a Unix socket path.
 * @typedef {object} UnixConnectionEndpoint
 * @property {string} socketPath - Unix socket path for local Docker daemons.
 * @property {never} [host] - Unix socket connections do not use a logical host.
 * @property {never} [port] - Unix socket connections do not use a logical port.
 * @typedef {(ConnectionBehaviorOptions & NetworkConnectionEndpoint) | (ConnectionBehaviorOptions & UnixConnectionEndpoint)} ConnectionOptions
 */

/**
 * @typedef {"identity" | "gzip" | "deflate" | "br" | "zstd"} CompressionEncoding
 */

/**
 * @typedef {object} RequestOptions
 * @property {string} method - HTTP method
 * @property {string} path - Request path
 * @property {DockerQuery} [query] - Query parameters
 * @property {DockerJsonValue | Buffer | import("node:stream").Readable} [body] - Request body
 * @property {CompressionEncoding} [bodyCompression] - Optional HTTP request body compression
 * @property {DockerRequestHeaders} [headers] - Additional headers
 * @property {AbortSignal} [signal] - Optional abort signal for streaming requests
 * @property {boolean | RetryOptions} [retry] - Retry transient Docker API or connection failures
 * @property {number} [timeoutMs] - Overrides the per-request timeout for this request. Buffered requests use the connection default when omitted; streaming requests only time out when this is set. Set to 0 to disable.
 * @property {number} [idleTimeoutMs] - Inactivity timeout forwarded to SnapReq. Buffered requests have no default; streaming requests fall back to the connection `streamIdleTimeoutMs`. Set to 0 to disable.
 */

/**
 * @typedef {object} RetryOptions
 * @property {number} [tries] - Maximum attempts. Defaults to 3.
 * @property {number} [waitMs] - Delay between attempts. Defaults to 500ms.
 */

const RETRYABLE_ERROR_CODES = new Set(["ECONNREFUSED", "ECONNRESET", "EHOSTUNREACH", "ENOENT", "ETIMEDOUT", "EPIPE"])
const RETRYABLE_DOCKER_API_STATUS_CODES = new Set([502, 503, 504])
const DEFAULT_ACCEPT_ENCODING = ["gzip", "deflate", "br", ...(typeof zlib.createZstdDecompress === "function" ? ["zstd"] : [])].join(", ")
const DEFAULT_REQUEST_TIMEOUT_MS = 120_000

// Streaming requests stay open by design, so an absolute deadline is wrong for them;
// 10 minutes of delivered nothing is the point where a stream is dead rather than slow.
export const DEFAULT_STREAM_IDLE_TIMEOUT_MS = 600_000

/** Docker Engine API error with status metadata. */
export class DockerApiError extends Error {
  /**
   * @param {{message: string, method: string, path: string, responseMessage: string, statusCode: number}} options
   */
  constructor(options) {
    super(options.message)
    this.name = "DockerApiError"
    this.method = options.method
    this.path = options.path
    this.responseMessage = options.responseMessage
    this.statusCode = options.statusCode
  }
}

/** Thrown when a Docker request exceeds its configured overall or inactivity timeout. */
export class DockerConnectionTimeoutError extends Error {
  /**
   * @param {object} options
   * @param {string} options.message
   * @param {string} options.method
   * @param {string} options.path
   * @param {number} options.timeoutMs
   * @param {"overall" | "idle"} [options.timeoutKind]
   * @param {number} [options.idleTimeoutMs]
   * @param {import("snapreq/control").HttpRequestProgressPhase} [options.phase]
   */
  constructor(options) {
    super(options.message)
    this.name = "DockerConnectionTimeoutError"
    this.method = options.method
    this.path = options.path
    this.timeoutMs = options.timeoutMs
    this.timeoutKind = options.timeoutKind ?? "overall"
    this.idleTimeoutMs = options.idleTimeoutMs
    this.phase = options.phase
  }
}

/**
 * Low-level Docker Engine API client. The cross-platform HTTP plumbing
 * (keep-alive, Unix sockets, client TLS, request/response compression and
 * streaming) is provided by `snapreq`; this class layers the Docker-specific
 * policy on top: the default `Accept-Encoding`, JSON/text response parsing,
 * `DockerApiError`, and retrying transient Docker API / connection failures.
 */
class DockerConnection {
  /**
   * @param {ConnectionOptions} options
   */
  constructor(options) {
    this.host = options.host
    this.port = options.port
    this.socketPath = options.socketPath
    this.tls = options.tls
    this.useTls = !!options.tls || !!options.httpsAgent || !!options.createTlsConnection
    this.keepAlive = options.keepAlive ?? true
    this.timeoutMs = options.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS
    this.streamIdleTimeoutMs = options.streamIdleTimeoutMs ?? DEFAULT_STREAM_IDLE_TIMEOUT_MS

    const protocol = this.useTls ? "https" : "http"
    // Bracket IPv6 literals (for example `::1`) so the composed URL is valid;
    // Node's HTTP client used to receive hostname/port separately and handled
    // this for us.
    const urlHost = this.host && this.host.includes(":") && !this.host.startsWith("[") ? `[${this.host}]` : this.host
    const baseUrl = this.socketPath ? `${protocol}://localhost` : `${protocol}://${urlHost}:${this.port}`

    const transport = this.transport(options)

    this.client = new SnapReq({
      baseUrl,
      socketPath: this.socketPath,
      tls: options.tls,
      keepAlive: this.keepAlive,
      transport
    })
  }

  /**
   * @param {ConnectionOptions} options
   * @returns {import("snapreq/transports/select").TransportName | import("snapreq/transports/select").Transport | undefined}
   */
  transport(options) {
    if (options.transport) return options.transport

    if (options.agent || options.httpsAgent || options.createConnection || options.createTlsConnection) {
      return new CustomNodeTransport({
        socketPath: options.socketPath,
        tls: options.tls,
        keepAlive: this.keepAlive,
        agent: options.agent,
        httpsAgent: options.httpsAgent,
        createConnection: options.createConnection,
        createTlsConnection: options.createTlsConnection
      })
    }

    return undefined
  }

  /**
   * Build full request path including query parameters.
   * @param {string} path - Base path
   * @param {DockerQuery} [query] - Query params
   * @returns {string}
   */
  buildPath(path, query) {
    if (!query) return path

    const params = new URLSearchParams()

    for (const [key, value] of Object.entries(query)) {
      if (value !== undefined && value !== null) {
        params.append(key, String(value))
      }
    }

    const queryString = params.toString()

    if (!queryString) return path

    return `${path}?${queryString}`
  }

  /**
   * Perform an HTTP request and return the parsed JSON response.
   * @template {DockerJsonValue} T
   * @param {RequestOptions} options
   * @returns {Promise<T>}
   */
  async request(options) {
    const buffer = await this.requestRaw(options)
    const text = buffer.toString("utf-8")

    if (!text) return /** @type {T} */ (null)

    try {
      return /** @type {T} */ (JSON.parse(text))
    } catch {
      return /** @type {T} */ (text)
    }
  }

  /**
   * Perform an HTTP request and return the raw Buffer response.
   * @param {RequestOptions} options
   * @returns {Promise<Buffer>}
   */
  async requestRaw(options) {
    const retryOptions = this.normalizedRetryOptions(options.retry)
    const shouldRetry = retryOptions && !this.hasStreamingBody(options)
    const tries = shouldRetry ? retryOptions.tries : 1

    for (let attempt = 1; attempt <= tries; attempt += 1) {
      try {
        return await this.requestRawOnce(options)
      } catch (error) {
        if (
          attempt >= tries ||
          !this.retryableError(error)
        ) {
          throw error
        }

        await this.wait(retryOptions.waitMs)
      }
    }

    throw new Error("Docker request retry loop exited unexpectedly.")
  }

  /**
   * Perform one HTTP request attempt and return the raw Buffer response.
   * @param {RequestOptions} options
   * @returns {Promise<Buffer>}
   */
  async requestRawOnce(options) {
    const fullPath = this.buildPath(options.path, options.query)
    const timeoutMs = options.timeoutMs ?? this.timeoutMs

    try {
      const response = await this.client.request({
        method: options.method,
        path: fullPath,
        body: options.body,
        bodyCompression: options.bodyCompression,
        headers: this.requestHeaders(options.headers),
        idleTimeoutMs: options.idleTimeoutMs,
        signal: options.signal,
        timeoutMs
      })

      if (response.status >= 400) {
        throw this.apiError(response, options.method, fullPath, await response.buffer())
      }

      return await response.buffer()
    } catch (error) {
      throw this.mapSnapReqTimeoutError(error, options.method, fullPath, timeoutMs)
    }
  }

  /**
   * @param {DockerRequestHeaders | undefined} headers
   * @returns {Record<string, string>}
   */
  requestHeaders(headers) {
    const requestHeaders = {...headers}

    if (!Object.keys(requestHeaders).some((key) => key.toLowerCase() === "accept-encoding")) {
      requestHeaders["Accept-Encoding"] = DEFAULT_ACCEPT_ENCODING
    }

    return requestHeaders
  }

  /**
   * @param {import("snapreq/response").default} response - Failed response.
   * @param {string} method - HTTP method.
   * @param {string} fullPath - Resolved request path.
   * @param {Buffer} buffer - Response body.
   * @returns {DockerApiError}
   */
  apiError(response, method, fullPath, buffer) {
    let message

    try {
      const parsed = JSON.parse(buffer.toString("utf-8"))

      message = parsed.message || buffer.toString("utf-8")
    } catch {
      message = buffer.toString("utf-8")
    }

    return new DockerApiError({
      message: `Docker API error ${response.status} ${method} ${fullPath}: ${message}`,
      method,
      path: fullPath,
      responseMessage: message,
      statusCode: response.status
    })
  }

  /**
   * @param {boolean | RetryOptions | undefined} retry
   * @returns {{tries: number, waitMs: number} | null}
   */
  normalizedRetryOptions(retry) {
    if (!retry) {
      return null
    }

    if (retry === true) {
      return {tries: 3, waitMs: 500}
    }

    return {
      tries: retry.tries ?? 3,
      waitMs: retry.waitMs ?? 500
    }
  }

  /**
   * @param {RequestOptions} options
   * @returns {boolean}
   */
  hasStreamingBody(options) {
    return options.body instanceof Readable
  }

  /**
   * @param {unknown} error
   * @returns {boolean}
   */
  retryableError(error) {
    if (error instanceof DockerApiError) {
      return this.retryableDockerApiError(error)
    }

    // A timed-out buffered request is a stalled connection in practice, so when
    // the caller opted into retries it should be retried like other transient
    // connection failures rather than failing outright on the first stall.
    if (error instanceof DockerConnectionTimeoutError) {
      return true
    }

    if (!error || typeof error !== "object") {
      return false
    }

    if ("code" in error && typeof error.code === "string" && RETRYABLE_ERROR_CODES.has(error.code)) {
      return true
    }

    return error instanceof Error && error.message === "socket hang up"
  }

  /**
   * @param {DockerApiError} error
   * @returns {boolean}
   */
  retryableDockerApiError(error) {
    if (RETRYABLE_DOCKER_API_STATUS_CODES.has(error.statusCode)) {
      return true
    }

    if (error.statusCode !== 500) {
      return false
    }

    const responseMessage = error.responseMessage.toLowerCase()

    return (
      responseMessage.includes("failed to export layer") ||
      responseMessage.includes("failed to prepare extraction snapshot") ||
      (responseMessage.includes("failed to commit") && responseMessage.includes("no such file or directory")) ||
      (responseMessage.includes("parent snapshot") && responseMessage.includes("does not exist")) ||
      (responseMessage.includes("io.containerd.content.v1.content/ingest") && responseMessage.includes("no such file or directory"))
    )
  }

  /**
   * @param {number} waitMs
   * @returns {Promise<void>}
   */
  async wait(waitMs) {
    await new Promise((resolve) => setTimeout(resolve, waitMs))
  }

  /**
   * Perform an HTTP request and return the raw response stream.
   * Used for endpoints that stream data (logs, pull progress, exec output).
   * @param {RequestOptions} options
   * @returns {Promise<{stream: import("node:stream").Readable, statusCode: number}>}
   */
  async requestStream(options) {
    const fullPath = this.buildPath(options.path, options.query)
    const timeoutMs = options.timeoutMs ?? this.timeoutMs
    const idleTimeoutMs = options.idleTimeoutMs ?? this.streamIdleTimeoutMs
    let response

    try {
      response = await this.client.requestStream({
        method: options.method,
        path: fullPath,
        body: options.body,
        bodyCompression: options.bodyCompression,
        headers: this.requestHeaders(options.headers),
        idleTimeoutMs,
        signal: options.signal,
        timeoutMs: options.timeoutMs
      })
    } catch (error) {
      throw this.mapSnapReqTimeoutError(error, options.method, fullPath, timeoutMs)
    }

    if (response.status >= 400) {
      let buffer

      try {
        buffer = await response.buffer()
      } catch (error) {
        throw this.mapSnapReqTimeoutError(error, options.method, fullPath, timeoutMs)
      }

      let message

      try {
        const parsed = JSON.parse(buffer.toString("utf-8"))

        message = parsed.message || buffer.toString("utf-8")
      } catch {
        message = buffer.toString("utf-8")
      }

      throw new Error(`Docker API error ${response.status} ${options.method} ${fullPath}: ${message}`)
    }

    if (!response.streamable) {
      throw new Error("Docker streaming requires a transport that exposes a readable response stream.")
    }

    return {
      stream: this.responseReadableStream(response.stream(), options.method, fullPath, timeoutMs, this.responseSocket(response)),
      statusCode: response.status
    }
  }

  /**
   * The socket that carries a streamed response body, when the transport exposes one.
   * @param {import("snapreq/response").default} response
   * @returns {import("node:events").EventEmitter | null}
   */
  responseSocket(response) {
    const rawStream = response.nodeStream

    if (!rawStream || !("socket" in rawStream)) return null

    return /** @type {import("node:events").EventEmitter | null} */ (/** @type {unknown} */ (rawStream.socket))
  }

  /**
   * @param {AsyncIterable<Uint8Array>} source
   * @param {string} method
   * @param {string} fullPath
   * @param {number} timeoutMs
   * @param {import("node:events").EventEmitter | null} [socket] - Socket carrying this response body.
   * @returns {import("node:stream").Readable}
   */
  responseReadableStream(source, method, fullPath, timeoutMs, socket = null) {
    const connection = this

    /** @type {Error | null} */
    let socketError = null

    /** @param {unknown} error */
    const recordSocketError = (error) => {
      if (socketError === null) socketError = /** @type {Error} */ (error)
    }

    const stream = Readable.from((async function* () {
      try {
        for await (const chunk of source) {
          yield chunk
        }
      } catch (error) {
        const mapped = connection.mapSnapReqTimeoutError(error, method, fullPath, timeoutMs)

        // A body cut before completion is reported as Node's own `aborted`, which drops
        // the error the transport attached to the socket carrying this stream. The caller
        // classifies the loss from that error, so it has to survive to the demux boundary.
        if (socketError !== null && mapped instanceof Error && mapped !== socketError) {
          const existingCause = /** @type {Error & {cause?: unknown}} */ (mapped).cause

          if (existingCause === undefined) {
            Object.defineProperty(mapped, "cause", {configurable: true, value: socketError})
          }
        }

        throw mapped
      }
    })())

    if (socket) {
      socket.on("error", recordSocketError)

      // The generator body is not entered until the first read, so a stream destroyed
      // before any read never runs a cleanup inside it. Detaching on the stream's own
      // `close` covers that case too, which is what keeps a pooled socket from collecting
      // one listener per abandoned stream.
      stream.once("close", () => {
        socket.removeListener("error", recordSocketError)
      })
    }

    return stream
  }

  /**
   * @param {unknown} error
   * @param {string} method
   * @param {string} fullPath
   * @param {number} timeoutMs
   * @returns {unknown}
   */
  mapSnapReqTimeoutError(error, method, fullPath, timeoutMs) {
    if (error instanceof SnapReqIdleTimeoutError) {
      return new DockerConnectionTimeoutError({
        message: `Docker request made no progress for ${error.idleTimeoutMs}ms during ${error.phase}: ${method} ${fullPath}`,
        method,
        path: fullPath,
        timeoutMs: error.timeoutMs,
        timeoutKind: "idle",
        idleTimeoutMs: error.idleTimeoutMs,
        phase: error.phase
      })
    }

    if (error instanceof SnapReqTimeoutError || this.rawConnectionTimeoutError(error)) {
      const effectiveTimeoutMs = error instanceof SnapReqTimeoutError ? error.timeoutMs || timeoutMs : timeoutMs

      return new DockerConnectionTimeoutError({
        message: `Docker request timed out after ${effectiveTimeoutMs}ms: ${method} ${fullPath}`,
        method,
        path: fullPath,
        timeoutMs: effectiveTimeoutMs,
        timeoutKind: "overall"
      })
    }

    return error
  }

  /**
   * @param {unknown} error
   * @returns {boolean}
   */
  rawConnectionTimeoutError(error) {
    if (!error || typeof error !== "object") {
      return false
    }

    if ("code" in error && error.code === "ETIMEDOUT") {
      return true
    }

    return error instanceof Error && error.message.includes("ETIMEDOUT")
  }

  /** Destroy the keep-alive agent, closing all persistent connections. */
  close() {
    this.client.close()
  }
}

export default DockerConnection
