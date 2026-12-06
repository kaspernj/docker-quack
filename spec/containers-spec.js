import http from "node:http"
import net from "node:net"
import {EventEmitter} from "node:events"
import {Readable} from "node:stream"
import {gunzipSync} from "node:zlib"
import {describe, expect, it} from "velocious/build/src/testing/test.js"
import Docker from "../src/index.js"
import DockerContainers from "../src/containers.js"
import FakeDockerConnection from "./support/fake-docker-connection.js"

class FakeExecInspectConnection extends FakeDockerConnection {
  constructor(inspectResponses) {
    super()
    this.inspectResponses = inspectResponses
  }

  responseFor(options) {
    if (options.path === "/exec/exec-123/json") {
      return this.inspectResponses.shift() || {ExitCode: null, Running: true}
    }

    return super.responseFor(options)
  }
}

function createMockServer(handler) {
  return new Promise((resolve) => {
    const server = http.createServer(handler)

    server.listen(0, () => {
      resolve(server)
    })
  })
}

function jsonResponse(res, statusCode, body) {
  res.writeHead(statusCode, {"Content-Type": "application/json"})
  res.end(JSON.stringify(body))
}

function captureRequest(req, callback) {
  const chunks = []

  req.on("data", (chunk) => { chunks.push(chunk) })
  req.on("end", () => {
    const bodyBuffer = Buffer.concat(chunks)

    callback({
      method: req.method,
      url: req.url,
      body: bodyBuffer.toString("utf8"),
      bodyBuffer,
      headers: req.headers
    })
  })
}

/**
 * One multiplexed exec-stream frame: [stream_type, 0, 0, 0, size(4 bytes big-endian), payload].
 * @param {1 | 2} streamType
 * @param {string} payload
 * @returns {Buffer}
 */
function multiplexedFrame(streamType, payload) {
  const body = Buffer.from(payload)
  const frame = Buffer.alloc(8 + body.length)

  frame.writeUInt8(streamType, 0)
  frame.writeUInt32BE(body.length, 4)
  body.copy(frame, 8)

  return frame
}

describe("DockerContainers", () => {
  it("create() sends POST /containers/create with query name and body", async () => {
    let captured = null

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        jsonResponse(res, 201, {Id: "container-123"})
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      const result = await docker.containers.create({name: "my-container", Image: "ubuntu:24.04", Cmd: ["/bin/bash"]})

      expect(captured.method).toEqual("POST")
      expect(captured.url).toEqual("/containers/create?name=my-container")
      expect(JSON.parse(captured.body)).toEqual({Image: "ubuntu:24.04", Cmd: ["/bin/bash"]})
      expect(result.Id).toEqual("container-123")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("create() forwards Labels to the Engine container config", async () => {
    let captured = null

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        jsonResponse(res, 201, {Id: "container-123"})
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      await docker.containers.create({Image: "ubuntu:24.04", Labels: {service: "build", tensorbuzz_resource: "build_container"}})

      expect(JSON.parse(captured.body)).toEqual({Image: "ubuntu:24.04", Labels: {service: "build", tensorbuzz_resource: "build_container"}})
    } finally {
      docker.close()
      server.close()
    }
  })

  it("start() sends POST /containers/{id}/start", async () => {
    let captured = null

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        res.writeHead(204)
        res.end()
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      await docker.containers.start({id: "abc123"})

      expect(captured.method).toEqual("POST")
      expect(captured.url).toEqual("/containers/abc123/start")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("stop() sends POST /containers/{id}/stop", async () => {
    let captured = null

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        res.writeHead(204)
        res.end()
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      await docker.containers.stop({id: "abc123"})

      expect(captured.method).toEqual("POST")
      expect(captured.url).toEqual("/containers/abc123/stop")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("stop() derives a per-request timeout with headroom above the grace period", () => {
    const docker = Docker.open({host: "127.0.0.1", port: 2375, timeoutMs: 120_000})

    try {
      // No grace period falls back to the connection's default timeout.
      expect(docker.containers.stopRequestTimeoutMs({})).toEqual(120_000)
      // A grace period longer than the default is not cut short: it gets the
      // grace period plus the default as headroom.
      expect(docker.containers.stopRequestTimeoutMs({t: 300})).toEqual(300 * 1000 + 120_000)
      // An explicit timeoutMs override wins.
      expect(docker.containers.stopRequestTimeoutMs({t: 300, timeoutMs: 5_000})).toEqual(5_000)
    } finally {
      docker.close()
    }
  })

  it("stop() keeps timeouts disabled when the connection disables them", () => {
    const docker = Docker.open({host: "127.0.0.1", port: 2375, timeoutMs: 0})

    try {
      expect(docker.containers.stopRequestTimeoutMs({t: 300})).toEqual(0)
    } finally {
      docker.close()
    }
  })

  it("forwards timeoutMs to every container command request", async () => {
    const connection = new FakeDockerConnection()
    const containers = new DockerContainers(connection)
    const timeoutMs = 45_000

    await containers.create({name: "container-name", Image: "ubuntu:24.04", timeoutMs})
    await containers.start({id: "container-123", timeoutMs})
    await containers.stop({id: "container-123", t: 30, timeoutMs})
    await containers.remove({id: "container-123", force: true, timeoutMs})
    await containers.inspect({id: "container-123", timeoutMs})
    await containers.logs({id: "container-123", timeoutMs})
    await containers.exec({id: "container-123", Cmd: ["echo", "hello"], timeoutMs})
    await containers.commit({id: "container-123", repo: "repo", tag: "latest", timeoutMs})
    await containers.putArchive({
      id: "container-123",
      path: "/tmp",
      archive: Buffer.from("tar payload"),
      archiveCompression: "identity",
      timeoutMs
    })
    await containers.getArchive({id: "container-123", path: "/tmp", timeoutMs})
    await containers.list({all: true, timeoutMs})
    await containers.prune({timeoutMs})
    await containers.stats({id: "container-123", timeoutMs})

    expect(connection.calls[0].body).toEqual({Image: "ubuntu:24.04"})
    expect(connection.calls.map((call) => [call.method, call.path, call.timeoutMs])).toEqual([
      ["POST", "/containers/create", timeoutMs],
      ["POST", "/containers/container-123/start", timeoutMs],
      ["POST", "/containers/container-123/stop", timeoutMs],
      ["DELETE", "/containers/container-123", timeoutMs],
      ["GET", "/containers/container-123/json", timeoutMs],
      ["GET", "/containers/container-123/logs", timeoutMs],
      ["POST", "/containers/container-123/exec", timeoutMs],
      ["POST", "/exec/exec-123/start", timeoutMs],
      ["GET", "/exec/exec-123/json", timeoutMs],
      ["POST", "/commit", timeoutMs],
      ["POST", "/images/sha256%3Acommitted-image/tag", timeoutMs],
      ["PUT", "/containers/container-123/archive", timeoutMs],
      ["GET", "/containers/container-123/archive", timeoutMs],
      ["GET", "/containers/json", timeoutMs],
      ["POST", "/containers/prune", timeoutMs],
      ["GET", "/containers/container-123/stats", timeoutMs]
    ])
  })

  it("forwards idleTimeoutMs to the streaming log and exec requests but not to their buffered requests", async () => {
    const connection = new FakeDockerConnection()
    const containers = new DockerContainers(connection)
    const idleTimeoutMs = 30_000

    await containers.logs({id: "container-123", follow: true, idleTimeoutMs})
    await containers.exec({id: "container-123", Cmd: ["echo", "hello"], idleTimeoutMs})

    expect(connection.calls.map((call) => [call.method, call.path, call.idleTimeoutMs])).toEqual([
      ["GET", "/containers/container-123/logs", idleTimeoutMs],
      ["POST", "/containers/container-123/exec", undefined],
      ["POST", "/exec/exec-123/start", idleTimeoutMs],
      ["GET", "/exec/exec-123/json", undefined]
    ])
  })

  it("forwards signal to every container command request without leaking it into the body", async () => {
    const connection = new FakeDockerConnection()
    const containers = new DockerContainers(connection)
    const signal = new AbortController().signal

    await containers.create({name: "container-name", Image: "ubuntu:24.04", signal})
    await containers.start({id: "container-123", signal})
    await containers.stop({id: "container-123", t: 30, signal})
    await containers.remove({id: "container-123", force: true, signal})
    await containers.inspect({id: "container-123", signal})
    await containers.logs({id: "container-123", signal})
    await containers.exec({id: "container-123", Cmd: ["echo", "hello"], signal})
    await containers.commit({id: "container-123", repo: "repo", tag: "latest", signal})
    await containers.putArchive({
      id: "container-123",
      path: "/tmp",
      archive: Buffer.from("tar payload"),
      archiveCompression: "identity",
      signal
    })
    await containers.getArchive({id: "container-123", path: "/tmp", signal})
    await containers.list({all: true, signal})
    await containers.prune({signal})
    await containers.stats({id: "container-123", signal})

    // The abort signal must never be serialized into a request body.
    expect(connection.calls[0].body).toEqual({Image: "ubuntu:24.04"})
    expect(connection.calls.every((call) => call.signal === signal)).toEqual(true)
    expect(connection.calls.map((call) => [call.method, call.path])).toEqual([
      ["POST", "/containers/create"],
      ["POST", "/containers/container-123/start"],
      ["POST", "/containers/container-123/stop"],
      ["DELETE", "/containers/container-123"],
      ["GET", "/containers/container-123/json"],
      ["GET", "/containers/container-123/logs"],
      ["POST", "/containers/container-123/exec"],
      ["POST", "/exec/exec-123/start"],
      ["GET", "/exec/exec-123/json"],
      ["POST", "/commit"],
      ["POST", "/images/sha256%3Acommitted-image/tag"],
      ["PUT", "/containers/container-123/archive"],
      ["GET", "/containers/container-123/archive"],
      ["GET", "/containers/json"],
      ["POST", "/containers/prune"],
      ["GET", "/containers/container-123/stats"]
    ])
  })

  it("remove() sends DELETE /containers/{id}", async () => {
    let captured = null

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        res.writeHead(204)
        res.end()
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      await docker.containers.remove({id: "abc123"})

      expect(captured.method).toEqual("DELETE")
      expect(captured.url).toEqual("/containers/abc123")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("remove({force: true}) sends DELETE /containers/{id}?force=true", async () => {
    let captured = null

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        res.writeHead(204)
        res.end()
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      await docker.containers.remove({id: "abc123", force: true})

      expect(captured.method).toEqual("DELETE")
      expect(captured.url).toEqual("/containers/abc123?force=true")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("remove({v: true}) sends DELETE /containers/{id}?v=true", async () => {
    let captured = null

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        res.writeHead(204)
        res.end()
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      await docker.containers.remove({id: "abc123", v: true})

      expect(captured.method).toEqual("DELETE")
      expect(captured.url).toEqual("/containers/abc123?v=true")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("remove({force: true, v: true}) sends DELETE /containers/{id}?force=true&v=true", async () => {
    let captured = null

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        res.writeHead(204)
        res.end()
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      await docker.containers.remove({id: "abc123", force: true, v: true})

      expect(captured.method).toEqual("DELETE")
      expect(captured.url).toEqual("/containers/abc123?force=true&v=true")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("inspect() sends GET /containers/{id}/json", async () => {
    let captured = null
    /** @type {import("../src/containers.js").DockerContainerInspectResponse} */
    const inspectData = {
      Id: "abc123",
      Name: "/my-container",
      RestartCount: 1,
      State: {
        Error: "",
        ExitCode: 137,
        FinishedAt: "2026-08-16T12:01:00.000Z",
        OOMKilled: true,
        Running: false,
        StartedAt: "2026-08-16T12:00:00.000Z",
        Status: "exited"
      }
    }

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        jsonResponse(res, 200, inspectData)
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      const result = await docker.containers.inspect({id: "abc123"})

      expect(captured.method).toEqual("GET")
      expect(captured.url).toEqual("/containers/abc123/json")
      expect(result.Id).toEqual("abc123")
      expect(result.State.Status).toEqual("exited")
      expect(result.State.ExitCode).toEqual(137)
      expect(result.State.OOMKilled).toEqual(true)
    } finally {
      docker.close()
      server.close()
    }
  })

  it("commit() commits anonymously and tags the returned image ID", async () => {
    const requests = []

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        requests.push(data)

        if (data.url === "/commit?container=abc123") {
          jsonResponse(res, 201, {Id: "sha256:newimage123"})
        } else {
          res.writeHead(201)
          res.end()
        }
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      const result = await docker.containers.commit({id: "abc123", repo: "my-repo", tag: "latest"})

      expect(requests.map((request) => [request.method, request.url])).toEqual([
        ["POST", "/commit?container=abc123"],
        ["POST", "/images/sha256%3Anewimage123/tag?repo=my-repo&tag=latest"]
      ])
      expect(result.Id).toEqual("sha256:newimage123")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("commit() sends Labels as the commit container config", async () => {
    const requests = []

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        requests.push(data)
        jsonResponse(res, 201, {Id: "sha256:newimage123"})
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      await docker.containers.commit({id: "abc123", Labels: {tensorbuzz_build_id: "b1", tensorbuzz_resource: "build_image"}})

      expect(requests.length).toEqual(1)
      expect(requests[0].url).toEqual("/commit?container=abc123")
      expect(JSON.parse(requests[0].body)).toEqual({Labels: {tensorbuzz_build_id: "b1", tensorbuzz_resource: "build_image"}})
    } finally {
      docker.close()
      server.close()
    }
  })

  it("commit() retries transient Docker API failures", async () => {
    const requests = []

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        requests.push(data)

        if (data.url === "/commit?container=abc123" && requests.length === 1) {
          jsonResponse(res, 500, {message: "failed to export layer: CreateDiff: failed to commit: no such file or directory"})
        } else if (data.url === "/commit?container=abc123") {
          jsonResponse(res, 201, {Id: "sha256:committed-after-retry"})
        } else {
          res.writeHead(201)
          res.end()
        }
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      const result = await docker.containers.commit({id: "abc123", repo: "my-repo", tag: "latest"})

      expect(requests.map((request) => request.url)).toEqual([
        "/commit?container=abc123",
        "/commit?container=abc123",
        "/images/sha256%3Acommitted-after-retry/tag?repo=my-repo&tag=latest"
      ])
      expect(result.Id).toEqual("sha256:committed-after-retry")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("commit() forwards a per-request timeout to the commit request", async () => {
    const requests = []
    const containers = new DockerContainers({
      async request(options) {
        requests.push(options)

        if (options.path === "/commit") {
          return {Id: "sha256:committed-with-timeout"}
        }

        return {}
      }
    })

    await containers.commit({
      id: "abc123",
      repo: "my-repo",
      tag: "latest",
      timeoutMs: 300_000
    })

    expect(requests[0]).toEqual({
      method: "POST",
      path: "/commit",
      query: {container: "abc123"},
      retry: true,
      timeoutMs: 300_000
    })
    expect(requests[1]).toEqual({
      method: "POST",
      path: "/images/sha256%3Acommitted-with-timeout/tag",
      query: {repo: "my-repo", tag: "latest"},
      timeoutMs: 300_000
    })
  })

  it("putArchive() gzips archive uploads by default", async () => {
    let captured = null

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        res.writeHead(200)
        res.end()
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      await docker.containers.putArchive({
        id: "abc123",
        path: "/tmp",
        archive: Buffer.from("tar payload")
      })

      expect(captured.method).toEqual("PUT")
      expect(captured.url).toEqual("/containers/abc123/archive?path=%2Ftmp")
      expect(captured.headers["content-type"]).toEqual("application/x-tar")
      expect(gunzipSync(captured.bodyBuffer).toString("utf8")).toEqual("tar payload")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("putArchive() supports identity archive uploads", async () => {
    let captured = null

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        res.writeHead(200)
        res.end()
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      await docker.containers.putArchive({
        id: "abc123",
        path: "/tmp",
        archive: Buffer.from("tar payload"),
        archiveCompression: "identity"
      })

      expect(captured.method).toEqual("PUT")
      expect(captured.url).toEqual("/containers/abc123/archive?path=%2Ftmp")
      expect(captured.headers["content-type"]).toEqual("application/x-tar")
      expect(captured.bodyBuffer.toString("utf8")).toEqual("tar payload")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("putArchive() forwards idleTimeoutMs without changing its other request options", async () => {
    const connection = new FakeDockerConnection()
    const containers = new DockerContainers(connection)
    const archive = Buffer.from("tar payload")
    const signal = new AbortController().signal

    await containers.putArchive({
      id: "container-123",
      path: "/tmp/archive path",
      archive,
      archiveCompression: "identity",
      idleTimeoutMs: 600_000,
      signal,
      timeoutMs: 0
    })

    expect(connection.calls).toEqual([{
      method: "PUT",
      path: "/containers/container-123/archive",
      query: {path: "/tmp/archive path"},
      body: archive,
      headers: {"Content-Type": "application/x-tar"},
      idleTimeoutMs: 600_000,
      signal,
      timeoutMs: 0
    }])
  })

  it("getArchiveStream() returns the connection stream without reading ahead and forwards its options", async () => {
    const archiveBytes = Buffer.from([0, 1, 2, 127, 128, 254, 255])
    const signal = new AbortController().signal
    const connection = new FakeDockerConnection()
    let readCalls = 0
    const source = new Readable({
      read() {
        readCalls += 1
        this.push(archiveBytes)
        this.push(null)
      }
    })

    connection.requestStream = async (options) => {
      connection.calls.push(options)

      return {stream: source, statusCode: 200}
    }

    const containers = new DockerContainers(connection)
    const stream = await containers.getArchiveStream({
      id: "container-123",
      path: "/tmp/archive path",
      idleTimeoutMs: 600_000,
      signal,
      timeoutMs: 0
    })

    expect(stream === source).toEqual(true)
    expect(readCalls).toEqual(0)
    expect(connection.calls).toEqual([{
      method: "GET",
      path: "/containers/container-123/archive",
      query: {path: "/tmp/archive path"},
      idleTimeoutMs: 600_000,
      signal,
      timeoutMs: 0
    }])

    const chunks = []

    for await (const chunk of stream) {
      chunks.push(chunk)
    }

    expect(Buffer.concat(chunks).toString("hex")).toEqual(archiveBytes.toString("hex"))
    expect(readCalls).toEqual(1)
  })

  it("getArchiveStream() resolves before the response body completes and preserves all bytes", async () => {
    const firstChunk = Buffer.from([0, 1, 2, 3])
    const secondChunk = Buffer.from([252, 253, 254, 255])
    let capturedUrl = null
    let responseEnded = false
    let finishResponse

    const server = await createMockServer((req, res) => {
      capturedUrl = req.url
      res.writeHead(200, {"Content-Type": "application/x-tar"})
      res.write(firstChunk)
      finishResponse = () => {
        responseEnded = true
        res.end(secondChunk)
      }
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})
    let earlyResolutionTimeout

    try {
      const stream = await Promise.race([
        docker.containers.getArchiveStream({id: "abc123", path: "/tmp/archive path"}),
        new Promise((_resolve, reject) => {
          earlyResolutionTimeout = setTimeout(() => {
            reject(new Error("getArchiveStream() did not resolve while the response body remained open"))
          }, 1_000)
        })
      ])

      clearTimeout(earlyResolutionTimeout)
      expect(capturedUrl).toEqual("/containers/abc123/archive?path=%2Ftmp%2Farchive+path")
      expect(responseEnded).toEqual(false)

      finishResponse()

      const chunks = []

      for await (const chunk of stream) {
        chunks.push(chunk)
      }

      expect(Buffer.concat(chunks).toString("hex")).toEqual(Buffer.concat([firstChunk, secondChunk]).toString("hex"))
    } finally {
      clearTimeout(earlyResolutionTimeout)
      if (finishResponse && !responseEnded) finishResponse()
      docker.close()
      server.close()
    }
  })

  it("getArchiveStream() preserves DockerConnection HTTP error mapping", async () => {
    const server = await createMockServer((_req, res) => {
      jsonResponse(res, 404, {message: "archive path not found"})
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      await expect(async () => await docker.containers.getArchiveStream({
        id: "missing-container",
        path: "/tmp/missing"
      })).toThrow("Docker API error 404 GET /containers/missing-container/archive?path=%2Ftmp%2Fmissing: archive path not found")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("list() sends GET /containers/json", async () => {
    let captured = null
    const containers = [{Id: "abc123", Names: ["/container1"]}, {Id: "def456", Names: ["/container2"]}]

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        jsonResponse(res, 200, containers)
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      const result = await docker.containers.list()

      expect(captured.method).toEqual("GET")
      expect(captured.url).toEqual("/containers/json")
      expect(result.length).toEqual(2)
      expect(result[0].Id).toEqual("abc123")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("prune() sends POST /containers/prune", async () => {
    let captured = null
    const pruneResult = {
      ContainersDeleted: ["container-abc123"],
      SpaceReclaimed: 2048
    }

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        jsonResponse(res, 200, pruneResult)
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      const result = await docker.containers.prune()

      expect(captured.method).toEqual("POST")
      expect(captured.url).toEqual("/containers/prune")
      expect(result.ContainersDeleted).toEqual(["container-abc123"])
      expect(result.SpaceReclaimed).toEqual(2048)
    } finally {
      docker.close()
      server.close()
    }
  })

  it("prune() sends filters to POST /containers/prune", async () => {
    let captured = null

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        jsonResponse(res, 200, {ContainersDeleted: []})
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      await docker.containers.prune({filters: {label: ["tensorbuzz=cleanup"]}})

      expect(captured.method).toEqual("POST")
      expect(captured.url).toEqual("/containers/prune?filters=%7B%22label%22%3A%5B%22tensorbuzz%3Dcleanup%22%5D%7D")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("prune() accepts a per-request timeout", async () => {
    const server = await createMockServer(() => {
      // Intentionally never respond so the prune request uses its override.
    })
    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port, timeoutMs: 120_000})

    try {
      await expect(async () => await docker.containers.prune({timeoutMs: 50}))
        .toThrow("Docker request timed out after 50ms: POST /containers/prune")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("stats() sends GET /containers/{id}/stats?stream=false", async () => {
    let captured = null
    const statsData = {cpu_stats: {cpu_usage: {total_usage: 1000}}, memory_stats: {usage: 2048}}

    const server = await createMockServer((req, res) => {
      captureRequest(req, (data) => {
        captured = data
        jsonResponse(res, 200, statsData)
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      const result = await docker.containers.stats({id: "abc123"})

      expect(captured.method).toEqual("GET")
      expect(captured.url).toEqual("/containers/abc123/stats?stream=false")
      expect(result.memory_stats.usage).toEqual(2048)
    } finally {
      docker.close()
      server.close()
    }
  })

  it("exec() with onOutput streams frames without buffering", async () => {
    // Build a multiplexed exec response: stdout frame "hello\n", stderr frame "warn\n"
    const stdoutPayload = Buffer.from("hello\n")
    const stderrPayload = Buffer.from("warn\n")
    const frame1 = Buffer.alloc(8 + stdoutPayload.length)

    frame1.writeUInt8(1, 0)
    frame1.writeUInt32BE(stdoutPayload.length, 4)
    stdoutPayload.copy(frame1, 8)

    const frame2 = Buffer.alloc(8 + stderrPayload.length)

    frame2.writeUInt8(2, 0)
    frame2.writeUInt32BE(stderrPayload.length, 4)
    stderrPayload.copy(frame2, 8)

    const execId = "exec-stream-123"
    let requestCount = 0

    const server = await createMockServer((req, res) => {
      captureRequest(req, () => {
        requestCount++

        if (requestCount === 1) {
          // exec create
          jsonResponse(res, 201, {Id: execId})
        } else if (requestCount === 2) {
          // exec start - send multiplexed stream
          res.writeHead(200, {"Content-Type": "application/vnd.docker.raw-stream"})
          res.write(frame1)
          res.write(frame2)
          res.end()
        } else {
          // exec inspect
          jsonResponse(res, 200, {ExitCode: 0})
        }
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      const chunks = []
      const result = await docker.containers.exec({
        id: "abc123",
        Cmd: ["echo", "hello"],
        onOutput: (output) => chunks.push(output)
      })

      expect(chunks.length).toEqual(2)
      expect(chunks[0].stream).toEqual("stdout")
      expect(chunks[0].data).toEqual("hello\n")
      expect(chunks[1].stream).toEqual("stderr")
      expect(chunks[1].data).toEqual("warn\n")

      // When onOutput is provided, stdout/stderr are not accumulated
      expect(result.stdout).toEqual("")
      expect(result.stderr).toEqual("")
      expect(result.exitCode).toEqual(0)
    } finally {
      docker.close()
      server.close()
    }
  })

  it("exec() waits for Docker inspect to report the exec exit code after the stream closes", async () => {
    const connection = new FakeExecInspectConnection([
      {ExitCode: null, Running: true},
      {ExitCode: 7, Running: false}
    ])
    const containers = new DockerContainers(connection)

    const result = await containers.exec({id: "container-123", Cmd: ["false"]})

    expect(result.exitCode).toEqual(7)
    expect(connection.calls.map((call) => call.path)).toEqual([
      "/containers/container-123/exec",
      "/exec/exec-123/start",
      "/exec/exec-123/json",
      "/exec/exec-123/json"
    ])
  })

  it("exec() ignores numeric inspect exit codes while Docker still reports the exec running", async () => {
    const connection = new FakeExecInspectConnection([
      {ExitCode: 0, Running: true},
      {ExitCode: 7, Running: false}
    ])
    const containers = new DockerContainers(connection)

    const result = await containers.exec({id: "container-123", Cmd: ["false"]})

    expect(result.exitCode).toEqual(7)
  })

  it("exec() throws an explicit error when Docker inspect never reports an exit code", async () => {
    const connection = new FakeExecInspectConnection([
      {ExitCode: null, Running: true},
      {ExitCode: null, Running: true},
      {ExitCode: null, Running: true}
    ])
    const containers = new DockerContainers(connection, {execInspectPollAttempts: 3, execInspectPollIntervalMs: 0})

    await expect(async () => await containers.exec({id: "container-123", Cmd: ["npm", "test"]}))
      .toThrow("Docker exec exec-123 did not report an exit code after the output stream ended (Running=true, ExitCode=null). The Docker exec stream may have ended before the command completed.")
  })

  it("demuxStream keeps a clean end as a clean end when no exit-code marker frame arrives", async () => {
    const containers = new DockerContainers(new FakeDockerConnection())
    const frames = []

    const demuxed = await containers.demuxStream(
      Readable.from([multiplexedFrame(1, "output before the marker\n"), multiplexedFrame(2, "stderr before the marker\n")]),
      (frame) => frames.push(frame)
    )

    expect(frames).toEqual([
      {stream: "stdout", data: "output before the marker\n"},
      {stream: "stderr", data: "stderr before the marker\n"}
    ])
    expect(demuxed).toEqual({stdout: "", stderr: ""})
  })

  it("demuxStream rejects with the error the transport attached to the pooled socket carrying the exec stream", async () => {
    const refusal = Object.assign(
      new Error("Reverse gateway stream was reset (RESUME_STATE_MISMATCH: morpheus-zyxel)"),
      {name: "SocketductStreamError", code: "RESUME_STATE_MISMATCH"}
    )
    const sockets = []

    const server = await createMockServer((req, res) => {
      captureRequest(req, () => {
        if (req.url.endsWith("/exec")) {
          jsonResponse(res, 201, {Id: "exec-pooled-1"})
          return
        }

        if (req.url.endsWith("/json")) {
          jsonResponse(res, 200, {ExitCode: 0, Running: false})
          return
        }

        res.writeHead(200, {"Content-Type": "application/vnd.docker.raw-stream"})
        res.write(multiplexedFrame(1, "output before the reset\n"))
      })
    })

    const port = server.address().port
    const docker = Docker.open({
      host: "127.0.0.1",
      port,
      createConnection: (options, oncreate) => {
        const socket = net.connect(options, () => oncreate?.(null, socket))

        sockets.push(socket)

        return socket
      }
    })

    try {
      const frames = []
      let firstFrameArrived
      const firstFrame = new Promise((resolve) => { firstFrameArrived = resolve })

      const execPromise = docker.containers.exec({
        id: "container-123",
        Cmd: ["sleep", "5"],
        onOutput: (output) => {
          frames.push(output)

          if (frames.length === 1) firstFrameArrived()
        }
      })

      await firstFrame

      // The exec create and the exec START rode one keep-alive connection, so the
      // refusal lands on the socket that carries this exec's own stream.
      expect(sockets.length).toEqual(1)

      sockets[0].destroy(refusal)

      let failure

      try {
        await execPromise
      } catch (error) {
        failure = error
      }

      expect(failure).toBeInstanceOf(Error)
      expect(failure?.cause).toBe(refusal)
      expect(failure?.code).toEqual("ECONNRESET")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("demuxStream does not reclassify a stream that already ended cleanly when an error arrives afterwards", async () => {
    const containers = new DockerContainers(new FakeDockerConnection())
    const stream = new EventEmitter()
    const demuxed = containers.demuxStream(stream)

    stream.emit("data", multiplexedFrame(1, "output before the marker\n"))
    stream.emit("end")

    expect(await demuxed).toEqual({stdout: "output before the marker\n", stderr: ""})

    stream.emit("error", new Error("hub refusal on the pooled socket after the stream settled"))
  })

  it("logs() with onOutput streams frames without buffering", async () => {
    // Build multiplexed log frames
    const payload1 = Buffer.from("line1\n")
    const payload2 = Buffer.from("line2\n")
    const frame1 = Buffer.alloc(8 + payload1.length)

    frame1.writeUInt8(1, 0)
    frame1.writeUInt32BE(payload1.length, 4)
    payload1.copy(frame1, 8)

    const frame2 = Buffer.alloc(8 + payload2.length)

    frame2.writeUInt8(1, 0)
    frame2.writeUInt32BE(payload2.length, 4)
    payload2.copy(frame2, 8)

    const server = await createMockServer((req, res) => {
      captureRequest(req, () => {
        res.writeHead(200, {"Content-Type": "application/vnd.docker.raw-stream"})
        res.write(frame1)
        res.write(frame2)
        res.end()
      })
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      const chunks = []
      const result = await docker.containers.logs({
        id: "abc123",
        onOutput: (output) => chunks.push(output)
      })

      expect(chunks.length).toEqual(2)
      expect(chunks[0].data).toEqual("line1\n")
      expect(chunks[1].data).toEqual("line2\n")

      // When onOutput is provided, result is empty
      expect(result).toEqual("")
    } finally {
      docker.close()
      server.close()
    }
  })

  it("logs() sends follow and since while aborting live streams without buffering", async () => {
    const payload = Buffer.from("live line\n")
    const frame = Buffer.alloc(8 + payload.length)
    let capturedUrl = null

    frame.writeUInt8(1, 0)
    frame.writeUInt32BE(payload.length, 4)
    payload.copy(frame, 8)

    const server = await createMockServer((req, res) => {
      capturedUrl = req.url
      res.writeHead(200, {"Content-Type": "application/vnd.docker.raw-stream"})
      res.write(frame)
    })

    const port = server.address().port
    const docker = Docker.open({host: "127.0.0.1", port})

    try {
      const abortController = new AbortController()
      const chunks = []
      let logsPromise
      const firstChunk = new Promise((resolve) => {
        logsPromise = docker.containers.logs({
          id: "abc123",
          follow: true,
          since: 12345,
          signal: abortController.signal,
          onOutput: (output) => {
            chunks.push(output)
            resolve()
          }
        })

        logsPromise.catch(() => {})
      })

      await firstChunk
      abortController.abort()

      let thrownError = null

      try {
        await logsPromise
      } catch (error) {
        thrownError = error
      }

      expect(capturedUrl).toEqual("/containers/abc123/logs?stdout=true&stderr=true&follow=true&since=12345")
      expect(chunks).toEqual([{stream: "stdout", data: "live line\n"}])
      expect(thrownError?.message).toContain("aborted")
    } finally {
      docker.close()
      server.close()
    }
  })
})
