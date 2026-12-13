const assert = require("node:assert/strict");
const { EventEmitter } = require("node:events");
const { readFile } = require("node:fs/promises");
const path = require("node:path");
const { test } = require("node:test");
const vm = require("node:vm");
const { createEventStream } = require("./rrstream");

function createProducer(capacity = 2) {
  return {
    batches: [],
    keys: [],
    closed: false,
    async createBatch(options) {
      this.keys.push(options.partitionKey);
      return {
        events: [],
        tryAdd(event) {
          if (this.events.length >= capacity) return false;
          this.events.push(event);
          return true;
        },
      };
    },
    async sendBatch(batch) { this.batches.push(batch.events); },
    async close() { this.closed = true; },
  };
}

test("stream batches in order with a session partition key and flushes on close", async () => {
  const producer = createProducer();
  const failures = [];
  const stream = createEventStream(producer, "session", (error) => failures.push(error));
  stream.enqueue("game_event", { event: "started" });
  stream.enqueue("perception", { line_of_sight: { x: 1, y: 0 } });
  stream.enqueue("game_event", { event: "caught" });
  await stream.close();
  const bodies = producer.batches.flat().map((event) => event.body);
  assert.deepEqual(producer.batches.map((batch) => batch.length), [2, 1]);
  assert.deepEqual(bodies.map((body) => body.sequence), [0, 1, 2]);
  assert.deepEqual(bodies.map((body) => body.type), ["game_event", "perception", "game_event"]);
  assert.deepEqual(bodies[1].data, { line_of_sight: { x: 1, y: 0 } });
  for (const body of bodies) {
    assert.equal(body.sessionId, "session");
    assert.equal(body.source, "runningroot");
    assert.ok(Number.isFinite(Date.parse(body.timestamp)));
  }
  assert.deepEqual(producer.keys, ["session", "session"]);
  assert.deepEqual(failures, []);
  assert.throws(() => stream.enqueue("game_event", {}), /closed/);
});

test("stream reports oversized messages and send failures without unhandled rejections", async () => {
  const oversized = createProducer(0);
  const disconnected = createProducer();
  disconnected.sendBatch = async () => { throw new Error("send failed"); };
  for (const [producer, expected] of [[oversized, /too large/], [disconnected, /send failed/]]) {
    const failures = [];
    const stream = createEventStream(producer, "session", (error) => failures.push(error));
    stream.enqueue("game_event", {});
    await assert.rejects(stream.close(), expected);
    assert.equal(failures.length, 1);
    assert.equal(producer.batches.length, 0);
  }
});

test("queue limit includes in-flight events and reports overflow instead of silently dropping", async () => {
  const producer = createProducer();
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  producer.sendBatch = async (batch) => {
    await gate;
    producer.batches.push(batch.events);
  };
  const failures = [];
  const stream = createEventStream(producer, "session", (error) => failures.push(error), 2);
  stream.enqueue("game_event", { index: 0 });
  await Promise.resolve();
  stream.enqueue("game_event", { index: 1 });
  stream.enqueue("game_event", { index: 2 });
  assert.equal(failures.length, 1);
  release();
  await assert.rejects(stream.close(), /queue exceeded 2/);
  assert.deepEqual(producer.batches.flat().map((event) => event.body.data.index), [0, 1]);
});

test("Playwright startup console events and actual helper snapshots reach the configured hub", async () => {
  const producer = createProducer();
  const browser = new EventEmitter();
  let connected = true;
  browser.isConnected = () => connected;
  browser.close = async () => { connected = false; browser.emit("disconnected"); };
  const page = new EventEmitter();
  page.isClosed = () => false;
  page.bringToFront = async () => {};
  const observations = [
    { event: "started", facing: "right", line_of_sight: { x: 1, y: 0 }, targets: [] },
    { level: 1, status: "completed", event: "level_completed" },
  ];
  page.goto = async (url) => {
    assert.equal(url, "https://runningroot.com");
    for (const text of ["not JSON", "42", ...observations.map((data) => JSON.stringify(data))]) {
      page.emit("console", { text: () => text, type: () => "log" });
    }
  };
  browser.newPage = async () => page;
  const fakeProcess = new EventEmitter();
  fakeProcess.env = { EVENTHUB_CONNECTION_STRING: "connection", EVENTHUB_NAME: "same-hub" };
  const fakeModule = { exports: {} };
  const errors = [];
  const source = await readFile(path.join(__dirname, "rrstream.js"), "utf8");
  vm.runInNewContext(source, {
    __dirname,
    module: fakeModule,
    process: fakeProcess,
    console: { log() {}, error(...args) { errors.push(args); } },
    require(name) {
      if (name === "node:process") return { loadEnvFile() {} };
      if (name === "@azure/event-hubs") {
        return {
          EventHubProducerClient: class {
            constructor(connection, hub) {
              assert.equal(connection, "connection");
              assert.equal(hub, "same-hub");
              return producer;
            }
          },
        };
      }
      if (name === "playwright") {
        return { chromium: { async launch(options) {
          assert.equal(options.channel, "msedge");
          assert.equal(options.headless, false);
          return browser;
        } } };
      }
      return require(name);
    },
  });
  await fakeModule.exports.main();
  const bodies = producer.batches.flat().map((event) => event.body);
  assert.deepEqual(bodies.map((body) => body.type), [
    "game_event", "perception", "game_event", "perception",
  ]);
  assert.equal(JSON.stringify(bodies[0].data), JSON.stringify(observations[0]));
  assert.equal(JSON.stringify(bodies[1].data.line_of_sight), '{"x":1,"y":0}');
  assert.equal(bodies[3].data.completed, true);
  assert.equal(new Set(bodies.map((body) => body.sessionId)).size, 1);
  assert.ok(producer.closed);
  assert.equal(connected, false);
  assert.equal(page.listenerCount("console"), 0);
  assert.equal(fakeProcess.listenerCount("SIGINT"), 0);
  assert.deepEqual(errors, []);
});
