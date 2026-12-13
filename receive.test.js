const assert = require("node:assert/strict");
const { EventEmitter } = require("node:events");
const { readFile } = require("node:fs/promises");
const path = require("node:path");
const { test } = require("node:test");
const vm = require("node:vm");
const { earliestEventPosition, EventHubConsumerClient } = require("@azure/event-hubs");
const { LocalCheckpointStore } = require("./localCheckpointStore");

async function runReceiver(subscribeError) {
  const state = { subscriptionClosed: false, clientClosed: false, errors: [] };
  const fakeProcess = new EventEmitter();
  fakeProcess.env = {
    EVENTHUB_CONNECTION_STRING:
      "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=dGVzdA==",
    EVENTHUB_NAME: "events",
  };
  const source = await readFile(path.join(__dirname, "receive.js"), "utf8");
  state.process = fakeProcess;
  state.finished = vm.runInNewContext(source, {
    __dirname,
    process: fakeProcess,
    require(name) {
      if (name === "node:process") {
        return { loadEnvFile() {} };
      }
      if (name === "@azure/event-hubs") {
        return {
          earliestEventPosition,
          EventHubConsumerClient: class {
            constructor(...args) { state.args = args; }
            subscribe(handlers, options) {
              if (subscribeError) throw subscribeError;
              state.handlers = handlers;
              state.options = options;
              return { async close() { state.subscriptionClosed = true; } };
            }
            async close() { state.clientClosed = true; }
          },
        };
      }
      return require(name);
    },
    console: { log() {}, error(...args) { state.errors.push(args); } },
    setTimeout(callback, delay) {
      assert.equal(delay, 30000);
      return 1;
    },
    clearTimeout() {},
  });
  return state;
}

test("receiver configures the SDK store, checkpoints only nonempty batches, and shuts down", async () => {
  const state = await runReceiver();
  try {
    assert.equal(state.args[0], "$Default");
    assert.equal(state.args[1], state.process.env.EVENTHUB_CONNECTION_STRING);
    assert.equal(state.args[2], "events");
    assert.ok(state.args[3] instanceof LocalCheckpointStore);
    assert.equal(state.options.startPosition, earliestEventPosition);

    // Validate the custom-store constructor overload against the installed SDK without connecting.
    const client = new EventHubConsumerClient(...state.args);
    await client.close();

    const checkpoints = [];
    const context = {
      partitionId: "0",
      consumerGroup: "$Default",
      async updateCheckpoint(event) { checkpoints.push(event); },
    };
    await state.handlers.processEvents([], context);
    assert.equal(checkpoints.length, 0);
    const events = [{ body: "first" }, { body: { message: "last" } }];
    await state.handlers.processEvents(events, context);
    assert.deepEqual(checkpoints, [events[1]]);

    const failure = new Error("disk full");
    await assert.rejects(state.handlers.processEvents(events, {
      ...context,
      async updateCheckpoint() { throw failure; },
    }), /disk full/);
    await state.handlers.processError(failure, context);
    assert.equal(state.process.exitCode, 1);
    assert.equal(state.errors.length, 1);
  } finally {
    state.process.emit("SIGINT");
    await state.finished;
  }
  assert.ok(state.subscriptionClosed && state.clientClosed);
  assert.equal(state.process.listenerCount("SIGINT"), 0);
  assert.equal(state.process.listenerCount("SIGTERM"), 0);
});

test("receiver closes the client and reports subscription startup failures", async () => {
  const failure = new Error("subscription failed");
  const state = await runReceiver(failure);
  await state.finished;
  assert.ok(state.clientClosed);
  assert.equal(state.process.exitCode, 1);
  assert.equal(state.errors[0][1], failure);
});
