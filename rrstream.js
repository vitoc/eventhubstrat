const { randomUUID } = require("node:crypto");
const path = require("node:path");

function createEventStream(producer, sessionId, onError, maxPendingEvents = 1000) {
  const queue = [];
  let sending;
  let failure;
  let closed = false;
  let sequence = 0;

  function fail(error) {
    if (!failure) {
      failure = error;
      onError(error);
    }
  }

  function send() {
    if (sending || failure || queue.length === 0) return;
    sending = (async () => {
      while (queue.length > 0) {
        const batch = await producer.createBatch({ partitionKey: sessionId });
        let count = 0;
        for (const event of queue) {
          if (!batch.tryAdd(event)) break;
          count++;
        }
        if (count === 0) {
          throw new Error("Running Root event is too large for an Event Hubs batch.");
        }
        await producer.sendBatch(batch);
        queue.splice(0, count);
      }
    })().catch(fail).finally(() => {
      sending = undefined;
      if (!failure && queue.length > 0) send();
    });
  }

  return {
    enqueue(type, data) {
      if (failure) return;
      if (closed) throw new Error("Running Root event stream is closed.");
      if (queue.length >= maxPendingEvents) {
        fail(new Error(`Running Root event queue exceeded ${maxPendingEvents} events; stopping.`));
        return;
      }
      queue.push({
        body: {
          source: "runningroot",
          sessionId,
          sequence: sequence++,
          timestamp: new Date().toISOString(),
          type,
          data,
        },
      });
      send();
    },
    async close() {
      closed = true;
      while (sending) await sending;
      if (failure) throw failure;
    },
  };
}

async function main() {
  require("node:process").loadEnvFile(path.join(__dirname, ".env"));
  const connectionString = process.env.EVENTHUB_CONNECTION_STRING;
  const eventHubName = process.env.EVENTHUB_NAME;
  if (!connectionString || !eventHubName) {
    throw new Error("Set EVENTHUB_CONNECTION_STRING and EVENTHUB_NAME in .env.");
  }

  const { EventHubProducerClient } = require("@azure/event-hubs");
  const { chromium } = require("playwright");
  const { createRunningRoot } = require("runningroot.js");
  const producer = new EventHubProducerClient(connectionString, eventHubName);
  const sessionId = randomUUID();
  let stop;
  const stopped = new Promise((resolve) => { stop = resolve; });
  const stream = createEventStream(producer, sessionId, (error) => {
    console.error("Running Root streaming failed:", error);
    stop();
  });
  let browser;
  let page;
  let root;
  let unsubscribe;

  function onConsole(message) {
    let data;
    try {
      data = JSON.parse(message.text());
    } catch (error) {
      if (error instanceof SyntaxError) return;
      throw error;
    }
    if (data && typeof data === "object") stream.enqueue("game_event", data);
  }

  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
  try {
    browser = await chromium.launch({ channel: "msedge", headless: false });
    browser.on("disconnected", stop);
    page = await browser.newPage();
    page.on("close", stop);
    page.on("console", onConsole);
    root = createRunningRoot(page, browser);
    unsubscribe = root.perceive((state) => {
      stream.enqueue("perception", state);
      if (state.completed) stop();
    });
    await Promise.race([
      (async () => {
        await page.goto("https://runningroot.com", { waitUntil: "domcontentloaded" });
        if (root.isActive()) await page.bringToFront();
      })(),
      stopped,
    ]);
    if (root.isActive()) {
      console.log(`Streaming Running Root session ${sessionId} to '${eventHubName}'.`);
      console.log("Play in Edge. Close the browser or press Ctrl+C to stop and flush events.");
    }
    await stopped;
  } finally {
    process.removeListener("SIGINT", stop);
    process.removeListener("SIGTERM", stop);
    page?.off("console", onConsole);
    page?.off("close", stop);
    unsubscribe?.();
    root?.dispose();
    browser?.off("disconnected", stop);
    try {
      await browser?.close();
    } finally {
      try {
        await stream.close();
      } finally {
        await producer.close();
      }
    }
  }
}

module.exports = { createEventStream, main };

if (require.main === module) {
  main().catch((error) => {
    console.error("Running Root streamer failed:", error);
    process.exitCode = 1;
  });
}
