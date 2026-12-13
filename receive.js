const path = require("node:path");
require("node:process").loadEnvFile(path.join(__dirname, ".env"));

const { EventHubConsumerClient, earliestEventPosition } = require("@azure/event-hubs");
const { LocalCheckpointStore } = require("./localCheckpointStore");

const connectionString = process.env.EVENTHUB_CONNECTION_STRING;
const eventHubName = process.env.EVENTHUB_NAME;
const consumerGroup = process.env.EVENTHUB_CONSUMER_GROUP || "$Default";

if (!connectionString || !eventHubName) {
  throw new Error("Set EVENTHUB_CONNECTION_STRING and EVENTHUB_NAME in .env.");
}

async function main() {
  const checkpointStore = new LocalCheckpointStore(path.join(__dirname, ".checkpoints"));
  const consumerClient = new EventHubConsumerClient(
    consumerGroup, connectionString, eventHubName, checkpointStore
  );
  let subscription;
  let timeout;
  let stop;

  try {
    subscription = consumerClient.subscribe({
      processEvents: async (events, context) => {
        if (events.length === 0) {
          console.log("No events received within wait time. Waiting for next interval.");
          return;
        }

        for (const event of events) {
          console.log(
            `Received event from partition '${context.partitionId}' ` +
            `and consumer group '${context.consumerGroup}':`, event.body
          );
        }
        await context.updateCheckpoint(events[events.length - 1]);
      },
      processError: async (error, context) => {
        console.error(`Error on partition '${context.partitionId}':`, error);
        process.exitCode = 1;
      },
    }, { startPosition: earliestEventPosition });

    console.log("Receiving events for 30 seconds. Press Ctrl+C to stop early.");
    await new Promise((resolve) => {
      stop = resolve;
      timeout = setTimeout(resolve, 30000);
      process.once("SIGINT", stop);
      process.once("SIGTERM", stop);
    });
  } finally {
    clearTimeout(timeout);
    if (stop) {
      process.removeListener("SIGINT", stop);
      process.removeListener("SIGTERM", stop);
    }
    try {
      await subscription?.close();
    } finally {
      await consumerClient.close();
    }
  }
}

main().catch((error) => {
  console.error("Receiver failed:", error);
  process.exitCode = 1;
});
