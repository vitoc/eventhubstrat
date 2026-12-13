require("node:process").loadEnvFile(require("node:path").join(__dirname, ".env"));

const connectionString = process.env.EVENTHUB_CONNECTION_STRING;
const eventHubName = process.env.EVENTHUB_NAME;

if (!connectionString || !eventHubName) {
  throw new Error("Set EVENTHUB_CONNECTION_STRING and EVENTHUB_NAME in .env.");
}

const { EventHubProducerClient } = require("@azure/event-hubs");

async function main() {

  // Create a producer client to send messages to the event hub.
  const producer = new EventHubProducerClient(connectionString, eventHubName);

  // Prepare a batch of three events.
  const batch = await producer.createBatch();
  const events = [
    { body: "First event" },
    { body: "Second event" },
    { body: "Third event" },
  ];

  for (const event of events) {
    if (!batch.tryAdd(event)) {
      throw new Error("Event is too large for the batch.");
    }
  }

  // Send the batch to the event hub.
  await producer.sendBatch(batch);

  // Close the producer client.
  await producer.close();

  console.log("A batch of three events have been sent to the event hub");
}

main().catch((err) => {
  console.log("Error occurred: ", err);
});