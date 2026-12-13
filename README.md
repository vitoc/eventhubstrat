# Event Hubs producer and receiver

Requires Node.js 20.12+. Install dependencies with `npm install`.

Copy `.env.example` to `.env` and set `EVENTHUB_CONNECTION_STRING` and
`EVENTHUB_NAME`, then run `node eventstream.js`. The script loads `.env` from
its own directory. Existing environment variables take precedence.

The `.env` file is ignored by Git; do not commit credentials.

## Receive events with local checkpoints

Run `npm run receive` (or `node receive.js`). The receiver uses the same
connection string and event hub name as the producer; the SAS policy must grant
Listen permission. Optionally set `EVENTHUB_CONSUMER_GROUP` in `.env`; it defaults
to `$Default` and must already exist in Event Hubs.

Like the [Microsoft Learn example](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-node-get-started-send?tabs=connection-string%2Croles-azure-portal),
the receiver subscribes to all partitions, prints event bodies, checkpoints the
last event of each successfully processed nonempty batch, and stops after 30
seconds. Ctrl+C also closes the subscription and client gracefully.

`LocalCheckpointStore` saves checkpoints as JSON files under `.checkpoints`,
separated by namespace, event hub, consumer group, and partition. Each file is
replaced atomically. Restarting resumes after the saved checkpoints; partitions
without checkpoints start at the earliest available event. To replay retained
events, stop the receiver and delete `.checkpoints`.

This store is for **one local receiver process only**. Partition ownership is
held in memory, so do not run multiple receivers for the same consumer group or
share the checkpoint directory between processes. Use a shared checkpoint store
such as Azure Blob Storage for distributed consumers. A crash before a batch is
checkpointed can replay events; processing should be idempotent.

No Azure Storage account or Blob SDK is required. Checkpoint files are ignored
by Git. Run offline tests with `npm test`.
