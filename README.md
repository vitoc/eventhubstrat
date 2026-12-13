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

## Stream Running Root gameplay

Run `npm install`, then `npm run rrstream` (or `node rrstream.js`).
Microsoft Edge must be installed. The streamer opens a visible Edge window at
<https://runningroot.com>; play using the game's controls. This is a telemetry
streamer, not an automated playing strategy.

The streamer uses the [runningroot.js](https://github.com/vitoc/runningroot.js)
Playwright perception helper, pinned to a specific revision. Listeners attach
before navigation so startup events are captured. It uses the same
`EVENTHUB_CONNECTION_STRING` and `EVENTHUB_NAME` in `.env` as the producer;
the SAS policy must grant Send permission. No additional settings are required.

Each Event Hubs message body has this shape:

```json
{
  "source": "runningroot",
  "sessionId": "unique-id-per-run",
  "sequence": 0,
  "timestamp": "2026-12-13T05:10:00.000Z",
  "type": "perception",
  "data": {
    "facing": "right",
    "line_of_sight": { "x": 1, "y": 0 },
    "targets": [],
    "level": 1,
    "status": "playing",
    "completed": false,
    "entities": {}
  }
}
```

- `game_event`: the original JSON object or array emitted by the game console,
  including events the perception helper does not recognize.
- `perception`: the helper's accumulated snapshot, including the avatar's line
  of sight, facing, targets, entities, and completion state. These are JSON
  observations, not screenshots or video. Unreported fields can be `null`;
  unchanged fields retain previous observations.

Non-JSON console output and JSON primitives are not sent. One game update
normally produces both a raw event and a perception snapshot. Events are batched
and sent in order using the session ID as the partition key. The queue is capped
at 1,000 pending messages; overflow, oversized events, and send failures stop the
stream with an explicit error rather than silently dropping data. Queued data is
in memory only, so failures or forced termination can lose unsent messages.

Closing the browser, pressing Ctrl+C, or completing level 1 stops collection,
flushes pending events, and closes the producer. This streamer does not record
video or traces.
