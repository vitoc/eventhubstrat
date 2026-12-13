const assert = require("node:assert/strict");
const { mkdtemp, readdir, rm, writeFile } = require("node:fs/promises");
const os = require("node:os");
const path = require("node:path");
const { test } = require("node:test");
const { LocalCheckpointStore } = require("./localCheckpointStore");

const scope = ["example.servicebus.windows.net", "events", "$Default"];
const checkpoint = {
  fullyQualifiedNamespace: scope[0],
  eventHubName: scope[1],
  consumerGroup: scope[2],
  partitionId: "0",
  sequenceNumber: 1,
  offset: "9007199254740993",
};

async function createStore(t) {
  const directory = await mkdtemp(path.join(os.tmpdir(), "eventhub-checkpoints-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  return new LocalCheckpointStore(directory);
}

test("persists concurrent partitions, replaces checkpoints, and reloads after restart", async (t) => {
  const store = await createStore(t);
  assert.deepEqual(await store.listCheckpoints(...scope), []);
  const second = { ...checkpoint, partitionId: "1" };
  await Promise.all([store.updateCheckpoint(checkpoint), store.updateCheckpoint(second)]);
  const updated = { ...checkpoint, sequenceNumber: 2, offset: "9007199254740994" };
  await store.updateCheckpoint(updated);

  const restarted = new LocalCheckpointStore(store.directory);
  const saved = await restarted.listCheckpoints(...scope);
  saved.sort((a, b) => a.partitionId.localeCompare(b.partitionId));
  assert.deepEqual(saved, [updated, second]);
  assert.deepEqual(await readdir(store.checkpointDirectory(...scope)).then(
    (files) => files.filter((file) => file.endsWith(".tmp"))
  ), []);
  assert.deepEqual(await restarted.listOwnership(...scope), []);
});

test("isolates checkpoints and ownership by namespace, hub, and consumer group", async (t) => {
  const store = await createStore(t);
  await store.updateCheckpoint(checkpoint);
  for (const field of ["fullyQualifiedNamespace", "eventHubName", "consumerGroup"]) {
    const other = { ...checkpoint, [field]: "other" };
    const otherScope = [other.fullyQualifiedNamespace, other.eventHubName, other.consumerGroup];
    assert.deepEqual(await store.listCheckpoints(...otherScope), []);
    await store.updateCheckpoint(other);
    await store.claimOwnership([{ ...other, ownerId: "other-owner" }]);
    assert.deepEqual(await store.listCheckpoints(...otherScope), [other]);
  }
  assert.deepEqual(await store.listCheckpoints(...scope), [checkpoint]);
  assert.deepEqual(await store.listOwnership(...scope), []);
});

test("ownership renewals require the current etag and cannot mutate stored ownership", async (t) => {
  const store = await createStore(t);
  const request = { ...checkpoint, ownerId: "receiver" };
  const [claimed] = await store.claimOwnership([request]);
  assert.ok(claimed.etag);
  assert.equal(typeof claimed.lastModifiedTimeInMs, "number");
  assert.deepEqual(await store.claimOwnership([request]), []);
  const [renewed] = await store.claimOwnership([claimed]);
  assert.notEqual(renewed.etag, claimed.etag);
  renewed.ownerId = "mutated";
  const listed = await store.listOwnership(...scope);
  assert.equal(listed[0].ownerId, "receiver");
  listed[0].ownerId = "mutated";
  assert.equal((await store.listOwnership(...scope))[0].ownerId, "receiver");
});

test("reports corrupt checkpoints and disk errors instead of replaying silently", async (t) => {
  const store = await createStore(t);
  await store.updateCheckpoint(checkpoint);
  const directory = store.checkpointDirectory(...scope);
  const [file] = await readdir(directory);
  await writeFile(path.join(directory, file), "{invalid");
  await assert.rejects(store.listCheckpoints(...scope), SyntaxError);
  await writeFile(path.join(directory, file), "{}");
  await assert.rejects(store.listCheckpoints(...scope), /Invalid checkpoint file/);
  const blocked = path.join(store.directory, "not-a-directory");
  await writeFile(blocked, "");
  const broken = new LocalCheckpointStore(blocked);
  await assert.rejects(broken.updateCheckpoint(checkpoint));
  await assert.rejects(broken.listCheckpoints(...scope));
});
