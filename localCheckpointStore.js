const { createHash, randomUUID } = require("node:crypto");
const { mkdir, readFile, readdir, rename, rm, writeFile } = require("node:fs/promises");
const path = require("node:path");

class LocalCheckpointStore {
  constructor(directory) {
    this.directory = directory;
    this.ownership = new Map();
  }

  checkpointDirectory(fullyQualifiedNamespace, eventHubName, consumerGroup) {
    const scope = JSON.stringify([fullyQualifiedNamespace, eventHubName, consumerGroup]);
    return path.join(this.directory, createHash("sha256").update(scope).digest("hex"));
  }

  async listOwnership(fullyQualifiedNamespace, eventHubName, consumerGroup) {
    return [...this.ownership.values()]
      .filter((entry) =>
        entry.fullyQualifiedNamespace === fullyQualifiedNamespace &&
        entry.eventHubName === eventHubName &&
        entry.consumerGroup === consumerGroup)
      .map((entry) => ({ ...entry }));
  }

  async claimOwnership(requests) {
    const claimed = [];
    for (const request of requests) {
      const key = JSON.stringify([
        request.fullyQualifiedNamespace, request.eventHubName,
        request.consumerGroup, request.partitionId,
      ]);
      const current = this.ownership.get(key);
      if (current && current.etag !== request.etag) {
        continue;
      }
      const ownership = { ...request, etag: randomUUID(), lastModifiedTimeInMs: Date.now() };
      this.ownership.set(key, ownership);
      claimed.push({ ...ownership });
    }
    return claimed;
  }

  async listCheckpoints(fullyQualifiedNamespace, eventHubName, consumerGroup) {
    const directory = this.checkpointDirectory(fullyQualifiedNamespace, eventHubName, consumerGroup);
    await mkdir(directory, { recursive: true });
    const files = await readdir(directory);
    return Promise.all(files.filter((file) => file.endsWith(".json")).map(async (file) => {
      const checkpoint = JSON.parse(await readFile(path.join(directory, file), "utf8"));
      if (
        checkpoint?.fullyQualifiedNamespace !== fullyQualifiedNamespace ||
        checkpoint.eventHubName !== eventHubName ||
        checkpoint.consumerGroup !== consumerGroup ||
        typeof checkpoint.partitionId !== "string" ||
        !Number.isSafeInteger(checkpoint.sequenceNumber) ||
        checkpoint.sequenceNumber < 0 ||
        typeof checkpoint.offset !== "string"
      ) {
        throw new Error(`Invalid checkpoint file: ${path.join(directory, file)}`);
      }
      return checkpoint;
    }));
  }

  async updateCheckpoint(checkpoint) {
    const directory = this.checkpointDirectory(
      checkpoint.fullyQualifiedNamespace, checkpoint.eventHubName, checkpoint.consumerGroup
    );
    await mkdir(directory, { recursive: true });
    const partition = createHash("sha256").update(checkpoint.partitionId).digest("hex");
    const destination = path.join(directory, `${partition}.json`);
    const temporary = `${destination}.${randomUUID()}.tmp`;
    try {
      await writeFile(temporary, JSON.stringify(checkpoint), { flag: "wx" });
      // Rename within the same directory so readers never see a partially written checkpoint.
      await rename(temporary, destination);
    } finally {
      await rm(temporary, { force: true });
    }
  }
}

module.exports = { LocalCheckpointStore };
