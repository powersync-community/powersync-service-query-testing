import { createHash, randomBytes } from 'crypto';
import { MongoClient, ObjectId, Long, UUID } from 'mongodb';

// ----------------------------------------------
// Config (edit these)
// ----------------------------------------------
const MONGO_URI = process.env.MONGO_URI ?? 'mongodb://localhost:27017';
const DB_NAME = process.env.MONGO_DB ?? 'powersync';

const GROUP_ID = 1;

const TOTAL_BUCKET_DATA_DOCS = 50_000_000; // total docs for bucket_data

// Bucket size distribution (docs per bucket)
// fraction: probability of picking this size range for each new bucket
const BUCKET_SIZE_DISTRIBUTION = [
  { fraction: 0.7, minDocs: 2, maxDocs: 50 },
  { fraction: 0.25, minDocs: 1_000, maxDocs: 5_000 },
  { fraction: 0.05, minDocs: 10_000, maxDocs: 50_000 }
];

// Data size distribution for bucket_data.data (bytes, includes JSON wrapper)
const DATA_SIZE_DISTRIBUTION = [
  { fraction: 0.75, minBytes: 200, maxBytes: 1_000 },
  { fraction: 0.2, minBytes: 2_000, maxBytes: 8_000 },
  { fraction: 0.05, minBytes: 10_000, maxBytes: 50_000 }
];

const MIN_OPS_PER_SOURCE_KEY = 1;
const MAX_OPS_PER_SOURCE_KEY = 20;
const ACTIVE_ROW_POOL_SIZE = 10_000;

const BATCH_MAX_DOCS = 5_000;
const BATCH_MAX_BYTES = 32 * 1024 * 1024; // 32MB approx client-side limit
const INSERT_LOG_INTERVAL_MS = 1_000;

// ----------------------------------------------
// Helpers
// ----------------------------------------------
function randomInt(min, max) {
  return min + Math.floor(Math.random() * (max - min + 1));
}

function pickDistributionEntry(distribution) {
  const r = Math.random();
  let acc = 0;
  for (const entry of distribution) {
    acc += entry.fraction;
    if (r <= acc) return entry;
  }
  return distribution[distribution.length - 1];
}

function buildBucketSizes(totalDocs) {
  const sizes = [];
  let remaining = totalDocs;
  while (remaining > 0) {
    const { minDocs, maxDocs } = pickDistributionEntry(BUCKET_SIZE_DISTRIBUTION);
    const size = Math.min(randomInt(minDocs, maxDocs), remaining);
    sizes.push(size);
    remaining -= size;
  }
  return sizes;
}

function buildAliasSampler(weights) {
  const bucketCount = weights.length;
  const sum = weights.reduce((a, b) => a + b, 0);
  const scaled = weights.map((w) => (w * bucketCount) / sum);
  const small = [];
  const large = [];
  const prob = new Array(bucketCount);
  const alias = new Array(bucketCount);

  for (let i = 0; i < bucketCount; i++) {
    if (scaled[i] < 1) {
      small.push(i);
    } else {
      large.push(i);
    }
  }

  while (small.length > 0 && large.length > 0) {
    const s = small.pop();
    const l = large.pop();
    prob[s] = scaled[s];
    alias[s] = l;
    scaled[l] = scaled[l] + scaled[s] - 1;
    if (scaled[l] < 1) {
      small.push(l);
    } else {
      large.push(l);
    }
  }

  while (large.length > 0) {
    const l = large.pop();
    prob[l] = 1;
    alias[l] = l;
  }
  while (small.length > 0) {
    const s = small.pop();
    prob[s] = 1;
    alias[s] = s;
  }

  return () => {
    const i = randomInt(0, bucketCount - 1);
    return Math.random() < prob[i] ? i : alias[i];
  };
}

const payloadCache = new Map();
function getPayload(size) {
  let cached = payloadCache.get(size);
  if (!cached) {
    cached = 'a'.repeat(size);
    payloadCache.set(size, cached);
  }
  return cached;
}

function buildDataString(targetBytes) {
  const overhead = 8; // {"v":""}
  const payloadSize = Math.max(0, targetBytes - overhead);
  const payload = getPayload(payloadSize);
  return `{"v":"${payload}"}`;
}

function pickDataSize() {
  const { minBytes, maxBytes } = pickDistributionEntry(DATA_SIZE_DISTRIBUTION);
  return randomInt(minBytes, maxBytes);
}

function formatBucketName(i) {
  return `bucket_${String(i + 1).padStart(6, '0')}[]`;
}

function createRowIdPool(totalOps, prefix) {
  let nextKey = 1;
  let remainingOpsToAssign = totalOps;
  let remainingOps = totalOps;
  const active = [];

  const addEntry = (remaining) => {
    const entry = { rowId: `${prefix}${nextKey}`, remaining, index: active.length };
    active.push(entry);
    nextKey += 1;
    return entry;
  };

  const removeEntry = (entry) => {
    const idx = entry.index;
    const last = active.pop();
    if (last && last !== entry) {
      active[idx] = last;
      last.index = idx;
    }
  };

  const fillPool = () => {
    while (active.length < ACTIVE_ROW_POOL_SIZE && remainingOpsToAssign > 0) {
      const remaining = Math.min(randomInt(MIN_OPS_PER_SOURCE_KEY, MAX_OPS_PER_SOURCE_KEY), remainingOpsToAssign);
      remainingOpsToAssign -= remaining;
      addEntry(remaining);
    }
  };

  const nextRowId = () => {
    fillPool();
    if (active.length === 0) {
      return null;
    }
    const entry = active[randomInt(0, active.length - 1)];
    entry.remaining -= 1;
    remainingOps -= 1;
    if (entry.remaining === 0) {
      removeEntry(entry);
    }
    return entry.rowId;
  };

  return {
    nextRowId,
    remaining: () => remainingOps
  };
}

function uuidFromString(value) {
  const hash = createHash('sha1').update(value).digest();
  const bytes = Buffer.from(hash.subarray(0, 16));
  bytes[6] = (bytes[6] & 0x0f) | 0x50; // version 5
  bytes[8] = (bytes[8] & 0x3f) | 0x80; // RFC 4122 variant
  return new UUID(bytes);
}

function createInsertLogger(label, totalDocs) {
  let lastLogAt = Date.now();
  let docsSince = 0;
  let docsTotal = 0;

  const log = (now, isFinal = false) => {
    if (docsSince === 0) {
      lastLogAt = now;
      return;
    }
    const seconds = Math.max((now - lastLogAt) / 1000, 0.001);
    const docsPerSec = docsSince / seconds;
    console.log(
      `${label}: ${docsPerSec.toFixed(0)} docs/s (${docsTotal.toLocaleString()}/${totalDocs.toLocaleString()})` +
        `${isFinal ? ' [final]' : ''}`
    );
    docsSince = 0;
    lastLogAt = now;
  };

  return {
    record(docs) {
      docsSince += docs;
      docsTotal += docs;
      const now = Date.now();
      if (now - lastLogAt >= INSERT_LOG_INTERVAL_MS) {
        log(now);
      }
    },
    flush() {
      log(Date.now(), true);
    }
  };
}

async function main() {
  const client = new MongoClient(MONGO_URI, { maxPoolSize: 10 });
  await client.connect();

  const db = client.db(DB_NAME);
  const bucketData = db.collection('bucket_data');
  // Optional for testing - use a clustered collection
  // await db.createCollection('bucket_data', {
  //   clusteredIndex: { key: { _id: 1 }, unique: true, name: 'clustered_idx' }
  // });

  const runId = randomBytes(6).toString('hex');
  const existingCount = await bucketData.countDocuments({ '_id.g': GROUP_ID });

  const bucketSizes = buildBucketSizes(TOTAL_BUCKET_DATA_DOCS);
  const bucketNames = Array.from({ length: bucketSizes.length }, (_, i) => formatBucketName(i));
  const totalBucketDataDocs = bucketSizes.reduce((a, b) => a + b, 0);
  const pickBucketIndex = buildAliasSampler(bucketSizes);

  const sourceTableIds = [new ObjectId(), new ObjectId(), new ObjectId(), new ObjectId()];
  const tableNames = ['table_a', 'table_b', 'table_c', 'table_d'];
  const bucketDataRowPool = createRowIdPool(totalBucketDataDocs, `row_${runId}_`);

  let opId = existingCount * 2 + 1;

  console.log(
    `Generating bucket_data (${totalBucketDataDocs.toLocaleString()} docs, ${bucketSizes.length.toLocaleString()} buckets)...`
  );
  console.log(`Run id: ${runId}, op_id start: ${opId.toLocaleString()}`);
  const bucketDataLogger = createInsertLogger('bucket_data insert', totalBucketDataDocs);
  let batch = [];
  let batchBytes = 0;
  let written = 0;

  for (let i = 0; i < totalBucketDataDocs; i++) {
    const bucketIndex = pickBucketIndex();
    const bucketName = bucketNames[bucketIndex];
    const rowId = bucketDataRowPool.nextRowId();
    if (rowId == null) {
      break;
    }
    const sourceKey = uuidFromString(rowId);
    const dataSize = pickDataSize();
    const data = buildDataString(dataSize);

    const doc = {
      _id: {
        g: GROUP_ID,
        b: bucketName,
        o: Long.fromNumber(opId)
      },
      op: 'PUT',
      source_table: sourceTableIds[bucketIndex % sourceTableIds.length],
      source_key: sourceKey,
      table: tableNames[bucketIndex % tableNames.length],
      row_id: rowId,
      checksum: Long.fromNumber(opId),
      data
    };

    opId += 1;
    batch.push(doc);
    batchBytes += dataSize + 200;

    if (batch.length >= BATCH_MAX_DOCS || batchBytes >= BATCH_MAX_BYTES) {
      await bucketData.insertMany(batch, { ordered: false });
      bucketDataLogger.record(batch.length);
      written += batch.length;
      batch = [];
      batchBytes = 0;
    }
  }

  if (batch.length > 0) {
    await bucketData.insertMany(batch, { ordered: false });
    bucketDataLogger.record(batch.length);
    written += batch.length;
  }
  bucketDataLogger.flush();

  console.log(`bucket_data: done (${written.toLocaleString()} docs)`);

  await client.close();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
