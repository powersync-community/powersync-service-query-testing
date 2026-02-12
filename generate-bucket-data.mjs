import { createHash, randomBytes } from 'crypto';
import { faker } from '@faker-js/faker';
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

const WORD_POOL_SIZE = 512;
let wordPool;

function getWordPool() {
  if (!wordPool) {
    wordPool = Array.from({ length: WORD_POOL_SIZE }, () => {
      const word = faker.lorem.word().toLowerCase().replace(/[^a-z]/g, '');
      return word.length > 0 ? word : 'data';
    });
  }
  return wordPool;
}

const NOTES_FIELD_PREFIX = ',"notes":"';
const NOTES_FIELD_SUFFIX = '"}';
const NOTES_OVERHEAD = NOTES_FIELD_PREFIX.length + NOTES_FIELD_SUFFIX.length - 1;

function buildFillerText(targetLength) {
  if (targetLength <= 0) {
    return '';
  }
  const parts = [];
  let length = 0;
  const pool = getWordPool();
  while (length < targetLength) {
    const word = pool[randomInt(0, pool.length - 1)];
    const next = parts.length === 0 ? word : ` ${word}`;
    parts.push(next);
    length += next.length;
  }
  let out = parts.join('');
  if (length > targetLength) {
    out = out.slice(0, targetLength);
  }
  return out;
}

function buildCompactPayload() {
  const firstName = faker.person.firstName();
  const lastName = faker.person.lastName();
  const createdAt = faker.date.recent({ days: 365 });
  return {
    id: faker.string.uuid(),
    name: `${firstName} ${lastName}`,
    status: faker.helpers.arrayElement(['new', 'active', 'paused', 'closed']),
    amount: faker.number.float({ min: 1, max: 2000, multipleOf: 0.01 }),
    created_at: createdAt.toISOString().slice(0, 10)
  };
}

function buildStandardPayload() {
  const firstName = faker.person.firstName();
  const lastName = faker.person.lastName();
  const createdAt = faker.date.past({ years: 3 });
  const updatedAt = faker.date.between({ from: createdAt, to: new Date() });
  return {
    id: faker.string.uuid(),
    customer: {
      first_name: firstName,
      last_name: lastName,
      email: faker.internet.email({ firstName, lastName }),
      phone: faker.phone.number()
    },
    account: {
      type: faker.helpers.arrayElement(['free', 'pro', 'enterprise']),
      tier: faker.helpers.arrayElement(['gold', 'silver', 'bronze']),
      active: faker.datatype.boolean()
    },
    status: faker.helpers.arrayElement(['new', 'processing', 'completed', 'cancelled']),
    amount: faker.number.float({ min: 5, max: 10000, multipleOf: 0.01 }),
    currency: faker.finance.currencyCode(),
    created_at: createdAt.toISOString(),
    updated_at: updatedAt.toISOString(),
    tags: faker.helpers.uniqueArray(() => faker.word.sample(), randomInt(2, 6))
  };
}

function buildLargePayload() {
  const firstName = faker.person.firstName();
  const lastName = faker.person.lastName();
  const createdAt = faker.date.past({ years: 5 });
  const updatedAt = faker.date.between({ from: createdAt, to: new Date() });
  const lineItemCount = randomInt(2, 8);
  const lineItems = Array.from({ length: lineItemCount }, () => ({
    sku: faker.string.alphanumeric({ length: 10 }).toUpperCase(),
    name: faker.commerce.productName(),
    qty: faker.number.int({ min: 1, max: 6 }),
    unit_price: faker.number.float({ min: 2, max: 500, multipleOf: 0.01 })
  }));

  return {
    id: faker.string.uuid(),
    customer: {
      first_name: firstName,
      last_name: lastName,
      email: faker.internet.email({ firstName, lastName }),
      phone: faker.phone.number(),
      company: faker.company.name()
    },
    account: {
      plan: faker.helpers.arrayElement(['free', 'starter', 'pro', 'enterprise']),
      status: faker.helpers.arrayElement(['active', 'past_due', 'trialing']),
      region: faker.location.countryCode()
    },
    address: {
      line1: faker.location.streetAddress(),
      city: faker.location.city(),
      state: faker.location.state({ abbreviated: true }),
      postal_code: faker.location.zipCode(),
      country: faker.location.country()
    },
    order: {
      number: faker.number.int({ min: 100000, max: 999999 }),
      subtotal: faker.number.float({ min: 20, max: 5000, multipleOf: 0.01 }),
      tax: faker.number.float({ min: 1, max: 500, multipleOf: 0.01 }),
      total: faker.number.float({ min: 20, max: 6000, multipleOf: 0.01 }),
      currency: faker.finance.currencyCode(),
      line_items: lineItems
    },
    metrics: {
      score: faker.number.float({ min: 0, max: 100, multipleOf: 0.01 }),
      attempts: faker.number.int({ min: 1, max: 20 }),
      latency_ms: faker.number.int({ min: 50, max: 2000 })
    },
    status: faker.helpers.arrayElement(['new', 'processing', 'completed', 'failed', 'cancelled']),
    created_at: createdAt.toISOString(),
    updated_at: updatedAt.toISOString()
  };
}

function buildPayloadBase(targetBytes) {
  if (targetBytes <= 450) {
    return buildCompactPayload();
  }
  if (targetBytes <= 2000) {
    return buildStandardPayload();
  }
  return buildLargePayload();
}

function buildDataString(targetBytes) {
  const base = buildPayloadBase(targetBytes);
  const baseJson = JSON.stringify(base);
  const baseBytes = Buffer.byteLength(baseJson, 'utf8');
  if (baseBytes >= targetBytes) {
    return baseJson;
  }

  const fillerLength = targetBytes - baseBytes - NOTES_OVERHEAD;
  if (fillerLength <= 0) {
    return baseJson;
  }

  const filler = buildFillerText(fillerLength);
  return `${baseJson.slice(0, -1)}${NOTES_FIELD_PREFIX}${filler}${NOTES_FIELD_SUFFIX}`;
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
  faker.seed(Number.parseInt(runId.slice(0, 8), 16));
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
    const dataBytes = Buffer.byteLength(data, 'utf8');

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
    batchBytes += dataBytes + 200;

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
