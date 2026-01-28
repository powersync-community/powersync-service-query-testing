import { MongoClient } from 'mongodb';

const MONGO_URI = process.env.MONGO_URI ?? 'mongodb://localhost:27017';
const DB_NAME = process.env.MONGO_DB ?? 'powersync';

const GROUP_ID = 1;
const SAMPLE_LOOKUPS = 100;
const LOOKUPS_PER_QUERY = 10;
const QUERY_COUNT = 10_000;
const LOG_INTERVAL_MS = 1_000;
const MAX_TIME_MS = 60_000;
const HIGH_ID_SAMPLE_SIZE = 200;

async function main() {
  const client = new MongoClient(MONGO_URI, { maxPoolSize: 10 });
  await client.connect();

  const db = client.db(DB_NAME);
  const bucketParameters = db.collection('bucket_parameters');

  const [checkpointDoc] = await bucketParameters
    .aggregate([
      { $sort: { _id: -1 } },
      { $limit: HIGH_ID_SAMPLE_SIZE },
      { $sample: { size: 1 } },
      { $project: { _id: 1 } }
    ])
    .toArray();

  if (!checkpointDoc?._id) {
    console.log('No bucket_parameters documents found.');
    await client.close();
    return;
  }

  const checkpointId = checkpointDoc._id;

  const sampled = await bucketParameters
    .aggregate([{ $sample: { size: SAMPLE_LOOKUPS } }, { $project: { lookup: 1 } }])
    .toArray();

  const lookupMap = new Map();
  for (const doc of sampled) {
    const buf = doc.lookup?.buffer;
    if (!buf) continue;
    lookupMap.set(Buffer.from(buf).toString('base64'), doc.lookup);
  }

  const lookups = Array.from(lookupMap.values());
  if (lookups.length === 0) {
    console.log('No lookups found.');
    await client.close();
    return;
  }
  const lookupCount = lookups.length;

  const pickRandomLookups = () => {
    if (lookupCount <= LOOKUPS_PER_QUERY) {
      return lookups;
    }
    const picked = new Set();
    while (picked.size < LOOKUPS_PER_QUERY) {
      picked.add(Math.floor(Math.random() * lookupCount));
    }
    return Array.from(picked).map((idx) => lookups[idx]);
  };

  let processed = 0;
  let docsProcessed = 0;
  let queriesSinceLog = 0;
  let docsSinceLog = 0;
  let lastLogAt = Date.now();
  const startAt = lastLogAt;

  for (let q = 0; q < QUERY_COUNT; q += 1) {
    const batch = pickRandomLookups();

    const cursor = bucketParameters.aggregate(
      [
        {
          $match: {
            'key.g': GROUP_ID,
            lookup: { $in: batch },
            _id: { $lt: checkpointId }
          }
        },
        { $sort: { _id: -1 } },
        {
          $group: {
            _id: { key: '$key', lookup: '$lookup' },
            bucket_parameters: { $first: '$bucket_parameters' }
          }
        }
      ],
      { maxTimeMS: MAX_TIME_MS }
    );

    let count = 0;
    for await (const _ of cursor) {
      count += 1;
    }

    processed += 1;
    docsProcessed += count;
    queriesSinceLog += 1;
    docsSinceLog += count;

    const now = Date.now();
    if (now - lastLogAt >= LOG_INTERVAL_MS) {
      const seconds = Math.max((now - lastLogAt) / 1000, 0.001);
      const queriesPerSec = queriesSinceLog / seconds;
      const docsPerSec = docsSinceLog / seconds;
      console.log(`Rate: ${queriesPerSec.toFixed(2)} queries/s, ${docsPerSec.toFixed(0)} docs/s`);
      queriesSinceLog = 0;
      docsSinceLog = 0;
      lastLogAt = now;
    }
  }

  if (queriesSinceLog > 0) {
    const now = Date.now();
    const seconds = Math.max((now - lastLogAt) / 1000, 0.001);
    const queriesPerSec = queriesSinceLog / seconds;
    const docsPerSec = docsSinceLog / seconds;
    console.log(`Rate: ${queriesPerSec.toFixed(2)} queries/s, ${docsPerSec.toFixed(0)} docs/s`);
  }

  const totalSeconds = Math.max((Date.now() - startAt) / 1000, 0.001);
  const avgQueriesPerSec = processed / totalSeconds;
  const avgDocsPerSec = docsProcessed / totalSeconds;
  console.log(
    `Done. Avg ${avgQueriesPerSec.toFixed(2)} queries/s, ${avgDocsPerSec.toFixed(0)} docs/s ` +
      `(${processed.toLocaleString()} queries, ${docsProcessed.toLocaleString()} docs).`
  );

  await client.close();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
