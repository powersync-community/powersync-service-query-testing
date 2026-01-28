import { MongoClient, Long, MaxKey } from 'mongodb';

const MONGO_URI = process.env.MONGO_URI ?? 'mongodb://localhost:27017';
const DB_NAME = process.env.MONGO_DB ?? 'powersync';

const GROUP_ID = 1;
const MOVE_BATCH_LIMIT = 1_000;
const BATCH_SIZE = MOVE_BATCH_LIMIT + 1;

const LOG_INTERVAL_MS = 1_000;
const BUCKET_SAMPLE_SIZE = 1_000;

async function getBucketNames(collection) {
  const result = await collection
    .aggregate([{ $sample: { size: BUCKET_SAMPLE_SIZE } }, { $project: { bucket: '$_id.b' } }])
    .toArray();
  return Array.from(new Set(result.map((doc) => doc.bucket)));
}

async function runBucketQuery(collection, bucket) {
  const cursor = collection.aggregate(
    [
      {
        $match: {
          _id: { $gte: { g: GROUP_ID, b: bucket, o: new Long(0) }, $lt: { g: GROUP_ID, b: bucket, o: new MaxKey() } }
        }
      },
      { $sort: { _id: -1 } },
      {
        $project: {
          _id: 1,
          op: 1,
          table: 1,
          row_id: 1,
          source_table: 1,
          source_key: 1,
          checksum: 1,
          size: { $bsonSize: '$$ROOT' }
        }
      }
    ],
    { batchSize: BATCH_SIZE }
  );

  let count = 0;
  for await (const _ of cursor) {
    count += 1;
  }
  return count;
}

async function main() {
  const client = new MongoClient(MONGO_URI, { maxPoolSize: 10 });
  await client.connect();

  const db = client.db(DB_NAME);
  const bucketData = db.collection('bucket_data');

  // Test setup - sample bucket names (we're not measuring the performance of this)
  console.log(`Sampling ${BUCKET_SAMPLE_SIZE.toLocaleString()} bucket names...`);
  const buckets = await getBucketNames(bucketData);

  // Now run the test queries
  console.log('Starting bucket queries...');
  let processed = 0;
  let docsProcessed = 0;
  let bucketsSinceLog = 0;
  let docsSinceLog = 0;
  let lastLogAt = Date.now();
  const startAt = lastLogAt;
  for (const bucket of buckets) {
    const docs = await runBucketQuery(bucketData, bucket);
    processed += 1;
    docsProcessed += docs;
    bucketsSinceLog += 1;
    docsSinceLog += docs;

    const now = Date.now();
    if (now - lastLogAt >= LOG_INTERVAL_MS) {
      const seconds = Math.max((now - lastLogAt) / 1000, 0.001);
      const bucketsPerSec = bucketsSinceLog / seconds;
      const docsPerSec = docsSinceLog / seconds;
      console.log(`Rate: ${bucketsPerSec.toFixed(2)} buckets/s, ${docsPerSec.toFixed(0)} docs/s`);
      bucketsSinceLog = 0;
      docsSinceLog = 0;
      lastLogAt = now;
    }
  }

  if (bucketsSinceLog > 0) {
    const now = Date.now();
    const seconds = Math.max((now - lastLogAt) / 1000, 0.001);
    const bucketsPerSec = bucketsSinceLog / seconds;
    const docsPerSec = docsSinceLog / seconds;
    console.log(`Rate: ${bucketsPerSec.toFixed(2)} buckets/s, ${docsPerSec.toFixed(0)} docs/s`);
  }
  const totalSeconds = Math.max((Date.now() - startAt) / 1000, 0.001);
  const avgBucketsPerSec = processed / totalSeconds;
  const avgDocsPerSec = docsProcessed / totalSeconds;
  console.log(
    `Done. Avg ${avgBucketsPerSec.toFixed(2)} buckets/s, ${avgDocsPerSec.toFixed(0)} docs/s ` +
      `(${processed.toLocaleString()} buckets, ${docsProcessed.toLocaleString()} docs).`
  );
  await client.close();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
