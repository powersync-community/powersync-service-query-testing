# PowerSync Storage Query Testing

This creates test data simulating the format used in the PowerSync Service for MongoDB storage, in the `bucket_data` and `bucket_parameters` collections.

Usage:

```sh
pnpm install

export MONGO_URI=mongodb://localhost:27017
export DB_NAME=powersync

node generate-bucket-data.mjs
node generate-bucket-parameters.mjs

node query-bucket-data.mjs
node query-bucket-parameters.mjs
```

Each file has parameters that can be tweaked to change the number of documents and data distributions.

