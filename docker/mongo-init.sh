#!/bin/sh
set -eu

echo 'Importing bundled license rules into MongoDB...'
mongoimport \
  --host 127.0.0.1 \
  --port 27017 \
  --username "$MONGO_INITDB_ROOT_USERNAME" \
  --password "$MONGO_INITDB_ROOT_PASSWORD" \
  --authenticationDatabase admin \
  --db "$MONGO_INITDB_DATABASE" \
  --collection license_info \
  --file /seed/license_info.json
mongoimport \
  --host 127.0.0.1 \
  --port 27017 \
  --username "$MONGO_INITDB_ROOT_USERNAME" \
  --password "$MONGO_INITDB_ROOT_PASSWORD" \
  --authenticationDatabase admin \
  --db "$MONGO_INITDB_DATABASE" \
  --collection license_term \
  --file /seed/license_term.json
echo 'License rule import completed.'
