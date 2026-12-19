#!/bin/sh

set -eu

ES_URL="${ES_URL:-http://elasticsearch:9200}"

echo "Creating OpenTelemetry traces index template..."

curl --fail-with-body --silent --show-error \
  -X PUT "${ES_URL}/_index_template/otel-traces-template" \
  -H "Content-Type: application/json" \
  -d '{
    "index_patterns": ["traces-generic-*"],
    "priority": 500,
    "data_stream": {},
    "template": {
      "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0
      },
      "mappings": {
        "properties": {
          "@timestamp": {
            "type": "date"
          }
        }
      }
    }
  }'

echo ""
echo "Elasticsearch initialization completed successfully."