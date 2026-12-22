for i in {1..3000}; do
  echo "Sending message #$i..."
  curl -s -o /dev/null -w "Status: %{http_code}\n" 'http://localhost:8085/api/clusters/local/topics/qwertyui/messages' \
    -H 'Accept: */*' \
    -H 'Accept-Language: en-US,en;q=0.9' \
    -H 'Connection: keep-alive' \
    -H 'Content-Type: application/json' \
    -H 'Origin: http://localhost:8085' \
    -H 'User-Agent: Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36' \
    --data-raw '{"partition":0,"key":null,"content":"{\n\t\"metadata\": {\n\t\t\"clientCode\": \"Yogish\",\n\t\t\"schemaId\": \"schema-v1\",\n\t\t\"clientMail\": \"yogishyb@proton.me\"\n\t},\n\t\"paymentId\": \"PAY-000001\",\n\t\"amount\": 1250.75,\n\t\"currency\": \"INR\",\n\t\"beneficiary\": {\n\t\t\"name\": \"DoomsDay\",\n\t\t\"accountId\": \"ACCT000123\"\n\t}\n}","keySerde":"String","valueSerde":"String"}' \
    --compressed
done
