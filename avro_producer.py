from confluent_kafka import Producer                                    # sends bytes to the brokers (same as producer.py)
from confluent_kafka.schema_registry import SchemaRegistryClient        # HTTP client for the registry on port 8081
from confluent_kafka.schema_registry.avro import AvroSerializer         # dict -> Avro bytes, plus a 5-byte header (magic 0 + schema ID)
from confluent_kafka.serialization import SerializationContext, MessageField  # labels: "topic X, VALUE part" -> subject name
import uuid                                                             # built-in random unique IDs

# The contract: every payment must have exactly these fields and types
SCHEMA = """
{"type": "record", "name": "Payment",
 "fields": [
   {"name": "id",      "type": "string"},
   {"name": "account", "type": "string"},
   {"name": "amount",  "type": "double"},
   {"name": "currency", "type": "string","default": "CAD"},
   {"name": "country", "type": "string"}
 ]}
"""

sr = SchemaRegistryClient({"url": "http://localhost:8081"})   # localhost because Python runs on the Mac, not in Docker
to_avro = AvroSerializer(sr, SCHEMA)                           # on first use: registers SCHEMA, gets an ID back, caches it

p = Producer({"bootstrap.servers": "localhost:19092,localhost:29092,localhost:39092",  # all 3 brokers' EXTERNAL ports
              "enable.idempotence": True})                                             # no duplicates on retry

for i in range(1, 4):                                          # i = 1, 2, 3
    payment = {"id": str(uuid.uuid4()),                         # string, because the schema says string
               "account": f"ACC-{i}",
               "amount": 100.0 * i, 
               "currency": "CAD",
               "country": "CA"}                             # 100.0 not 100, because the schema says double
    p.produce("payments-avro",
              key=payment["account"],                           # same account -> same partition
              value=to_avro(payment,                            # validates against SCHEMA, returns 00 | 00 00 00 01 | Avro bytes
                            SerializationContext("payments-avro", MessageField.VALUE)))  # subject = "payments-avro-value"
p.flush()                                                       # wait until the brokers ack everything
print("schemas registered:", sr.get_subjects())                 # ask the registry which subjects it holds