from confluent_kafka import Consumer, Producer 
import json 

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "fraud-tx", # this is for the fruad group
    "auto.offset.reset": "latest",        # only NEW payments (old msg-… lines aren't JSON)
    "enable.auto.commit": False,          # the transaction commits the bookmark
    "isolation.level": "read_committed", # only show me transactions that finished successefully 
})

p = Producer({
    "bootstrap.servers": "localhost:9092",
    "transactional.id": "fraud-1",        # a stable name for this producer, turns on transactions
})

p.init_transactions() # register with Kafka, clean up any half-finished transactions 
c.subscribe(["payments"]) 

while True:
    msg = c.poll(1.0)
    if msg is None or msg.error():
        continue
    payment = json.loads(msg.value())

    p.begin_transaction()
    if payment["amount"] >= 400:          # our "fraud rule"
        p.produce("alerts", key=msg.key(), value=msg.value()) 
        print("ALERT:", payment)
    p.send_offsets_to_transaction(        # the bookmark goes INSIDE the transaction
        c.position(c.assignment()),
        c.consumer_group_metadata())
    p.commit_transaction()                # alert + bookmark saved together