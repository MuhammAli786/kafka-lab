from confluent_kafka import Consumer
import json

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "fraud", # This is the name of the consumer group
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False, # First run and there are no bookmarks here so start at the beginning
})

c.subscribe(["payments"]) # The topic you want to read 

try: 
    while True: # Run forever and ever and ever and ever and ever [Spongebob forever]
        msg= c.poll(1.0) # Wait until the next fooking message, basically wait upto 1 second for a response 
        if msg is None: # Nothing changed? Jumps to the loop again
            continue
        if msg.error(): # something went wrong in the payment for instance a topic was deleted , prints the error and continues to the next thing 
            print("ERROR:", msg.error())
            continue 
        print(f"p{msg.partition()} o{msg.offset()} key={msg.key()} value={msg.value()}") # Real message comes in, print where it comes from and what it is.
        c.commit(message=msg, asynchronous=False)  # wait till Kafka confirms before you move on 
finally: c.close() 

