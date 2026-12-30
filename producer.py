from confluent_kafka import Producer # the kafka client library 
import json 

p = Producer({"bootstrap.servers": "localhost:19092,localhost:29092,localhost:39092",
              "enable.idempotence": True,} )

def on_delivery(err, msg): # Call the function once per message. # msg is the message that kafka stored
    if err: #what went wrong # or print nothing if nothing went wrong 
        print("FAILED:", err) # if the write fails, print the reason
    else: 
        print(f"saved -> partition {msg.partition()}  offset {msg.offset()}")
        # f string  
        # msg.part..() -> which parition it landed it in 
        # msg.offset() - > the position inside that partition
    

for i in range (1, 6): # looping 5 times and stops before 6
    payment = {"id": i, "account": f"ACC-{i}", "amount": 100 * i}  # we're writing to the payment topic. basically builds one fake payment in a python dictionary. All 5 are from the same account  hello it's
    p.produce("payments", # We write to payments
              key=payment["account"],
              value=json.dumps(payment), # because kafka stores bytes or text, this converts all of it into JSON 
              callback=on_delivery)  # when this message is confirmed or fails call my function.

p.flush() # batch is sent to th broker, broker appenmds - > assigns offset 13423 and broker decides only if it replicates 
