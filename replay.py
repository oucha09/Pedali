"""Rejeu accéléré pour vérifier la fermeture de fenêtres sans attendre 20 minutes."""
from producer import *
from kafka import KafkaProducer
import os
client=KafkaProducer(bootstrap_servers=os.getenv("BROKER","kafka:9092"),acks="all")
prefix=uuid.uuid4().hex[:8]
for e in generate(3600):
    e=dict(e,trip_id=prefix+e["trip_id"])
    client.send("trips",json.dumps(e).encode(),key=e["trip_id"].encode())
client.flush()
print("3600 messages",prefix)
client.close()