import os
import time
import random
import json
from datetime import datetime

# Dossier de sortie
output_dir = "C:/Users/pc/streaming/spark-data/data/input"
os.makedirs(output_dir, exist_ok=True)

print("============================================================")
print("ORDER FILE GENERATOR - Running")
print("============================================================")
print(f"Generating into: {output_dir}")
print("1 order every 2 seconds...\n")

while True:
    order = {
        "order_id": random.randint(1, 9999),
        "customer_id": random.randint(1, 500),
        "product": random.choice(["Laptop", "Phone", "Camera", "Tablet", "Headphones"]),
        "amount": round(random.uniform(10, 600), 2),
        "timestamp": datetime.now().isoformat()
    }

    filename = os.path.join(output_dir, f"order_{int(time.time())}.json")

    with open(filename, "w") as f:
        json.dump(order, f)

    print("Created:", filename)
    time.sleep(2)
