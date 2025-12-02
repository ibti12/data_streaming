import json
import time
import random
from datetime import datetime

def generate_order():
    """Generate a single order with realistic patterns"""
    products = {
        'Laptop': (800, 1500),
        'Phone': (400, 1000),
        'Tablet': (300, 800),
        'Headphones': (50, 300),
        'Camera': (500, 1200),
        'Smartwatch': (200, 600),
        'Speaker': (100, 400)
    }
    
    product = random.choice(list(products.keys()))
    min_price, max_price = products[product]
    
    order_id = random.randint(10000, 99999)
    customer_id = random.randint(1001, 1020)  # 20 customers
    amount = round(random.uniform(min_price, max_price), 2)
    quantity = random.randint(1, 3)
    
    return {
        "order_id": order_id,
        "customer_id": customer_id,
        "product": product,
        "amount": amount,
        "quantity": quantity,
        "timestamp": datetime.now().isoformat()
    }

def create_order_file(batch_number):
    """Create a JSON file with multiple orders"""
    # Random number of orders per batch (3-8 orders)
    num_orders = random.randint(3, 8)
    orders = [generate_order() for _ in range(num_orders)]
    
    filename = f"../../spark-data/data/input/orders_batch_{batch_number:04d}_{int(time.time())}.json"
    
    with open(filename, 'w') as f:
        for order in orders:
            f.write(json.dumps(order) + '\n')
    
    print(f"✓ Created: {filename} ({num_orders} orders)")

if __name__ == "__main__":
    print("="*60)
    print("E-Commerce Order Generator - Lab 2")
    print("="*60)
    print("Generating orders every 8 seconds...")
    print("Press Ctrl+C to stop\n")
    
    batch = 1
    try:
        while True:
            create_order_file(batch)
            batch += 1
            time.sleep(8)  # Generate new file every 8 seconds
    except KeyboardInterrupt:
        print("\n\n Generator stopped cleanly")