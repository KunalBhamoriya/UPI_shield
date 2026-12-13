import json
import random
import time
import uuid
from datetime import datetime, timezone
from faker import Faker
from kafka import KafkaProducer

fake = Faker("en_IN")

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

TOPIC = "upi-live-transactions"
BANK_HANDLES = ["@okicici", "@oksbi", "@okaxis", "@ybl", "@paytm"]
CITIES = ["Pune", "Mumbai", "Bengaluru", "Delhi", "Hyderabad"]

# Pre-generate a pool of normal users with dedicated devices
NORMAL_USERS = [
    {
        "upi_id": f"{fake.first_name().lower()}{random.randint(10,999)}{random.choice(BANK_HANDLES)}",
        "device_id": f"DEV_IMEI_{random.randint(10000, 89999)}",
        "ip": fake.ipv4_public(),
        "city": random.choice(CITIES),
    }
    for _ in range(200)
]


def send_event(payload):
    producer.send(TOPIC, value=payload)


def generate_normal_txn():
    sender, receiver = random.sample(NORMAL_USERS, 2)
    return {
        "txn_id": f"UPI{uuid.uuid4().hex[:12].upper()}",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "sender_upi": sender["upi_id"],
        "receiver_upi": receiver["upi_id"],
        "amount_inr": round(random.uniform(20.0, 12000.0), 2),
        "txn_type": "P2P_TRANSFER",
        "device_id": sender["device_id"],
        "ip_address": sender["ip"],
        "city": sender["city"],
        "is_simulated_fraud": 0,  # Ground truth label for offline model training
    }


def inject_mule_ring():
    """Simulates a 4-hop money laundering ring + shared mule device."""
    victim = random.choice(NORMAL_USERS)
    shared_mule_device = f"DEV_IMEI_MULE_{random.randint(100, 999)}"
    shared_ip = fake.ipv4_public()

    # Create 3 intermediate mule accounts + 1 kingpin exit account
    mules = [
        f"mule_{uuid.uuid4().hex[:5]}{random.choice(BANK_HANDLES)}" for _ in range(3)
    ]
    kingpin = f"kingpin_{uuid.uuid4().hex[:5]}@okaxis"

    amount = round(random.uniform(45000.0, 95000.0), 2)
    chain = [victim["upi_id"]] + mules + [kingpin]

    print(f"\n[!] INJECTING MULE RING: {' -> '.join(chain)} (₹{amount})")

    for i in range(len(chain) - 1):
        # Mule accounts shave off ~2% commission at each hop
        hop_amount = round(amount * (0.98**i), 2)
        payload = {
            "txn_id": f"UPI{uuid.uuid4().hex[:12].upper()}",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "sender_upi": chain[i],
            "receiver_upi": chain[i + 1],
            "amount_inr": hop_amount,
            "txn_type": "P2P_TRANSFER",
            "device_id": victim["device_id"] if i == 0 else shared_mule_device,
            "ip_address": victim["ip"] if i == 0 else shared_ip,
            "city": "Pune",
            "is_simulated_fraud": 1,
        }
        send_event(payload)
        time.sleep(0.3)  # Rapid hops within ~1 second


if __name__ == "__main__":
    print("Starting UPI-Shield Transaction Stream... Press Ctrl+C to stop.")
    counter = 0
    try:
        while True:
            send_event(generate_normal_txn())
            counter += 1

            # Inject a fraud ring every 40 normal transactions
            if counter % 40 == 0:
                inject_mule_ring()
                producer.flush()

            time.sleep(0.05)  # ~20 txns/sec (reduce sleep to 0.001 for 1,000 txns/sec)
    except KeyboardInterrupt:
        print("\nStopping producer...")
        producer.close()
