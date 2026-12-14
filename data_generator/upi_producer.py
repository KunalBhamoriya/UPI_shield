import json
import random
import time
import uuid
from datetime import datetime, timezone
from faker import Faker
from kafka import KafkaProducer

fake = Faker("en_IN")

# Connect to your local Docker Kafka broker
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

TOPIC = "upi-live-transactions"

UPI_APPS = ["GPay", "PhonePe", "Paytm", "BHIM"]
BANK_HANDLES = ["@oksbi", "@okicici", "@okhdfcbank", "@okaxis", "@ybl", "@paytm"]
NORMAL_IFSC_POOL = [
    "SBIN0004512", "HDFC0001209", "ICIC0000034", "UTIB0000881", "PUNB0143200", "KKBK0001754"
]
# Mule recruiters often open bulk accounts in 1-2 compromised/lax local branches
SUSPICIOUS_BRANCH_IFSC = ["SBIN0019981", "YESB0000912"]
CITIES = ["Pune", "Mumbai", "Bengaluru", "Hyderabad", "Delhi", "Nagpur", "Jaipur"]


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def new_txn_id():
    return f"UPI{datetime.now().strftime('%Y%m%d')}{uuid.uuid4().hex[:10].upper()}"


# -------------------------------------------------------------------------
# 1. INITIALIZE FIXED ENTITY POOLS (Normal Users & Retail Merchants)
# -------------------------------------------------------------------------
NORMAL_USERS = []
for i in range(300):
    uname = f"{fake.first_name().lower()}.{random.randint(10, 999)}{random.choice(BANK_HANDLES)}"
    NORMAL_USERS.append({
        "upi_id": uname,
        "account_age_days": random.randint(120, 1800),
        "bank_ifsc": random.choice(NORMAL_IFSC_POOL),
        "kyc_tier": "FULL_KYC",
        "device_id": f"IMEI_NORM_{100000 + i}",
        "ip_address": fake.ipv4_public(),
        "city": random.choice(CITIES),
        # Give each user 3-5 frequent friends/family for repeat P2P transfers
        "trusted_contacts": [],
    })

for user in NORMAL_USERS:
    peers = random.sample([u["upi_id"] for u in NORMAL_USERS if u["upi_id"] != user["upi_id"]], 4)
    user["trusted_contacts"] = peers

MERCHANTS = [
    {
        "upi_id": f"merchant.{fake.last_name().lower()}stores{i}@ybl",
        "account_age_days": random.randint(300, 2200),
        "bank_ifsc": random.choice(NORMAL_IFSC_POOL),
        "kyc_tier": "FULL_KYC",
    }
    for i in range(40)
]


def build_event(sender, receiver, amount, txn_type, device_id, ip_addr, city, is_new_payee, fraud_meta=None):
    """Builds the standardized nested JSON schema for Kafka -> PySpark -> Neo4j & Hive."""
    if fraud_meta is None:
        fraud_meta = {"is_fraud": 0, "attack_pattern": "NONE", "ring_id": "NONE"}

    return {
        "txn_id": new_txn_id(),
        "timestamp": now_iso(),
        "amount_inr": round(amount, 2),
        "txn_type": txn_type,
        "upi_app": random.choice(UPI_APPS),
        "is_new_payee": is_new_payee,
        "sender": {
            "upi_id": sender["upi_id"],
            "account_age_days": sender["account_age_days"],
            "bank_ifsc": sender["bank_ifsc"],
            "kyc_tier": sender["kyc_tier"],
        },
        "receiver": {
            "upi_id": receiver["upi_id"],
            "account_age_days": receiver["account_age_days"],
            "bank_ifsc": receiver["bank_ifsc"],
            "kyc_tier": receiver["kyc_tier"],
        },
        "context": {
            "device_id": device_id,
            "ip_address": ip_addr,
            "city": city,
        },
        "ground_truth": fraud_meta,
    }


def emit(event):
    producer.send(TOPIC, value=event)


# -------------------------------------------------------------------------
# 2. NORMAL TRAFFIC GENERATOR (~93% of Stream)
# -------------------------------------------------------------------------
def generate_normal_transaction():
    sender = random.choice(NORMAL_USERS)

    # 60% everyday QR merchant scans (chai, groceries, auto), 40% P2P transfers
    if random.random() < 0.60:
        receiver = random.choice(MERCHANTS)
        amount = random.uniform(15.0, 1800.0)
        txn_type = "P2M_QR"
        is_new_payee = random.random() < 0.25
    else:
        # 80% of P2P goes to repeat trusted contacts, 20% to new acquaintances
        if random.random() < 0.80:
            rec_id = random.choice(sender["trusted_contacts"])
            receiver = next(u for u in NORMAL_USERS if u["upi_id"] == rec_id)
            is_new_payee = False
        else:
            receiver = random.choice([u for u in NORMAL_USERS if u["upi_id"] != sender["upi_id"]])
            is_new_payee = True
        amount = random.uniform(100.0, 12000.0)
        txn_type = "P2P"

    event = build_event(
        sender=sender,
        receiver=receiver,
        amount=amount,
        txn_type=txn_type,
        device_id=sender["device_id"],
        ip_addr=sender["ip_address"],
        city=sender["city"],
        is_new_payee=is_new_payee,
    )
    emit(event)


# -------------------------------------------------------------------------
# 3. HELPER TO CREATE SYNTHETIC MULE & KINGPIN PROFILES
# -------------------------------------------------------------------------
def create_mule_account(prefix="mule", fresh_drop=True):
    return {
        "upi_id": f"{prefix}.{uuid.uuid4().hex[:6]}{random.choice(BANK_HANDLES)}",
        "account_age_days": random.randint(2, 14) if fresh_drop else random.randint(90, 300),
        "bank_ifsc": random.choice(SUSPICIOUS_BRANCH_IFSC),
        "kyc_tier": "MIN_KYC" if fresh_drop else "FULL_KYC",
    }


def create_kingpin_exit():
    return {
        "upi_id": f"exit.enterprise.{uuid.uuid4().hex[:5]}@okaxis",
        "account_age_days": random.randint(30, 120),
        "bank_ifsc": "UTIB0000881",
        "kyc_tier": "FULL_KYC",
    }


# -------------------------------------------------------------------------
# 4. THE 4 MULE ATTACK TOPOLOGIES (~7% of Stream)
# -------------------------------------------------------------------------
def inject_linear_relay():
    """Pattern 1: Rapid 4-Hop Linear Pass-Through Relay (Victim -> M1 -> M2 -> M3 -> Exit)."""
    ring_id = f"RING_LIN_{uuid.uuid4().hex[:5].upper()}"
    victim = random.choice(NORMAL_USERS)
    mules = [create_mule_account("relay", fresh_drop=True) for _ in range(3)]
    kingpin = create_kingpin_exit()
    chain = [victim] + mules + [kingpin]

    base_amt = round(random.uniform(45000.0, 92000.0), 2)
    mule_device = f"IMEI_RELAY_{uuid.uuid4().hex[:6].upper()}"
    mule_ip = fake.ipv4_public()

    print(f"[ALERT-SIM] 1. LINEAR_RELAY ({ring_id}) | ₹{base_amt} across 4 rapid hops")

    for hop in range(len(chain) - 1):
        hop_amt = base_amt * (0.985 ** hop)  # 1.5% commission shaved at each hop
        dev = victim["device_id"] if hop == 0 else f"{mule_device}_{hop}"
        ip = victim["ip_address"] if hop == 0 else mule_ip
        txn_type = "P2M_QR" if hop == len(chain) - 2 else "P2P"

        ev = build_event(
            sender=chain[hop],
            receiver=chain[hop + 1],
            amount=hop_amt,
            txn_type=txn_type,
            device_id=dev,
            ip_addr=ip,
            city="Pune",
            is_new_payee=True,
            fraud_meta={"is_fraud": 1, "attack_pattern": "LINEAR_RELAY", "ring_id": ring_id},
        )
        emit(ev)
        time.sleep(0.25)


def inject_smurfing_diamond():
    """Pattern 2: Fan-Out -> Fan-In Diamond (Splits ₹60k into 4 sub-₹15k chunks -> Re-merges)."""
    ring_id = f"RING_DIA_{uuid.uuid4().hex[:5].upper()}"
    compromised_source = create_mule_account("collector", fresh_drop=False)
    smurf_mules = [create_mule_account("smurf", fresh_drop=True) for _ in range(4)]
    kingpin = create_kingpin_exit()

    total_stolen = round(random.uniform(52000.0, 76000.0), 2)
    split_amt = total_stolen / len(smurf_mules)
    operator_ip = fake.ipv4_public()

    print(f"[ALERT-SIM] 2. SMURFING_DIAMOND ({ring_id}) | Splitting ₹{total_stolen} via 4 smurfs")

    # Phase A: Fan-Out (1 -> 4)
    for idx, mule in enumerate(smurf_mules):
        ev_out = build_event(
            sender=compromised_source,
            receiver=mule,
            amount=split_amt,
            txn_type="P2P",
            device_id=f"IMEI_SRC_{ring_id}",
            ip_addr=operator_ip,
            city="Mumbai",
            is_new_payee=True,
            fraud_meta={"is_fraud": 1, "attack_pattern": "SMURFING_DIAMOND", "ring_id": ring_id},
        )
        emit(ev_out)
        time.sleep(0.15)

    # Phase B: Fan-In (4 -> 1 Kingpin QR Exit)
    for idx, mule in enumerate(smurf_mules):
        ev_in = build_event(
            sender=mule,
            receiver=kingpin,
            amount=split_amt * 0.98,
            txn_type="P2M_QR",
            device_id=f"IMEI_SMURF_{idx}_{ring_id}",
            ip_addr=operator_ip,
            city="Mumbai",
            is_new_payee=True,
            fraud_meta={"is_fraud": 1, "attack_pattern": "SMURFING_DIAMOND", "ring_id": ring_id},
        )
        emit(ev_in)
        time.sleep(0.15)


def inject_shared_device_farm():
    """Pattern 3: Mule Farm Star Hub (5 Rented Accounts all controlled by 1 Smartphone IMEI)."""
    ring_id = f"RING_FARM_{uuid.uuid4().hex[:5].upper()}"
    shared_imei = f"IMEI_FARM_HUB_{random.randint(100, 999)}"
    shared_ip = fake.ipv4_public()

    rented_mules = [create_mule_account("rented", fresh_drop=False) for _ in range(5)]
    kingpin = create_kingpin_exit()

    print(f"[ALERT-SIM] 3. SHARED_DEVICE_FARM ({ring_id}) | 5 accounts on 1 device ({shared_imei})")

    for mule in rented_mules:
        ev = build_event(
            sender=mule,
            receiver=kingpin,
            amount=random.uniform(14000.0, 28000.0),
            txn_type="P2P",
            device_id=shared_imei,  # Exact same physical phone IMEI across all 5 accounts!
            ip_addr=shared_ip,
            city="Delhi",
            is_new_payee=True,
            fraud_meta={"is_fraud": 1, "attack_pattern": "SHARED_DEVICE_FARM", "ring_id": ring_id},
        )
        emit(ev)
        time.sleep(0.2)


def inject_circular_cycle():
    """Pattern 4: Circular Wash Loop (M1 -> M2 -> M3 -> M4 -> M1) to obfuscate trails."""
    ring_id = f"RING_CYC_{uuid.uuid4().hex[:5].upper()}"
    cycle_mules = [create_mule_account("wash", fresh_drop=True) for _ in range(4)]
    amt = round(random.uniform(30000.0, 65000.0), 2)
    shared_ip = fake.ipv4_public()

    print(f"[ALERT-SIM] 4. CIRCULAR_CYCLE ({ring_id}) | 4-node closed loop wash of ₹{amt}")

    # Close the loop by appending the first node (cycle_mules[0]) at the end
    loop_chain = cycle_mules + [cycle_mules[0]]

    for i in range(len(loop_chain) - 1):
        ev = build_event(
            sender=loop_chain[i],
            receiver=loop_chain[i + 1],
            amount=amt * (0.99 ** i),
            txn_type="P2P",
            device_id=f"IMEI_CYC_{i}_{ring_id}",
            ip_addr=shared_ip,
            city="Bengaluru",
            is_new_payee=True,
            fraud_meta={"is_fraud": 1, "attack_pattern": "CIRCULAR_CYCLE", "ring_id": ring_id},
        )
        emit(ev)
        time.sleep(0.2)


ATTACK_FUNCTIONS = [
    inject_linear_relay,
    inject_smurfing_diamond,
    inject_shared_device_farm,
    inject_circular_cycle,
]


# -------------------------------------------------------------------------
# 5. MAIN STREAMING LOOP
# -------------------------------------------------------------------------
if __name__ == "__main__":
    print(f"🚀 UPI-Shield Multi-Pattern Generator streaming to '{TOPIC}'...")
    print("Traffic Mix: ~93% Normal P2P/QR | ~7% Rotating 4-Topology Mule Rings")
    print("Press Ctrl+C to stop.\n")

    normal_count = 0
    attack_idx = 0

    try:
        while True:
            generate_normal_transaction()
            normal_count += 1

            # Trigger 1 rotating fraud ring every 65 normal transactions (~every 3.5 seconds)
            if normal_count % 65 == 0:
                attack_fn = ATTACK_FUNCTIONS[attack_idx % len(ATTACK_FUNCTIONS)]
                attack_fn()
                producer.flush()
                attack_idx += 1

            time.sleep(0.05)  # ~20 txns/sec baseline (change to 0.002 for 500+ txns/sec)
    except KeyboardInterrupt:
        print("\nStopping UPI-Shield Producer cleanly...")
        producer.flush()
        producer.close()