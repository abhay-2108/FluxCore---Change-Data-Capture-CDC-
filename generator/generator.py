import json
import random
import time
import uuid
import psycopg2
from faker import Faker
from psycopg2.extras import execute_batch

# Configuration
DB_CONFIG = {
    "dbname": "fluxcore",
    "user": "cdc_user",
    "password": "cdc_pass",
    "host": "127.0.0.1",
    "port": "5433"
}

BATCH_SIZE = 500
TOTAL_USERS = 5000
TARGET_TX_COUNT = 5000000  # Will target ~2.5 - 3 GB

fake = Faker()

def get_connection():
    while True:
        try:
            return psycopg2.connect(**DB_CONFIG)
        except Exception as e:
            print(f"Postgres not ready ({e}), retrying in 2s...")
            time.sleep(2)

def seed_users(conn):
    print(f"Seeding {TOTAL_USERS} users...")
    cur = conn.cursor()
    users = []
    for _ in range(TOTAL_USERS):
        users.append((
            str(uuid.uuid4()),
            fake.name(),
            fake.email(),
            round(random.uniform(0, 100), 2)
        ))
    
    execute_batch(cur, "INSERT INTO users (user_id, name, email, risk_score) VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING", users)
    conn.commit()
    cur.close()
    
    # Get user list for transactions
    cur = conn.cursor()
    cur.execute("SELECT user_id FROM users")
    user_ids = [row[0] for row in cur.fetchall()]
    cur.close()
    return user_ids

def generate_tx_batch(user_ids):
    batch = []
    for _ in range(BATCH_SIZE):
        tx_id = str(uuid.uuid4())
        user_id = random.choice(user_ids)
        amount = round(random.uniform(1.0, 10000.0), 2)
        
        metadata = {
            "ip_address": fake.ipv4(),
            "device_id": fake.uuid4(),
            "merchant": fake.company(),
            "merchant_category": random.choice(["RETAIL", "FOOD", "ENTERTAINMENT", "FINANCE"]),
            "geo": {
                "lat": float(fake.latitude()),
                "lon": float(fake.longitude())
            },
            "user_agent": fake.user_agent()
        }
        
        batch.append((
            tx_id,
            user_id,
            amount,
            'PENDING',
            json.dumps(metadata)
        ))
    return batch

def run_simulation():
    conn = get_connection()
    user_ids = seed_users(conn)
    
    total_inserted = 0
    pending_ids = []
    start_time = time.time()
    
    print(f"Starting transaction simulation (Target: {TARGET_TX_COUNT} records)...")
    
    try:
        while total_inserted < TARGET_TX_COUNT:
            # 1. Insert Pending transactions
            batch = generate_tx_batch(user_ids)
            cur = conn.cursor()
            execute_batch(cur, """
                INSERT INTO ledger (transaction_id, user_id, amount, status, metadata)
                VALUES (%s, %s, %s, %s, %s)
            """, batch)
            
            # Sub-task: Store IDs to update later (The State Flip)
            current_ids = [b[0] for b in batch]
            pending_ids.extend(current_ids)
            
            # 2. Update older IDs to SUCCESS (to simulate processing)
            if len(pending_ids) > BATCH_SIZE * 5:
                to_update = pending_ids[:BATCH_SIZE]
                pending_ids = pending_ids[BATCH_SIZE:]
                
                # Update status and slightly modify metadata (e.g. add approval_id)
                update_params = [(str(uuid.uuid4()), tid) for tid in to_update]
                execute_batch(cur, """
                    UPDATE ledger 
                    SET status = 'SUCCESS', 
                        metadata = metadata || jsonb_build_object('approval_id', %s)
                    WHERE transaction_id = %s
                """, update_params)
            
            conn.commit()
            cur.close()
            
            total_inserted += BATCH_SIZE
            
            if total_inserted % 5000 == 0:
                elapsed = time.time() - start_time
                rate = total_inserted / elapsed
                print(f"Inserted: {total_inserted} | Rate: {rate:.2f} tx/s | Elapsed: {elapsed:.2f}s")
                
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        conn.close()

if __name__ == "__main__":
    run_simulation()
