import json
import os
import sys
import time
import pandas as pd
from kafka import KafkaProducer

# تحديد مسارات الملفات وإعدادات كافكا
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CSV_FILE = os.path.join(BASE_DIR, '../data/movie_ratings_raw.csv')
CHECKPOINT_FILE = os.path.join(BASE_DIR, 'checkpoint.txt')

KAFKA_TOPIC = 'raw_ratings'
BOOTSTRAP_SERVERS = ['localhost:9092']

# التحقق من وجود ملف البيانات
if not os.path.exists(CSV_FILE):
    print(f"[Error] Dataset file not found at: {CSV_FILE}")
    sys.exit(1)

# تهيئة الـ Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# قراءة نقطة البداية (Checkpoint)
start_index = 0
if os.path.exists(CHECKPOINT_FILE):
    try:
        with open(CHECKPOINT_FILE, 'r', encoding='utf-8') as f:
            start_index = int(f.read().strip())
    except (ValueError, IOError):
        start_index = 0

print(f"Reading dataset: {CSV_FILE}")
df = pd.read_csv(CSV_FILE)
total_records = len(df)

if start_index >= total_records:
    print(f"[!] All {total_records} records have already been sent.")
    print("[!] To start over from the beginning, delete 'producer/checkpoint.txt'.")
    sys.exit(0)

print(f"Resuming from record {start_index + 1} of {total_records}...")
print("Press Ctrl + C at any time to pause cleanly.\n")

try:
    for index in range(start_index, total_records):
        row = df.iloc[index]
        record = row.to_dict()
        
        # إرسال الرسالة إلى توبيك raw_ratings
        producer.send(KAFKA_TOPIC, value=record)
        
        # حفظ مكان التوقف الحالي فوراً
        with open(CHECKPOINT_FILE, 'w', encoding='utf-8') as f:
            f.write(str(index + 1))
            
        print(f"Sent [{index + 1}/{total_records}] - '{record.get('title')}' | Rating: {record.get('rating')}")
        time.sleep(1)

except KeyboardInterrupt:
    print("\n[!] Stream paused by user.")

finally:
    producer.flush()
    producer.close()
    print("Producer connection closed.")
