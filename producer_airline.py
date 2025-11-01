# producer/producer_airline.py
from kafka import KafkaProducer
import json
import time
import pandas as pd

# =========================
# ✅ Load dataset
# =========================
data = pd.read_csv("Tweets.csv")[["text", "airline_sentiment"]]

# =========================
# ✅ Initialize Kafka Producer
# =========================
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic_name = 'airline_tweets'
print(f"\n🚀 Streaming {len(data)} tweets live to Kafka topic: {topic_name}\n")

# =========================
# ✅ Stream tweets with detailed logs
# =========================
for i, row in data.iterrows():
    tweet = {
        'id': int(i),
        'text': str(row['text']),
        'sentiment': str(row['airline_sentiment']),
        'timestamp': time.strftime('%Y-%m-%d %H:%M:%S')
    }

    producer.send(topic_name, value=tweet)
    producer.flush()  # send immediately

    # 🟢 Show the actual tweet and sentiment
    print(f"📤 Tweet {i} | Sentiment: {tweet['sentiment']}")
    print(f"   📝 {tweet['text']}")
    print("-" * 90)
    
    time.sleep(1)  # simulate real-time tweet stream

print("\n✅ Finished streaming all tweets.")
producer.close()
