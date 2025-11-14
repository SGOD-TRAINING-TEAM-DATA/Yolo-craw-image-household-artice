# kafka_fix.py
import sys
import warnings

# Fix cho Python 3.13 với kafka-python
warnings.filterwarnings("ignore")

try:
    from kafka import KafkaProducer, KafkaConsumer
    from kafka.errors import KafkaError, NoBrokersAvailable
    KAFKA_WORKING = True
    print("✅ Kafka-python loaded successfully")
except Exception as e:
    print(f"⚠️ Kafka-python import issue: {e}")
    KAFKA_WORKING = False
    
    # Fallback classes
    class KafkaProducer:
        def __init__(self, bootstrap_servers, value_serializer=None, **kwargs):
            self.bootstrap_servers = bootstrap_servers
            self.value_serializer = value_serializer
            print(f"🔄 Using Fallback Producer for: {bootstrap_servers}")
        
        def send(self, topic, value=None, key=None):
            if self.value_serializer and value:
                value = self.value_serializer(value)
            print(f"📤 [SIMULATED] Sent to topic '{topic}': {value}")
            return True
            
        def flush(self):
            print("✅ Messages flushed")
            
        def close(self):
            print("🔚 Producer closed")
    
    class KafkaConsumer:
        def __init__(self, *topics, **kwargs):
            self.topics = topics
            self.bootstrap_servers = kwargs.get('bootstrap_servers', [])
            self.group_id = kwargs.get('group_id', 'default-group')
            print(f"🔄 Using Fallback Consumer for topics: {topics}")
            
        def __iter__(self):
            return self
            
        def __next__(self):
            # Simulate no messages in fallback mode
            import time
            time.sleep(2)
            raise StopIteration
            
        def poll(self, timeout_ms=1000):
            # Simulate receiving no messages
            import time
            time.sleep(timeout_ms / 1000)
            return None
            
        def close(self):
            print("🔚 Consumer closed")

    class KafkaError:
        _PARTITION_EOF = None

    class NoBrokersAvailable(Exception):
        pass