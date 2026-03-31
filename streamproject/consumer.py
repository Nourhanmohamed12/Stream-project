from confluent_kafka import Consumer
import json

if __name__ == "__main__":
    # Configure the Confluent Kafka consumer
    consumer_config = {
        'bootstrap.servers': 'localhost:9092',  # Kafka broker
        'group.id': 'consumer-group-A',         # Consumer group
        'auto.offset.reset': 'earliest'         # Start from the earliest message
    }
    
    # Create a Consumer instance
    consumer = Consumer(consumer_config)
    
    # Subscribe to the topic
    consumer.subscribe(['money_laundering_detection'])
    
    print("Starting the consumer...")


    try:
        while True:
            # Poll for a message
            msg = consumer.poll(1.0)  # Timeout after 1 second
            
            if msg is None:
                continue
            
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue
            
            # Process the message
            print(f"generate_fake_transaction = {json.loads(msg.value().decode('utf-8'))}")
    except KeyboardInterrupt:
        print("Consumer interrupted by user.")
    finally:
       # Close the consumer to release resources
        consumer.close()