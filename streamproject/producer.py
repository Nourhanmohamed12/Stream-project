from confluent_kafka import Producer 
from faker import Faker
import json
import time
import matplotlib.pyplot as plt
from collections import defaultdict

# Initialize Faker library to generate fake data
fake = Faker()

# Configure Kafka Producer
producer_config = {
    'bootstrap.servers': '192.168.209.105:9092'  # Address of the Kafka Broker
}
producer = Producer(producer_config)

# Topic name for sending data
TOPIC_NAME = 'money_laundering_detection'

# Lists to store generated data and analysis logs
transactions = []
fraud_log = []  # Log for suspicious transactions

# Set up analysis statistics
large_remittances = 0
layering_counts = defaultdict(int)
countries_count = defaultdict(int)

# Define thresholds
LARGE_AMOUNT_THRESHOLD = 50000  # Threshold for large remittances
SHORT_TIME_INTERVAL = 20  # Short time interval in seconds between remittances
last_transaction_time = time.time()

# Function to generate fake transactions
def generate_fake_transaction():
    return {
        "user_id": fake.random_int(min=1000, max=9999),  # Generate random user ID
        "transaction_amount": fake.random_int(min=100, max=100000),  # Generate random amount
        "transaction_time": fake.iso8601(),  # Time in ISO 8601 format
        "transaction_type": fake.random_element(elements=["Wire Transfer", "Deposit", "Withdrawal", "Online Payment"]),
        "location": f"{fake.city()}, {fake.country()}"  # Random location
    }

# Function to analyze transactions based on predefined conditions
def analyze_transaction(transaction):
    global large_remittances, last_transaction_time

    fraud_score = 0  # Risk assessment score

    # Check for large remittances
    if transaction["transaction_amount"] > LARGE_AMOUNT_THRESHOLD:
        large_remittances += 1
        fraud_score += 3  # Add high risk score
        print(f"⚠ Large Remittance Detected: User {transaction['user_id']} sent {transaction['transaction_amount']}")

    # Check for layering (multiple transactions by the same user)
    layering_counts[transaction["user_id"]] += 1
    if layering_counts[transaction["user_id"]] > 5:  # Threshold for repeated transactions
        fraud_score += 2
        print(f"⚠ Layering Alert: User {transaction['user_id']} has {layering_counts[transaction['user_id']]} transactions!")

    # Transactions to multiple countries
    country = transaction["location"].split(",")[-1].strip()
    countries_count[country] += 1
    if len(countries_count) > 5:  # Threshold for multiple countries
        fraud_score += 1
        print(f"⚠ Cross-Border Alert: Transactions detected in multiple countries: {list(countries_count.keys())}")

    # Check for large remittances in a short time
    current_time = time.time()
    if current_time - last_transaction_time <= SHORT_TIME_INTERVAL and transaction["transaction_amount"] > LARGE_AMOUNT_THRESHOLD:
        fraud_score += 3
        print(f"⚠ Urgent Alert: Large remittance of {transaction['transaction_amount']} detected in a short time!")
    last_transaction_time = current_time

    # Determine risk level
    fraud_level = "Low"
    if fraud_score >= 6:
        fraud_level = "High"
        fraud_log.append(transaction)  # Add to fraud log
        print(f"🚨 Fraud Alert: High Risk Transaction Detected! User {transaction['user_id']} | Amount: {transaction['transaction_amount']}")
    elif fraud_score >= 3:
        fraud_level = "Medium"

    print(f"Transaction Risk Level: {fraud_level}")

# Function to visualize transactions dynamically
def visualize_transactions_live(transactions):
    """Visualize transactions using scatter plots."""
    plt.clf()  # Clear the previous plot

    # Scatter Plot: Transaction Amounts by User ID
    amounts = [t["transaction_amount"] for t in transactions[-50:]]  # Last 50 transactions
    user_ids = [t["user_id"] for t in transactions[-50:]]  # Corresponding User IDs
    plt.scatter(user_ids, amounts, c=amounts, cmap='viridis', s=100, alpha=0.7, edgecolors='k')
    
    plt.xlabel('User ID')
    plt.ylabel('Transaction Amount')
    plt.title('Transaction Amounts by User ID (Last 50 Transactions)')
    plt.colorbar(label='Transaction Amount')  # Add colorbar for better visualization
    
    # Improve layout and refresh the plot
    plt.grid(True, linestyle='--', alpha=0.5)
    plt.tight_layout()
    plt.pause(0.1)  # Pause to allow for live updating

# Send data to Kafka repeatedly
try:
    print("Producing fake transactions to Kafka...")
    plt.ion()  # Enable interactive plotting mode in matplotlib
    last_plot_time = time.time()  # Last plot update time

    while True:
        # Generate data
        transaction = generate_fake_transaction()

        # Convert data to JSON
        transaction_json = json.dumps(transaction)

        # Send data to Kafka
        producer.produce("money_laundering_detection", key=str(transaction["user_id"]), value=transaction_json)
        print(f"Produced: {transaction_json}")

        # Add data to the list
        transactions.append(transaction)

        # Analyze data
        analyze_transaction(transaction)

        # Update visualization and analysis every 5 seconds
        if time.time() - last_plot_time >= 5:
            print(f"\n--- Statistics ---")
            print(f"Large remittances detected: {large_remittances}")
            print(f"Layering counts (multiple accounts): {dict(layering_counts)}")
            print(f"Countries involved: {dict(countries_count)}")
            print(f"Fraudulent transactions logged: {len(fraud_log)}\n")
            visualize_transactions_live(transactions)
            last_plot_time = time.time()

        # Delay to simulate real-time processing
        time.sleep(1)  # Send one message per second

except KeyboardInterrupt:
    print("Stopped producing transactions.")
finally:
    producer.flush()
    print("Kafka Producer closed.")
    plt.ioff()  # Disable interactive plotting mode
    plt.show()  # Display the final plot
