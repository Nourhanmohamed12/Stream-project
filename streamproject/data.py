from faker import Faker
fake= Faker()
def generate_fake_transaction():
    return {
        "user_id": fake.random_int(min=1000, max=9999),  # توليد ID عشوائي
        "transaction_amount": fake.random_int(min=100, max=100000),  # مبلغ عشوائي
        "transaction_time": fake.iso8601(),  # وقت بالصيغة ISO 8601
        "transaction_type": fake.random_element(elements=["Wire Transfer", "Deposit", "Withdrawal", "Online Payment"]),
        "location": f"{fake.city()}, {fake.country()}"  # موقع عشوائي
    }
if __name__ == "__main__":
    print(generate_fake_transaction())