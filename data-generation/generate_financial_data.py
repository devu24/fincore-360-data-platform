
"""
FINCORE 360
Synthetic Financial Data Generator

Generates:
1. Core banking customers
2. Bank accounts
3. Bank transactions
4. CRM customer profiles in MongoDB
5. Credit cards
6. Card transactions
7. Loans
8. Loan repayments
9. Payment gateway JSON records
10. Investment CSV records
11. Fraud JSONL events

All data is synthetic.
"""

import os
import csv
import json
import random
import uuid

from datetime import datetime, timedelta, date
from decimal import Decimal

import psycopg2
from psycopg2.extras import execute_values
from pymongo import MongoClient
from faker import Faker
from dotenv import load_dotenv

# -----------------------------------------------------
# 1. CONFIGURATION
# -----------------------------------------------------

load_dotenv()

fake = Faker("en_IN")
random.seed(42)
Faker.seed(42)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_DIR = os.path.join(BASE_DIR, "output")

os.makedirs(OUTPUT_DIR, exist_ok=True)

COUNTRY = "India"
CURRENCY = "INR"

CUSTOMER_COUNT = 10000
ACCOUNT_COUNT = 20000
TRANSACTION_COUNT = 100000
CARD_COUNT = 5000
CARD_TRANSACTION_COUNT = 30000
LOAN_COUNT = 2000
PAYMENT_COUNT = 30000
INVESTMENT_COUNT = 20000
FRAUD_COUNT = 2000

# -----------------------------------------------------
# 2. DATABASE CONNECTIONS
# -----------------------------------------------------

def get_postgres_connection():

    return psycopg2.connect(
        host="localhost",
        port=5432,
        database=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD")
    )


def get_mongo_database():

    uri = (
        "mongodb://"
        + os.getenv("MONGO_INITDB_ROOT_USERNAME")
        + ":"
        + os.getenv("MONGO_INITDB_ROOT_PASSWORD")
        + "@localhost:27017/?authSource=admin"
    )

    client = MongoClient(uri)

    return client, client["fincore_crm"]


# -----------------------------------------------------
# 3. HELPER FUNCTIONS
# -----------------------------------------------------

def new_id(prefix):

    return f"{prefix}-{uuid.uuid4().hex[:16].upper()}"


def random_datetime():

    return fake.date_time_between(
        start_date="-2y",
        end_date="now"
    )


def random_amount(minimum=100, maximum=100000):

    return round(
        random.uniform(minimum, maximum),
        2
    )


def insert_data(cursor, query, records):

    if records:

        execute_values(
            cursor,
            query,
            records,
            page_size=2000
        )


# -----------------------------------------------------
# 4. GENERATE CUSTOMERS
# -----------------------------------------------------

def generate_customers():

    customers = []

    for _ in range(CUSTOMER_COUNT):

        customer_id = new_id("CUST")

        customers.append({

            "customer_id": customer_id,

            "first_name": fake.first_name(),

            "last_name": fake.last_name(),

            "email": fake.unique.email(),

            "phone": fake.numerify("9#########"),

            "date_of_birth": fake.date_of_birth(
                minimum_age=21,
                maximum_age=75
            ),

            "gender": random.choice(
                ["Male", "Female", "Other"]
            ),

            "city": fake.city(),

            "state": fake.state(),

            "country": COUNTRY,

            "customer_segment": random.choice(
                ["Retail", "Premium", "HNI", "Business"]
            ),

            "customer_status": random.choice(
                ["ACTIVE", "ACTIVE", "ACTIVE", "INACTIVE"]
            ),

            "created_at": random_datetime()

        })

    return customers


# -----------------------------------------------------
# 5. GENERATE ACCOUNTS
# -----------------------------------------------------

def generate_accounts(customers):

    accounts = []

    for _ in range(ACCOUNT_COUNT):

        customer = random.choice(customers)

        accounts.append({

            "account_id": new_id("ACC"),

            "customer_id": customer["customer_id"],

            "account_type": random.choice(
                ["SAVINGS", "CURRENT", "SALARY", "FIXED_DEPOSIT"]
            ),

            "account_number": str(
                random.randint(100000000000, 999999999999)
            ),

            "currency": CURRENCY,

            "balance": random_amount(500, 2000000),

            "account_status": random.choice(
                ["ACTIVE", "ACTIVE", "ACTIVE", "BLOCKED"]
            ),

            "opened_at": random_datetime()

        })

    return accounts


# -----------------------------------------------------
# 6. GENERATE BANK TRANSACTIONS
# -----------------------------------------------------

def generate_transactions(accounts):

    records = []

    for _ in range(TRANSACTION_COUNT):

        account = random.choice(accounts)

        records.append((

            new_id("TXN"),

            account["account_id"],

            random.choice(["DEBIT", "CREDIT"]),

            random_amount(10, 150000),

            CURRENCY,

            random.choice(["SUCCESS", "SUCCESS", "SUCCESS", "FAILED"]),

            fake.company(),

            random.choice(
                ["UPI", "NEFT", "IMPS", "ATM", "BRANCH", "NETBANKING"]
            ),

            random_datetime()

        ))

    return records


# -----------------------------------------------------
# 7. GENERATE CRM DOCUMENTS
# -----------------------------------------------------

def generate_crm_profiles(customers):

    profiles = []

    for customer in customers:

        profiles.append({

            "crm_customer_id": new_id("CRM"),

            "source_customer_id": customer["customer_id"],

            "first_name": customer["first_name"],

            "last_name": customer["last_name"],

            "email": customer["email"],

            "phone": customer["phone"],

            "kyc_status": random.choice(
                ["VERIFIED", "VERIFIED", "PENDING", "REJECTED"]
            ),

            "risk_category": random.choice(
                ["LOW", "MEDIUM", "HIGH"]
            ),

            "preferred_channel": random.choice(
                ["MOBILE", "EMAIL", "BRANCH"]
            ),

            "address": {

                "city": customer["city"],

                "state": customer["state"],

                "country": COUNTRY

            },

            "created_at": datetime.utcnow(),

            "updated_at": datetime.utcnow()

        })

    # Intentionally add 1% duplicate CRM profiles.
    # These will be used later for MDM matching.

    duplicate_count = max(1, int(len(customers) * 0.01))

    for customer in random.sample(customers, duplicate_count):

        profiles.append({

            "crm_customer_id": new_id("CRM"),

            "source_customer_id": new_id("LEGACY"),

            "first_name": customer["first_name"],

            "last_name": customer["last_name"],

            "email": customer["email"],

            "phone": customer["phone"],

            "kyc_status": "PENDING",

            "risk_category": "MEDIUM",

            "preferred_channel": "EMAIL",

            "address": {

                "city": customer["city"],

                "state": customer["state"],

                "country": COUNTRY

            },

            "created_at": datetime.utcnow(),

            "updated_at": datetime.utcnow()

        })

    return profiles


# -----------------------------------------------------
# 8. GENERATE CREDIT CARDS
# -----------------------------------------------------

def generate_cards(customers):

    records = []

    for _ in range(CARD_COUNT):

        customer = random.choice(customers)

        credit_limit = random_amount(25000, 500000)

        records.append((

            new_id("CARD"),

            customer["customer_id"],

            new_id("TOKEN"),

            random.choice(["VISA", "MASTERCARD", "RUPAY"]),

            credit_limit,

            round(credit_limit * random.uniform(0.1, 1), 2),

            random.choice(["ACTIVE", "ACTIVE", "BLOCKED"]),

            random_datetime()

        ))

    return records


# -----------------------------------------------------
# 9. GENERATE CARD TRANSACTIONS
# -----------------------------------------------------

def generate_card_transactions(cards):

    records = []

    for _ in range(CARD_TRANSACTION_COUNT):

        card = random.choice(cards)

        records.append((

            new_id("CTXN"),

            card[0],

            fake.company(),

            random_amount(100, 50000),

            CURRENCY,

            random.choice(["APPROVED", "APPROVED", "DECLINED"]),

            random_datetime()

        ))

    return records


# -----------------------------------------------------
# 10. GENERATE LOANS
# -----------------------------------------------------

def generate_loans(customers):

    records = []

    for _ in range(LOAN_COUNT):

        customer = random.choice(customers)

        principal = random_amount(100000, 2500000)

        tenure = random.choice([12, 24, 36, 48, 60, 84, 120])

        start = fake.date_between(
            start_date="-5y",
            end_date="-30d"
        )

        records.append({

            "loan_id": new_id("LOAN"),

            "customer_id": customer["customer_id"],

            "loan_type": random.choice(
                ["HOME", "PERSONAL", "VEHICLE", "EDUCATION"]
            ),

            "principal_amount": round(principal, 2),

            "outstanding_amount": round(
                principal * random.uniform(0.2, 1),
                2
            ),

            "interest_rate": round(
                random.uniform(7, 16),
                3
            ),

            "tenure_months": tenure,

            "loan_status": random.choice(
                ["ACTIVE", "ACTIVE", "CLOSED", "OVERDUE"]
            ),

            "start_date": start,

            "maturity_date": start + timedelta(days=tenure * 30)

        })

    return records


# -----------------------------------------------------
# 11. GENERATE LOAN REPAYMENTS
# -----------------------------------------------------

def generate_repayments(loans):

    records = []

    for loan in loans:

        repayment_count = random.randint(3, 8)

        monthly_amount = (
            loan["principal_amount"] / loan["tenure_months"]
        )

        for month in range(repayment_count):

            repayment_date = (
                loan["start_date"] + timedelta(days=30 * (month + 1))
            )

            if repayment_date > date.today():
                continue

            amount = round(monthly_amount * 1.15, 2)

            interest = round(amount * 0.25, 2)

            principal = round(amount - interest, 2)

            records.append((

                new_id("REP"),

                loan["loan_id"],

                amount,

                principal,

                interest,

                repayment_date,

                random.choice(
                    ["PAID", "PAID", "PAID", "FAILED"]
                )

            ))

    return records


# -----------------------------------------------------
# 12. GENERATE PAYMENT GATEWAY DATA
# -----------------------------------------------------

def generate_payments():

    records = []

    for _ in range(PAYMENT_COUNT):

        records.append({

            "payment_id": new_id("PAY"),

            "customer_id": new_id("CUSTREF"),

            "payment_method": random.choice(
                ["UPI", "NEFT", "IMPS", "CARD"]
            ),

            "amount": random_amount(10, 100000),

            "currency": CURRENCY,

            "status": random.choice(
                ["SUCCESS", "SUCCESS", "FAILED", "PENDING"]
            ),

            "payment_time": random_datetime().isoformat(),

            "merchant": fake.company()

        })

    return records


# -----------------------------------------------------
# 13. GENERATE INVESTMENT CSV DATA
# -----------------------------------------------------

def generate_investments():

    rows = []

    for _ in range(INVESTMENT_COUNT):

        rows.append({

            "trade_id": new_id("TRADE"),

            "customer_id": new_id("CUSTREF"),

            "instrument": random.choice(
                ["EQUITY", "MUTUAL_FUND", "BOND", "ETF"]
            ),

            "symbol": random.choice(
                ["RELIANCE", "TCS", "INFY", "HDFCBANK", "ICICIBANK"]
            ),

            "quantity": random.randint(1, 500),

            "price": random_amount(100, 5000),

            "trade_type": random.choice(["BUY", "SELL"]),

            "trade_time": random_datetime().isoformat()

        })

    return rows


# -----------------------------------------------------
# 14. GENERATE FRAUD EVENTS
# -----------------------------------------------------

def generate_fraud_events():

    events = []

    for _ in range(FRAUD_COUNT):

        events.append({

            "event_id": new_id("FRAUD"),

            "transaction_reference": new_id("TXNREF"),

            "customer_reference": new_id("CUSTREF"),

            "event_type": random.choice(
                [
                    "UNUSUAL_LOCATION",
                    "HIGH_VALUE",
                    "MULTIPLE_FAILED_ATTEMPTS",
                    "VELOCITY_CHECK"
                ]
            ),

            "risk_score": random.randint(1, 100),

            "severity": random.choice(
                ["LOW", "MEDIUM", "HIGH", "CRITICAL"]
            ),

            "event_time": random_datetime().isoformat()

        })

    return events


# -----------------------------------------------------
# 15. WRITE FILES
# -----------------------------------------------------

def write_jsonl(path, records):

    with open(path, "w", encoding="utf-8") as file:

        for record in records:

            file.write(json.dumps(record, default=str) + "\n")


def write_csv(path, records):

    with open(path, "w", newline="", encoding="utf-8") as file:

        writer = csv.DictWriter(
            file,
            fieldnames=records[0].keys()
        )

        writer.writeheader()

        writer.writerows(records)


# -----------------------------------------------------
# 16. LOAD POSTGRESQL DATA
# -----------------------------------------------------

def load_postgres(
    customers,
    accounts,
    transactions,
    cards,
    card_transactions,
    loans,
    repayments
):

    conn = get_postgres_connection()

    try:

        with conn.cursor() as cursor:

            insert_data(
                cursor,
                """
                INSERT INTO banking.customers (
                    customer_id, first_name, last_name,
                    email, phone, date_of_birth, gender,
                    city, state, country, customer_segment,
                    customer_status, created_at
                ) VALUES %s
                """,
                [
                    (
                        c["customer_id"],
                        c["first_name"],
                        c["last_name"],
                        c["email"],
                        c["phone"],
                        c["date_of_birth"],
                        c["gender"],
                        c["city"],
                        c["state"],
                        c["country"],
                        c["customer_segment"],
                        c["customer_status"],
                        c["created_at"]
                    )
                    for c in customers
                ]
            )

            insert_data(
                cursor,
                """
                INSERT INTO banking.accounts (
                    account_id, customer_id, account_type,
                    account_number, currency, balance,
                    account_status, opened_at
                ) VALUES %s
                """,
                [
                    (
                        a["account_id"],
                        a["customer_id"],
                        a["account_type"],
                        a["account_number"],
                        a["currency"],
                        a["balance"],
                        a["account_status"],
                        a["opened_at"]
                    )
                    for a in accounts
                ]
            )

            insert_data(
                cursor,
                """
                INSERT INTO banking.transactions (
                    transaction_id, account_id,
                    transaction_type, amount, currency,
                    transaction_status, merchant,
                    channel, transaction_time
                ) VALUES %s
                """,
                transactions
            )

            insert_data(
                cursor,
                """
                INSERT INTO cards.credit_cards (
                    card_id, customer_id, card_number_token,
                    card_type, credit_limit, available_limit,
                    card_status, issued_at
                ) VALUES %s
                """,
                cards
            )

            insert_data(
                cursor,
                """
                INSERT INTO cards.card_transactions (
                    card_transaction_id, card_id, merchant,
                    amount, currency, transaction_status,
                    transaction_time
                ) VALUES %s
                """,
                card_transactions
            )

            insert_data(
                cursor,
                """
                INSERT INTO lending.loans (
                    loan_id, customer_id, loan_type,
                    principal_amount, outstanding_amount,
                    interest_rate, tenure_months,
                    loan_status, start_date, maturity_date
                ) VALUES %s
                """,
                [
                    tuple(loan.values())
                    for loan in loans
                ]
            )

            insert_data(
                cursor,
                """
                INSERT INTO lending.loan_repayments (
                    repayment_id, loan_id, repayment_amount,
                    principal_component, interest_component,
                    repayment_date, repayment_status
                ) VALUES %s
                """,
                repayments
            )

        conn.commit()

        print("POSTGRESQL LOAD: SUCCESS")

    except Exception:

        conn.rollback()

        raise

    finally:

        conn.close()


# -----------------------------------------------------
# 17. LOAD MONGODB DATA
# -----------------------------------------------------

def load_mongodb(profiles):

    client, database = get_mongo_database()

    try:

        collection = database["customer_profiles"]

        collection.create_index(
            "crm_customer_id",
            unique=True
        )

        collection.create_index("email")

        collection.create_index("source_customer_id")

        # Idempotent reset for this initial synthetic-data run.
        collection.delete_many({})

        collection.insert_many(
            profiles,
            ordered=False
        )

        print("MONGODB LOAD: SUCCESS")

        print(
            "CRM profiles:",
            collection.count_documents({})
        )

    finally:

        client.close()


# -----------------------------------------------------
# 18. MAIN EXECUTION
# -----------------------------------------------------

def main():

    print("\nFINCORE 360 DATA GENERATION STARTED\n")

    customers = generate_customers()

    print("Customers generated:", len(customers))

    accounts = generate_accounts(customers)

    print("Accounts generated:", len(accounts))

    transactions = generate_transactions(accounts)

    print("Bank transactions generated:", len(transactions))

    profiles = generate_crm_profiles(customers)

    print("CRM profiles generated:", len(profiles))

    cards = generate_cards(customers)

    print("Cards generated:", len(cards))

    card_transactions = generate_card_transactions(cards)

    print("Card transactions generated:", len(card_transactions))

    loans = generate_loans(customers)

    print("Loans generated:", len(loans))

    repayments = generate_repayments(loans)

    print("Loan repayments generated:", len(repayments))

    payments = generate_payments()

    investments = generate_investments()

    fraud_events = generate_fraud_events()

    print("Payments generated:", len(payments))

    print("Investment trades generated:", len(investments))

    print("Fraud events generated:", len(fraud_events))

    # Load relational source systems.

    load_postgres(
        customers,
        accounts,
        transactions,
        cards,
        card_transactions,
        loans,
        repayments
    )

    # Load CRM source system.

    load_mongodb(profiles)

    # Generate independent source files.

    write_jsonl(
        os.path.join(OUTPUT_DIR, "payments.jsonl"),
        payments
    )

    write_csv(
        os.path.join(
            OUTPUT_DIR,
            "investments",
            "investment_trades.csv"
        ),
        investments
    )

    write_jsonl(
        os.path.join(OUTPUT_DIR, "fraud_events.jsonl"),
        fraud_events
    )

    print("\nALL DATA GENERATION COMPLETED")

    print("Output directory:", OUTPUT_DIR)


if __name__ == "__main__":

    main()
