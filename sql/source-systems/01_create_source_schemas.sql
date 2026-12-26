
-- =====================================================
-- FINCORE 360
-- SOURCE SYSTEM DATABASE DESIGN
-- PostgreSQL 16
-- =====================================================

-- 1. Create schemas
CREATE SCHEMA IF NOT EXISTS banking;
CREATE SCHEMA IF NOT EXISTS cards;
CREATE SCHEMA IF NOT EXISTS lending;
CREATE SCHEMA IF NOT EXISTS audit;

-- =====================================================
-- 2. CORE BANKING: CUSTOMERS
-- =====================================================

CREATE TABLE IF NOT EXISTS banking.customers (

    customer_id VARCHAR(50) PRIMARY KEY,

    first_name VARCHAR(100) NOT NULL,

    last_name VARCHAR(100) NOT NULL,

    email VARCHAR(255),

    phone VARCHAR(30),

    date_of_birth DATE,

    gender VARCHAR(20),

    city VARCHAR(100),

    state VARCHAR(100),

    country VARCHAR(100),

    customer_segment VARCHAR(50),

    customer_status VARCHAR(30),

    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP

);

-- =====================================================
-- 3. ACCOUNTS
-- =====================================================

CREATE TABLE IF NOT EXISTS banking.accounts (

    account_id VARCHAR(50) PRIMARY KEY,

    customer_id VARCHAR(50) NOT NULL,

    account_type VARCHAR(50),

    account_number VARCHAR(30) UNIQUE,

    currency VARCHAR(10) DEFAULT 'INR',

    balance NUMERIC(18,2),

    account_status VARCHAR(30),

    opened_at TIMESTAMP,

    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_account_customer
        FOREIGN KEY(customer_id)
        REFERENCES banking.customers(customer_id)

);

-- =====================================================
-- 4. BANK TRANSACTIONS
-- =====================================================

CREATE TABLE IF NOT EXISTS banking.transactions (

    transaction_id VARCHAR(50) PRIMARY KEY,

    account_id VARCHAR(50) NOT NULL,

    transaction_type VARCHAR(30),

    amount NUMERIC(18,2),

    currency VARCHAR(10),

    transaction_status VARCHAR(30),

    merchant VARCHAR(150),

    channel VARCHAR(30),

    transaction_time TIMESTAMP,

    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_transaction_account
        FOREIGN KEY(account_id)
        REFERENCES banking.accounts(account_id)

);

CREATE INDEX IF NOT EXISTS idx_transactions_account
ON banking.transactions(account_id);

CREATE INDEX IF NOT EXISTS idx_transactions_time
ON banking.transactions(transaction_time);

-- =====================================================
-- 5. CARD PROCESSING
-- =====================================================

CREATE TABLE IF NOT EXISTS cards.credit_cards (

    card_id VARCHAR(50) PRIMARY KEY,

    customer_id VARCHAR(50) NOT NULL,

    card_number_token VARCHAR(50) UNIQUE,

    card_type VARCHAR(30),

    credit_limit NUMERIC(18,2),

    available_limit NUMERIC(18,2),

    card_status VARCHAR(30),

    issued_at TIMESTAMP,

    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_card_customer
        FOREIGN KEY(customer_id)
        REFERENCES banking.customers(customer_id)

);

CREATE TABLE IF NOT EXISTS cards.card_transactions (

    card_transaction_id VARCHAR(50) PRIMARY KEY,

    card_id VARCHAR(50) NOT NULL,

    merchant VARCHAR(150),

    amount NUMERIC(18,2),

    currency VARCHAR(10),

    transaction_status VARCHAR(30),

    transaction_time TIMESTAMP,

    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_card_transaction
        FOREIGN KEY(card_id)
        REFERENCES cards.credit_cards(card_id)

);

-- =====================================================
-- 6. LOAN MANAGEMENT
-- =====================================================

CREATE TABLE IF NOT EXISTS lending.loans (

    loan_id VARCHAR(50) PRIMARY KEY,

    customer_id VARCHAR(50) NOT NULL,

    loan_type VARCHAR(50),

    principal_amount NUMERIC(18,2),

    outstanding_amount NUMERIC(18,2),

    interest_rate NUMERIC(6,3),

    tenure_months INTEGER,

    loan_status VARCHAR(30),

    start_date DATE,

    maturity_date DATE,

    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_loan_customer
        FOREIGN KEY(customer_id)
        REFERENCES banking.customers(customer_id)

);

CREATE TABLE IF NOT EXISTS lending.loan_repayments (

    repayment_id VARCHAR(50) PRIMARY KEY,

    loan_id VARCHAR(50) NOT NULL,

    repayment_amount NUMERIC(18,2),

    principal_component NUMERIC(18,2),

    interest_component NUMERIC(18,2),

    repayment_date DATE,

    repayment_status VARCHAR(30),

    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_repayment_loan
        FOREIGN KEY(loan_id)
        REFERENCES lending.loans(loan_id)

);

-- =====================================================
-- 7. AUDIT
-- =====================================================

CREATE TABLE IF NOT EXISTS audit.source_audit (

    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    source_system VARCHAR(100),

    operation VARCHAR(30),

    records_processed BIGINT,

    execution_status VARCHAR(30),

    execution_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP

);

-- =====================================================
-- 8. VALIDATION
-- =====================================================

SELECT schema_name
FROM information_schema.schemata
WHERE schema_name IN (
    'banking',
    'cards',
    'lending',
    'audit'
)
ORDER BY schema_name;

SELECT table_schema, table_name
FROM information_schema.tables
WHERE table_schema IN (
    'banking',
    'cards',
    'lending',
    'audit'
)
ORDER BY table_schema, table_name;
