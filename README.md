# FraudLens-Streaming-Project

This project, **FraudLens**, is a complete end-to-end real-time fraud detection system built on **Databricks**. It ingests **live credit card transaction**s from
**Confluent Kafka**, continuously processes **fraud watchlist** updates arriving as **JSON files**, and enriches both with **customer master data** from a
**Neon PostgreSQL database**. The data flows through a standard **Bronze → Silver → Gold** medallion architecture built on Delta Lake and
governed by Unity Catalog. Along the way it demonstrates every important streaming concept — stateless vs. stateful processing, watermarking,
stream-static joins, stream-stream joins, and windowed aggregations (tumbling and sliding). Whenever a fraudulent or suspicious transaction is
detected, the system sends a real-time email alert to the customer, and a live dashboard refreshes every minute to give operations teams upto-the-minute visibility. The result is a production-style blueprint that detects fraud within seconds instead of hours.


## Business Use Case

FraudLens is a real-time credit card fraud detection platform built using Databricks. It helps identify suspicious transactions quickly by combining transaction data, customer details, and fraud watchlists.

### 🏦 Background

- FraudLens Bank handles millions of credit card transactions every day through ATMs, POS terminals, and online payments.
- The bank receives fraud-related information from its internal fraud teams and external security partners.
- The bank needs to combine all this information to identify suspicious transactions and protect customers from financial losses.
  
### ⚠ Problem

- **Delayed fraud detection**: Traditional batch processing can take hours to identify suspicious transactions.
- **Separate data sources**: Transaction data, customer details, and fraud watchlists are stored in different systems.
- **Frequent updates**: New fraud-related information keeps arriving, so the bank needs to process updates quickly.
- **Limited visibility**: The bank needs real-time alerts and dashboards to monitor suspicious transactions.
  
### ✅ Solution

- **Real-time transaction ingestion**: Use Confluent Kafka and Spark Structured Streaming to continuously bring credit card transactions into Databricks.
- **Fraud watchlist ingestion**: Use Auto Loader to load new JSON files containing details of cards reported for suspicious activities.
- **Customer data integration**: Use Lakeflow Connect to bring customer details and transaction limits from PostgreSQL into Databricks.
- **Data processing**: Use Lakeflow Declarative Pipelines and Delta Lake to clean, transform, and organize data into Bronze, Silver, and Gold layers.
- **Fraud detection**: Combine transaction, customer, and watchlist data using streaming joins to identify high-value transactions and transactions matching flagged cards.
- **Email alerts**: Send email notifications with transaction details whenever suspicious activity is detected.
- **Monitoring dashboards**: Build Databricks dashboards to monitor transactions, fraud alerts, high-risk customers, and transaction trends. The dashboard refreshes every minute.
  
### 🎯 Key Business Use Cases

- **High-value transaction detection**: Identify transactions that exceed a customer's configured transaction limit and generate an alert.
- **Fraud watchlist matching**: Check incoming transactions against the fraud watchlist and generate an alert when a card matches.
- **Customer email alerts**: Send email notifications with details of suspicious transactions so customers can take necessary action.
- **Fraud monitoring**: Help bank teams monitor fraud alerts, high-risk customers, and transaction activities through dashboards.
- **Transaction pattern analysis**: Analyze transaction amounts, merchant categories, payment channels, and countries to understand transaction trends and support fraud investigations.

## Architecture

<img width="1672" height="755" alt="image" src="https://github.com/user-attachments/assets/c0c7af04-73c7-4a5d-bad3-7ac326c6ed39" />

## Data Pipelines

All data processing follows the **Medallion Architecture** — Bronze (Raw), Silver (Cleaned and Standardized), and Gold (Business-Ready) — within the `FraudLens` Unity Catalog.

### i) Source → Bronze Ingestion

The Bronze layer stores raw data from each source with minimal transformation. Tracking columns, such as ingestion timestamps, are added to monitor when the data is received.

**Transactions (from Kafka):**
- Read using `spark.readStream.format("kafka")` with SASL_SSL/PLAIN authentication.
- Kafka credentials are securely retrieved from Databricks Secret Scope.
- Raw Kafka key and value are converted to strings and stored along with Kafka metadata and an ingestion timestamp.
- The `value` column contains the complete transaction JSON, which is not parsed at this stage.

**Fraud Watchlist (from JSON files):**
- Read using Auto Loader with `format("cloudFiles")` and JSON format.
- Automatic schema inference is enabled.
- The `_rescued_data` column captures data that does not match the expected schema.
- The source file path is tracked in the `source_file` column.

**Customers (from PostgreSQL):**
- Ingested using Lakeflow Connect through a managed ingestion pipeline.
- Supports historical and incremental data loads without requiring custom ingestion code.

#### Bronze Tables

| Bronze Table | Source | Ingestion Method |
|---|---|---|
| `FraudLens.bronze.transactions` | Confluent Kafka | Spark Structured Streaming |
| `FraudLens.bronze.fraud_watchlist` | JSON files (Volume) | Auto Loader |
| `FraudLens.bronze.customers` | Neon PostgreSQL | Lakeflow Connect (Batch/Incremental) |

### ii) Bronze → Silver Ingestion

The Silver layer parses, cleans, and standardizes the Bronze data. It also applies Data Quality (DQ) checks to ensure the data meets the required conditions.

In Lakeflow Spark Declarative Pipelines (SDP), data quality rules are defined using:

- `@expect_or_drop` – Drops records that fail the defined validation rule.
- `@expect` – Flags records that fail the rule but keeps them for further processing.

#### Bronze → Silver Mapping & Transformations

| Silver Table | Source (Bronze) | Key Transformations | Data Quality Checks |
|---|---|---|---|
| `FraudLens.silver.transactions` | `FraudLens.bronze.transactions` | Parse Kafka `value` JSON into individual typed columns using a predefined schema. Rename Kafka metadata columns to `kafka_topic`, `kafka_partition`, `kafka_offset`, and `kafka_timestamp`. Add `bronze_ingestion_timestamp` and `silver_ingestion_timestamp`. | `valid_transaction_id` → Not null (drop)<br/>`valid_customer_id` → Not null (drop)<br/>`valid_card_number` → Not null (drop)<br/>`valid_merchant_id` → Not null (drop)<br/>`valid_amount` → `amount > 0` (warn only) |
| `FraudLens.silver.fraud_watchlist` | `FraudLens.bronze.fraud_watchlist` | Convert key fields (`watchlist_id`, `entity_id`, `risk_level`, `action`) to uppercase. Convert `effective_from` from string to timestamp. Drop `_rescued_data`. Rename ingestion timestamps to Bronze and Silver ingestion timestamps. | Cleaning and standardization; no drop rules. |
| `FraudLens.silver.customers` | `FraudLens.bronze.customers` | Retain all customer attributes. Convert `account_open_date` from string to date. Add `silver_ingestion_timestamp`. | `valid_customer_id` → Not null (drop) |

**Important:** Although customer data is initially loaded in batch through Lakeflow Connect, the Silver customer table is read as a streaming table so Databricks can handle incremental processing automatically.

### iii) Silver → Gold Ingestion

The Gold layer contains business-ready tables used for fraud alerting and transaction analytics.

Four Gold tables are created:

#### 1. `FraudLens.gold.high_value_transactions_alert`

**Purpose:** Detects transactions that exceed a customer's configured transaction limit.

**How it works:**
- Performs a stream-static join between Silver transactions (streaming) and Silver customers (static).
- Filters transactions where `amount > transaction_limit`.
- Creates an alert record containing `alert_id`, `alert_type = HIGH_VALUE_TRANSACTION`, customer email, transaction amount, configured limit, merchant, location, and other relevant details.

#### 2. `FraudLens.gold.fraud_card_alert`

**Purpose:** Detects transactions made using cards present in the fraud watchlist.

**How it works:**
- Performs a stream-stream join between Silver transactions and Silver fraud watchlist using watermarks.
- Matches records using `card_number = entity_id` with an inner join.
- Performs a left join with customer data to retrieve the customer's email.
- Creates an alert containing `alert_type = FRAUD_WATCHLIST_MATCH`, risk level, reason, and relevant transaction and watchlist details.

#### 3. `FraudLens.gold.transaction_count_by_minute`

**Purpose:** Counts the number of transactions received in every one-minute window.

**How it works:**
- Groups Silver transactions using a one-minute tumbling window.
- Calculates the transaction count for each window.
- Outputs `window_start`, `window_end`, and `transaction_count`.

#### 4. `FraudLens.gold.transaction_count_by_minute_sliding_window`

**Purpose:** Tracks transaction counts over a rolling five-minute window, updated every minute.

**How it works:**
- Uses a sliding window with a window size of 5 minutes and a slide interval of 1 minute.
- Groups Silver transactions based on the sliding window.
- Outputs `window_start`, `window_end`, and `transaction_count`.

  <img width="2155" height="1237" alt="image" src="https://github.com/user-attachments/assets/9a4ab1f6-1774-47e2-b914-36ef784ae5f8" />


### iv) Sending Real-Time Email Alerts

Whenever a new record is added to either Gold alert table, an email notification is automatically sent to the affected customer.

This is implemented in the Lakeflow Spark Declarative Pipelines (SDP) pipeline using:
- `@foreach_batch_sink` – Processes each streaming micro-batch and sends email notifications for the new records.
- `@append_flow` – Continuously feeds new alert records from the Gold tables into the email sink.

Emails are sent using the **Gmail SMTP server**. The Gmail app password is securely retrieved from the Databricks Secret Scope.

Two types of email alerts are configured:

#### Alert 1 — High-Value Transaction Alert

- **Reads from:** `FraudLens.gold.high_value_transactions_alert`
- **Triggers when:** A transaction amount exceeds the customer's configured `transaction_limit`.
- **Email content:** A formatted HTML email containing:
  - Transaction ID
  - Transaction amount and customer's configured limit
  - Merchant name and location
  - Transaction date and time
  - Instructions on what to do if the transaction was not authorized.

#### Alert 2 — Fraud Card Alert

- **Reads from:** `FraudLens.gold.fraud_card_alert`
- **Triggers when:** A transaction is made using a card that matches an entry in the fraud watchlist.
- **Email content:** A detailed, high-priority HTML email containing:
  - Risk level and watchlist type
  - Reason for the fraud alert
  - Masked card number (last four digits only)
  - Complete transaction details
  - Relevant fraud watchlist information
  - Immediate action steps, such as contacting the fraud hotline.

**📌 Note:** Since emails are sent from a personal Gmail account and contain fraud-related transaction details, they may initially land in the recipient's Spam folder.

<img width="944" height="971" alt="image" src="https://github.com/user-attachments/assets/72e84e43-e8db-493c-a6fc-a340d02e3899" />

## Fraud Monitoring Dashboard
A Databricks dashboard provides near-real-time visibility into transaction activities and fraud alerts. The dashboard is built using Silver and Gold tables and is configured to refresh automatically every 1 minute for continuous monitoring.
