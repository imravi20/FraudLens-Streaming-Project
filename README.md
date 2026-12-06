# FraudLens-Streaming-Project

This project, FraudLens, is a complete end-to-end real-time fraud detection system built on Databricks. It ingests live credit card transactions from
Confluent Kafka, continuously processes fraud watchlist updates arriving as JSON files, and enriches both with customer master data from a
Neon PostgreSQL database. The data flows through a standard Bronze → Silver → Gold medallion architecture built on Delta Lake and
governed by Unity Catalog. Along the way it demonstrates every important streaming concept — stateless vs. stateful processing, watermarking,
stream-static joins, stream-stream joins, and windowed aggregations (tumbling and sliding). Whenever a fraudulent or suspicious transaction is
detected, the system sends a real-time email alert to the customer, and a live dashboard refreshes every minute to give operations teams upto-the-minute visibility. The result is a production-style blueprint that detects fraud within seconds instead of hours.


Business Use Case

FraudLens is a real-time credit card fraud detection platform built using Databricks. It helps identify suspicious transactions quickly by combining transaction data, customer details, and fraud watchlists.

🏦 Background

- FraudLens Bank handles millions of credit card transactions every day through ATMs, POS terminals, and online payments.
- The bank receives fraud-related information from its internal fraud teams and external security partners.
- The bank needs to combine all this information to identify suspicious transactions and protect customers from financial losses.
  
⚠ Problem

- Delayed fraud detection: Traditional batch processing can take hours to identify suspicious transactions.
- Separate data sources: Transaction data, customer details, and fraud watchlists are stored in different systems.
- Frequent updates: New fraud-related information keeps arriving, so the bank needs to process updates quickly.
- Limited visibility: The bank needs real-time alerts and dashboards to monitor suspicious transactions.
  
✅ Solution

- Real-time transaction ingestion: Use Confluent Kafka and Spark Structured Streaming to continuously bring credit card transactions into Databricks.
- Fraud watchlist ingestion: Use Auto Loader to load new JSON files containing details of cards reported for suspicious activities.
- Customer data integration: Use Lakeflow Connect to bring customer details and transaction limits from PostgreSQL into Databricks.
- Data processing: Use Lakeflow Declarative Pipelines and Delta Lake to clean, transform, and organize data into Bronze, Silver, and Gold layers.
- Fraud detection: Combine transaction, customer, and watchlist data using streaming joins to identify high-value transactions and transactions matching flagged cards.
- Email alerts: Send email notifications with transaction details whenever suspicious activity is detected.
- Monitoring dashboards: Build Databricks dashboards to monitor transactions, fraud alerts, high-risk customers, and transaction trends. The dashboard refreshes every minute.
- Security and orchestration: Use Unity Catalog to manage data access, Secret Scopes to store credentials securely, and Lakeflow Jobs to manage data processing tasks.
  
🎯 Key Business Use Cases

- High-value transaction detection: Identify transactions that exceed a customer's configured transaction limit and generate an alert.
- Fraud watchlist matching: Check incoming transactions against the fraud watchlist and generate an alert when a card matches.
- Customer email alerts: Send email notifications with details of suspicious transactions so customers can take necessary action.
- Fraud monitoring: Help bank teams monitor fraud alerts, high-risk customers, and transaction activities through dashboards.
- Transaction pattern analysis: Analyze transaction amounts, merchant categories, payment channels, and countries to understand transaction trends and support fraud investigations.
