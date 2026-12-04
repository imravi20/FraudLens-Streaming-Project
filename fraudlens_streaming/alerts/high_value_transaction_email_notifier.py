from pyspark import pipelines as dp

import smtplib

from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart


# =====================================================
# 1. GMAIL CONFIGURATION
# =====================================================

EMAIL_FROM = "personalmailforibm@gmail.com"

APP_PASSWORD = dbutils.secrets.get(
    scope="fraudlens-scope",
    key="gmail_api_key"
)

print("Gmail credentials retrieved successfully.")


# =====================================================
# 2. SEND EMAIL FUNCTION
# =====================================================

def send_email(to_email, subject, body):

    msg = MIMEMultipart()

    msg["From"] = EMAIL_FROM
    msg["To"] = to_email
    msg["Subject"] = subject

    msg.attach(MIMEText(body, "html"))

    with smtplib.SMTP("smtp.gmail.com", 587) as server:

        server.starttls()

        server.login(EMAIL_FROM, APP_PASSWORD)

        server.send_message(msg)


# =====================================================
# 3. CREATE EMAIL BODY FUNCTION
# =====================================================

def create_alert_email_body(alert):

    body = f"""
    <html>
    <body style="font-family: Arial, sans-serif;">

        <h2 style="color: #d9534f;">
            High Value Transaction Alert
        </h2>

        <p>Dear {alert['customer_name']},</p>

        <p>
            We detected a transaction that exceeded
            your configured transaction limit.
        </p>

        <h3>Transaction Details</h3>

        <ul>

            <li>
                <b>Transaction ID:</b>
                {alert['transaction_id']}
            </li>

            <li>
                <b>Amount:</b>
                {alert['currency']}
                {alert['transaction_amount']:,.2f}
            </li>

            <li>
                <b>Transaction Limit:</b>
                {alert['currency']}
                {alert['transaction_limit']:,.2f}
            </li>

            <li>
                <b>Merchant:</b>
                {alert['merchant_name']}
            </li>

            <li>
                <b>Category:</b>
                {alert['merchant_category']}
            </li>

            <li>
                <b>Location:</b>
                {alert['city']}, {alert['country']}
            </li>

            <li>
                <b>Date:</b>
                {alert['transaction_timestamp']}
            </li>

        </ul>

        <p><b>Action Required:</b></p>

        <p>
            If you did not authorize this transaction,
            please contact your bank immediately.
        </p>

        <hr>

        <p style="font-size: 12px; color: gray;">

            Alert ID: {alert['alert_id']}<br>

            Automated notification from FraudLens
            Transaction Monitoring System.

        </p>

    </body>
    </html>
    """

    return body


# =====================================================
# 4. CREATE EMAIL NOTIFICATION SINK
# =====================================================

@dp.foreach_batch_sink(name="email_notifier_sink")

def send_high_value_alert_emails(df, batch_id):

    print(f"Processing batch: {batch_id}")

    success_count = 0
    failure_count = 0

    for row in df.collect():

        try:

            # Extract transaction details

            alert = {

                "alert_id": row.alert_id,

                "customer_name": row.customer_name,

                "customer_email": row.customer_email,

                "transaction_id": row.transaction_id,

                "transaction_amount": float(row.transaction_amount),

                "currency": row.currency,

                "transaction_limit": float(row.transaction_limit),

                "merchant_name": row.merchant_name,

                "merchant_category": row.merchant_category,

                "city": row.city,

                "country": row.country,

                "transaction_timestamp": str(row.transaction_timestamp)
            }

            # Create email subject

            subject = (
                f"High Value Transaction Alert - "
                f"{alert['alert_id']}"
            )

            # Create email body

            body = create_alert_email_body(alert)

            # Send email to customer

            send_email(
                alert["customer_email"],
                subject,
                body
            )

            success_count += 1

            print(
                f"Email sent successfully for transaction: "
                f"{alert['transaction_id']}"
            )

        except Exception as e:

            failure_count += 1

            print(
                f"Email failed for alert {row.alert_id}: "
                f"{type(e).__name__}: {str(e)}"
            )

    # Print batch summary

    print(
        f"Batch {batch_id} completed. "
        f"Successful: {success_count}, "
        f"Failed: {failure_count}"
    )


# =====================================================
# 5. CREATE STREAMING FLOW
# =====================================================

@dp.append_flow(target="email_notifier_sink")

def high_value_alert_stream():

    return (
        spark.readStream
        .table("fraudlens.gold.high_value_transactions_alert")
    )
