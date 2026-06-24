High-Level Analogy
------------------
Imagine you swipe your credit card several times in a foreign country. Within seconds, you get a text message from your bank asking, "Was this you?". The project we were building is a simplified version of the exact system that makes that instant alert possible.

The Goal: Detect "Velocity Fraud" in Real-Time
----------------------------------------------
The primary goal of the original project was to detect a specific type of financial fraud called "velocity fraud" as it happens.
Velocity Fraud is when a stolen credit card or hacked bank account is used to make many transactions or spend a large amount of money in a very short period. The goal for the fraudster is to extract as much value as possible before the account is blocked. Our system was designed to watch a stream of transactions and raise an alert instantly if an account's activity suddenly becomes suspicious.

The Step-by-Step Real-Time Flow
-------------------------------
Here is a detailed breakdown of what happens to a single transaction, step-by-step, in real-time:

The "Actors" in Our System:

1.Transaction Ingestor (Spring Boot App): The entry point. It pretends to be a system connected to ATMs, websites, and payment terminals.
2.Apache Kafka: The central nervous system. A high-speed, reliable message queue that acts as a buffer between components.
3.Flink Processor (The Brains): The real-time analytics engine that actually looks for fraud.

The Journey of a Transaction:

1.A Transaction Occurs (Milliseconds 0-10):
◦A customer makes a purchase for $500.
◦Our Transaction Ingestor service simulates this by creating a dummy XML message representing the transaction (transaction ID, account ID, amount, timestamp).

2.Ingestion and Standardization (Milliseconds 10-50):
◦The Ingestor's MqListenerService immediately picks up this "message".
◦It passes the raw XML to the XmlParserService, which converts it into a clean Java object.
◦The KafkaProducerService takes this Java object and sends it as a standardized message (using an Avro schema) into a specific channel (a "topic") in Apache Kafka called raw-transactions.

3.Into the Stream (Milliseconds 50-60):
◦The transaction now exists as a message in the raw-transactions Kafka topic. It's like a letter that has just been dropped into a high-speed postal sorting facility. It's waiting for the fraud detection system to read it.


4.Real-Time Analysis (Milliseconds 60-100):
◦This is where the magic happens. The Flink Processor is running continuously and is always listening to the raw-transactions topic.
◦As soon as our $500 transaction message appears, Flink reads it.
◦Grouping: Flink immediately groups this transaction with all other recent transactions belonging to the same account ID.
◦The Sliding Window: This is the core of the logic. Flink maintains a "sliding window" of time for each account. In our design, it was a 5-minute window that slides forward every 1 minute. 


▪Example: Flink looks at all transactions for Account "A" between 10:00 AM and 10:05 AM.
▪Then, it looks at all transactions for Account "A" between 10:01 AM and 10:06 AM.
◦The Calculation: For every single 5-minute window, Flink performs a simple calculation: SUM(amount). It adds up the total amount of money spent by that account within that 5-minute slice of time.
◦The Decision: After calculating the sum for a window, Flink checks against our rule: IF SUM > 10,000.

5.The Alert is Triggered (or Not):
◦Scenario A (No Fraud): The total amount for the account in the last 5 minutes is only $1,200. This is less than our $10,000 threshold. Flink does nothing and simply moves on to the next window.
◦Scenario B (Fraud Detected!): A fraudster has made 25 transactions of $500 each in the last 4 minutes. The sum for the current 5-minute window is now $12,500. This is greater than our $10,000 threshold. Flink immediately creates a new "Alert" message.

6.Alert Delivery (Milliseconds 100-150):
◦The Flink job sends this new VelocityAlert message to a different Kafka topic called velocity-alerts.

7.Downstream Action (The Real-World Result):
◦In a complete system, other services would be listening to the velocity-alerts topic. One service might immediately send an SMS to the customer. Another might automatically put a temporary block on the account. A third might log the alert in a database for a human analyst to review.

The entire process, from the transaction occurring to an alert being generated, happens in a fraction of a second. This is what makes it a real-time system.


