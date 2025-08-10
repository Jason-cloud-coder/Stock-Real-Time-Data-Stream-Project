# Project backgroud


This project builds a real-time stock market data analytics pipeline using AWS, leveraging event-driven architecture and serverless technologies. The architecture ingests, processes, stores, and analyzes stock market data in real-time while minimizing costs. 

The real-time stock market data are extracted from Yahoo finance python sdk.


### Diagram
the architectural diagram for the project:

![alt text](image.png)



### AWS services related

- Amazon Kinesis Data Streams – Ingests stock data in real-time.
- AWS Lambda – Processes stock data and detects stock trends.
- Amazon DynamoDB – Stores structured stock data for quick lookups.
- Amazon S3 – Stores raw stock data for historical analysis.
- Amazon Athena – Queries stock data directly from S3.
- Amazon SNS – Sends stock trend alerts via Email/SMS.
- IAM Roles & Policies – Manages permissions securely.

### Steps

1. Build Data Streaming with Amazon Kinesis and Python
2. Processing Data with AWS Lambda
3. Query Historical Stock Data using Amazon Athena
4. Setting up Alerts using SNS


# Setp1 Build Data Streaming with Amazon Kinesis and Python

1. Create a Kinesis Data Stream
2. Write the Python Script to Stream Stock Data
3. Run the Script and Verify Data Streaming

### Create a Kinesis Data Stream

In this step, we set up an Amazon Kinesis Data Stream to ingest real-time stock data from a stock market API like Yahoo Finance. 

Amazon Kinesis Data Streams is a managed service that collects and processes real-time data streams. Kinesis enables us to capture and process large amounts of streaming data with minimal latency.

![alt text](image-1.png)


### Python Script to Stream Stock Data

- Building the virtual python runtime environment in Ubuntu:

```vim
sudo apt update
sudo apt install python-is-python3

# create isolated environment 创建隔离环境
python3 -m venv .venv

# activate the environment 激活环境
source .venv/bin/activate

# install the python package 安全安装包
pip install boto3 yfinance

# verify the installment 验证安装
python -c "import yfinance; print(yfinance.__version__)"

# logout the virtual environment 如需退出虚拟运行环境
deactivate
```

- Configure aws CLI

```vim
aws configure set default.region us-west-1
aws configure list
```

- Python script to extract stock data
  
```vim 
import boto3
import json
import time
import yfinance as yf

# AWS Kinesis Configuration
kinesis_client = boto3.client('kinesis', region_name='us-east-1')
STREAM_NAME = "<XXXXXXX>"  # Replace with your actual stream name
STOCK_SYMBOL = "AAPL"
DELAY_TIME = 30  # Time delay in seconds

# Function to fetch stock data
def get_stock_data(symbol):
    try:
        stock = yf.Ticker(symbol)
        data = stock.history(period="2d")  # Fetch last 2 days to get previous close

        if len(data) < 2:
            raise ValueError("Insufficient data to fetch previous close.")

        stock_data = {
            "symbol": symbol,
            "open": round(data.iloc[-1]["Open"], 2),
            "high": round(data.iloc[-1]["High"], 2),
            "low": round(data.iloc[-1]["Low"], 2),
            "price": round(data.iloc[-1]["Close"], 2),
            "previous_close": round(data.iloc[-2]["Close"], 2),
            "change": round(data.iloc[-1]["Close"] - data.iloc[-2]["Close"], 2),
            "change_percent": round(((data.iloc[-1]["Close"] - data.iloc[-2]["Close"]) / data.iloc[-2]["Close"]) * 100, 2),
            "volume": int(data.iloc[-1]["Volume"]),
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        }
        return stock_data
    except Exception as e:
        print(f"Error fetching stock data: {e}")
        return None

# Function to stream data into Kinesis
def send_to_kinesis():
    while True:
        try:
            stock_data = get_stock_data(STOCK_SYMBOL)
            if stock_data is None:
                print("Skipping this iteration due to API error.")
                time.sleep(DELAY_TIME)
                continue

            print(f"Sending: {stock_data}")

            # Send to Kinesis
            response = kinesis_client.put_record(
                StreamName=STREAM_NAME,
                Data=json.dumps(stock_data),
                PartitionKey=STOCK_SYMBOL
            )

            # Debugging Response
            if response["ResponseMetadata"]["HTTPStatusCode"] == 200:
                print(f"Kinesis Response: {response}")
            else:
                print(f"Error sending to Kinesis: {response}")

            time.sleep(DELAY_TIME)  # Send data every 30 seconds

        except Exception as e:
            print(f"Error: {e}")
            time.sleep(DELAY_TIME)

# Run the streaming function
send_to_kinesis()
```

- Run successfully 

![](image-2.png)

![alt text](image-3.png)

![alt text](image-4.png)

# Setp2 Processing Data with AWS Lambda

### Create a DynamoDB Table for storing Processed Stock Data
![alt text](image-6.png)
![alt text](image-5.png)

### Create S3 for storing Raw Stock Data

store raw stock data in Amazon S3 before processing it with AWS Lambda

### Create AWS Lambda in the console

- IAM role

![alt text](image-7.png)

- `AmazonKinesisFullAccess` (Read from Kinesis).
- `AmazonDynamoDBFullAccess` (Write to DynamoDB).
- `AWSLambdaBasicExecutionRole` (CloudWatch logging).
- `AmazonS3FullAccess` (Write to S3).

![](image-8.png)

- Add Kinesis as a Trigger

![alt text](image-9.png)

- Lambda Code

```vim
import json
import boto3
import base64
from decimal import Decimal

# Initialize AWS Clients
dynamodb = boto3.resource("dynamodb")
s3 = boto3.client("s3")

# Resource Names
DYNAMO_TABLE = "XXXXX"
S3_BUCKET = "XXXXXXX"

# Table reference
table = dynamodb.Table(DYNAMO_TABLE)

def lambda_handler(event, context):
    for record in event['Records']:
        try:
            # Decode base64 Kinesis data
            raw_data = base64.b64decode(record["kinesis"]["data"]).decode("utf-8")
            payload = json.loads(raw_data)
            print(f"Processing record: {payload}")

            # Store raw data in S3
            try:
                s3_key = f"raw-data/{payload['symbol']}/{payload['timestamp'].replace(':', '-')}.json"
                s3.put_object(
                    Bucket=S3_BUCKET,
                    Key=s3_key,
                    Body=json.dumps(payload),
                    ContentType='application/json'
                )
                print(f"Raw data saved to S3: {s3_key}")
            except Exception as s3_error:
                print(f"Failed to save raw data to S3: {s3_error}")

            # Compute stock metrics
            price_change = round(payload["price"] - payload["previous_close"], 2)
            price_change_percent = round((price_change / payload["previous_close"]) * 100, 2)
            is_anomaly = "Yes" if abs(price_change_percent) > 5 else "No"
            moving_average = (payload["open"] + payload["high"] + payload["low"] + payload["price"]) / 4

            # Structured data for DynamoDB
            processed_data = {
                "symbol": payload["symbol"],
                "timestamp": payload["timestamp"],
                "open": Decimal(str(payload["open"])),
                "high": Decimal(str(payload["high"])),
                "low": Decimal(str(payload["low"])),
                "price": Decimal(str(payload["price"])),
                "previous_close": Decimal(str(payload["previous_close"])),
                "change": Decimal(str(price_change)),
                "change_percent": Decimal(str(price_change_percent)),
                "volume": int(payload["volume"]),
                "moving_average": Decimal(str(moving_average)),
                "anomaly": is_anomaly
            }

            # Store in DynamoDB
            table.put_item(Item=processed_data)
            print(f"Stored in DynamoDB: {processed_data}")

        except Exception as e:
            print(f"Error processing record: {e}")

    return {"statusCode": 200, "body": "Processing Complete"}
```

### Test the Integration

Data in DynamoDB

![alt text](image-10.png)

Data in S3

![cc](image-11.png)


# Setp3 Query Historical Stock Data using Amazon Athena

### Glue Catalog Table for Athena

![alt text](image-12.png)

### Create an S3 Bucket to store Query Results

Create a S3 bucket for storing Athena query results

### Query Data Using Athena

![alt text](image-13.png)

![alt text](image-14.png)

the query result in the S3 bucket:
![alt text](image-15.png)

the sample query SQL script:
```
SELECT symbol, AVG(volume) AS avg_volume
FROM stock_data_table
GROUP BY symbol;
```

# Setp4 Setting up Alerts using SNS

### Enable DynamoDB Streams

Enable DynamoDB Streams to capture real-time stock price changes.
Use Amazon SNS to send notifications based on detected trends.
Deploy an AWS Lambda function to analyze trends and trigger alerts.

DynamoDB Streams allow us to capture data changes in real time, which Lambda will analyze for trend detection.

![](image-16.png)

### Create an SNS Topic

![alt text](image-17.png)

SNS email confirmed

![alt text](image-18.png)

### Create an IAM Role for Lambda

Attach Policies:
- `AmazonDynamoDBFullAccess` → Allows Lambda to read stock data.
- `AmazonSNSFullAccess` → Allows Lambda to publish alerts to SNS.
- `AWSLambdaBasicExecutionRole` → Allows CloudWatch Logs.

### Create Lambda for Trend Analysis

New Lambda

![alt text](image-19.png)

The running function python script in the Lambda:
```vim
import boto3
import json
import decimal
from datetime import datetime, timedelta

# AWS Clients
dynamodb = boto3.resource("dynamodb")
sns = boto3.client("sns")

# DynamoDB Table Name and SNS ARN
TABLE_NAME = "<XXXXXXXXX>"
SNS_TOPIC_ARN = "<XXXXXX>"

def get_recent_stock_data(symbol, minutes=5):
    """ Fetch stock data for the last 'minutes' from DynamoDB using Query instead of Scan """
    table = dynamodb.Table(TABLE_NAME)
    now = datetime.utcnow()
    past_time = now - timedelta(minutes=minutes)

    try:
        response = table.query(
            KeyConditionExpression="symbol = :symbol AND #ts >= :time",
            ExpressionAttributeNames={"#ts": "timestamp"},
            ExpressionAttributeValues={
                ":symbol": symbol,
                ":time": past_time.strftime("%Y-%m-%d %H:%M:%S"),
            },
            ScanIndexForward=True  # Get latest records first
        )
        return sorted(response.get("Items", []), key=lambda x: x["timestamp"])
    
    except Exception as e:
        print(f"Error fetching stock data: {e}")
        return []

def calculate_moving_average(data, period):
    """ Calculate moving average for given period, avoid None issues """
    if len(data) < period:
        return decimal.Decimal("0") 
    return sum(decimal.Decimal(d["price"]) for d in data[-period:]) / period

def lambda_handler(event, context):
    """ Main Lambda function """
    symbols = ["AAPL"]  # Add more stocks if needed

    for symbol in symbols:
        stock_data = get_recent_stock_data(symbol)

        if len(stock_data) < 20:  # Ensure we have enough data
            continue

        # Compute Moving Averages
        sma_5 = calculate_moving_average(stock_data, 5)
        sma_20 = calculate_moving_average(stock_data, 20)

        # Get previous moving averages
        sma_5_prev = calculate_moving_average(stock_data[:-1], 5)
        sma_20_prev = calculate_moving_average(stock_data[:-1], 20)

        if None not in (sma_5, sma_20, sma_5_prev, sma_20_prev):
            message = None

            # Detect Trend Change
            if sma_5_prev < sma_20_prev and sma_5 > sma_20:
                message = f"{symbol} is in an **Uptrend**! Consider a buy opportunity."
            elif sma_5_prev > sma_20_prev and sma_5 < sma_20:
                message = f"{symbol} is in a **Downtrend**! Consider selling."

            # Publish SNS Alert
            if message:
                try:
                    sns.publish(TopicArn=SNS_TOPIC_ARN, Message=message, Subject=f"Stock Alert: {symbol}")
                except Exception as e:
                    print(f"Failed to publish SNS message: {e}")

    return {"statusCode": 200, "body": json.dumps("Trend analysis complete")}

```

How the alert works:
The Lambda function performs real-time trend analysis using Simple Moving Averages (SMA):
- SMA-5 (Short-Term Moving Average) – Average stock price over the last 5 records.
- SMA-20 (Long-Term Moving Average) – Average stock price over the last 20 records.
- Uptrend Signal: If SMA-5 crosses above SMA-20, a BUY alert is sent.
- Downtrend Signal: If SMA-5 crosses below SMA-20, a SELL alert is sent.

The alert email received from AWS SNS automatically:

![alt text](image-20.png)



# Conclusion

This project successfully demonstrates how to build a near real-time stock market data analytics pipeline using AWS’s fully managed, serverless services. By integrating *Amazon Kinesis*, *AWS Lambda*, *Amazon DynamoDB*, *Amazon S3*, *Amazon Athena*, and *Amazon SNS*, we've created a robust and scalable architecture capable of streaming, processing, storing, analyzing, and alerting on stock data with minimal operational overhead.