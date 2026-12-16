# Wonder Watches – Real-Time E-Commerce Data Pipeline

A full-stack e-commerce web application integrated with a real-time data processing pipeline using **Flask, SQLite, Apache Kafka, Apache Airflow, Docker, and Astro CLI**.

The project allows customers to browse watches and other products, add items to their cart, place demo orders, and track their orders. Order data is processed through a Kafka-based pipeline and analyzed using Apache Airflow to generate sales reports.

## Project Overview

Wonder Watches is an e-commerce platform designed to demonstrate how real-time order data can be collected, processed, cleaned, and analyzed.

The application combines an online shopping website with a data engineering pipeline to transform order information into useful sales insights.

## Features

### E-Commerce Website
- User-friendly shopping interface.
- Product browsing and category filtering.
- Product search functionality.
- Shopping cart management.
- Checkout and demo payment options.
- Order placement confirmation.
- Order tracking.
- Admin order management.
- Sales dashboard and reports.

### Data Engineering Pipeline
- Real-time order event publishing using Apache Kafka.
- Kafka producer and consumer implementation.
- Raw order data storage in JSONL format.
- Automated data processing using Apache Airflow.
- Data cleaning and transformation.
- CSV report generation.
- Sales summary generation.
- Docker-based Airflow environment.

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | Backend and data processing |
| Flask | E-commerce web application |
| HTML5 | Website structure |
| CSS3 | Website styling |
| SQLite | Order data storage |
| Apache Kafka 3.9.2 | Real-time order messaging |
| Apache Airflow 3.3 | Workflow orchestration |
| Astro CLI | Airflow development environment |
| Docker | Container management |
| Pandas | Data processing and analysis |
| JSONL | Raw order data storage |
| CSV | Processed sales data |

## System Architecture

1. Customers browse products and place orders through the Flask website.
2. Order information is stored in the SQLite database.
3. The Kafka producer publishes order events to the `orders` topic.
4. The Kafka consumer receives order messages.
5. Raw order data is stored in `data/raw/orders.jsonl`.
6. Apache Airflow executes the data-processing DAG.
7. The pipeline cleans and transforms order data.
8. Processed data is saved as `data/processed/cleaned_orders.csv`.
9. Sales summaries are generated in `data/reports/sales_summary.txt`.

**Data Flow:**

`Customer → Flask Website → SQLite → Kafka Producer → Kafka Topic → Kafka Consumer → JSONL → Airflow → CSV Reports`

## Project Output Files

| File | Description |
|---|---|
| `data/raw/orders.jsonl` | Raw order records |
| `data/processed/cleaned_orders.csv` | Cleaned order data |
| `data/reports/sales_summary.txt` | Generated sales summary |

## Project Structure

```text
ecommerce_data_pipeline/
│
├── web/
│   ├── app.py
│   ├── templates/
│   └── static/
│       ├── css/
│       └── images/
│
├── dags/
│   └── ecommerce_order_pipeline.py
│
├── data/
│   ├── raw/
│   ├── processed/
│   └── reports/
│
├── requirements.txt
├── Dockerfile
├── docker-compose.override.yml
├── .astro/
└── README.md
```

*Note: The structure above highlights the main project components. Additional files and folders may exist in the repository.*

## Installation and Setup

### 1. Clone the Repository

```bash
git clone YOUR_GITHUB_REPOSITORY_URL
cd ecommerce_data_pipeline
```

### 2. Create a Python Virtual Environment

```bash
python3 -m venv venv
source venv/bin/activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Start the Flask Application

```bash
python web/app.py
```

Open the application in your browser:

```text
http://127.0.0.1:5000
```

### 5. Start Apache Kafka

Start ZooKeeper:

```bash
cd ~/kafka_2.13-3.9.2
bin/zookeeper-server-start.sh config/zookeeper.properties
```

Open another terminal and start Kafka:

```bash
cd ~/kafka_2.13-3.9.2
bin/kafka-server-start.sh config/server.properties
```

Create the Kafka topic:

```bash
bin/kafka-topics.sh --create \
--topic orders \
--bootstrap-server localhost:9092 \
--partitions 1 \
--replication-factor 1
```

### 6. Start Apache Airflow Using Astro CLI

From the project directory:

```bash
astro dev start
```

Open the Airflow interface using the URL printed by Astro CLI.

## Data Processing

The Airflow DAG automates the processing of order data.

**Processing steps:**
- Read raw order records.
- Clean and validate the data.
- Transform order information.
- Generate cleaned CSV output.
- Calculate sales statistics.
- Generate a sales summary report.

## Dashboard and Reports

The project provides sales information such as:

- Total number of orders.
- Total sales revenue.
- Average order value.
- Best-selling products.
- Order status information.
- Sales summaries.

## Demo Payment Information

This project uses a demo payment workflow for academic and demonstration purposes.

**No real payment processing or money transfer takes place.**

## Future Enhancements

- Integration with a real payment gateway.
- Cloud-based deployment.
- Advanced sales analytics.
- Automated customer notifications.
- Improved data visualization.
- Scalable data storage.

## Learning Outcomes

This project demonstrates practical knowledge of:

- Full-stack web development.
- REST-based application workflows.
- Relational database management.
- Real-time event streaming.
- Kafka producer and consumer architecture.
- Workflow orchestration using Airflow.
- Data cleaning and transformation.
- Docker-based development environments.
- Sales reporting and analytics.

## Author

**Wonder Watches – Real-Time E-Commerce Data Pipeline**

Developed as an academic project to demonstrate the integration of e-commerce application development and real-time data engineering technologies.

## License

This project is intended for educational and academic purposes.
