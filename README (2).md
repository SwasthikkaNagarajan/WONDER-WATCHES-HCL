# Wonder Watches – E-Commerce Website

Wonder Watches is a full-stack e-commerce web application built with Python Flask. It provides an online shopping experience where customers can browse watch collections, add products to a shopping cart, place orders using demo payment options, and track their purchases.

The project also demonstrates an order-data pipeline using Apache Kafka and Apache Airflow.

## Features

### Customer Features
- Browse watch products and categories
- Search and filter products
- Add products to the shopping cart
- Update cart quantities
- Checkout and place orders
- Demo payment options: Demo UPI, Demo Card, and Cash on Delivery
- Order confirmation and order tracking

### Admin Features
- View and manage customer orders
- Update order statuses
- View sales information and reports
- Review order and product performance

### Data Pipeline Features
- Apache Kafka topic named `orders` for order-data streaming
- Kafka consumer to receive order events
- Store raw order data in JSON Lines format
- Apache Airflow DAG for automated data processing
- Generate cleaned order data in CSV format
- Generate a sales summary report

**Pipeline note:** In the current project design, the Flask/Kafka flow stores raw order data in the shared `data` directory. Airflow processes the files from that directory; Airflow does not consume directly from Kafka.

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | Backend programming |
| Flask | Web application framework |
| HTML, CSS, JavaScript | Frontend |
| SQLite | Application database |
| Apache Kafka | Order-data streaming |
| Apache Airflow | Workflow orchestration and data processing |
| Docker | Container environment |
| Astro CLI | Airflow local development |

## Data Pipeline Outputs

- `data/raw/orders.jsonl` – raw order records
- `data/processed/cleaned_orders.csv` – processed order data
- `data/reports/sales_summary.txt` – sales summary report

## Run the Flask Application

### 1. Open the project directory

```bash
cd ~/ecommerce_data_pipeline
```

### 2. Create and activate a virtual environment

```bash
python3 -m venv venv
source venv/bin/activate
```

### 3. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 4. Start the Flask application

```bash
python web/app.py
```

Open the application in your browser:

```text
http://localhost:5000
```

## Run the Airflow Environment

If Astro CLI and Docker Desktop are installed and running, start the local Airflow project from the project root:

```bash
astro dev start
```

Open the Airflow UI at the local URL printed by the Astro CLI.

## Project Objective

The objective of Wonder Watches is to combine a customer-facing e-commerce application with an order-data pipeline. The website supports shopping and order management, while Kafka and Airflow demonstrate order streaming, file-based data processing, and sales reporting.

## Project Information

- **Project Name:** Wonder Watches
- **Domain:** E-Commerce and Data Engineering
- **Backend:** Python Flask
- **Database:** SQLite
- **Streaming:** Apache Kafka
- **Workflow Orchestration:** Apache Airflow

---

Thank you for visiting Wonder Watches!
