# Real-Time Flight Tracking & Airspace Intelligence

An automated Flight Tracking ETL project that collects flight information from the OpenSky Network API, processes the data using Apache Airflow, stores it in PostgreSQL, and displays flight information through an interactive Streamlit dashboard.

## Project Overview

This project demonstrates an automated data engineering pipeline that collects, transforms, and loads flight tracking data for the Mumbai region.

The pipeline runs every 5 minutes using Apache Airflow and stores the processed flight information in a PostgreSQL database.

## Architecture

**Data Flow:**

OpenSky Network API → Extract → Transform → Load → PostgreSQL → Streamlit Dashboard

- **Extract:** Fetches live aircraft state information from the OpenSky Network API.
- **Transform:** Processes and structures the raw flight information.
- **Load:** Stores the processed records in PostgreSQL.
- **Visualize:** Displays flight information and ETL execution details through Streamlit.

## Technologies Used

- Python
- Apache Airflow 3.3.2
- PostgreSQL
- OpenSky Network API
- Streamlit
- Pandas
- Plotly
- Requests

## Project Structure

```text
flight_tracking_project/
│
├── airflow/
│   └── dags/
│       └── flight_tracking_dag.py
│
├── streamlit/
│   ├── app.py
│   └── requirements.txt
│
├── requirements-airflow.txt
├── .gitignore
├── .env.example
└── README.md
```

## Database

The project uses PostgreSQL with the following tables:

- `flight_data` – Stores processed flight information.
- `etl_run_records` – Tracks the Extract, Transform, and Load execution stages.

## Configuration

Create a `.env` file in the project root and configure your database connection:

```env
DB_HOST=your_database_host
DB_NAME=flight_tracking
DB_USER=your_database_user
DB_PASSWORD=your_database_password
```

Do not upload your actual `.env` file or database credentials to GitHub.

## Installation

### 1. Clone the repository

```bash
git clone YOUR_GITHUB_REPOSITORY_URL
cd flight_tracking_project
```

### 2. Set up Airflow

Create and activate a Python virtual environment, then install Apache Airflow using the official constraints file for your Airflow version and Python version.

Install the remaining dependencies:

```bash
pip install requests psycopg2-binary
```

### 3. Set up Streamlit

```bash
cd streamlit
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 4. Run the pipeline

Configure Airflow and start its API server, scheduler, and DAG processor in separate terminals.

Enable the `flight_tracking_etl` DAG in the Airflow interface.

### 5. Run the dashboard

From the project root:

```bash
source streamlit/venv/bin/activate
streamlit run streamlit/app.py
```

## Automation

The Airflow DAG is scheduled to execute every 5 minutes.

It performs the Extract, Transform, and Load operations and records execution details in PostgreSQL.

## Future Enhancements

- Interactive flight monitoring and improved visualizations.
- Advanced flight analytics and airspace insights.
- Improved API reliability and error handling.
- Additional performance monitoring and reporting.

## Author

Develop
