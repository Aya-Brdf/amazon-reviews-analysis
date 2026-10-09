# SentimentLens — Real-Time Amazon Reviews Analysis

**A Big Data and Machine Learning project for real-time customer review sentiment analysis.**

SentimentLens is a distributed data processing system designed to analyze Amazon product reviews, classify customer sentiment, and visualize analytical results through an interactive web dashboard.

The project combines Apache Kafka, Apache Spark Structured Streaming, Spark MLlib, MongoDB, Apache Airflow, Flask, and Docker to demonstrate an end-to-end data engineering and machine learning pipeline.

## Project Overview

Customer reviews provide valuable insights into product quality and customer satisfaction. However, analyzing large volumes of unstructured text requires automated processing, scalable infrastructure, and timely results.

SentimentLens addresses this challenge by processing review data in batch and streaming modes, predicting sentiment, persisting results, and presenting insights through a web interface.

Each review is classified into one of three categories:

- **Negative** — rating below 3 stars
- **Neutral** — rating of 3 stars
- **Positive** — rating above 3 stars

## Key Features

- **Streaming ingestion:** publish review records to an Apache Kafka topic.
- **Distributed processing:** process review data with Apache Spark.
- **Natural Language Processing:** clean, normalize, tokenize, and lemmatize review text.
- **Sentiment classification:** compare machine learning models using Spark MLlib.
- **Hyperparameter optimization:** apply Grid Search and cross-validation to Logistic Regression.
- **Persistent storage:** store offline predictions, streaming predictions, and model comparison results in MongoDB.
- **Interactive dashboard:** explore sentiment statistics in offline and live modes.
- **Product-level analysis:** examine product sentiment and identify products with the most positive reviews.
- **Workflow orchestration:** automate pipeline execution, monitoring, and scheduled model retraining with Apache Airflow.
- **Model protection:** back up the current model and support rollback when a retrained model fails the configured acceptance threshold.
- **Containerized infrastructure:** run the main components through Docker Compose.

## System Architecture

```mermaid
flowchart TD
    A[Amazon Reviews CSV] --> B[Kafka Producer]
    B --> C[Apache Kafka]
    C --> D[Spark Structured Streaming]
    E[Training Pipeline] --> F[Spark MLlib Model]
    F --> D
    D --> G[Sentiment Predictions]
    G --> H[(MongoDB)]
    H --> I[Flask Dashboard and API]
    J[Apache Airflow] --> E
    J --> B
    J --> D
    J --> K[Monitoring and Retraining]
```

### Main Components

| Component            | Responsibility                                                           |
| -------------------- | ------------------------------------------------------------------------ |
| Apache Kafka         | Message ingestion and buffering through the `amazon-reviews` topic       |
| Apache Spark 3.4.0   | Distributed data processing and streaming inference                      |
| Spark MLlib          | Text feature engineering, model training, and evaluation                 |
| MongoDB 6.0          | Storage of offline predictions, streaming predictions, and model metrics |
| Apache Airflow 2.8.0 | Workflow scheduling, monitoring, and retraining orchestration            |
| Flask                | Web dashboard and REST API                                               |
| Docker Compose       | Local orchestration of the infrastructure                                |
| NLTK                 | Text normalization and lemmatization                                     |

## Dataset

The project uses the **Amazon Fine Food Reviews** dataset, which contains customer reviews associated with Amazon products.

The pipeline uses these fields:

| Field       | Purpose                                              |
| ----------- | ---------------------------------------------------- |
| `ProductId` | Identify products and support product-level analysis |
| `UserId`    | Identify the review author                           |
| `Score`     | Derive the sentiment label                           |
| `Summary`   | Short review summary                                 |
| `Text`      | Main review text                                     |
| `Time`      | Analyze sentiment trends over time                   |

The training pipeline removes records missing essential fields and removes duplicate review text. It combines `Summary` and `Text` to enrich the input used for classification.

The dataset is not included in the repository. Obtain it separately and place it in the expected location before running the pipeline.

## NLP and Machine Learning Pipeline

### 1. Text preprocessing

The training pipeline performs the following steps:

1. Clean the input text and convert it to lowercase.
2. Combine the review summary and body.
3. Apply lemmatization using NLTK's `WordNetLemmatizer`.
4. Tokenize text using Spark's `RegexTokenizer`.
5. Remove stop words.
6. Convert tokens into numerical features using `HashingTF` with 20,000 features.
7. Apply IDF weighting to emphasize informative terms.

### 2. Sentiment label engineering

The original star rating is mapped to three classes:

| Star rating | Label | Sentiment |
| ----------- | ----: | --------- |
| 1–2 stars   | `0.0` | Negative  |
| 3 stars     | `1.0` | Neutral   |
| 4–5 stars   | `2.0` | Positive  |

### 3. Training and evaluation

The dataset is split into training, validation, and test subsets using an 80/10/10 strategy.

The training script compares three classifiers:

- **Logistic Regression**
- **Multinomial Naïve Bayes**
- **SVM using One-vs-Rest**

The project uses accuracy, precision, recall, and F1-score to evaluate models. A targeted Grid Search with cross-validation is also applied to Logistic Regression.

The selected model is saved as a Spark MLlib pipeline at `/models/best_model`, allowing the streaming component to reuse the trained preprocessing and classification stages.

## Reported Results

The academic report documents the following evaluation results.

### Offline evaluation

The test evaluation covers **39,146 reviews**.

| Metric             | Reported result |
| ------------------ | --------------: |
| Weighted precision |            0.84 |
| Weighted recall    |            0.84 |
| Weighted F1-score  |            0.84 |

Per-class results reported in the study:

| Sentiment | Precision | Recall | F1-score | Test samples |
| --------- | --------: | -----: | -------: | -----------: |
| Negative  |      0.81 |   0.79 |     0.80 |        5,363 |
| Neutral   |      0.75 |   0.72 |     0.73 |        1,798 |
| Positive  |      0.89 |   0.91 |     0.90 |       31,985 |

The results show stronger classification performance for positive reviews than for neutral reviews. This is an important consideration because the dataset contains substantially fewer neutral examples.

### Streaming evaluation

The report documents **152,100 reviews processed in streaming mode**, with the following recorded sentiment distribution:

| Sentiment | Predictions | Approximate share |
| --------- | ----------: | ----------------: |
| Positive  |     127,031 |               84% |
| Neutral   |       5,242 |                3% |
| Negative  |      19,832 |               13% |

These are observed prediction counts, not independently verified ground-truth labels for the streaming records.

### Reported latency

The report estimates an end-to-end latency of approximately **15–20 seconds at most** in the tested environment. This includes streaming processing, inference, database writes, and dashboard refresh delays. It is an observed project result, not a universal performance guarantee.

> **Reproducibility note:** The repository also contains `models/metrics/results.json`, which records historical accuracy values for Logistic Regression, Naïve Bayes, and Random Forest. The current training script compares Logistic Regression, Naïve Bayes, and SVM One-vs-Rest. Those historical metrics are therefore not presented here as a direct comparison of the current models.

## Real-Time Processing

The Kafka producer simulates a live review stream by publishing a portion of the dataset to the `amazon-reviews` topic.

The producer sends JSON messages containing review identifiers, product information, star ratings, summaries, text, timestamps, and other review metadata.

Spark Structured Streaming consumes the messages, applies the trained ML pipeline, and writes the resulting predictions to MongoDB.

The Flask dashboard periodically retrieves the latest predictions and updates the live sentiment statistics.

## Apache Airflow Workflows

The project includes three Airflow DAGs.

| DAG                               | Schedule              | Purpose                                                                               |
| --------------------------------- | --------------------- | ------------------------------------------------------------------------------------- |
| `amazon_reviews_pipeline`         | Manual                | Run the main CSV-to-MongoDB workflow, including conditional training                  |
| `amazon_reviews_monitoring`       | Hourly                | Check Kafka availability, recent streaming predictions, and model metrics             |
| `amazon_reviews_retraining_hebdo` | Every Sunday at 01:00 | Back up the existing model, retrain, evaluate, and apply the configured rollback rule |

The report records successful executions of these workflows during the documented test period. These historical results should not be interpreted as a guarantee that every execution will succeed in a new environment.

## Flask Dashboard and API

The dashboard provides two complementary views.

### Offline mode

- Overall sentiment distribution
- Top products by positive predictions
- Sentiment evolution over time
- Sentiment scoring for an individual product
- Model comparison information

### Online mode

- Streaming pipeline status and cumulative counters
- Live sentiment distribution
- Latest streaming predictions
- Automatic dashboard refresh

The Flask API includes routes such as:

| Endpoint                 | Purpose                                 |
| ------------------------ | --------------------------------------- |
| `GET /`                  | Main dashboard                          |
| `GET /online`            | Live dashboard                          |
| `GET /offline`           | Offline analytics                       |
| `GET /api/live`          | Latest streaming predictions            |
| `GET /api/stats`         | Global statistics                       |
| `GET /api/stats/offline` | Offline statistics                      |
| `GET /api/offline`       | Offline predictions                     |
| `GET /api/evolution`     | Sentiment evolution over time           |
| `GET /api/product/<id>`  | Product-specific sentiment analysis     |
| `GET /api/top_products`  | Products ranked by positive predictions |
| `GET /api/models`        | Model comparison results                |
| `GET /api/best_model`    | Best recorded model information         |

## Project Structure

```text
amazon-reviews-analysis/
├── airflow/
│   ├── dags/
│   │   ├── dag_pipeline_complet.py
│   │   ├── dag_monitoring.py
│   │   └── dag_retraining_hebdo.py
│   └── plugins/
│       └── operators/
│           ├── kafka_operator.py
│           └── spark_operator.py
├── flask_app/
│   ├── app.py
│   ├── Dockerfile
│   ├── requirements.txt
│   └── templates/
│       ├── index.html
│       ├── offline.html
│       └── online.html
├── kafka/
│   └── producer.py
├── mongodb/
│   └── init.js
├── models/
│   └── metrics/
│       └── results.json
├── spark/
│   ├── train_model.py
│   └── spark_streaming.py
├── Dockerfile
├── docker-compose.yml
└── .gitignore
```

## Getting Started

### Prerequisites

- Docker Desktop or Docker Engine with Docker Compose
- Git
- The Amazon Fine Food Reviews CSV dataset
- Sufficient RAM, CPU resources, and disk space for the containers

### 1. Clone the repository

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd amazon-reviews-analysis
```

### 2. Prepare the dataset and model directory

The Spark containers expect the dataset at `/data/Reviews.csv`. The repository's Docker Compose configuration mounts the local `data` and `models` directories into the relevant containers.

Create the directories if they do not already exist:

```bash
mkdir data models
```

Place the dataset at:

```text
data/Reviews.csv
```

The trained model is generated by the training pipeline and saved under `models/best_model`.

### 3. Review the configuration

Before starting the services, inspect `docker-compose.yml` and the Dockerfiles. Confirm the service settings, resource allocation, ports, and environment variables for your machine.

The supplied configuration includes development credentials and a hard-coded Airflow secret key. Change these values before sharing the system beyond a trusted local environment.

### 4. Validate and start the containers

Validate the Compose configuration:

```bash
docker compose config
```

Build and start the services:

```bash
docker compose up -d --build
```

Inspect the service status:

```bash
docker compose ps
```

If a service fails to start, inspect its logs:

```bash
docker compose logs --tail=100
```

### 5. Access the local interfaces

The supplied Compose configuration maps the following interfaces to the host:

| Service               | Local address                                  |
| --------------------- | ---------------------------------------------- |
| Flask dashboard       | [http://localhost:5000](http://localhost:5000) |
| Airflow web interface | [http://localhost:8083](http://localhost:8083) |
| Spark master UI       | [http://localhost:8082](http://localhost:8082) |
| MongoDB               | `localhost:27017`                              |

These addresses assume the default port mappings are available and the relevant services start successfully. Kafka is configured for communication between containers; its host listener should be verified in the Compose configuration before connecting from a local application.

### 6. Run the workflow

Open the Airflow web interface and inspect the available DAGs.

The main pipeline is triggered manually. It checks the input data, creates the Kafka topic if needed, decides whether model training is required, launches the producer and streaming process, and checks the resulting MongoDB data.

The model training script can also be inspected in `spark/train_model.py`. The streaming inference logic is implemented in `spark/spark_streaming.py`.

The complete workflow requires the dataset, compatible Python packages, available model storage, and healthy Kafka, Spark, and MongoDB services.

## Security and Operational Notes

- The supplied configuration contains development credentials, including default Airflow credentials. Change them before any shared deployment.
- Move secrets and credentials to environment variables or a suitable secret manager.
- Do not expose the development stack directly to the public Internet.
- Review debug settings, service ports, and authentication before production use.
- The dataset and trained model artifacts are not included in the repository by default.
- Validate the full workflow in a clean environment before treating the setup as reproducible.

## Limitations and Future Improvements

- Improve neutral sentiment classification, which has lower reported F1-score than positive sentiment.
- Evaluate transformer-based models such as BERT or RoBERTa.
- Address class imbalance through class weighting or other suitable techniques.
- Improve Kafka fault tolerance with multiple brokers and replication.
- Add notification integrations for monitoring alerts.
- Expand automated tests and document recovery procedures.
- Re-evaluate model performance on an independent test set.

## Academic Context

**Project:** SentimentLens — Real-time analysis of customer reviews for Amazon products

**Program:** Intelligence Artificielle et Science des Données (IASD)

**Contributors:** Saloua Tirichi, Douae Hajji, Aya Bourhdifa, and Hajar Tarfouss

---

This project was developed as an academic study of distributed data engineering, real-time processing, NLP, and machine learning.
