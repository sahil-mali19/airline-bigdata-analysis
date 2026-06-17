# ✈️ Airline Delay Analytics — Big Data Pipeline

[![Python](https://img.shields.io/badge/Python-3.9+-3776AB?style=flat-square&logo=python)](https://python.org)
[![Hadoop](https://img.shields.io/badge/Hadoop-3.3-yellow?style=flat-square&logo=apache)](https://hadoop.apache.org)
[![Apache Hive](https://img.shields.io/badge/Apache_Hive-3.1-FDEE21?style=flat-square&logo=apachehive&logoColor=black)](https://hive.apache.org)
[![AWS EMR](https://img.shields.io/badge/AWS_EMR-Cloud-FF9900?style=flat-square&logo=amazonaws)](https://aws.amazon.com/emr)
[![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)](LICENSE)

> **Business Problem:** An airline operations team needs to understand systemic delay patterns across 500,000+ flight records to identify high-risk airports, seasonal spikes, and carrier underperformance — enabling data-driven operational improvements.

---

## 🎯 Key Findings

| Insight | Finding | Business Action |
|---------|---------|----------------|
| Top delay airport | LGA (New York) — 29.8 min avg | Capacity optimisation review |
| Seasonal spike | Q4 is +32% above annual avg | Pre-season resource scaling |
| Worst carrier OTP | Spirit Airlines — 61% on-time | Code-share risk assessment |
| Best carrier OTP | Alaska Airlines — 85% on-time | Benchmark best practices |
| Delay cause #1 | Carrier delays (35%) | Fleet maintenance review |
| Rush hours | 16:00–18:59 peak worst | Slot reallocation |

---

## 🏗️ Project Structure

```
5_airline_bigdata/
├── notebooks/airline_bigdata_analysis.py   # Full pipeline simulation (local)
├── hive/
│   └── airline_delay_analysis.hql          # 7 production Hive queries (HQL)
├── mapreduce/
│   ├── airline_mapper.py                   # Hadoop Streaming mapper
│   └── airline_reducer.py                  # Hadoop Streaming reducer
├── src/
│   └── data_generator.py                   # 500K record generator
├── reports/
│   └── airline_bigdata_dashboard.png       # Executive dashboard
└── requirements.txt
```

---

## 🛠️ Tech Stack

| Layer | Technology |
|-------|-----------|
| Big Data Processing | Hadoop 3.3 (HDFS + MapReduce) |
| SQL Analytics | Apache Hive 3.1 (HQL + partitioning) |
| Data Pipeline | Apache Pig (ETL scripts) |
| Cloud Cluster | AWS EMR (EC2, S3, EMR) |
| Local Analysis | Python, Pandas, Matplotlib |

---

## 🚀 Quick Start (Local Simulation)

```bash
git clone https://github.com/sahil-mali19/airline-bigdata-analysis.git
cd airline-bigdata-analysis
pip install -r requirements.txt
python notebooks/airline_bigdata_analysis.py
```

### Test MapReduce Locally
```bash
cat data/sample_flights.csv | python3 mapreduce/airline_mapper.py \
  | sort | python3 mapreduce/airline_reducer.py
```

### Deploy on AWS EMR
```bash
# Upload data to S3
aws s3 cp data/ s3://your-bucket/airline_data/ --recursive

# Run Hadoop Streaming job
hadoop jar /usr/lib/hadoop/hadoop-streaming.jar \
  -input  s3://your-bucket/airline_data/ \
  -output s3://your-bucket/output/ \
  -mapper  mapreduce/airline_mapper.py \
  -reducer mapreduce/airline_reducer.py
```

---

## ⚡ Query Optimisation Applied

| Technique | Before | After | Improvement |
|-----------|--------|-------|-------------|
| Hive partitioning (year/month) | Full table scan | Partition pruning | **~40% faster** |
| ORC file format + Snappy compression | 2.1 GB CSV | 420 MB ORC | **80% storage saving** |
| Columnar storage | All columns scanned | Only needed columns | **~60% I/O reduction** |

---

## 👤 Author
**Sahil Mali** | MSc Business Analysis & Consulting — University of Strathclyde  
📧 sahil06june2003@gmail.com | 🔗 [LinkedIn](https://linkedin.com/in/sahil-mali-2755021b9)
