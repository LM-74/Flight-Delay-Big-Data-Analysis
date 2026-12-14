# ✈️ Flight Delay Big Data Analysis

**Distributed analysis and predictive modeling of commercial flight delays using Hadoop MapReduce and Apache Spark.**

Big Data Analytics Final Project · An end-to-end pipeline on the 2024 U.S. commercial flight dataset (~7M records).

---

## 📌 Overview

Flight delays cost airlines and passengers billions every year, and one late aircraft can cascade into delays across the whole network. This project builds a full Big Data pipeline that stores, cleans, explores, benchmarks and models ~7 million flight records using **HDFS, Hadoop Streaming, PySpark (RDD / DataFrame / SQL) and Spark MLlib**.

## ❓ Analytical Questions

1. **Root cause:** Which delay type (carrier, weather, NAS, security, late aircraft) causes the most delay minutes?
2. **Timing:** How do delays change by hour of day and day of week?
3. **Bottlenecks:** Which airports and routes have the highest cancellation rates and taxi-out times?
4. **Carriers:** How do airlines compare on the same busy routes?
5. **Prediction:** Can pre-departure features predict a flight arriving 15+ minutes late?

## 📊 Dataset

| | |
|---|---|
| **Name** | Flight Delay Dataset – 2024 |
| **Source** | [Kaggle – hrishitpatil/flight-data-2024](https://www.kaggle.com/datasets/hrishitpatil/flight-data-2024) (CC0-1.0) |
| **Size** | 7,079,081 rows × 35 columns (~1.22 GB CSV) |
| **Completed / Cancelled / Diverted** | 6,965,267 / 96,315 / 17,499 |

The raw CSV is tracked with **DVC** (`flight_data_2024.csv.dvc`) and can also be downloaded directly with the Kaggle CLI (see [Setup](#️-setup)).

## 🗂️ HDFS Layout

```
/loay/LM-74/bda_project/
├── raw/flight_data_2024.csv      # original data (128 MB blocks, replication 1)
├── processed/                    # cleaned data written by PySpark
├── mr_output/                    # Hadoop Streaming results
└── spark_output/                 # Spark results
```

## 🏗️ Pipeline

| Phase | Description | Tools |
|---|---|---|
| **1** | Problem definition, dataset acquisition, HDFS storage | HDFS |
| **2** | Cleaning, validation, feature engineering, EDA, visualizations | PySpark DataFrames, Spark SQL, Matplotlib |
| **3** | Benchmark: Pandas vs MapReduce vs Spark RDD vs Spark DataFrame (1M / 2M / 4M rows) | Hadoop Streaming, PySpark |
| **4** | Delay classification (arrival delay ≥ 15 min) | Spark MLlib |

## 📁 Repository Structure

> ⚠️ Adjust to match the actual folders.

```
Flight-Delay-Big-Data-Analysis/
├── data/
│   ├── raw/               # flight_data_2024.csv(.dvc), sample, data dictionary
│   └── processed/         # flight_data_cleaned (Parquet)
├── notebooks/             # cleaning/EDA, benchmark, MLlib notebooks
├── mapreduce/             # mapper.py, reducer.py
├── figures/
├── report/
├── requirements.txt       # dvc, pandas, numpy, pyspark, kaggle
└── README.md
```

## 🧹 Data Cleaning Highlights

- Typed all columns explicitly (ints, doubles, dates); validated HHMM time fields (0 invalid values).
- **No duplicate rows** (7,079,081 total = 7,079,081 distinct).
- Missing arrival/duration values belong to cancelled/diverted flights, so they were kept as structurally missing and only completed flights were used for delay analysis.
- Consistency checks: 1,449,970 of 1,449,972 delayed flights have cause minutes matching `arr_delay` (±1 min); 6,965,244 of 6,965,267 departure delays match scheduled vs actual times.
- Outliers (IQR) were **flagged but kept**, since large delays are real operational events.
- Features added: `scheduled_dep_hour`, `route` (`ORIGIN -> DEST`).
- Cleaned data saved as Parquet: `data/processed/flight_data_cleaned`.

## 🔍 Key Findings

- **Top delay cause:** Late-arriving aircraft (41.97M min), then carrier (35.82M) and NAS (19.62M). Weather (6.20M) and security (0.18M) are minor.
- **Peak hour:** 20:00 has the worst average arrival delay (~15.47 min) and severe-delay rate (~14.99%).
- **Peak day:** Friday is worst (~9.61 min avg, 10.87% severe); Tuesday is best (~4.39 min, 8.26%).
- **Airports:** Aspen (ASE) has the highest cancellation rate (~6.54%); JFK (26.31 min) and EWR (24.29 min) have the longest taxi-out times.
- **Routes:** IAH → ASE has the highest cancellation rate (~7.72%); ORD → CHO has the longest taxi-out (~32.35 min).
- **Carriers:** Performance depends on the route, e.g. on HNL → OGG, WN ≈ 93.63% on-time vs HA ≈ 88.13%.

## 🤖 Machine Learning

**Target:** `arr_delay ≥ 15` → delayed (20.82% of 6,965,267 completed flights).

**Features:** origin, destination, airline, month, day of week, scheduled departure hour, scheduled arrival hour (one-hot encoded) + distance and scheduled elapsed time (standardized). Only information known before departure is used, to avoid data leakage.

**Pipeline:** `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → `StandardScaler` → `VectorAssembler`, fitted on training data only.

**Chronological split:**

| Set | Period | Records | Delayed % |
|---|---|---|---|
| Train | Jan–Aug | 4,621,726 | 23.20% |
| Validation | Sep–Oct | 1,186,776 | 14.33% |
| Test | Nov–Dec | 1,156,765 | 17.95% |

### Models

| Model | Settings |
|---|---|
| Logistic Regression | `maxIter=50`, `regParam=0.01` |
| Random Forest | `numTrees=20`, `maxDepth=6`, `seed=42` |

### Validation comparison

| Model | ROC-AUC | PR-AUC |
|---|---|---|
| **Logistic Regression** ✅ | **0.6391** | **0.2188** |
| Random Forest | 0.5949 | 0.1898 |

### Threshold tuning (validation)

Both models predict probabilities, and the default 0.5 threshold is poor on imbalanced data.

**Logistic Regression** – at 0.5: accuracy 85.57%, recall 0.66%, F1 1.29%. Best F1 at **0.25**:

| Threshold | Accuracy | Precision | Recall | F1 |
|---|---|---|---|---|
| 0.20 | 50.07% | 18.49% | 72.89% | 29.49% |
| **0.25** | 62.51% | 20.64% | 56.82% | **30.28%** |
| 0.30 | 72.80% | 23.13% | 38.67% | 28.95% |

**Random Forest** – its predicted probabilities are squeezed into a narrow range, so the threshold behaves like an on/off switch:

| Threshold | Accuracy | Precision | Recall | F1 |
|---|---|---|---|---|
| 0.10 – 0.20 | 14.33% | 14.33% | 100% | 25.06% (predicts *everything* delayed) |
| 0.25 | 84.58% | 25.67% | 4.04% | 6.98% |
| ≥ 0.30 | 85.67% | 0% | 0% | 0% (predicts *nothing* delayed) |

Random Forest never reached a useful precision/recall balance, so **Logistic Regression was selected**. With only 20 shallow trees on high-cardinality one-hot features, the forest has little signal to split on.

### Final test results (Logistic Regression, threshold 0.25)

| Accuracy | Precision | Recall | F1 | ROC-AUC | PR-AUC |
|---|---|---|---|---|---|
| 61.33% | 23.87% | 52.75% | 32.87% | 0.6099 | 0.2442 |

Confusion matrix (Nov–Dec):

| | Pred. Not Delayed | Pred. Delayed |
|---|---|---|
| **Actual Not Delayed** | 599,874 | 349,270 |
| **Actual Delayed** | 98,108 | 109,513 |

> **Honest interpretation:** a "predict everything is on time" baseline gets 82.05% accuracy, and a "predict everything is delayed" baseline gets F1 = 30.43%. The tuned model's F1 (32.87%) is only a small improvement, and accuracy is lower than the baseline by design (the model trades accuracy for catching delays). Pre-departure schedule features carry limited signal. Weather forecasts and aircraft-rotation history would likely help most.

## ⚠️ Limitations

Temporal distribution shift (23.2% → 14.3% → 18.0% delayed), no weather or aircraft-rotation features, one year of data only, and low precision (many false alarms).

## ⚙️ Setup

**Requirements:** Python 3.10+, Java 17/21, Apache Spark / PySpark 4.x, Hadoop 3.x (for HDFS + Streaming). Tested on Google Colab (Python 3.13, PySpark 4.0.5, OpenJDK 21).

```bash
git clone https://github.com/LM-74/Flight-Delay-Big-Data-Analysis.git
cd Flight-Delay-Big-Data-Analysis
git checkout Phase4          # only if Phase 4 isn't merged yet
pip install -r requirements.txt
```

**Get the data** (needs a [Kaggle API token](https://www.kaggle.com/settings)):

```bash
export KAGGLE_API_TOKEN=<your_token>
kaggle datasets download -d hrishitpatil/flight-data-2024 -p data/raw --unzip
```

**Upload to HDFS:**

```bash
hdfs dfs -mkdir -p /loay/LM-74/bda_project/raw
hdfs dfs -put data/raw/flight_data_2024.csv /loay/LM-74/bda_project/raw/
hdfs dfs -du -h /loay/LM-74/bda_project/raw
```

## ▶️ How to Run

**Google Colab:** add your token as a Colab secret named `KAGGLE_API_TOKEN`, then run the notebook top to bottom. It clones the repo, installs requirements, downloads the dataset, and runs cleaning → Parquet → MLlib.

**Locally / on a cluster:** run the notebooks in order with `jupyter notebook`. Each one ends with `spark.stop()`.

**Hadoop Streaming** (adjust paths for your setup):

```bash
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
  -files mapreduce/mapper.py,mapreduce/reducer.py \
  -mapper "python3 mapper.py" \
  -combiner "python3 reducer.py" \
  -reducer "python3 reducer.py" \
  -input  /loay/LM-74/bda_project/raw/<benchmark_file>.csv \
  -output /loay/LM-74/bda_project/mr_output/run1
```

## 🧪 Benchmark Setup

Spark ran in `local[2]` with 8 shuffle partitions. Benchmark sizes were 1M, 2M and 4M rows, all taken from the same 4M-row sample so the four approaches work on equivalent data.

## 👥 Team

| Name | ID |
|---|---|
| Loay Mohamed Khaled            |  23012117  |
| Mohamed Mohamed Gaber Hasanein |  23011488  |
| Mohamed Yasser Abdelhalem      |  23011504  |
| Abdelhamid Ahmed Abdelhamid    |  23011308  |
| Abdelmalek Mamdouh Mohamed     |  23011357  |
| Ahmed Mustafa Kamel            |  23011217  |
| Abdelrahman Mohamed Saad       |  23011327  |
| Ziad Mohamed Arafa             |  23011275  |
| Aly Ahmed Aly Mobarak          |  23012067  |
| Yussef Aly Morsi Aly           | 2401246377 |

## 📄 License

For academic use. Dataset licensed CC0-1.0 by its Kaggle author.
