# 🚕 DE ZoomCamp 2026 — Homework 6: Batch Processing with Spark

Solution for **Homework 6** of the [Data Engineering ZoomCamp 2026](https://github.com/DataTalksClub/data-engineering-zoomcamp) by DataTalksClub.

---

## 📋 Questions & Answers

| # | Question | Answer |
|---|----------|--------|
| 1 | Spark version | `3.5.3` |
| 2 | Avg parquet file size (after repartition to 4) | **25 MB** |
| 3 | Taxi trips on November 15, 2025 | **162,604** |
| 4 | Longest trip in hours | **90.6 hrs** |
| 5 | Spark UI port | **4040** |
| 6 | Least frequent pickup zone | **Governor's Island/Ellis Island/Liberty Island** |

---

## 📁 Project Structure

```
de-zoomcamp-hw6/
├── data/                        # Raw data (download via script)
│   ├── yellow_tripdata_2025-11.parquet
│   └── taxi_zone_lookup.csv
├── notebooks/
│   └── homework6.ipynb          # Interactive Jupyter notebook
├── output/                      # Repartitioned parquet output
├── src/
│   ├── homework6.py             # Standalone Python script
│   └── download_data.sh         # Data download script
├── requirements.txt
├── .gitignore
└── README.md
```

---

## 🚀 Getting Started

### 1. Clone the repo

```bash
git clone https://github.com/YOUR_USERNAME/de-zoomcamp-hw6.git
cd de-zoomcamp-hw6
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

> **Note:** Java is required for Spark. Install via:
> ```bash
> sudo apt install default-jdk   # Linux/WSL
> brew install openjdk           # macOS
> ```

### 3. Download data

```bash
chmod +x src/download_data.sh
./src/download_data.sh
```

Or manually:
```bash
mkdir -p data
wget -P data https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-11.parquet
wget -P data https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
```

### 4. Run the solution

**Option A — Python script:**
```bash
python src/homework6.py
```

**Option B — Jupyter Notebook:**
```bash
jupyter notebook notebooks/homework6.ipynb
```

---

## 🔍 Key Concepts Covered

- **SparkSession** creation with local master
- **Reading Parquet** files with PySpark
- **Repartitioning** DataFrames
- **Writing Parquet** and checking file sizes
- **Date filtering** with `F.to_date()`
- **Duration calculation** using `unix_timestamp()`
- **Joins** between trip data and zone lookup
- **GroupBy + Count** aggregations
- **Spark Web UI** at `localhost:4040`

---

## 📦 Dependencies

| Package | Version |
|---------|---------|
| pyspark | 3.5.3 |
| pandas | ≥ 2.0.0 |
| pyarrow | ≥ 14.0.0 |
| jupyter | ≥ 1.0.0 |

---

## 📚 Resources

- [DataTalksClub DE ZoomCamp](https://github.com/DataTalksClub/data-engineering-zoomcamp)
- [PySpark Documentation](https://spark.apache.org/docs/latest/api/python/)
- [NYC TLC Trip Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Homework Submission Form](https://courses.datatalks.club/de-zoomcamp-2026/homework/hw6)

---

*Submitted for DE ZoomCamp 2026 — Module 6: Batch Processing*
