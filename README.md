#  FinTech Fraud Analytics Pipeline using Delta Live Tables (DLT)

##  Overview

### This project demonstrates an **end-to-end data engineering pipeline** built using **Delta Live Tables (DLT)** to detect fraudulent activities in a fintech system.
### All tables across Bronze, Silver, and Gold layers are built using **Delta Lake format**, ensuring ACID transactions, scalability, and reliable incremental processing.

This project uses a file generate_sample_data.ipynb using faker library to generate sample data for the project. It is recomended to create all catalog, schema and run the file once before running the pipeline. <br>

The pipeline follows the **Medallion Architecture**:

* **Bronze** → Incremental raw data ingestion using DLT streaming tables  
* **Silver** → Cleaned and transformed data with SCD Type 2 implementation and data quality checks (quarantine handling for invalid records)  
* **Gold** → Curated layer for business aggregations, KPI reporting, and fraud detection insights

---

##  Pipeline Features & Data Processing Strategy

### 🥉 Bronze Layer
- Incrementally ingests raw data using **DLT Streaming Tables**
- Handles high-volume incoming data efficiently
- Acts as the **single source of truth** for raw events
- Minimal transformation (schema enforcement, basic parsing)

---

### 🥈 Silver Layer
- Incrementally processes data from Bronze
- Performs:
  - Data cleaning (null handling, deduplication)
  - Standardization and transformations
- Applies **Slowly Changing Dimension (SCD Type 2)** for dimension tables:
  - Tracks historical changes
  - Maintains versioned records for entities like users, merchants, devices
- Produces **trusted, query-ready datasets**

---

### 🥇 Gold Layer
- Consumes data incrementally from Silver layer
- Designed for **business consumption and analytics**

#### 🔹 Fact Tables
- Enriched fact tables (e.g., transactions, logins)
- Built incrementally for scalability

#### 🔹 Aggregated & Analytics Tables
- Full table refresh for:
  - KPI dashboards (`daily_kpi`)
  - User activity insights
  - Fraud detection features (`user_risk_feature`)
  - Suspicious activity detection (`suspicious_activity_flag`)

#### 🔹 Key Characteristics
- Combines multiple datasets for enriched insights  
- Uses **window-based computations** (e.g., last 7/30 days)  
- Optimized for:
  - Reporting  
  - Dashboarding  
  - Fraud analytics  

---

## 👨‍💻 Author

#### **Shandro Mitra**

📧 Email: shandromitra@gmail.com  

🔗 LinkedIn: https://www.linkedin.com/in/shandromitra/

🔗 GitHub: https://github.com/shandro-dev
