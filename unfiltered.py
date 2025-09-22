from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace, avg, count
 
# ------------------------
# Initialize Spark Session
# ------------------------
spark = SparkSession.builder \
    .appName("Citizens Data POC") \
    .master("local[*]") \
    .getOrCreate()
 
# ------------------------
# Load CSV (raw data)
# ------------------------
file_path = "original.csv"   # replace with your CSV path
df_raw = spark.read.csv(file_path, header=True, inferSchema=True)
 
print("===== RAW DATA (Unfiltered CSV) =====")
df_raw.show(10, truncate=False)
 
# ------------------------
# Data Cleaning
# ------------------------
df_clean = df_raw.fillna("Unknown") 
 
# Clean Salary column (remove $ and cast to Double)
if "Salary" in df_clean.columns:
    df_clean = df_clean.withColumn(
        "Salary",
        regexp_replace(col("Salary"), "[$,]", "").cast("double")
    )
 
print("===== CLEANED DATA SAMPLE =====")
df_clean.show(10, truncate=False)
 
# ------------------------
# Register as Temp Table for Spark SQL
# ------------------------
df_clean.createOrReplaceTempView("citizens")
 
# ------------------------
# Spark SQL Queries
# ------------------------
 
# 1. Gender distribution
gender_sql = spark.sql("""
    SELECT Gender, COUNT(*) AS count
    FROM citizens
    GROUP BY Gender
""")
print("===== GENDER DISTRIBUTION =====")
gender_sql.show()
 
# 2. Average salary by job title
if "Salary" in df_clean.columns and "Job title" in df_clean.columns:
    salary_sql = spark.sql("""
        SELECT `Job title`, ROUND(AVG(Salary), 2) AS avg_salary
        FROM citizens
        GROUP BY `Job title`
        ORDER BY avg_salary DESC
        LIMIT 10
    """)
    print("===== TOP 10 JOB TITLES BY AVG SALARY =====")
    salary_sql.show(truncate=False)
 
# 3. High salary citizens
if "Salary" in df_clean.columns:
    high_salary = df_clean.filter(col("Salary") > 50000)
    print("===== CITIZENS WITH SALARY > 50,000 =====")
    high_salary.show(10, truncate=False)
 
# ------------------------
# Stop Spark Session
# ------------------------
spark.stop()