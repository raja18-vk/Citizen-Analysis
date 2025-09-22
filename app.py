import os
import tempfile
import streamlit as st
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
 
# Initialize Spark Session
spark = SparkSession.builder \
    .appName("Citizens Data POC") \
    .master("local[*]") \
    .getOrCreate()
 
st.title("Citizens Data Analysis")
 
# File Uploader

uploaded_file = st.file_uploader("Upload your Citizens CSV", type=["csv"])
 
if uploaded_file is not None:
    # Save uploaded file to temporary location
    with tempfile.NamedTemporaryFile(delete=False, suffix=".csv") as tmp:
        tmp.write(uploaded_file.getbuffer())
        tmp_path = tmp.name
 
    try:
        # Load CSV into Spark DataFrame
        df = spark.read.csv(tmp_path, header=True, inferSchema=True)
 
        # Clean up null values
        
        df = df.fillna("Unknown")
 
        # Strip non-numeric characters from Salary and cast to double
        
        if "Salary" in df.columns:
            df = df.withColumn("Salary", regexp_replace(col("Salary"), "[^0-9.]", "").cast("double"))
 
        # Available Columns
        
        st.subheader("📋 Available Columns")
        st.write(list(df.columns))
 

        # Sidebar Filters
        
        st.sidebar.header("🔍 Filters")
 
        genders = []
        if "gender" in df.columns:
            try:
                genders = [row[0] for row in df.select("gender").distinct().collect() if row[0] is not None]
                # st.sidebar.write(f"Gender options: {genders}")
            except Exception as e:
                st.sidebar.write(f"Error collecting genders: {e}")
                genders = []
 
        jobs = []
        if "JobTitle" in df.columns:
            try:
                jobs = [row[0] for row in df.select("JobTitle").distinct().collect() if row[0] is not None]
                # st.sidebar.write(f"Job title options: {jobs[:10]}")
            except Exception as e:
                st.sidebar.write(f"Error collecting jobs: {e}")
                jobs = []
 
        if genders:
            selected_gender = st.sidebar.multiselect("Select Gender", options=genders, default=genders)
        else:
            st.sidebar.write("No Gender data available.")
            selected_gender = []
 
        if jobs:
            selected_job = st.sidebar.multiselect("Select Job Title", options=jobs[:10], default=jobs[:10])
        else:
            st.sidebar.write("No Job Title data available.")
            selected_job = []
 
        filtered_df = df
        if selected_gender:
            filtered_df = filtered_df.filter(col("gender").isin(selected_gender))
        if selected_job:
            filtered_df = filtered_df.filter(col("JobTitle").isin(selected_job))
 

        # Dataset Schema
        
        st.subheader("📊 Dataset Schema")
        try:
            schema_str = df._jdf.schema().treeString()
            st.code(schema_str)
        except Exception:
            st.write(df.dtypes)
 
        # Sample Data
        
        st.subheader("📄 Sample Data (Filtered)")
        num_rows = st.slider("Number of rows to display", min_value=10, max_value=100, value=50)
        st.write(filtered_df.limit(num_rows).toPandas())
 
        # Gender Distribution
        
        if "Gender" in df.columns:
            st.subheader("👨‍👩‍👧 Gender Distribution")
            gender_counts = filtered_df.groupBy("Gender").agg(count("*").alias("count")).toPandas()
 
            if not gender_counts.empty:
                fig, ax = plt.subplots()
                ax.bar(gender_counts["Gender"], gender_counts["count"], color="skyblue")
                ax.set_xlabel("Gender")
                ax.set_ylabel("Count")
                ax.set_title("Citizens by Gender")
                st.pyplot(fig)
            else:
                st.warning("No data for selected filters.")
 
        # Average Salary by Job
        
        if "Job title" in df.columns and "Salary" in df.columns:
            st.subheader("💼 Average Salary by Job Title")
            salary_by_job = filtered_df.groupBy("Job title") \
                                      .agg(avg(col("Salary")).alias("avg_salary")) \
                                      .orderBy(col("avg_salary").desc()) \
                                      .limit(10) \
                                      .toPandas()
 
            if not salary_by_job.empty:
                fig, ax = plt.subplots(figsize=(10, 5))
                ax.barh(salary_by_job["Job title"], salary_by_job["avg_salary"], color="orange")
                ax.set_xlabel("Average Salary")
                ax.set_ylabel("Job Title")
                ax.set_title("Top 10 Job Titles by Avg Salary")
                plt.xticks(rotation=45, ha="right")
                st.pyplot(fig)
            else:
                st.warning("No salary data available for selected filters.")
    finally:
        # Clean temp file
        os.remove(tmp_path)
 
else:
    st.info("👆 Please upload a CSV file to start analysis.")
