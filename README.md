# Cquirrel-Flink
HKUST IP Cquirrel  

Cquirrel-Flink is a high-performance streaming incremental computing framework built on Apache Flink, designed to transform traditional TPC-H batch query processing into low-latency, high-precision real-time stream processing tasks.

# Introduction
This project implements Q3 (multi-table cascading join) and Q6 (single-table predicate filtering aggregation) from the TPC-H standard. Unlike the full table scan mode of traditional databases, Cquirrel adopts an incremental propagation mechanism, processes only change streams, and utilizes Flink's stateful computation to ensure eventual consistency of results.

# Experimental Environment
- Java JDK 11
- Flink 1.20.1
- Build Tool Maven 3.9+
- OS Ubuntu

# Experiment Step
Step 1: The test data is generated using data_prepare.py, and the data size is controlled by adjusting parameters within the file.  
Step 2: Use Maven to clean up and package all the code.  
Step 3: Submit the task to the Flink runtime environment. The job will read the paths defined in the configuration file and write the results to output.csv in real time.  
Step 4: Verify the correctness of the results using the corresponding verification procedure.  


# Note
To run Q6, please replace the contents of the File for Q6 folder in the main program.
