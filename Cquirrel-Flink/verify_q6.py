import duckdb
import os
from decimal import Decimal, ROUND_HALF_UP
import time

# 配置路径
TBL_FILE_PATH = "/root/autodl-tmp/Cquirrel-Flink/data/tpch_q3.tbl"
FLINK_OUTPUT_PATH = "/root/autodl-tmp/Cquirrel-Flink/data/output.csv"

def run_precise_validation():
    print(f" TPC-H Q6 ...")
    print(f"    - Input: {TBL_FILE_PATH}")
    print(f"    - Flink Output: {FLINK_OUTPUT_PATH}")

    con = duckdb.connect(database=":memory:")
    
    try:
        con.execute("""
            CREATE TABLE lineitem (
                l_orderkey INT, 
                l_linenumber INT, 
                l_quantity DECIMAL(12,2), 
                l_extendedprice DECIMAL(12,2), 
                l_discount DECIMAL(12,2), 
                l_shipdate DATE
            )
        """)

        start_load = time.perf_counter()
        con.execute("CREATE TEMP TABLE raw_stream (line VARCHAR)")
        con.execute(f"COPY raw_stream FROM '{TBL_FILE_PATH}' (DELIMITER '\n', HEADER FALSE)")

        con.execute("""
            INSERT INTO lineitem 
            SELECT 
                split_part(line,'|',3)::INT, 
                split_part(line,'|',6)::INT, 
                split_part(line,'|',7)::DECIMAL(12,2), 
                split_part(line,'|',8)::DECIMAL(12,2), 
                split_part(line,'|',9)::DECIMAL(12,2), 
                split_part(line,'|',13)::DATE
            FROM raw_stream WHERE line LIKE 'INSERT|lineitem|%'
        """)


        con.execute("""
            DELETE FROM lineitem USING (
                SELECT split_part(line,'|',3)::INT as ok, split_part(line,'|',6)::INT as ln 
                FROM raw_stream WHERE line LIKE 'DELETE|lineitem|%'
            ) as del_set
            WHERE l_orderkey = del_set.ok AND l_linenumber = del_set.ln
        """)
        print(f"Data synchronization completed: {time.perf_counter() - start_load:.2f} 秒")


        db_result = con.execute("""
            SELECT SUM(l_extendedprice * (1 - l_discount))
            FROM lineitem
            WHERE l_shipdate >= '1994-01-01' AND l_shipdate < '1995-01-01'
              AND l_discount BETWEEN 0.05 AND 0.07
              AND l_quantity < 24
        """).fetchone()[0]
        
        db_val = Decimal(str(db_result)).quantize(Decimal('0.0000'), ROUND_HALF_UP) if db_result else Decimal('0.0000')


        flink_val = read_flink_result(FLINK_OUTPUT_PATH)

        show_report(db_val, flink_val)

    except Exception as e:
        print(f"Error: {e}")
    finally:
        con.close()

def read_flink_result(path):
    if not os.path.exists(path):
        return Decimal('0.0000')
    with open(path, 'r') as f:
        for line in f:
            if "TOTAL_REVENUE" in line:
                try:
                    val = line.split(",")[1].strip()
                    return Decimal(val).quantize(Decimal('0.0000'), ROUND_HALF_UP)
                except:
                    continue
    return Decimal('0.0000')

def show_report(db_val, flink_val):
    print("\n" + "="*40 + "\nTPC-H Q6 \n" + "="*40)
    print(f"Result (DuckDB): {db_val}")
    print(f"Result (Flink):  {flink_val}")
    
    diff = abs(db_val - flink_val)
    if diff < Decimal('0.001'):
        print("\nThe result of Flink is correct")
    else:
        print(f"\nError: {diff}")

if __name__ == "__main__":
    run_precise_validation()