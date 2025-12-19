import duckdb
import os
import csv
from decimal import Decimal, ROUND_HALF_UP
import time

# Database configuration
DATABASE_FILE_PATH = ":memory:" 

# The SQL Query (TPC-H Query 3)
TPCH_QUERY_3 = """
SELECT 
    l_orderkey, 
    o_orderdate, 
    o_shippriority,
    SUM(l_extendedprice * (1- l_discount)) AS revenue
FROM 
    Lineitem, 
    Customer, 
    Orders
WHERE 
    c_mktsegment = 'AUTOMOBILE'
    AND c_custkey = o_custkey 
    AND l_orderkey = o_orderkey
    AND o_orderdate < date '1995-03-13'
    AND l_shipdate > date '1995-03-13'
GROUP BY 
    l_orderkey, 
    o_orderdate, 
    o_shippriority
"""

def execute_tpch_query_three(table_file_path, expected_output_path):
    print(f"[*] Starting high-speed verification logic...")
    print(f"    - Input Data: {table_file_path}")
    print(f"    - Flink Output: {expected_output_path}")

    con = duckdb.connect(database=DATABASE_FILE_PATH)

    try:
        initialize_database_tables(con)
        
        start_load = time.perf_counter()
        load_tpch_data_fast(con, table_file_path)
        print(f"[+] Data replay completed. Time taken: {time.perf_counter() - start_load:.2f} seconds")
        
        db_results = con.execute(TPCH_QUERY_3).fetchall()
        db_set = format_query_results(db_results)
        
        flink_set = read_flink_csv(expected_output_path)
        
        validate_results(db_set, flink_set)

    except Exception as e:
        print(f"[!] Error: {e}")
    finally:
        con.close()

def initialize_database_tables(con):
    con.execute("CREATE TABLE customer (c_custkey INT, c_name VARCHAR, c_address VARCHAR, c_nationkey INT, c_phone VARCHAR, c_acctbal DECIMAL(12,2), c_mktsegment VARCHAR, c_comment VARCHAR)")
    con.execute("CREATE TABLE orders (o_orderkey INT, o_custkey INT, o_orderstatus CHAR(1), o_totalprice DECIMAL(12,2), o_orderdate DATE, o_orderpriority VARCHAR, o_clerk VARCHAR, o_shippriority INT, o_comment VARCHAR)")
    con.execute("CREATE TABLE lineitem (l_orderkey INT, l_partkey INT, l_suppkey INT, l_linenumber INT, l_quantity DECIMAL(12,2), l_extendedprice DECIMAL(12,2), l_discount DECIMAL(12,2), l_tax DECIMAL(12,2), l_returnflag CHAR(1), l_linestatus CHAR(1), l_shipdate DATE, l_commitdate DATE, l_receiptdate DATE, l_shipinstruct VARCHAR, l_shipmode VARCHAR, l_comment VARCHAR)")

def load_tpch_data_fast(con, data_file_path):
    """
    Uses DuckDB's COPY function and SQL split logic to batch execute the change stream.
    """
    print("[*] Loading stream data into memory temporary table...")
    
    con.execute("CREATE TEMP TABLE raw_stream (line VARCHAR)")
    con.execute(f"COPY raw_stream FROM '{data_file_path}' (DELIMITER '\n', HEADER FALSE)")

    print("    -> Batch synchronizing INSERT operations...")

    con.execute("""
        INSERT INTO customer 
        SELECT split_part(line,'|',3)::INT, split_part(line,'|',4), split_part(line,'|',5), 
               split_part(line,'|',6)::INT, split_part(line,'|',7), split_part(line,'|',8)::DECIMAL(12,2), 
               split_part(line,'|',9), split_part(line,'|',10)
        FROM raw_stream WHERE line LIKE 'INSERT|customer|%'
    """)

    con.execute("""
        INSERT INTO orders 
        SELECT split_part(line,'|',3)::INT, split_part(line,'|',4)::INT, split_part(line,'|',5), 
               split_part(line,'|',6)::DECIMAL(12,2), split_part(line,'|',7)::DATE, split_part(line,'|',8), 
               split_part(line,'|',9), split_part(line,'|',10)::INT, split_part(line,'|',11)
        FROM raw_stream WHERE line LIKE 'INSERT|orders|%'
    """)

    con.execute("""
        INSERT INTO lineitem 
        SELECT split_part(line,'|',3)::INT, split_part(line,'|',4)::INT, split_part(line,'|',5)::INT, 
               split_part(line,'|',6)::INT, split_part(line,'|',7)::DECIMAL(12,2), split_part(line,'|',8)::DECIMAL(12,2), 
               split_part(line,'|',9)::DECIMAL(12,2), split_part(line,'|',10)::DECIMAL(12,2), split_part(line,'|',11), 
               split_part(line,'|',12), split_part(line,'|',13)::DATE, split_part(line,'|',14)::DATE, 
               split_part(line,'|',15)::DATE, split_part(line,'|',16), split_part(line,'|',17), split_part(line,'|',18)
        FROM raw_stream WHERE line LIKE 'INSERT|lineitem|%'
    """)

    con.execute("DELETE FROM customer WHERE c_custkey IN (SELECT split_part(line,'|',3)::INT FROM raw_stream WHERE line LIKE 'DELETE|customer|%')")
    con.execute("DELETE FROM orders WHERE o_orderkey IN (SELECT split_part(line,'|',3)::INT FROM raw_stream WHERE line LIKE 'DELETE|orders|%')")
    con.execute("""
        DELETE FROM lineitem USING (
            SELECT split_part(line,'|',3)::INT as ok, split_part(line,'|',6)::INT as ln 
            FROM raw_stream WHERE line LIKE 'DELETE|lineitem|%'
        ) as del_set
        WHERE l_orderkey = del_set.ok AND l_linenumber = del_set.ln
    """)

def format_query_results(raw_data):
    formatted = set()
    for row in raw_data:
        rev = Decimal(str(row[3])).quantize(Decimal('0.0000'), rounding=ROUND_HALF_UP)
        formatted.add((row[0], str(row[1]), row[2], rev))
    return formatted

def read_flink_csv(csv_path):
    formatted = set()
    if not os.path.exists(csv_path): return formatted
    with open(csv_path, 'r') as f:
        reader = csv.reader(f)
        next(reader, None)
        for row in reader:
            if not row: continue
            try:
                row = [x.strip() for x in row]
                rev = Decimal(row[3]).quantize(Decimal('0.0000'), rounding=ROUND_HALF_UP)
                formatted.add((int(row[0]), row[1], int(row[2]), rev))
            except: pass
    return formatted

def validate_results(db_set, flink_set):
    print("\n" + "="*40 + "\nVerification Report\n" + "="*40)
    print(f"Standard Answer (DuckDB): {len(db_set)}")
    print(f"Actual Result (Flink):    {len(flink_set)}")
    match = db_set & flink_set
    print(f"Full Matches:             {len(match)}")
    
    if len(db_set) == len(match) and len(flink_set) == len(match):
        print("\n✅ Verification Passed!")
    else:
        print("\n❌ Verification Failed. Differences found.")

if __name__ == "__main__":
    ROOT_DATA = "/root/autodl-tmp/Cquirrel-Flink/data"

    execute_tpch_query_three(
        table_file_path=f"{ROOT_DATA}/tpch_q3.tbl", 
        expected_output_path=f"{ROOT_DATA}/output.csv"
    )