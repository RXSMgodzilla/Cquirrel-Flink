import duckdb
import random
import os

def generate_raw_tpch(scaling_factor=0.01, output_dir="./data"):

    if not os.path.exists(output_dir):
        os.makedirs(output_dir)

    conn = duckdb.connect(database=':memory:')
    try:
        conn.execute("INSTALL tpch; LOAD tpch;")
        conn.execute(f"CALL dbgen(sf={scaling_factor});")

        tables = ["customer", "orders", "lineitem"]
        for table in tables:
            path = os.path.join(output_dir, f"{table}.tbl")
            conn.execute(f"COPY {table} TO '{path}' (DELIMITER '|', HEADER FALSE);")
            print(f"[+] 已导出: {path}")
    finally:
        conn.close()

def transform_to_change_stream(output_dir="./data", target_file="tpch_q3.tbl"):

    input_tables = ["customer", "orders", "lineitem"]
    output_path = os.path.join(output_dir, target_file)

    all_events = []
    inserted_records = {
        "customer": [],
        "orders": [],
        "lineitem": []
    }

    for table in input_tables:
        file_path = os.path.join(output_dir, f"{table}.tbl")
        if not os.path.exists(file_path):
            continue
            
        with open(file_path, 'r', encoding='utf-8') as f:
            for line in f:
                clean_line = line.strip()
                if clean_line:
                    inserted_records[table].append(clean_line)
                    all_events.append(f"INSERT|{table}|{clean_line}")

    random.shuffle(all_events)

    delete_events = []
    
    for table in input_tables:
        records = inserted_records[table]
        num_deletes = int(len(records) * 0.05)
        num_deletes = min(num_deletes, 2000) 
        
        selected_for_delete = random.sample(records, num_deletes)
        
        for record in selected_for_delete:
            delete_events.append(f"DELETE|{table}|{record}")


    final_stream = all_events + delete_events
    
    print(f"[*] Writing in: {output_path}")
    print(f"    - INSERT: {len(all_events)}")
    print(f"    - DELETE: {len(delete_events)}")
    print(f"    - Record: {len(final_stream)}")

    with open(output_path, 'w', encoding='utf-8') as f:
        f.write('\n'.join(final_stream))

if __name__ == "__main__":
    SF = 1 
    DATA_DIR = "/root/autodl-tmp/Cquirrel-Flink/data" 
    
    generate_raw_tpch(scaling_factor=SF, output_dir=DATA_DIR)
    transform_to_change_stream(output_dir=DATA_DIR)
    print("\n[OK] Complete!")