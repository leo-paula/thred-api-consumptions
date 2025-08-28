import os
import traceback
import psycopg2
from dotenv import load_dotenv
from psycopg2.extras import execute_values
from datetime import datetime, timezone, timedelta


def get_postgres_cursor():
    try:
      #lembre-se de utilizar formas mais seguras para inserção dos dados do banco, por convenção .env
        conn = psycopg2.connect(
            dbname='your_db',
            user='your_user',
            password='your_pass',
            host='your_host',
            port=0000
        )
        # Create a cursor object
        cursor = conn.cursor()
        return conn, cursor
    except Exception as e:
        print(f"Error connecting to the database: {e}")
        return None, None


def insert_audit_records(json_data, table, schema):
    
    def generate_today():
        tz = timezone(timedelta(hours=-3))
        now = datetime.now(tz)
        offset_hours = int(now.utcoffset().total_seconds() // 3600)
        formatted = now.strftime("%Y-%m-%d %H:%M:%S") + f"{offset_hours:+03d}"
        return formatted

    conn, cursor = get_postgres_cursor()
    if not conn or not cursor:
        print("Failed to connect to the database.")
        return False

    allowed_tables = [
        'your_table1', 'your_table2'
    ]
    if table not in allowed_tables:
        print(f"Table {table} is not allowed.")
        return False

    try:

      col_query = f"""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = '{schema}' AND table_name = %s;
        """
        print(f"[DEBUG] Executing column fetch: {col_query.strip()} with params: ({table},)")
        cursor.execute(col_query, (table,))
        fields_expected = [row[0] for row in cursor.fetchall()]
        print(f"[DEBUG] Retrieved columns: {fields_expected}")
        
        if not fields_expected:
            print(f"ERROR: No columns found for table {schema}.{table}. Make sure the table exists with proper schema.")
            return False

        fields_db = ', '.join(fields_expected)
        pseudo_values = ', '.join(['%s'] * len(fields_expected))

        # 2️⃣ Debug for record preparation
        records = []
        for record in json_data:
            rec_copy = record.copy()
            for key in fields_expected:
                if key not in rec_copy:
                    rec_copy[key] = None
            if all(v is None for v in rec_copy.values()):
                continue
            records.append(tuple(rec_copy[k] for k in fields_expected))
        print(f"[DEBUG] Prepared {len(records)} records for insertion")

        print("Iniciando a inserção dos dados da API no banco...")

        #delete_query = f"DELETE FROM {schema}.{table}"
        #print(f"[DEBUG] Executing delete: {delete_query}")
        #cursor.execute(delete_query)
        #print(f"[DEBUG] Rows deleted: {cursor.rowcount}")

        insert_query = f"""
        INSERT INTO {schema}.{table} ({fields_db})
        VALUES %s
        """
        print(f"[DEBUG] Insert query: {insert_query.strip()}")
        if records:
            execute_values(cursor, insert_query, records, template=f"({pseudo_values})")
            print(f"[DEBUG] Rows inserted: {cursor.rowcount}")
        else:
            print("[DEBUG] No records to insert, skipping execute_values")

        conn.commit()
        print(f"{len(records)} records inserted successfully.")
        records.clear()
        return True

    except Exception as e:
        print(f"Error inserting records: {e}")
        print(traceback.format_exc())
        conn.rollback()
        return False

    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()
