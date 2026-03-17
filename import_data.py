import psycopg2
import zstandard as zstd
import csv, io, time
from multiprocessing import Pool, cpu_count
from wordsegment import load, segment

# --- 1. CONFIGURATION ---
DB_CONFIG = {
    "dbname": "database", 
    "user": "postgres", 
    "password": "palakmoho121", 
    "host": "localhost",
    "port": 5432
}

CHUNK_SIZE = 50000        # How many rows each CPU core handles at once
LIMIT_ROWS = None         # Set to None to push ALL data until the file is empty
FILE_AFTERNIC = 'afternic_dataset.csv'
FILE_ICANN = r'D:\OJT PROJECTS\domains_02-18-2026'

def init_worker():
    """Initializes the wordsegment dictionary on every CPU core."""
    load()

# --- 2. DATA SANITIZATION MAPPERS ---

def process_afternic_row(row):
    """Cleans data and calculates segments for Afternic rows."""
    try:
        dn = row.get('domain', '').lower().strip()
        if not dn: return None
        
        # Word Segmentation (The Hybrid Search Logic)
        root = dn.split('.')[0]
        tokens = " ".join(segment(root))
        
        # Price Safety: Fixes 'invalid input syntax for type numeric: None'
        raw_price = row.get('price')
        try:
            if not raw_price or str(raw_price).strip().lower() == 'none':
                price = 0.0
            else:
                price = float(raw_price)
        except ValueError:
            price = 0.0

        return [
            dn,                     # domain_name
            root,                   # root_name
            dn.split('.')[-1],      # extension
            price,                  # price (Cleaned)
            len(root),              # name_length
            tokens,                 # search_tokens
            '1' in str(row.get('is-fast-transfer', '0')), 
            '-' in root, 
            any(c.isdigit() for c in root)
        ]
    except Exception:
        return None # Skip corrupted rows to keep the importer running

def process_icann_row(row):
    """Cleans data for ICANN registry rows."""
    try:
        dn = row.get('Domain', '').lower().strip()
        if not dn: return None
        return [dn, dn.split('.')[0], row.get('TLD', '')]
    except Exception:
        return None

# --- 3. THE CORE IMPORTER ENGINE ---

def fast_import_parallel(file_path, table_name, columns, mapper):
    print(f"\n🚀 STARTING PUSH: {table_name}")
    start_time = time.time()
    
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    
    # Speed Booster: Turn off logging during import
    cur.execute(f"ALTER TABLE {table_name} SET UNLOGGED;")
    
    # Detect if file is Zstd compressed or normal CSV
    f_raw = open(file_path, 'rb')
    header = f_raw.read(4)
    f_raw.seek(0)
    
    if header == b'\x28\xb5\x2f\xfd':
        s = io.TextIOWrapper(zstd.ZstdDecompressor().stream_reader(f_raw), encoding='utf-8')
    else:
        s = io.TextIOWrapper(f_raw, encoding='utf-8', errors='ignore')

    reader = csv.DictReader(s)
    count = 0
    
    # Use all CPU cores to process word segmentation in parallel
    with Pool(processes=cpu_count(), initializer=init_worker) as pool:
        while True:
            raw_chunk = []
            for _ in range(CHUNK_SIZE):
                try:
                    raw_chunk.append(next(reader))
                except StopIteration:
                    break
            
            if not raw_chunk: break # End of file reached
            
            # Map rows to segments using all CPUs
            processed_data = pool.map(mapper, raw_chunk)
            
            # Write to a Tab-Separated Buffer
            buffer = io.StringIO()
            for data in processed_data:
                if data:
                    buffer.write('\t'.join(map(str, data)) + '\n')
            
            # Bulk Push to PostgreSQL
            buffer.seek(0)
            cur.copy_from(buffer, table_name, columns=columns, sep='\t', null='')
            
            count += len(raw_chunk)
            elapsed = time.time() - start_time
            print(f"✅ Pushed: {count:,} rows | Speed: {int(count/elapsed):,} rows/sec")
            
            if LIMIT_ROWS and count >= LIMIT_ROWS:
                print(f"⚠️ Limit of {LIMIT_ROWS} reached.")
                break

    # Restore logging and commit
    cur.execute(f"ALTER TABLE {table_name} SET LOGGED;")
    conn.commit()
    cur.close()
    conn.close()
    print(f"✨ {table_name} COMPLETE in {time.time() - start_time:.2f}s")

def run():
    # Push Afternic Listings (approx 14-20M rows)
    fast_import_parallel(
        FILE_AFTERNIC, 
        'afternic_listings', 
        ('domain_name', 'root_name', 'extension', 'price', 'name_length', 'search_tokens', 'is_fast_transfer', 'has_hyphen', 'has_digit'), 
        process_afternic_row
    )
    
    # Push ICANN Registry (can be 100M+ rows)
    fast_import_parallel(
        FILE_ICANN, 
        'icann_registry', 
        ('domain_name', 'root_name', 'tld'), 
        process_icann_row
    )

if __name__ == "__main__":
    run()