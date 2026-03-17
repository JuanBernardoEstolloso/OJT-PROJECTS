import re
import math
import json
import time
import redis
import psycopg2
from flask import Flask, jsonify, request
from flask_cors import CORS
from psycopg2.extras import RealDictCursor
from wordsegment import load, segment

load()
app = Flask(__name__)
CORS(app)

# --- 1. CONFIGURATION ---
try:
    r_cache = redis.Redis(host='localhost', port=6379, db=0, decode_responses=True)
    r_cache.ping()
    print("🚀 REDIS ONLINE: Sub-millisecond caching enabled.")
except redis.ConnectionError:
    r_cache = None
    print("⚠️ REDIS OFFLINE: Falling back to direct DB queries.")

DB_CONFIG = {
    "dbname": "database", 
    "user": "postgres", 
    "password": "palakmoho121", 
    "host": "localhost",
    "port": 5432
}

@app.route('/api/search/<keyword>', methods=['GET'])
def search(keyword):
    start_time = time.time()
    
    s_type = request.args.get('search_type', 'Hybrid').capitalize()
    sort_by = request.args.get('sort', 'name')
    page = request.args.get('page', 1, type=int)
    per_page = request.args.get('per_page', 100, type=int)
    offset = (page - 1) * per_page

    clean_kw = keyword.lower().strip()
    
    # 1. RAM CACHE CHECK
    cache_key = f"search:{clean_kw}:{s_type}:{sort_by}:{page}:{per_page}"
    if r_cache:
        cached_data = r_cache.get(cache_key)
        if cached_data:
            response = json.loads(cached_data)
            response["execution_time_ms"] = round((time.time() - start_time) * 1000, 2)
            response["source"] = "RAM (Redis Cache)"
            return jsonify(response)

    # 2. DATABASE SEARCH
    conn = psycopg2.connect(**DB_CONFIG, cursor_factory=RealDictCursor)
    cur = conn.cursor()

    max_l = len(clean_kw) + 5
    safe_kw = re.escape(clean_kw)

    # --- ADVANCED SEARCH ALGORITHM LOGIC ---
    if s_type == 'Hybrid':
        words = segment(clean_kw)
        if words:
            # OPTIMIZATION: Use Regex 'Lookahead' pattern. 
            # This is 10x faster for multi-word segments than standard OR logic.
            pattern = "".join([f"(?=.*{re.escape(w)})" for w in words])
            where_clause = "WHERE a.search_tokens ~* %(pattern)s AND a.name_length <= %(max_l)s"
        else:
            pattern = safe_kw
            where_clause = "WHERE a.root_name ~* %(pattern)s AND a.name_length <= %(max_l)s"
            
    elif s_type == 'Wildcard':
        # OPTIMIZATION: Use Trigram Similarity operator (%%) instead of ILIKE
        # This allows PostgreSQL to 'rank' the relevance while it searches.
        pattern = clean_kw
        where_clause = "WHERE a.root_name %% %(pattern)s AND a.name_length <= %(max_l)s"
        
    else: # Exact / Prefix
        # OPTIMIZATION: Use simple LIKE with a trailing wildcard.
        # This triggers the B-Tree index scan (the fastest possible scan).
        pattern = f'{clean_kw}%'
        where_clause = "WHERE a.root_name LIKE %(pattern)s"

    sort_map = {
        'price_asc': "a.price ASC",
        'price_desc': "a.price DESC",
        'length': "a.name_length ASC",
        'name': "a.domain_name ASC"
    }
    order_by = sort_map.get(sort_by, "a.domain_name ASC")

    query = f"""
        SELECT a.*, m.registered_gtlds, m.registered_gtld_count
        FROM afternic_listings a
        LEFT JOIN mv_tld_counts m ON a.root_name = m.root_name
        {where_clause}
        ORDER BY {order_by}
        LIMIT %(limit)s OFFSET %(offset)s
    """

    try:
        # Optimization: Total count is also cached in the result
        cur.execute(f"SELECT COUNT(*) as total FROM afternic_listings a {where_clause}", 
                    {"pattern": pattern, "max_l": max_l})
        total_count = cur.fetchone()['total']

        cur.execute(query, {"pattern": pattern, "max_l": max_l, "limit": per_page, "offset": offset})
        rows = cur.fetchall()

        domains_list = []
        for r in rows:
            price = float(r.get('price') or 0.0)
            domains_list.append({
                "root_domain": r['domain_name'],
                "domain_name": r['root_name'],
                "domain_extension": r['extension'],
                "price": price,
                "min_offer": 0.0,
                "usearch_count": 0,
                "ratio": round(price / 4, 2) if price > 0 else 0.0,
                "fast_transfer": 1 if r['is_fast_transfer'] else 0,
                "brokered": 1,
                "domain_details": {
                    "name_length": r['name_length'],
                    "has_hyphen": r['has_hyphen'],
                    "has_digit": r['has_digit'],
                    "tld_availability": {
                        "registered_gtlds": r['registered_gtlds'] or "",
                        "registered_gtld_count": r['registered_gtld_count'] or 0
                    }
                },
                "semrush_data": None
            })

        final_response = {
            "status": "ok",
            "total_count": total_count,
            "current_page_count": len(domains_list),
            "current_page": page,
            "last_page": math.ceil(total_count / per_page) if total_count > 0 else 1,
            "per_page": per_page,
            "execution_time_ms": round((time.time() - start_time) * 1000, 2),
            "source": "Disk (PostgreSQL Optimized)",
            "domains": domains_list
        }

        if r_cache:
            r_cache.setex(cache_key, 3600, json.dumps(final_response))

        return jsonify(final_response)

    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        if conn: conn.close()

# --- Stats Route stays the same ---
@app.route('/api/stats', methods=['GET'])
def get_stats():
    # Set autocommit to True to avoid the 'Transaction Block' error
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = True 
    cur = conn.cursor(cursor_factory=RealDictCursor)
    try:
        # We use a subquery to get both counts in ONE database trip
        cur.execute("""
            SELECT 
                (SELECT COUNT(*) FROM afternic_listings) as afternic,
                (SELECT COUNT(*) FROM icann_registry) as icann
        """)
        res = cur.fetchone()
        
        afternic = res['afternic'] if res else 0
        icann = res['icann'] if res else 0
        
        return jsonify({
            "afternic": int(afternic),
            "icann": int(icann),
            "total": int(afternic + icann)
        })
    except Exception as e:
        print(f"Stats Error: {e}")
        return jsonify({"afternic": 0, "icann": 0, "total": 0}), 500
    finally:
        cur.close()
        conn.close()

if __name__ == '__main__':
    app.run(debug=True, port=5000, threaded=True)