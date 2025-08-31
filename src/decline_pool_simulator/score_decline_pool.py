import os, sys
import json
from typing import List, Dict, Tuple, Optional, Iterable, Any, Union
from pymilvus import MilvusClient
import pandas as pd
from pathlib import Path
import pyarrow.parquet as pq
from FlagEmbedding import FlagModel
import threading
import numpy as np
import logging
import csv

_model_lock = threading.Lock()
_model_instance = None
LOCAL_MODEL_PATH = Path("./models/transformers/bge-m3")

def get_model():
    global _model_instance
    with _model_lock:
        if _model_instance is None:
            print("Loading local BGE-M3 model")
            _model_instance = FlagModel(LOCAL_MODEL_PATH)
        return _model_instance

def csv_to_parquet(csv_path: str, parquet_path: str | None = None, compression: str = "snappy"):
    csv_path = Path(csv_path)
    
    if parquet_path is None:
        parquet_path = csv_path.with_suffix(".parquet")
    else:
        parquet_path = f"{parquet_path}/{csv_path.stem}.parquet"

    # Load CSV
    df = pd.read_csv(csv_path)
    
    # Save to Parquet
    df.to_parquet(parquet_path, engine="pyarrow", compression=compression, index=False)
    
    print(f"Converted {csv_path} → {parquet_path} (compression={compression})")
    return parquet_path

def stream_records_from_parquet(parquet_path: str,
                                batch_size: int = 10_000,
                                start: int = 0,
                                limit: int | None = None):
    pf = pq.ParquetFile(parquet_path)
    yielded = 0
    count = 0

    for batch in pf.iter_batches(batch_size=batch_size):
        for rec in batch.to_pylist():
            if count < start:
                count += 1
                continue

            yield rec
            count += 1
            yielded += 1

            if limit is not None and yielded >= limit:
                return
            
def generate_embedding(record: Dict[str, Any]) ->  tuple[Dict[str, Any], List[float]]:
    model = get_model()    
    processed = 0
    
    try:
        embed_text = {
            'initial_approval_amount': record.get('initial_approval_amount'),
            'borrower_state': record.get('borrower_state'),
            'business_type': record.get('business_type'),
            'naics_code': record.get('naics_code'),
            'naics2': record.get('naics2'),
            'naics3': record.get('naics3'),
            'naics4': record.get('naics4'),
            'naics5': record.get('naics5'),
        }
        
        text = json.dumps(embed_text)
        embedding = np.array(model.encode([text])[0],dtype=np.float32)
        
        processed += 1
        
        # Clear variables to free memory
        del embed_text
        del text

        return record, embedding
        
    except Exception as e:
        print(f"Embedding failed for record {record.get('LoanNumber')}: {e}")

def get_similar_loans(client: MilvusClient, collection_name: str, embedding: np.float32, record: dict[str]):

    payload = {
        "collection_name": collection_name,
        "data": [embedding],
        "anns_field": "embedding",
        "search_params": {"metric_type": "COSINE", "params": {"nprobe": 10}},
        "limit": 50,
        "output_fields": ["LoanNumber",
                          "borrower_state",
                          "business_type",
                          "naics_code",
                          "initial_approval_amount",
                          "composite_risk_score",
                          "industry_survival_rate"]
    }

    geometric_results = client.search(**payload)
    
    if geometric_results and len(geometric_results[0]) > 0:
            hits = geometric_results[0]

            tot_similarity = 0
            tot_risk_score = 0
            tot_survival_rate = 0

            for hit in hits:
                tot_similarity += hit['distance']
                tot_risk_score += hit['composite_risk_score']
                tot_survival_rate += hit['industry_survival_rate']

            avg_similarity = tot_similarity/ len(hits)
            avg_risk_score = tot_risk_score/ len(hits)
            avg_survival_rate = tot_survival_rate/ len(hits)
            
            logging.info("----------TEST MERCHANT INPUT--------")
            logging.info(f"Test Merchant Loan Number: {record['LoanNumber']}")
            logging.info(f"Test Merchant Embed_Text: \n")
            logging.info(f"    initial_approval_amount: {record['initial_approval_amount']}") 
            logging.info(f"    borrower_state: {record['borrower_state']}") 
            logging.info(f"    business_type: {record['business_type']}") 
            logging.info(f"    naics_code: {record['naics_code']}") 
            logging.info(f"    naics2: {record['naics2']}") 
            logging.info(f"    naics3: {record['naics3']}") 
            logging.info(f"    naics4: {record['naics4']}") 
            logging.info(f"    naics5: {record['naics5']}") 

            logging.info("----------SIMILARITY RESULTS--------")
            logging.info(f"Average Similarity: {avg_similarity}")
            logging.info(f"Average Risk Score: {avg_risk_score}")
            logging.info(f"Average Survival Rate: {avg_survival_rate}")

            # logging.info("----------ZILLIZ QUERY PAYLOAD --------")
            # logging.info(json.dumps(payload, indent=2, default=str))

            logging.info("---------------------------------------------------------------\n")
            
            return hits

FIELDNAMES = [
    "test_merchant_loan_number",
    "LoanNumber",
    "distance",
    "borrower_state",
    "business_type",
    "naics_code",
    "initial_approval_amount",
    "composite_risk_score",
    "industry_survival_rate"
]

def append_dicts_to_csv(file_path: str, rows: List[Dict[str, Any]], loan_number: str | int):
    if not rows:
        return

    file_path = Path(file_path)
    file_exists = file_path.exists()
    results = flatten_results(rows)

    with file_path.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)

        if not file_exists:
            writer.writeheader()

        for r in results:
            out = {"test_merchant_loan_number": loan_number, **r}
            # Ensure all fields exist; missing ones default to ""
            safe_row = {field: out.get(field, "") for field in FIELDNAMES}
            writer.writerow(safe_row)

def flatten_results(rows: List[Dict[str, Any]],
                    expand_field: str = "entity",
                    keep_top: tuple = ("LoanNumber", "distance")) -> List[Dict[str, Any]]:
    """Flatten Zilliz rows by expanding `entity` dict into top-level columns."""
    flat: List[Dict[str, Any]] = []
    for r in rows:
        out = {k: r.get(k) for k in keep_top if k in r}
        ent = r.get(expand_field) or {}
        # Copy entity keys, but don't overwrite explicit top-level fields we kept
        for k, v in ent.items():
            if k not in out:
                out[k] = v
        flat.append(out)
    return flat

def score_decline_pool (config: dict,
                        client: MilvusClient
                        ) -> bool:
    
    log_path = Path("./results/decline_pool_results.log").resolve()
    log_path.parent.mkdir(parents=True, exist_ok=True)

    output_csv_path = Path("./results/decline_pool_results.csv").resolve()
    log_path.parent.mkdir(parents=True, exist_ok=True)

    logging.basicConfig(
        level=logging.INFO,
        format="%(message)s",
        handlers=[
            logging.FileHandler(log_path, mode="a", encoding="utf-8"),
            logging.StreamHandler(sys.stdout),
        ],
        force=True,  
    )
    
    parquet_path = "./queried_pool/data"
    csv_path = "./queried_pool/csv/random10k_decline_pool_resturants_CA_TX.csv"
    data_path = csv_to_parquet(csv_path, parquet_path)

    records = stream_records_from_parquet (data_path)

    np.set_printoptions(threshold=np.inf)  # never truncate
    cnt = 0
    while True:
        try:
            if cnt < 5:
                record = next(records)
                record, embedding = generate_embedding(record)
                hits = get_similar_loans (client,config['ZILLIZ_COLLECTION'],embedding, record)
                append_dicts_to_csv(output_csv_path, hits, record['LoanNumber'])
                cnt += 1
            else:
                break
        except StopIteration:
            break

    logging.shutdown()
    
if __name__ == "__main__":
    success = score_decline_pool()
    exit(0 if success else 1) 