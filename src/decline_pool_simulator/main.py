import logging
import os
import json
import random
from pathlib import Path
from typing import List, Dict, Tuple, Optional, Iterable, Any, Union
from pymilvus import MilvusClient
from decline_pool_simulator.create_decline_pool import create_decline_pool
from decline_pool_simulator.score_decline_pool import score_decline_pool


def load_env() -> dict:
    return {
        'ZILLIZ_URI': os.getenv('ZILLIZ_URI'),
        'ZILLIZ_TOKEN': os.getenv('ZILLIZ_TOKEN'),
        'ZILLIZ_COLLECTION': os.getenv('ZILLIZ_COLLECTION', 'ppp_loans'),
    }

def create_random_loan_pool(client: MilvusClient,
                            collection_name: str,
                            file_path: str,
                            *,
                            pk_field: str = "LoanNumber",                          
                            sample_size: int = 10_000):
    seen = set()
    results: List[Dict[str, Any]] = []
    min_pk =  1000007108                       
    max_pk = 9999008900
    output_fields = [
                        "LoanNumber",
                        "naics_code",
                        "business_type",
                        "borrower_state",
                        "additional_metadata"
                     ]

    while len(results) < sample_size:
        r = random.randint(min_pk, max_pk)
        # Half the time, wrap-around to cover lower PK region too
        if random.random() < 0.5:
            expr = f"{pk_field} >= {r}"
        else:
            expr = f"{pk_field} <= {r}"

        batch = client.query(
            collection_name=collection_name,
            filter=expr,
            limit=min(500, sample_size - len(results)),
            output_fields = output_fields,
        )

        # Deduplicate by PK
        for row in batch:
            pk = row.get(pk_field)
            if pk not in seen:
                seen.add(pk)
                results.append(row)
                if len(results) >= sample_size:
                    break

        # If we’re not making progress (tiny or skewed collection), relax:
        if not batch:
            # Fall back to a trivial true predicate on a real field (no offset)
            batch = client.query(
                collection_name=collection_name,
                filter=f"{pk_field} >= {min_pk}",
                limit=min(500, sample_size - len(results)),
                output_fields = output_fields,
            )
            for row in batch:
                pk = row.get(pk_field)
                if pk not in seen:
                    seen.add(pk)
                    results.append(row)
                    if len(results) >= sample_size:
                        break

    Path(file_path).parent.mkdir(parents=True, exist_ok=True)
    with open(f"{file_path}/random_loans.json", "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2, ensure_ascii=False)

    print(f"Saved {len(results)} random records to {file_path}")

def main() -> bool:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    config = load_env()

    client = MilvusClient(
        uri=config["ZILLIZ_URI"],
        token=config["ZILLIZ_TOKEN"]
    )

    rules_file_path = "./credit_policies/rules.json"

    generated_pool_path = "./generated_pool"
    os.makedirs(generated_pool_path, exist_ok=True)

    #create_random_loan_pool(client, config["ZILLIZ_COLLECTION"], generated_pool_path)
    #create_decline_pool(rules_file_path, generated_pool_path, config, client )
    score_decline_pool(config,client)

    return True

if __name__ == "__main__":
    main()