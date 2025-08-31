import os
import json
from typing import List, Dict, Tuple, Optional, Iterable, Any, Union
from pymilvus import MilvusClient

def _format_in_list(values: Iterable[Any]) -> str:
    out = []
    for v in values:
        # numbers (but not bools) are unquoted
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            out.append(str(v))
        else:
            s = str(v)
            s = s.replace("\\", "\\\\").replace("'", "\\'")
            out.append(f"'{s}'")
    return "[" + ",".join(out) + "]"

# Query zilliz for data NOT matching ANY of the hard rules
def build_not_matching_expr_with_in(
        hard_rules: List[Dict[str, str]],
        fields=("naics_code", "business_type", "borrower_state"),
    ) -> str:

    f_naics, f_btype, f_state = fields

    naics_vals = {r[f_naics] for r in hard_rules if f_naics in r}
    btype_vals = {r[f_btype] for r in hard_rules if f_btype in r}
    state_vals = {r[f_state] for r in hard_rules if f_state in r}

    expr_parts = []
    if naics_vals:
        expr_parts.append(f"{f_naics} not in {list(naics_vals)}")
    if btype_vals:
        expr_parts.append(f"{f_btype} not in {list(btype_vals)}")
    if state_vals:
        expr_parts.append(f"{f_state} not in {list(state_vals)}")

    return " AND ".join(expr_parts) if expr_parts else "true"

# Query zilliz for data matching ANY of the hard rules
def build_matching_expr_with_in(
        hard_rules: List[Dict[str, str]],
        fields: Tuple[str, str, str] = ("naics_code", "business_type", "borrower_state"),
    ) -> str:
    f_naics, f_btype, f_state = fields

    naics_vals = {r[f_naics] for r in hard_rules if f_naics in r}
    btype_vals = {r[f_btype] for r in hard_rules if f_btype in r}
    state_vals = {r[f_state] for r in hard_rules if f_state in r}

    # sort for stability (optional)
    naics_vals = sorted(naics_vals)
    btype_vals = sorted(btype_vals)
    state_vals = sorted(state_vals)

    expr_parts = []
    if naics_vals:
        expr_parts.append(f"{f_naics} in {_format_in_list(naics_vals)}")
    if btype_vals:
        expr_parts.append(f"{f_btype} in {_format_in_list(btype_vals)}")
    if state_vals:
        expr_parts.append(f"{f_state} in {_format_in_list(state_vals)}")

    return " AND ".join(expr_parts) if expr_parts else "false"

# Query zilliz for soft rules
def build_soft_rules_expr(soft_rules: Union[Dict[str, Any], List[Dict[str, Any]]]) -> str:
    field_map = {}

    def _one_expr(rules: Dict[str, Any]) -> str:
        parts = []
        for key, val in (rules or {}).items():
            if not isinstance(key, str) or "_" not in key:
                continue

            if key.startswith("min_"):
                base, op = key[4:], ">="
            elif key.startswith("max_"):
                base, op = key[4:], "<="
            else:
                continue

            col = field_map.get(base, base)

            if isinstance(val, (int, float)) and not isinstance(val, bool):
                parts.append(f"{col} {op} {val}")
            else:
                sval = str(val).replace("\\", "\\\\").replace("'", "\\'")
                parts.append(f"{col} {op} '{sval}'")

        return " AND ".join(parts)

    # Handle dict vs list
    if isinstance(soft_rules, dict):
        return _one_expr(soft_rules)
    elif isinstance(soft_rules, list):
        exprs = [_one_expr(r) for r in soft_rules if r]
        return " OR ".join(f"({e})" for e in exprs if e) or "true"
    else:
        return "true"

def query_not_matching_hard_rules(
        client: MilvusClient,
        collection_name: str,
        hard_rules: List[Dict[str, str]],
        *,
        limit: int = 10_000,
        output_fields: Optional[List[str]] = None,
        partition_names: Optional[List[str]] = None,
        fields = ("naics_code", "business_type", "borrower_state"),
    ):

    expr = build_not_matching_expr_with_in(hard_rules, fields=fields)
    print(f"Expression: {expr}")

    results = client.query(
        collection_name=collection_name,
        filter=expr,
        limit=limit,
        output_fields=output_fields or list(fields),  # add more fields?
        partition_names=partition_names,
    )
    return results

def query_matching_rules(
        client: MilvusClient,
        collection_name: str,
        hard_rules: List[Dict[str, str]],
        soft_rules: List[Dict[str, str]],
        *,
        limit: int = 10_000,
        output_fields: Optional[List[str]] = None,
        partition_names: Optional[List[str]] = None,
        fields = ("naics_code", "business_type", "borrower_state"),
    ):

    expr_hard = build_matching_expr_with_in(hard_rules, fields=fields)
    print(f"Hard Expression: {expr_hard}")

    # expr_soft = build_soft_rules_expr(soft_rules)
    # print(f"Soft Expression: {expr_soft}")

    # Combine them
    # expr = f"({expr_hard}) # AND ({expr_soft})"
    # print(f"Expression: {expr}")

    expr = expr_hard

    payload = {
        "collection_name": collection_name,
        "filter": expr,
        "limit": limit,
        "output_fields": output_fields or list(fields)
    }

    print("=== Zilliz Payload ===")
    print (f"{payload}\n\n")

    rows = client.query(**payload)

    return rows

def load_rules(file_path: str) -> List[Dict[str, Any]]:
    """Load all rule sets from rules.json (each with hard_rules + soft_rules)."""
    with open(file_path, "r", encoding="utf-8") as f:
        rules = json.load(f)
    if not isinstance(rules, list):
        raise ValueError("rules.json must contain a list of rule objects")
    return rules

def load_rules_from_file(file_path: str) -> List[Dict]:
    with open(file_path, "r", encoding="utf-8") as f:
        return json.load(f)
    
def extract_rules(rules_array: List[Dict]) -> Tuple[List[Dict], List[Dict]]:
    hard_rules_list = []
    soft_rules_list = []

    for item in rules_array:
        hard_rules_list.append(item.get("hard_rules", {}) or {})
        soft_rules_list.append(item.get("soft_rules", {}) or {})

    return hard_rules_list, soft_rules_list

def create_decline_pool_from_Zilliz (rules_file_path: str, 
                         generated_pool_path: str,
                         config: dict,
                         client: MilvusClient
                        ) -> bool:
    
    rules_data = load_rules_from_file(rules_file_path)
    hard, soft = extract_rules(rules_data)

    print("Hard rules:", json.dumps(hard, indent=2))
    print("Soft rules:", json.dumps(soft, indent=2))

    # Query for up to 10k rows that DO match the hard-rule combos
    rows = query_matching_rules(
        client = client,
        collection_name = config['ZILLIZ_COLLECTION'], 
        hard_rules = [r["hard_rules"] for r in rules_data],  # extract the hard_rules list
        soft_rules = [r["soft_rules"] for r in rules_data],  # extract the hard_rules list
        limit = 10_000,
        output_fields = ["LoanNumber", 
                        # "business_name", 
                        "business_type",
                        "borrower_state",      
                        "initial_approval_amount",
                        # "requested_amount",
                        "naics_code", 
                        "naics2", 
                        "naics3", 
                        "naics4", 
                        "naics5",
                        "embedding"
                        ]
    )

    print(f"\n\n=== FETCHED === {len(rows)} rows")
    if rows:
        print(rows[0])

    # Save results to decline-pool.json
    with open(f"{generated_pool_path}/decline-pool.json", "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2, ensure_ascii=False)

    print(f"Saved {len(rows)} rows to decline-pool.json")

    return True

def create_decline_pool (rules_file_path: str, 
                         generated_pool_path: str,
                         config: dict,
                         client: MilvusClient
                        ) -> bool:
    
    # Load the rules
    rules = load_rules("credit_policies/rules.json")

    # Load your random loans
    with open("generated_pool/random_loans.json", "r", encoding="utf-8") as f:
        loans = json.load(f)

    # Filter loans that satisfy rules
    matching = filter_loans_by_rules(loans, rules)
    print(f"Found {len(matching)} loans that match rules")
    
if __name__ == "__main__":
    success = create_decline_pool()
    exit(0 if success else 1) 


# These functions need more testing

def search_loans(file_path: str, search_rules: List[Dict]) -> List[Dict]:
    with open(file_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    if not isinstance(data, list):
        raise ValueError("Expected JSON file to contain an array of loan objects")

    matches = []
    for rule in search_rules:
        for search_key in rule.keys():
            for record in data:
                # direct match
                if record.get(search_key) == rule[search_key]:
                    matches.append(record)
                    continue
                # check nested dicts (like additional_metadata)
                for _, sub in record.items():
                    if isinstance(sub, dict) and sub.get(search_key) == rule[search_key]:
                        matches.append(record)
                        break

    return matches

def filter_loans_by_rules(loans: List[Dict], rules: List[Dict]) -> List[Dict]:
    results = []
    for loan in loans:
        for rule in rules:
            hard = rule.get("hard_rules", {})
            # soft = rule.get("soft_rules", {})
            if matches_hard(loan, hard): #and matches_soft(loan, soft):
                results.append(loan)
                break  # stop at first matching ruleset
    return results

def matches_hard(loan: Dict, hard_rules: Dict) -> bool:
    for key, val in hard_rules.items():
        if key.startswith("min_"):
            field = key[4:]
            if loan.get(field, float("-inf")) < val:
                return False
        elif key.startswith("max_"):
            field = key[4:]
            if loan.get(field, float("inf")) > val:
                return False
        else:
            if isinstance(val, list):
                if loan.get(key) not in val:
                    return False
            else:
                if loan.get(key) != val:
                    return False
    return True

def matches_soft(loan: Dict, soft_rules: Dict) -> bool:
    for key, val in soft_rules.items():
        if key.startswith("min_"):
            field = key[4:]
            if loan.get(field, float("-inf")) < val:
                return False
        elif key.startswith("max_"):
            field = key[4:]
            if loan.get(field, float("inf")) > val:
                return False
        else:
            if loan.get(key) != val:
                return False
    return True

# build_filter_expr_from_rules can build the expressions with metadata fields in play from zilliz
# call it with the following
# ---------------
# with open("credit_policies/rules.json", "r", encoding="utf-8") as f:
#     rulesets = json.load(f)

# expr = build_filter_expr_from_rules(
#     rulesets,
#     json_field="additional_metadata",
#     top_level_fields=("LoanNumber","naics_code","business_type","borrower_state")
# )

def build_filter_expr_from_rules(
    rulesets: List[Dict[str, Any]],
    *,
    json_field: str = "additional_metadata",
    top_level_fields: Iterable[str] = ("LoanNumber",
                                       "naics_code",    
                                       "business_type",
                                       "borrower_state"),
                                        ) -> str:       
    top_level = set(top_level_fields)

    def _is_bool(v: Any) -> bool:
        return isinstance(v, bool)

    def _to_number(v: Any):
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            return v
        if isinstance(v, str):
            s = v.strip().replace(",", "").replace("_", "")
            if s.startswith("."): s = "0" + s
            try:
                n = float(s)
                return int(n) if n.is_integer() else n
            except Exception:
                return None
        return None

    def _fmt_scalar(v: Any) -> str:
        if _is_bool(v):
            return "true" if v else "false"
        n = _to_number(v)
        if n is not None:
            return str(n)
        s = str(v).replace("\\", "\\\\").replace("'", "\\'")
        return f"'{s}'"

    def _fmt_in_list(vals: Iterable[Any]) -> str:
        return "[" + ",".join(_fmt_scalar(x) for x in vals) + "]"

    def _field_ref(name: str) -> str:
        if name in top_level:
            return name
        # JSON path
        return f'{json_field}["{name}"]'

    def _one_block(block: Dict[str, Any]) -> List[str]:
        parts: List[str] = []
        for key, val in (block or {}).items():
            if key.startswith("min_"):
                base = key[4:]
                parts.append(f"{_field_ref(base)} >= {_fmt_scalar(val)}")
            elif key.startswith("max_"):
                base = key[4:]
                parts.append(f"{_field_ref(base)} <= {_fmt_scalar(val)}")
            else:
                # equality / IN
                if isinstance(val, list):
                    parts.append(f"{_field_ref(key)} in {_fmt_in_list(val)}")
                else:
                    parts.append(f"{_field_ref(key)} == {_fmt_scalar(val)}")
        return parts

    def _one_ruleset(rs: Dict[str, Any]) -> str:
        hard = _one_block(rs.get("hard_rules", {}) or {})
        soft = _one_block(rs.get("soft_rules", {}) or {})
        clauses = hard + soft
        if not clauses:
            return ""  # empty ruleset
        return "(" + " AND ".join(clauses) + ")"

    per_ruleset = [_one_ruleset(rs) for rs in (rulesets or [])]
    per_ruleset = [x for x in per_ruleset if x]  # drop empties
    if not per_ruleset:
        return "true"  # no constraints -> match all
    return " OR ".join(per_ruleset)