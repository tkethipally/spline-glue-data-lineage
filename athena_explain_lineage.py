#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
athena_explain_lineage.py

Build source->target column-level lineage from an Athena EXPLAIN (FORMAT JSON) plan.

Usage:
  python athena_explain_lineage.py --plan plan.json --out lineage.csv
"""
import argparse, json, sys, re, csv
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple, Any
from collections import defaultdict

def warn(msg: str):
    print(f"[warn] {msg}", file=sys.stderr)

def info(msg: str):
    print(f"[info] {msg}", file=sys.stderr)

IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
def tokenize_symbols(expr: str) -> List[str]:
    return IDENT_RE.findall(expr or "")

def classify_label(expr: str) -> str:
    e = (expr or "").lower()
    if not e: return "IDENTITY"
    if e == "identity": return "IDENTITY"
    checks = [
        ("cast(", "CAST"), ("coalesce(", "COALESCE"), ("ifnull(", "COALESCE"),
        ("nullif(", "NULLIF"), ("concat(", "CONCAT"), ("||", "CONCAT"),
        ("substr(", "SUBSTR"), ("substring(", "SUBSTR"), ("lower(", "LOWER"),
        ("upper(", "UPPER"), ("trim(", "TRIM"), ("ltrim(", "TRIM"), ("rtrim(", "TRIM"),
        ("regexp_replace(", "REGEXP_REPLACE"), ("replace(", "REPLACE"),
        ("date_trunc(", "DATE_TRUNC"), ("date(", "DATE"),
        ("sum(", "AGG:SUM"), ("count(", "AGG:COUNT"), ("avg(", "AGG:AVG"),
        ("min(", "AGG:MIN"), ("max(", "AGG:MAX"), ("case ", "CASE"), ("when ", "CASE"),
        ("json_extract(", "JSON_EXTRACT"), ("try(", "TRY"),
    ]
    for needle, label in checks:
        if needle in e: return label
    toks = tokenize_symbols(e)
    if len(toks) == 1: return "IDENTITY"
    return "EXPR"

from dataclasses import dataclass, field

@dataclass(frozen=True)
class BaseRef:
    database: Optional[str]
    table: str
    column: str

@dataclass
class LineageExpr:
    expr: str = ""
    sources: Set[BaseRef] = field(default_factory=set)

NODE_TYPE_KEYS = ["type", "nodeType"]
NODE_SOURCES_KEYS = ["source", "sources", "children"]
NODE_OUTPUT_SYMBOLS_KEYS = ["outputSymbols", "outputs"]
NODE_ASSIGNMENTS_KEYS = ["assignments", "projections"]
NODE_TABLE_KEYS = ["table", "tableHandle", "connectorHandle", "tableScan", "target"]
NODE_TABLE_NAME_KEYS = ["schemaTableName", "tableName", "table", "name", "fullyQualifiedName"]
NODE_COLUMN_ASSIGNMENT_KEYS = ["assignments", "columns"]
TABLE_WRITER_TYPES = {"TableWriter", "TableFinish", "TableWriterNode"}

def get_first(d: Dict[str, Any], keys: List[str]):
    for k in keys:
        if isinstance(d, dict) and k in d: return d[k]
    return None

def get_node_type(node: Dict[str, Any]) -> Optional[str]:
    t = get_first(node, NODE_TYPE_KEYS)
    return t if isinstance(t, str) else None

def get_children(node: Dict[str, Any]) -> List[Dict[str, Any]]:
    for k in NODE_SOURCES_KEYS:
        v = node.get(k)
        if isinstance(v, list): return v
        if isinstance(v, dict): return [v]
    return []

def get_output_symbols(node: Dict[str, Any]) -> List[str]:
    v = get_first(node, NODE_OUTPUT_SYMBOLS_KEYS)
    return v if isinstance(v, list) else []

def find_any(node: Any, key: str) -> List[Any]:
    out = []
    if isinstance(node, dict):
        for k, v in node.items():
            if k == key: out.append(v)
            out.extend(find_any(v, key))
    elif isinstance(node, list):
        for it in node:
            out.extend(find_any(it, key))
    return out

def extract_table_name(tobj: Any):
    if isinstance(tobj, str):
        parts = tobj.split(".")
        if len(parts) >= 2: return (parts[-2], parts[-1])
        return (None, parts[-1]) if parts else (None, None)
    if isinstance(tobj, dict):
        stn = tobj.get("schemaTableName") or tobj.get("schema_name")
        if isinstance(stn, dict):
            schema = stn.get("schema") or stn.get("schemaName")
            table = stn.get("table") or stn.get("tableName") or stn.get("name")
            if table: return (schema, table)
        tname = tobj.get("tableName") or tobj.get("name") or tobj.get("fullyQualifiedName")
        if isinstance(tname, str):
            parts = tname.split(".")
            if len(parts) >= 2: return (parts[-2], parts[-1])
            return (None, parts[-1])
    return (None, None)

def get_assignment_map(node: Dict[str, Any]) -> Dict[str, str]:
    amap = {}
    cand = node.get("assignments") or node.get("projections")
    if isinstance(cand, dict):
        for sym, expr in cand.items():
            if isinstance(expr, dict) and "expr" in expr:
                amap[str(sym)] = str(expr.get("expr"))
            else:
                amap[str(sym)] = str(expr)
    elif isinstance(cand, list):
        for obj in cand:
            if isinstance(obj, dict):
                sym = obj.get("symbol") or obj.get("name") or obj.get("outputSymbol")
                expr = obj.get("expr") or obj.get("expression") or obj.get("value")
                if sym is not None and expr is not None:
                    amap[str(sym)] = str(expr)
    return amap

def get_tablescan_columns(node: Dict[str, Any]) -> Dict[str, BaseRef]:
    out = {}
    tmeta = node.get("table") or node.get("tableHandle") or node.get("connectorHandle") or node.get("tableScan")
    db, tbl = extract_table_name(tmeta) if tmeta else (None, None)

    assigns = node.get("assignments") or node.get("columns")
    def pick_colname(v: Any):
        if isinstance(v, str): return v
        if isinstance(v, dict):
            for k in ["column","columnName","name","sourceColumnName"]:
                if k in v and isinstance(v[k], str): return v[k]
                if k in v and isinstance(v[k], dict):
                    n = v[k].get("name")
                    if isinstance(n, str): return n
        return None

    if isinstance(assigns, dict):
        for sym, v in assigns.items():
            col = pick_colname(v)
            if col:
                out[str(sym)] = BaseRef(db, (tbl or ""), col)
    elif isinstance(assigns, list):
        for it in assigns:
            if isinstance(it, dict):
                sym = it.get("symbol") or it.get("name")
                v = it.get("column") or it.get("value") or it
                col = pick_colname(v)
                if sym and col:
                    out[str(sym)] = BaseRef(db, (tbl or ""), col)
    else:
        outputs = get_output_symbols(node)
        if isinstance(assigns, list) and outputs and len(assigns) == len(outputs):
            for sym, v in zip(outputs, assigns):
                col = pick_colname(v)
                if col:
                    out[str(sym)] = BaseRef(db, (tbl or ""), col)
    return out

def find_plan_roots(plan_json: Dict[str, Any]):
    roots = []
    if isinstance(plan_json, dict):
        if "plan" in plan_json:
            p = plan_json["plan"]
            if isinstance(p, dict) and "root" in p and isinstance(p["root"], dict):
                roots.append(p["root"])
            elif isinstance(p, dict):
                if get_node_type(p): roots.append(p)
                inner = find_any(p, "root")
                for obj in inner:
                    if isinstance(obj, dict) and get_node_type(obj):
                        roots.append(obj)
        if "fragments" in plan_json and isinstance(plan_json["fragments"], list):
            for frag in plan_json["fragments"]:
                if isinstance(frag, dict) and "plan" in frag:
                    p = frag["plan"]
                    if isinstance(p, dict) and "root" in p and isinstance(p["root"], dict):
                        roots.append(p["root"])
                    elif isinstance(p, dict) and get_node_type(p):
                        roots.append(p)
    if not roots:
        candidates = find_any(plan_json, "root")
        for obj in candidates:
            if isinstance(obj, dict) and get_node_type(obj):
                roots.append(obj)
    return roots

class LineageBuilder:
    def __init__(self):
        self.symbols: Dict[str, LineageExpr] = {}
        self.targets: List[Tuple[Optional[str], str, str, str]] = []

    def visit(self, node: Dict[str, Any]):
        ntype = get_node_type(node) or "Unknown"
        children = []
        for k in ["source","sources","children"]:
            v = node.get(k)
            if isinstance(v, list): children = v; break
            if isinstance(v, dict): children = [v]; break
        for ch in children:
            self.visit(ch)

        if "TableScan" in ntype or ntype == "TableScan":
            for sym, bref in get_tablescan_columns(node).items():
                self.symbols[sym] = LineageExpr(expr=sym, sources={bref})
            return

        if ntype in {"TableWriter","TableFinish","TableWriterNode"} or "TableWriter" in ntype:
            tmeta = node.get("table") or node.get("target") or node.get("targetTable")
            db, tbl = extract_table_name(tmeta) if tmeta else (None, None)
            if not tbl: tbl = "__UNKNOWN_TARGET__"
            colnames = []
            if isinstance(node.get("columnNames"), list):
                colnames = [str(x) for x in node["columnNames"]]
            elif isinstance(node.get("columns"), list):
                for it in node["columns"]:
                    if isinstance(it, dict):
                        name = it.get("name") or it.get("columnName")
                        if name: colnames.append(str(name))
            chs = []
            for k in ["source","sources","children"]:
                v = node.get(k)
                if isinstance(v, list): chs = v; break
                if isinstance(v, dict): chs = [v]; break
            child = chs[0] if chs else None
            child_outputs = get_output_symbols(child) if child else []
            if not colnames and child_outputs:
                colnames = [f"col_{i+1}" for i in range(len(child_outputs))]
            for i, sym in enumerate(child_outputs):
                tgt_col = colnames[i] if i < len(colnames) else f"col_{i+1}"
                self.targets.append((db, tbl, tgt_col, sym))
            return

        amap = get_assignment_map(node)
        if amap:
            for sym, expr in amap.items():
                deps = [tok for tok in tokenize_symbols(expr) if tok in self.symbols]
                srcs = set()
                for d in deps:
                    srcs |= self.symbols[d].sources
                if not deps and sym in self.symbols:
                    srcs |= self.symbols[sym].sources
                prev = self.symbols.get(sym, LineageExpr())
                self.symbols[sym] = LineageExpr(expr=expr or prev.expr or sym, sources=srcs or prev.sources)
            return

        outs = get_output_symbols(node)
        if outs:
            for sym in outs:
                if sym not in self.symbols:
                    self.symbols[sym] = LineageExpr(expr=sym, sources=self.symbols.get(sym, LineageExpr()).sources)

    def finalize_targets_from_root(self, root: Dict[str, Any]):
        if self.targets: return
        outs = get_output_symbols(root)
        names = None
        cand = root.get("fieldNames") or root.get("columnNames") or root.get("names")
        if isinstance(cand, list) and len(cand) == len(outs): names = [str(x) for x in cand]
        if not names: names = outs
        for sym, name in zip(outs, names):
            self.targets.append((None, "__RESULT__", name or sym, sym))

    def emit_rows(self) -> List[Dict[str, str]]:
        rows = []
        for (tdb, ttbl, tcol, sym) in self.targets:
            lexpr = self.symbols.get(sym, LineageExpr(expr=sym, sources=set()))
            if not lexpr.sources:
                rows.append({
                    "source_database": "",
                    "source_table": "",
                    "source_column": "",
                    "target_database": (tdb or ""),
                    "target_table": ttbl,
                    "target_column": tcol,
                    "transformation": lexpr.expr or sym,
                    "label": classify_label(lexpr.expr or sym)
                })
                continue
            for bref in sorted(lexpr.sources, key=lambda b: ((b.database or ""), b.table, b.column)):
                rows.append({
                    "source_database": (bref.database or ""),
                    "source_table": bref.table,
                    "source_column": bref.column,
                    "target_database": (tdb or ""),
                    "target_table": ttbl,
                    "target_column": tcol,
                    "transformation": lexpr.expr or sym,
                    "label": classify_label(lexpr.expr or sym)
                })
        return rows

def parse_args():
    import argparse
    ap = argparse.ArgumentParser(description="Build column-level lineage from Athena EXPLAIN (FORMAT JSON) plan.")
    ap.add_argument("--plan", required=True, help="Path to EXPLAIN JSON file")
    ap.add_argument("--out", required=True, help="Output CSV path")
    return ap.parse_args()

def main():
    args = parse_args()
    with open(args.plan, "r", encoding="utf-8") as f:
        j = json.load(f)
    roots = find_plan_roots(j)
    if not roots:
        warn("Could not find plan root. Ensure EXPLAIN (FORMAT JSON) was used.")
        sys.exit(2)
    b = LineageBuilder()
    for r in roots:
        b.visit(r)
    b.finalize_targets_from_root(roots[0])
    rows = b.emit_rows()
    with open(args.out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=[
            "source_database","source_table","source_column",
            "target_database","target_table","target_column",
            "transformation","label"
        ])
        w.writeheader()
        for r in rows:
            w.writerow(r)
    info(f"Wrote {len(rows)} mappings to {args.out}")

if __name__ == "__main__":
    main()
