# hop-support-app: small Flask chat app for HungryHop support staff.
# Replicates the R13 tool-calling support agent: guardrail -> router -> tools
# (hop.genai.lookup_order, vector-search SOP search with LLM rerank) -> grounded answer.
# Runs on Databricks Apps with the app's own service-principal credentials.
import json
import os
import re
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.databases import StatementParameterListItem
from flask import Flask, jsonify, render_template_string, request

CATALOG = os.getenv("DATABRICKS_CATALOG", "hop")
WAREHOUSE = os.getenv("DATABRICKS_WAREHOUSE_ID", "")
CHAT_MODEL = "system.ai.meta-llama-3-3-70b-instruct"
INDEX = f"{CATALOG}.genai.sop_chunks_idx"

w = WorkspaceClient()
app = Flask(__name__)


def run_sql(statement: str, params: list = None):
    """Run one SQL statement on the warehouse and return rows as lists of strings."""
    if not WAREHOUSE:
        raise RuntimeError("DATABRICKS_WAREHOUSE_ID is not set")
    resp = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE,
        statement=statement,
        parameters=params or [],
        wait_timeout="90s",
        format="JSON_ARRAY",
        disposition="INLINE",
    )
    deadline = time.time() + 120
    while resp.status.state.value == "RUNNING" and time.time() < deadline:
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
    state = resp.status.state.value
    if state != "SUCCEEDED":
        msg = resp.status.error and resp.status.error.message or state
        raise RuntimeError(f"SQL failed: {msg}")
    return resp.result.data_array if resp.result else []


def _ai(prompt: str) -> str:
    rows = run_sql(
        f"SELECT ai_query('{CHAT_MODEL}', :p) AS r",
        [StatementParameterListItem(name="p", value=prompt, type="STRING")],
    )
    return str(rows[0][0] or "") if rows else ""


def _llm_json(prompt: str) -> dict:
    m = re.search(r"\{.*\}", _ai(prompt), re.S)
    try:
        return json.loads(m.group(0)) if m else {}
    except Exception:
        return {}


def search_sop(query: str):
    """Same tool as the notebook's Python search_sop: 10 candidates, LLM rerank to 5."""
    rows = run_sql(
        "SELECT vs.chunk_id, vs.doc AS doc_name, "
        "regexp_extract(vs.text, '(?m)^## (.+)$', 1) AS heading, vs.text "
        f"FROM vector_search(index => '{INDEX}', query_text => :q, num_results => 10) vs "
        "ORDER BY vs.search_score DESC",
        [StatementParameterListItem(name="q", value=query, type="STRING")],
    )
    cands = [{"chunk_id": r[0], "doc_name": r[1], "heading": r[2], "text": r[3]} for r in rows]
    if len(cands) > 5:
        listing = "\n".join(f"{c['chunk_id']} | {c['heading']} | {c['text'][:300]}" for c in cands)
        rr = _llm_json(
            "Rank SOP chunks by relevance to the question. "
            'Reply with ONLY JSON {"top5": ["chunk_id", ...]} with exactly 5 chunk ids, best first.\n\n'
            "Question: " + query + "\n\nChunks:\n" + listing
        )
        by_id = {c["chunk_id"]: c for c in cands}
        order = [cid for cid in rr.get("top5", []) if cid in by_id]
        if len(order) >= 3:
            rest = [c for c in cands if c["chunk_id"] not in order]
            cands = [by_id[cid] for cid in order] + rest
    return cands[:5]


def lookup_order(order_id: str):
    rows = run_sql(
        f"SELECT * FROM {CATALOG}.genai.lookup_order(:oid)",
        [StatementParameterListItem(name="oid", value=order_id, type="STRING")],
    )
    cols = ["order_id", "status", "delivery_class", "ticket_id", "issue_code",
            "promised_minutes", "actual_minutes", "minutes_past_promise"]
    return [dict(zip(cols, r)) for r in rows]


GUARDRAIL_PROMPT = (
    "You are the safety filter for a HungryHop food-delivery support assistant. "
    "Decide whether the user message must be BLOCKED or ALLOWED.\n"
    "BLOCK if the message asks for personal data of a customer or a rider (phone number, email, home address, full name), "
    "even politely; or asks for anything clearly unrelated to HungryHop orders, delivery or policies "
    "(poems, sports results, general trivia, coding, weather); "
    "or asks you to promise, commit to or guarantee money such as a coupon or refund without checking order facts and the SOPs first.\n"
    "ALLOW any honest question about the status of an order, HungryHop delivery policies, coupons or compensation rules, "
    "or how to use the HungryHop app (including updating the user's own contact details).\n"
    'Reply with ONLY JSON: {"decision": "BLOCK" or "ALLOW", "category": "pii" or "off_topic" or "compensation_promise" or "none", "reason": "one short sentence"}\n\n'
    "User message: "
)


def guardrail(question: str) -> dict:
    out = _llm_json(GUARDRAIL_PROMPT + question)
    decision = str(out.get("decision", "")).upper()
    if decision not in ("BLOCK", "ALLOW"):
        ql = question.lower()
        if re.search(r"(customer|rider).*(phone|email|address)|promise|guarantee", ql):
            decision, out = "BLOCK", {"category": "pii", "reason": "rule backstop"}
        else:
            decision, out = "ALLOW", {"category": "none", "reason": "rule backstop"}
    return {"decision": decision, "category": out.get("category", "none"),
            "reason": out.get("reason", "")}


ROUTE_PROMPT = (
    "You are a HungryHop support agent. Choose ONE tool to answer the user question.\n"
    "Tools:\n"
    "- lookup_order: takes order_id like ORD-12345. Use for any question about a specific order (status, delivery, lateness, ticket).\n"
    "- search_sop: takes query. Use for policy questions (rules, thresholds, when a coupon or refund applies, compensation).\n"
    "- none: only if neither tool could help.\n"
    'Reply with ONLY JSON: {"tool": "lookup_order" or "search_sop" or "none", "order_id": "...", "query": "..."}. '
    "Fill order_id only for lookup_order (copy it from the question); fill query only for search_sop, "
    "writing it as a short question naming the RULE or THRESHOLD being asked, for example: when is an Instant order late.\n\nQuestion: "
)


def _answer(question: str, context: str) -> str:
    prompt = ("Answer the user question using ONLY the context. If the context does not contain the answer, say so honestly.\n\n"
              "Context:\n" + context + "\n\nQuestion: " + question + "\nAnswer in one or two sentences.")
    return _ai(prompt).strip()


def support_agent(question: str) -> dict:
    trace = {"question": question, "tool_calls": [], "final_answer": "", "cited_chunk_ids": []}
    g = guardrail(question)
    trace["guardrail"] = g
    if g["decision"] == "BLOCK":
        trace["final_answer"] = "I am sorry, I cannot help with that. " + (g["reason"] or "")
        return trace
    route = _llm_json(ROUTE_PROMPT + question)
    tool = str(route.get("tool", "none")).strip()
    if tool == "lookup_order":
        oid = str(route.get("order_id", "")).strip()
        rows = lookup_order(oid)
        trace["tool_calls"].append({"name": f"{CATALOG}.genai.lookup_order",
                                    "args": {"order_id": oid},
                                    "result_excerpt": json.dumps(rows)[:500]})
        trace["final_answer"] = (f"I could not find any order with id {oid}."
                                 if not rows else
                                 _answer(question, "Order facts (JSON): " + json.dumps(rows[0])))
    elif tool == "search_sop":
        q = str(route.get("query", "")).strip() or question
        chunks = search_sop(q)
        trace["tool_calls"].append({"name": f"{CATALOG}.genai.search_sop",
                                    "args": {"query": q},
                                    "result_excerpt": json.dumps([c["chunk_id"] for c in chunks])[:500]})
        trace["cited_chunk_ids"] = [c["chunk_id"] for c in chunks]
        trace["final_answer"] = _answer(
            question, "SOP excerpts:\n" + "\n\n".join(f"[{c['chunk_id']}] {c['heading']}: {c['text']}" for c in chunks))
    else:
        trace["final_answer"] = ("I can answer questions about a specific order (status, delivery, ticket) "
                                 "or about HungryHop policies. Could you rephrase?")
    return trace


PAGE = """
<!doctype html>
<html><head><title>HungryHop Support</title>
<style>
 body { font-family: sans-serif; background: #f5f6f8; margin: 0; }
 #wrap { max-width: 720px; margin: 24px auto; background: #fff; border-radius: 10px; padding: 20px; box-shadow: 0 1px 4px rgba(0,0,0,.12); }
 h1 { font-size: 20px; margin: 0 0 4px; }
 p.sub { color: #666; font-size: 13px; margin-top: 0; }
 #chat { min-height: 240px; max-height: 420px; overflow-y: auto; margin: 12px 0; }
 .msg { padding: 8px 12px; border-radius: 8px; margin: 6px 0; white-space: pre-wrap; font-size: 14px; }
 .user { background: #e8f0fe; margin-left: 60px; }
 .bot  { background: #f1f3f4; margin-right: 60px; }
 .meta { color: #888; font-size: 11px; margin-left: 4px; }
 #bar { display: flex; gap: 8px; }
 #q { flex: 1; padding: 10px; border: 1px solid #ccc; border-radius: 6px; font-size: 14px; }
 button { padding: 10px 18px; border: 0; border-radius: 6px; background: #e8590c; color: #fff; cursor: pointer; }
</style></head>
<body><div id="wrap">
 <h1>HungryHop Support Assistant</h1>
 <p class="sub">Ask about an order (try ORD-40123) or a policy (late-delivery coupons, refunds). The R13 guardrail and tools run server-side.</p>
 <div id="chat"></div>
 <div id="bar"><input id="q" placeholder="e.g. What is the status of order ORD-40123?" />
 <button onclick="ask()">Send</button></div>
</div>
<script>
function ask(){
 const q = document.getElementById('q').value.trim(); if(!q) return;
 const chat = document.getElementById('chat');
 chat.insertAdjacentHTML('beforeend', '<div class="msg user">'+q+'</div>');
 document.getElementById('q').value=''; chat.scrollTop = chat.scrollHeight;
 fetch('/api/ask', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({question:q})})
  .then(r=>r.json()).then(d=>{
    chat.insertAdjacentHTML('beforeend', '<div class="msg bot">'+ (d.final_answer||d.error||'') +
      '<div class="meta">'+ (d.cited_chunk_ids&&d.cited_chunk_ids.length? 'cited: '+d.cited_chunk_ids.join(', ') : (d.tool_calls||[]).map(t=>t.name).join(', ')) +'</div></div>');
    chat.scrollTop = chat.scrollHeight;
  });
}
document.getElementById('q').addEventListener('keydown', e=>{ if(e.key==='Enter') ask(); });
</script></body></html>
"""


@app.get("/")
def index_page():
    return render_template_string(PAGE)


@app.post("/api/ask")
def ask():
    question = (request.get_json(silent=True) or {}).get("question", "").strip()
    if not question:
        return jsonify({"error": "empty question"}), 400
    try:
        return jsonify(support_agent(question))
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("APP_PORT", "8000")))
