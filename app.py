"""Minimal search UI for the Neo4j video graph.

Run with:  streamlit run app.py
Needs NEO4J_URI, NEO4J_USERNAME and NEO4J_PASSWORD in .env (see ingest_neo4j.py).
"""

from __future__ import annotations

from time import perf_counter

import pandas as pd
import streamlit as st
from neo4j import GraphDatabase, RoutingControl

from ingest_neo4j import connection_settings

SORT_FIELDS = {"Views": "v.views", "Rating": "v.rate", "PageRank": "v.pagerank"}

SEARCH = """
MATCH (v:Video)
WHERE ($id IS NULL OR v.id = $id)
  AND ($category IS NULL OR v.category = $category)
  AND ($uploader IS NULL OR toLower(v.uploader) CONTAINS toLower($uploader))
  AND v.views >= $min_views
  AND ($max_views IS NULL OR v.views <= $max_views)
RETURN v.id AS id, v.uploader AS uploader, v.category AS category,
       v.views AS views, v.rate AS rate, v.length AS length, v.pagerank AS pagerank
ORDER BY coalesce({sort}, -1) DESC
LIMIT $limit
"""
CATEGORIES = "MATCH (v:Video) RETURN DISTINCT v.category AS category ORDER BY category"
RELATED = """
MATCH (:Video {id: $id})-[:RELATED_TO]->(r:Video)
RETURN r.id AS id, r.category AS category, r.views AS views, r.rate AS rate
ORDER BY r.views DESC
"""
RECOMMENDED = """
MATCH (v:Video {id: $id})
WITH coalesce(v.m3_recommended_ids, []) AS ids,
     coalesce(v.m3_recommendation_support, []) AS support
UNWIND range(0, size(ids) - 1) AS i
OPTIONAL MATCH (r:Video {id: ids[i]})
RETURN i + 1 AS rank, ids[i] AS id, support[i] AS support,
       r.category AS category, r.views AS views
"""


@st.cache_resource
def get_driver():
    try:
        import truststore  # Aura on Windows needs the system certificate store

        truststore.inject_into_ssl()
    except ImportError:
        pass
    uri, auth, database = connection_settings()
    driver = GraphDatabase.driver(uri, auth=auth, connection_timeout=30)
    driver.verify_connectivity()
    return driver, database


def run(query, **params):
    driver, database = get_driver()
    started = perf_counter()
    records, _, keys = driver.execute_query(
        query, params, database_=database, routing_=RoutingControl.READ
    )
    elapsed_ms = (perf_counter() - started) * 1000
    return pd.DataFrame([r.values() for r in records], columns=keys), elapsed_ms


@st.cache_data(ttl=3600)
def categories():
    return run(CATEGORIES)[0]["category"].dropna().tolist()


st.set_page_config(page_title="Video Graph Search", layout="wide")
st.title("Video Graph Search")

try:
    get_driver()
except Exception as exc:
    st.error(f"Could not connect to Neo4j: {exc}")
    st.stop()

# --- Inputs ---
with st.sidebar:
    st.header("Search")
    video_id = st.text_input("Video ID (exact)").strip()
    category = st.selectbox("Category", ["Any", *categories()])
    uploader = st.text_input("Uploader contains").strip()
    min_views = st.number_input("Min views", min_value=0, value=0, step=1000)
    max_views = st.number_input("Max views (0 = no limit)", min_value=0, value=0, step=1000)
    sort = st.selectbox("Sort by", list(SORT_FIELDS))
    limit = st.slider("Max results", 10, 500, 50, step=10)

# --- Query ---
results, elapsed_ms = run(
    SEARCH.replace("{sort}", SORT_FIELDS[sort]),
    id=video_id or None,
    category=None if category == "Any" else category,
    uploader=uploader or None,
    min_views=int(min_views),
    max_views=int(max_views) or None,
    limit=limit,
)

# --- Outputs ---
left, right = st.columns(2)
left.metric("Results", len(results))
right.metric("Query time", f"{elapsed_ms:.0f} ms")

if results.empty:
    st.info("No videos match these filters.")
    st.stop()

st.dataframe(results, hide_index=True)

chart_left, chart_right = st.columns(2)
with chart_left:
    st.subheader(f"Top results by {sort.lower()}")
    st.bar_chart(results.head(25), x="id", y=SORT_FIELDS[sort].split(".")[1], sort=False)
with chart_right:
    st.subheader("Results by category")
    st.bar_chart(results["category"].value_counts(), sort=False)

if len(results) == 1:
    selected = results.iloc[0]["id"]
    related, _ = run(RELATED, id=selected)
    recommended, _ = run(RECOMMENDED, id=selected)
    rel_col, rec_col = st.columns(2)
    with rel_col:
        st.subheader(f"Related videos ({len(related)})")
        st.dataframe(related, hide_index=True)
    with rec_col:
        st.subheader(f"Recommendations ({len(recommended)})")
        st.dataframe(recommended, hide_index=True)
