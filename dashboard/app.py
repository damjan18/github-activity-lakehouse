import os
import altair as alt

import duckdb
import streamlit as st

LAKE_PATH = os.environ.get("LAKE_PATH", "/lake")
REPO_DAILY = f"{LAKE_PATH}/gold/repo_activity_daily/*/*.parquet"
HOURLY = f"{LAKE_PATH}/gold/activity_hourly/*/*.parquet"

st.set_page_config(page_title="GitHub Activity Lakehouse", layout="wide")


@st.cache_data(ttl=300)
def query(sql):
    with duckdb.connect() as con:
        return con.execute(sql).df()


def table(path):
    # date= folders become a column
    return f"read_parquet('{path}', hive_partitioning = true)"


st.title("GitHub Activity Lakehouse")
st.caption("Public GitHub events from GH Archive, processed hourly with Airflow and Spark.")

dates = query(f"select distinct date from {table(HOURLY)} order by date desc")
if dates.empty:
    st.warning("No gold data yet. Run the pipeline first.")
    st.stop()

selected = st.sidebar.selectbox("Date (UTC)", dates["date"].astype(str).tolist())

totals = query(f"""
    select
        sum(events) as events,
        sum(events) filter (where is_bot) as bot_events,
        count(distinct hour) as hours
    from {table(HOURLY)}
    where date = '{selected}'
""").iloc[0]

repo_totals = query(f"""
    select
        count(*) as repos,
        sum(stars) as stars,
        sum(prs_merged) as prs_merged
    from {table(REPO_DAILY)}
    where date = '{selected}'
""").iloc[0]

st.sidebar.write(f"Hours loaded for this date: {int(totals['hours'])} of 24")

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Events", f"{int(totals['events']):,}")
c2.metric("Bot share", f"{totals['bot_events'] / totals['events']:.1%}")
c3.metric("Active repos", f"{int(repo_totals['repos']):,}")
c4.metric("Stars given", f"{int(repo_totals['stars']):,}")
c5.metric("PRs merged", f"{int(repo_totals['prs_merged']):,}")

left, right = st.columns(2)

with left:
    st.subheader("Events per hour (UTC)")
    hourly = query(f"""
        select
            hour,
            case when is_bot then 'Bots' else 'Humans' end as actor,
            sum(events)::bigint as events
        from {table(HOURLY)}
        where date = '{selected}'
        group by all
        order by hour
    """)
    st.altair_chart(
        alt.Chart(hourly).mark_bar().encode(
            x=alt.X("hour:O", title="Hour (UTC)", axis=alt.Axis(labelAngle=0)),
            y=alt.Y("events:Q", title="Events", stack="zero"),
            color=alt.Color("actor:N", title=None, legend=alt.Legend(orient="top")),
            tooltip=["hour", "actor", "events"],
        ).properties(height=340)
    )

with right:
    st.subheader("Events by type")
    by_type = query(f"""
        select event_type, sum(events)::bigint as events
        from {table(HOURLY)}
        where date = '{selected}'
        group by all
    """)
    st.altair_chart(
        alt.Chart(by_type).mark_bar().encode(
            x=alt.X("events:Q", title="Events"),
            y=alt.Y("event_type:N", sort="-x", title=None),
            tooltip=["event_type", "events"],
        ).properties(height=340)
    )

st.subheader("Top repositories")
rankings = {
    "Most stars": "stars",
    "Most merged PRs": "prs_merged",
    "Most human contributors": "human_contributors",
}
for tab, column in zip(st.tabs(list(rankings)), rankings.values()):
    with tab:
        top = query(f"""
            select repo_name, stars, forks, prs_merged, issues_opened,
                   human_contributors, bot_events
            from {table(REPO_DAILY)}
            where date = '{selected}' and {column} > 0
            order by {column} desc, total_events desc
            limit 15
        """)
        st.dataframe(top, hide_index=True)

st.caption(
    "Since 2025 the GitHub Events API no longer returns push events or commit "
    "details, and GH Archive captures fewer events than before. Counts here "
    "reflect what the public event stream still contains."
)