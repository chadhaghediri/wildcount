import csv
import datetime as dt
import hmac
import io
import json
import os

import pandas as pd
import plotly.express as px
import pyarrow.parquet as pq
import requests
import streamlit as st

NAMENODE = "http://namenode:9870"
WEBHDFS = NAMENODE + "/webhdfs/v1"
YARN = "http://resourcemanager:8088"
SPARK = "http://spark-master:8080"
LAKE = "/wildcount"

# prices given by the project brief
PRICE_STORAGE_TB_MONTH = 20.0   # EUR per TB per month
PRICE_SCAN_TB = 5.0             # EUR per TB scanned
PRICE_NODE_HOUR = 0.25          # EUR per node per hour

st.set_page_config(page_title="WildCount", layout="wide")


# =====================================================================
# data access
# =====================================================================
def hdfs_get(path, op):
    r = requests.get(f"{WEBHDFS}{path}", params={"op": op}, timeout=60)
    r.raise_for_status()
    return r


def get_json(url, **params):
    r = requests.get(url, params=params or None, timeout=20)
    r.raise_for_status()
    return r.json()


@st.cache_data(ttl=300)
def load_gold(name):
    base = f"{LAKE}/gold/{name}"
    files = hdfs_get(base, "LISTSTATUS").json()["FileStatuses"]["FileStatus"]
    frames = []
    for f in files:
        if f["pathSuffix"].endswith(".parquet"):
            raw = hdfs_get(f"{base}/{f['pathSuffix']}", "OPEN").content
            frames.append(pq.read_table(io.BytesIO(raw)).to_pandas())
    return pd.concat(frames, ignore_index=True)


@st.cache_data(ttl=300)
def load_parks():
    return pd.read_csv(io.BytesIO(hdfs_get(f"{LAKE}/raw/dims/parks.csv", "OPEN").content))


# =====================================================================
# authentication and access log
# =====================================================================
# user name -> (name of the environment variable holding the password, role)
USERS = {
    "analyst": ("ANALYST_PASSWORD", "analyst"),
    "steward": ("GOVERNANCE_PASSWORD", "governance"),
}


@st.cache_resource
def access_log():
    return []


def log_event(user, role, event):
    entry = {"time_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
             "user": user, "role": role, "event": event}
    access_log().append(entry)
    try:
        with open("/tmp/access_log.csv", "a", newline="") as f:
            csv.writer(f).writerow(entry.values())
    except OSError:
        pass


def login_screen():
    st.title("WildCount")
    st.subheader("Sign in")
    with st.form("login"):
        user = st.text_input("User")
        pwd = st.text_input("Password", type="password")
        submitted = st.form_submit_button("Sign in")
    if submitted:
        env_name, role = USERS.get(user, (None, None))
        expected = os.environ.get(env_name, "") if env_name else ""
        if expected and hmac.compare_digest(pwd.encode(), expected.encode()):
            st.session_state["user"] = user
            st.session_state["role"] = role
            log_event(user, role, "login ok")
            st.rerun()
        else:
            log_event(user or "(empty)", "-", "login failed")
            st.error("Wrong user or password.")
    st.stop()


# =====================================================================
# page 1: analytics
# =====================================================================
def analytics_page():
    parks = load_parks()
    labels = dict(zip(parks["park_id"], parks["park_id"] + " - " + parks["park_name"]))

    st.sidebar.header("Filters")
    park = st.sidebar.selectbox(
        "Protected area", ["ALL"] + sorted(labels),
        format_func=lambda p: "All parks" if p == "ALL" else labels[p])
    years = sorted(int(y) for y in load_gold("kpi_year")["year"])
    year = st.sidebar.selectbox("Year", ["All years"] + years)
    cats = st.sidebar.multiselect(
        "IUCN category (species chart and map)", ["CR", "EN", "VU"], default=["CR", "EN", "VU"])

    st.title("WildCount: biodiversity observations in protected areas")
    st.caption("Tunisia, 2015-2025. All figures are read from the gold zone in HDFS.")

    def kpi_row():
        if park == "ALL" and year == "All years":
            df = load_gold("kpi_total")
        elif park == "ALL":
            df = load_gold("kpi_year")
            df = df[df["year"] == year]
        elif year == "All years":
            df = load_gold("kpi_park")
            df = df[df["park_id"] == park]
        else:
            df = load_gold("kpi_park_year")
            df = df[(df["park_id"] == park) & (df["year"] == year)]
        return df.iloc[0] if len(df) else None

    k = kpi_row()
    if k is None:
        st.warning("No data for this selection.")
        st.stop()

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Observations", f"{int(k['observations']):,}")
    c2.metric("Threatened sightings (CR/EN/VU)", f"{int(k['threatened_sightings']):,}")
    c3.metric("Species richness (distinct species)", f"{int(k['species_richness']):,}")
    c4.metric("Observers (distinct, known)", f"{int(k['observers']):,}")
    st.caption("Richness and observers are distinct counts: each figure is computed by Spark at its own "
               "level and is never summed across parks or years. Source: jobs kpis.py and gold.py.")

    # ---- row 1: trends
    if park == "ALL":
        trend = load_gold("kpi_year")
        trend_src = "gold/kpi_year (job gold.py)"
    else:
        trend = load_gold("kpi_park_year")
        trend = trend[trend["park_id"] == park]
        trend_src = "gold/kpi_park_year (job kpis.py)"
    trend = trend.sort_values("year")
    scope = "all parks" if park == "ALL" else labels[park]

    left, right = st.columns(2)
    with left:
        fig = px.bar(trend, x="year", y="observations",
                     title=f"Observations per year ({scope})",
                     labels={"year": "Year", "observations": "Observations (count)"})
        st.plotly_chart(fig)
        st.caption(f"Source: {trend_src}")
    with right:
        fig = px.line(trend, x="year", y="species_richness", markers=True,
                      title=f"Species richness per year ({scope})",
                      labels={"year": "Year", "species_richness": "Distinct species (count)"})
        st.plotly_chart(fig)
        st.caption(f"Source: {trend_src}")

    # ---- row 2: parks and seasons
    if year == "All years":
        by_park = load_gold("kpi_park")
        ptitle = "all years"
        psrc = "gold/kpi_park (job kpis.py)"
    else:
        by_park = load_gold("kpi_park_year")
        by_park = by_park[by_park["year"] == year]
        ptitle = str(year)
        psrc = "gold/kpi_park_year (job kpis.py)"
    by_park = by_park.assign(park=by_park["park_id"].map(labels)).sort_values("species_richness")

    left, right = st.columns(2)
    with left:
        fig = px.bar(by_park, x="species_richness", y="park", orientation="h",
                     title=f"Species richness per park ({ptitle})",
                     labels={"species_richness": "Distinct species (count)", "park": ""})
        st.plotly_chart(fig)
        st.caption(f"Source: {psrc}")
    with right:
        months = load_gold("kpi_month")
        months = months[months["park_id"] == park].sort_values("month")
        fig = px.bar(months, x="month", y="observations",
                     title=f"Observations per month, all years ({scope})",
                     labels={"month": "Month (1-12)", "observations": "Observations (count)"})
        fig.update_xaxes(dtick=1)
        st.plotly_chart(fig)
        st.caption("Source: gold/kpi_month (job gold.py). Not filtered by year.")

    # ---- row 3: classes and observers
    left, right = st.columns(2)
    with left:
        classes = load_gold("kpi_class")
        classes = classes[classes["park_id"] == park].nlargest(10, "observations")
        fig = px.bar(classes, x="observations", y="class_name", orientation="h",
                     title=f"Top 10 taxonomic classes ({scope})",
                     labels={"observations": "Observations (count)", "class_name": "Class"})
        fig.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig)
        st.caption("Source: gold/kpi_class (job gold.py). Not filtered by year.")
    with right:
        otypes = load_gold("kpi_observer_type")
        otypes = otypes[otypes["park_id"] == park]
        fig = px.pie(otypes, names="observer_type", values="observations",
                     title=f"Share of observations by observer type ({scope})")
        st.plotly_chart(fig)
        st.caption("Source: gold/kpi_observer_type (job gold.py). Only the type is stored, never the observer.")

    # ---- row 4: threatened species and map
    left, right = st.columns(2)
    with left:
        ts = load_gold("threatened_species")
        ts = ts[ts["iucn_category"].isin(cats)]
        if park != "ALL":
            ts = ts[ts["park_id"] == park]
        ts = (ts.groupby(["species", "iucn_category"], as_index=False)["sightings"].sum()
                .nlargest(10, "sightings"))
        fig = px.bar(ts, x="sightings", y="species", color="iucn_category", orientation="h",
                     title=f"Most sighted threatened species ({scope})",
                     labels={"sightings": "Sightings (count)", "species": "", "iucn_category": "IUCN"})
        fig.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig)
        st.caption("Source: gold/threatened_species (job gold.py). Not filtered by year.")
    with right:
        grid = load_gold("threatened_grid")
        grid = grid[grid["iucn_category"].isin(cats)]
        if park != "ALL":
            grid = grid[grid["park_id"] == park]
        grid = grid.groupby(["grid_lat", "grid_lon"], as_index=False)["sightings"].sum()
        if grid.empty:
            st.info("No threatened-species sightings for this selection.")
        else:
            centre = {"lat": float(grid["grid_lat"].mean()), "lon": float(grid["grid_lon"].mean())}
            fig = px.scatter_map(grid, lat="grid_lat", lon="grid_lon", size="sightings",
                                 color="sightings", size_max=25, center=centre,
                                 zoom=5 if park == "ALL" else 8, map_style="open-street-map",
                                 title="Threatened species sightings on a 0.1 degree grid (about 11 km)",
                                 labels={"sightings": "Sightings (count)"})
            st.plotly_chart(fig)
        st.caption("Source: gold/threatened_grid (job gold.py). Locations are rounded; exact coordinates "
                   "are not stored in the gold zone.")


# =====================================================================
# page 2: governance (role governance only)
# =====================================================================
def governance_page():
    # the role is checked again here, not only in the menu
    if st.session_state.get("role") != "governance":
        log_event(st.session_state.get("user", "?"), st.session_state.get("role", "?"),
                  "DENIED governance page")
        st.error("Access denied: this page is reserved for the governance role.")
        st.stop()

    st.title("Governance")
    st.caption("Data quality, platform health, cost and access. Figures are read live from the cluster.")

    # ---------------- 1. data quality ----------------
    st.header("1. Data quality")
    try:
        dq = load_gold("dq_run").dropna(subset=["staged"]).sort_values("run_ts").iloc[-1]
        reasons = load_gold("dq_reasons")
        staged, loaded, rejected = int(dq["staged"]), int(dq["loaded"]), int(dq["rejected"])
        a, b, c, d = st.columns(4)
        a.metric("Rows staged (raw)", f"{staged:,}")
        b.metric("Rows loaded (clean)", f"{loaded:,}")
        c.metric("Rows rejected", f"{rejected:,}")
        d.metric("Rejection rate", f"{100 * rejected / staged:.2f} %")
        if staged == loaded + rejected:
            st.success(f"Reconciled: {staged:,} staged = {loaded:,} loaded + {rejected:,} rejected")
        else:
            st.error("NOT reconciled: rows were lost or duplicated")
        fig = px.bar(reasons.sort_values("count"), x="count", y="reject_reason", orientation="h",
                     title="Rejected rows by reason",
                     labels={"count": "Rows (count)", "reject_reason": "Reason"})
        st.plotly_chart(fig)
        st.caption(f"Last ELT run: {dq['run_ts']} (container clock). "
                   "Source: gold/dq_run and gold/dq_reasons (job elt.py).")
    except Exception as e:
        st.warning(f"Data-quality tables unavailable: {e}")

    # ---------------- 2. cluster health ----------------
    st.header("2. Cluster health (NameNode)")
    try:
        state = get_json(NAMENODE + "/jmx", qry="Hadoop:service=NameNode,name=FSNamesystemState")["beans"][0]
        fsn = get_json(NAMENODE + "/jmx", qry="Hadoop:service=NameNode,name=FSNamesystem")["beans"][0]
        live = state.get("NumLiveDataNodes")
        dead = state.get("NumDeadDataNodes")
        under = state.get("UnderReplicatedBlocks", fsn.get("UnderReplicatedBlocks"))
        missing = fsn.get("MissingBlocks")
        corrupt = fsn.get("CorruptBlocks")
        cap_total = state.get("CapacityTotal") or 0
        cap_used = state.get("CapacityUsed") or 0
        a, b, c, d, e = st.columns(5)
        a.metric("Live DataNodes", live)
        b.metric("Dead DataNodes", dead)
        c.metric("Under-replicated blocks", under)
        d.metric("Missing / corrupt blocks", f"{missing} / {corrupt}")
        e.metric("HDFS used", f"{cap_used / 1e9:.2f} GB of {cap_total / 1e9:.0f} GB")
        if dead == 0 and under == 0 and not missing and not corrupt:
            st.success("HDFS is healthy: all DataNodes alive, every block has its replicas.")
        else:
            st.warning("HDFS needs attention: see the figures above.")
        try:
            nodes = json.loads(get_json(NAMENODE + "/jmx", qry="Hadoop:service=NameNode,name=NameNodeInfo")
                               ["beans"][0]["LiveNodes"])
            rows = [{"DataNode": n,
                     "blocks": v.get("numBlocks"),
                     "used (MB)": round((v.get("usedSpace") or 0) / 1e6, 1),
                     "last contact (s)": v.get("lastContact")} for n, v in nodes.items()]
            st.dataframe(pd.DataFrame(rows), hide_index=True)
        except Exception:
            pass
        with st.expander("Raw NameNode metrics (FSNamesystemState)"):
            st.json(state)
        st.caption("Source: NameNode web interface, http://namenode:9870/jmx")
    except Exception as e:
        st.warning(f"NameNode metrics unavailable: {e}")

    # ---------------- 3. resources ----------------
    st.header("3. Compute resources")
    left, right = st.columns(2)
    with left:
        st.subheader("Spark standalone")
        try:
            sp = get_json(SPARK + "/json/")
            workers = [w for w in sp.get("workers", []) if w.get("state") == "ALIVE"]
            a, b, c = st.columns(3)
            a.metric("Status", sp.get("status"))
            b.metric("Workers alive", len(workers))
            c.metric("Cores used / total", f"{sp.get('coresused')} / {sp.get('cores')}")
            st.metric("Memory used / total (MB)", f"{sp.get('memoryused')} / {sp.get('memory')}")
            st.caption(f"Applications completed: {len(sp.get('completedapps', []))}. Source: Spark master.")
        except Exception as e:
            st.warning(f"Spark master unavailable: {e}")
    with right:
        st.subheader("YARN (MapReduce)")
        try:
            ym = get_json(YARN + "/ws/v1/cluster/metrics")["clusterMetrics"]
            a, b, c = st.columns(3)
            a.metric("Active nodes", ym.get("activeNodes"))
            b.metric("Apps completed", ym.get("appsCompleted"))
            c.metric("Apps failed", ym.get("appsFailed"))
            st.metric("Memory allocated / total (MB)", f"{ym.get('allocatedMB')} / {ym.get('totalMB')}")
            st.caption("Source: ResourceManager, http://resourcemanager:8088")
        except Exception as e:
            st.warning(f"ResourceManager unavailable: {e}")

    # ---------------- 4. Spark vs MapReduce ----------------
    st.header("4. Cross-check: Spark vs MapReduce")
    try:
        files = hdfs_get(f"{LAKE}/mr_out", "LISTSTATUS").json()["FileStatuses"]["FileStatus"]
        rows = []
        for f in files:
            if f["pathSuffix"].startswith("part-"):
                text = hdfs_get(f"{LAKE}/mr_out/{f['pathSuffix']}", "OPEN").content.decode()
                for line in text.splitlines():
                    parts = line.split()
                    if len(parts) == 2:
                        rows.append({"park_id": parts[1], "mapreduce": int(parts[0])})
        mr = pd.DataFrame(rows)
        sk = load_gold("kpi_park")[["park_id", "observations"]].rename(columns={"observations": "spark"})
        cmp = sk.merge(mr, on="park_id", how="outer").sort_values("park_id")
        cmp["match"] = cmp["spark"] == cmp["mapreduce"]
        st.dataframe(cmp, hide_index=True)
        if cmp["match"].all():
            st.success("Both engines give exactly the same observations per park.")
        else:
            st.error("The two engines disagree: investigate before trusting the KPIs.")
        st.caption("Spark: gold/kpi_park. MapReduce: Hadoop Streaming (cat + uniq -c) on /wildcount/keys.")
    except Exception as e:
        st.info(f"MapReduce output not available ({e}). Run the streaming job to produce /wildcount/mr_out.")

    # ---------------- 5. cost ----------------
    st.header("5. Cost estimate if the data grows")
    try:
        cs = hdfs_get(LAKE, "GETCONTENTSUMMARY").json()["ContentSummary"]
        logical, stored = cs["length"], cs["spaceConsumed"]
        st.write(f"Today the lake holds **{logical / 1e6:.0f} MB** of data "
                 f"(**{stored / 1e6:.0f} MB** stored with HDFS replication).")
        a, b, c, d = st.columns(4)
        growth = a.slider("Data growth factor", 1, 20, 10)
        scans = b.slider("Full-lake scans per month", 1, 120, 60)
        nodes_n = c.slider("Nodes in the cluster", 3, 20, 6)
        hours = d.slider("Hours per day the cluster runs", 1, 24, 2)
        storage = stored * growth / 1e12 * PRICE_STORAGE_TB_MONTH
        scan = logical * growth / 1e12 * scans * PRICE_SCAN_TB
        compute = nodes_n * hours * 30 * PRICE_NODE_HOUR
        always_on = nodes_n * 24 * 30 * PRICE_NODE_HOUR
        table = pd.DataFrame({
            "Item": ["Storage", "Scans", f"Compute ({hours} h/day)", "Compute (always on, 24 h/day)"],
            "Basis": [f"{stored * growth / 1e12:.4f} TB x {PRICE_STORAGE_TB_MONTH:g} EUR/TB-month",
                      f"{logical * growth / 1e12:.4f} TB x {scans} scans x {PRICE_SCAN_TB:g} EUR/TB",
                      f"{nodes_n} nodes x {hours} h x 30 days x {PRICE_NODE_HOUR:g} EUR/h",
                      f"{nodes_n} nodes x 24 h x 30 days x {PRICE_NODE_HOUR:g} EUR/h"],
            "EUR per month": [round(storage, 2), round(scan, 2), round(compute, 2), round(always_on, 2)],
        })
        st.dataframe(table, hide_index=True)
        biggest = table.iloc[:3].sort_values("EUR per month").iloc[-1]["Item"]
        st.info(f"At {growth}x the data, the largest cost is: {biggest}. "
                "Storage and scans stay tiny at this scale, so switching the cluster off when idle "
                "(or paying per query) matters more than shrinking the data.")
        st.caption(f"Prices from the project brief: {PRICE_STORAGE_TB_MONTH:g} EUR/TB-month storage, "
                   f"{PRICE_SCAN_TB:g} EUR/TB scanned, {PRICE_NODE_HOUR:g} EUR per node-hour.")
    except Exception as e:
        st.warning(f"Cost estimate unavailable: {e}")

    # ---------------- 6. access log ----------------
    st.header("6. Access log")
    log = pd.DataFrame(access_log())
    if log.empty:
        st.write("No events yet.")
    else:
        st.dataframe(log.iloc[::-1].head(50), hide_index=True)
        st.caption("Latest 50 events (UTC). Failed logins and denied accesses are recorded too. "
                   "A copy is appended to /tmp/access_log.csv in the container.")


# =====================================================================
# main
# =====================================================================
if "user" not in st.session_state:
    login_screen()

user = st.session_state["user"]
role = st.session_state["role"]

st.sidebar.markdown(f"**User:** {user}  \n**Role:** {role}")
if st.sidebar.button("Sign out"):
    log_event(user, role, "logout")
    st.session_state.clear()
    st.rerun()

pages = ["Analytics"] + (["Governance"] if role == "governance" else [])
page = st.sidebar.radio("Page", pages)
if st.session_state.get("last_page") != page:
    log_event(user, role, f"open {page}")
    st.session_state["last_page"] = page
st.sidebar.divider()

if page == "Analytics":
    analytics_page()
else:
    governance_page()