"""Sales Analytics dashboard (Streamlit in Snowflake).

Reads the four report views the brief prescribes and nothing else, so a
number here always matches the exported CSV. Rates are recomputed from
summed counts. Averaging the daily rates would give a one-call day the
same weight as a fifty-call day.
"""
import altair as alt
import pandas as pd
import streamlit as st

GOLD = "SALES_ANALYTICS.GOLD"
BLUE, GREY = "#2a78d6", "#8a8984"

st.set_page_config(page_title="Sales Analytics", layout="wide")


# ---------------------------------------------------------------- data
@st.cache_data(ttl=600, show_spinner="Loading report...")
def load(view, date_col=None):
    frame = st.connection("snowflake").query(f"SELECT * FROM {GOLD}.{view}", ttl=0)
    frame.columns = [c.lower() for c in frame.columns]
    text_cols = {"setter", "closer_name", "call_year_month", date_col}
    for col in frame.columns:
        if col not in text_cols:
            frame[col] = pd.to_numeric(frame[col]).astype(float)
    if date_col:
        frame[date_col] = pd.to_datetime(frame[date_col])
    for col in ("setter", "closer_name"):
        if col in frame:
            frame[col] = frame[col].fillna("(not recorded)")
    return frame


def rate(top, bottom):
    return top / bottom if bottom else None


def pct(value):
    return "n/a" if value is None or pd.isna(value) else f"{value:.1%}"


def money(value):
    return f"${value:,.0f}"


# -------------------------------------------------------------- charts
def bar(frame, label, value, title, fmt=",.0f", sort="-x"):
    # Leave room past the longest bar so its label is not cut off.
    room = alt.Scale(domain=[0, max(frame[value].max() * 1.15, 1e-9)], nice=False)
    base = alt.Chart(frame).encode(
        y=alt.Y(f"{label}:N", sort=sort, title=None, axis=alt.Axis(labelLimit=260)),
        x=alt.X(f"{value}:Q", title=title, scale=room,
                axis=alt.Axis(format=fmt, tickCount=5)),
        tooltip=[alt.Tooltip(f"{label}:N"), alt.Tooltip(f"{value}:Q", format=fmt, title=title)],
    )
    marks = base.mark_bar(color=BLUE, cornerRadiusEnd=3)
    text = base.mark_text(align="left", dx=4, color=GREY).encode(
        text=alt.Text(f"{value}:Q", format=fmt))
    st.altair_chart((marks + text).properties(height=34 * len(frame) + 50))


def funnel(stages):
    frame = pd.DataFrame(stages, columns=["stage", "count"])
    bar(frame, "stage", "count", "Count", sort=None)
    steps = [f"{b[0]}: **{pct(rate(b[1], a[1]))}**" for a, b in zip(stages, stages[1:])]
    st.caption("Share of the previous stage. " + " · ".join(steps))


def table(frame, percents=(), dollars=()):
    shown = frame.copy()
    config = {}
    for col in percents:
        shown[col] = shown[col] * 100
        config[col] = st.column_config.NumberColumn(format="%.1f%%")
    for col in dollars:
        config[col] = st.column_config.NumberColumn(format="dollar")
    for col in shown.select_dtypes("number"):
        config.setdefault(col, st.column_config.NumberColumn(format="localized"))
    st.dataframe(shown, column_config=config, hide_index=True)


# ---------------------------------------------------------------- load
outbound = load("RPT_OUTBOUND_SETTER", "dial_date")
inbound = load("RPT_INBOUND_SETTER", "triage_date")
closer = load("RPT_CLOSER")
objections = load("RPT_OBJECTIONS_FACED", "activity_date")

# The inbound report carries the average, not the total, so rebuild it.
inbound["total_revenue"] = (inbound["average_order_value"] * inbound["total_sales"]).fillna(0)
inbound["triage_set"] = (inbound["triage_set_rate"] * inbound["inbound_taken"]).round().fillna(0)
inbound["offers"] = (inbound["offer_rate"] * inbound["strategy_call_taken"]).round().fillna(0)

first = min(outbound["dial_date"].min(), inbound["triage_date"].min()).date()
last = max(outbound["dial_date"].max(), inbound["triage_date"].max()).date()

st.title("Sales Analytics")
picked = st.sidebar.date_input("Date range", (first, last), min_value=first, max_value=last)
if not isinstance(picked, (tuple, list)) or len(picked) != 2:
    st.info("Pick an end date to finish the range.")
    st.stop()
start, end = (pd.Timestamp(d) for d in picked)
st.sidebar.caption(
    "The closer report is monthly, so it shows every month the range touches, in full.")

outbound = outbound[outbound["dial_date"].between(start, end)]
inbound = inbound[inbound["triage_date"].between(start, end)]
objections = objections[objections["activity_date"].between(start, end)]
closer = closer[closer["call_year_month"].between(f"{start:%Y-%m}", f"{end:%Y-%m}")]

out = outbound.sum(numeric_only=True)
inb = inbound.sum(numeric_only=True)
clo = closer.sum(numeric_only=True)

st.caption(f"Setter activity from {start:%b %d, %Y} to {end:%b %d, %Y}")
overview, setters, closers, objection_tab = st.tabs(
    ["Pipeline", "Setters", "Closers", "Objections"])

# ------------------------------------------------------------ pipeline
with overview:
    a, b, c, d = st.columns(4)
    a.metric("Strategy calls booked", f"{clo['call_booked']:,.0f}")
    b.metric("Show rate", pct(rate(clo["strtgy_call_shw"], clo["call_booked"])))
    c.metric("Sales", f"{clo['sale']:,.0f}")
    d.metric("Cash collected", money(clo["cash_collected"]))
    st.caption("From the closer report. A sale counts only when the lead attended a "
               "strategy call.")

    left, right = st.columns(2)
    with left:
        st.subheader("Outbound pipeline")
        funnel([("Outbound calls", out["total_outbound_calls"]),
                ("Strategy calls set", out["outbound_set"]),
                ("Shown", out["total_closer_show"]),
                ("Offer presented", out["total_offer"]),
                ("Sale", out["total_sale"])])
    with right:
        st.subheader("Inbound pipeline")
        funnel([("Triage calls booked", inb["inbound_booked"]),
                ("Triage calls taken", inb["inbound_taken"]),
                ("Strategy calls set", inb["triage_set"]),
                ("Shown", inb["strategy_call_taken"]),
                ("Offer presented", inb["offers"]),
                ("Sale", inb["total_sales"])])
    st.caption("Results are credited to the day the call was set, so the latest days look low "
               "until their strategy calls happen.")

    left, right = st.columns(2)
    with left:
        st.subheader("Contracted revenue by channel")
        bar(pd.DataFrame({"channel": ["Outbound", "Inbound"],
                          "revenue": [out["total_revenue"], inb["total_revenue"]]}),
            "channel", "revenue", "Contracted value", "$,.0f")
        st.caption("Only sales that trace back to a logged dial or triage call. Leads with both "
                   "count in each channel, so the two bars should not be added together.")
    with right:
        st.subheader("Why strategy calls fall through")
        bar(pd.DataFrame({"reason": ["No show", "Admin cancel", "Cancelled, not interested",
                                     "Cancelled, nurture"],
                          "calls": [clo["no_show"], clo["admin_cancel"],
                                    clo["cancel_not_interest"], clo["cancel_nurture"]]}),
            "reason", "calls", "Strategy calls")
        st.caption("The reasons the closer report tracks. Reschedules are not one of them.")

# ------------------------------------------------------------- setters
with setters:
    st.subheader("Outbound setters")
    by = outbound.groupby("setter", as_index=False)[
        ["total_outbound_calls", "outbound_set", "total_closer_show", "total_sale",
         "total_revenue"]].sum().sort_values("outbound_set", ascending=False)
    bar(by.head(10), "setter", "outbound_set", "Strategy calls set (top 10)")
    by["dial_to_set"] = by["outbound_set"] / by["total_outbound_calls"].where(lambda s: s > 0)
    by["set_to_show"] = by["total_closer_show"] / by["outbound_set"].where(lambda s: s > 0)
    by["show_to_sale"] = by["total_sale"] / by["total_closer_show"].where(lambda s: s > 0)
    table(by.rename(columns={
        "setter": "Setter", "total_outbound_calls": "Calls", "outbound_set": "Set",
        "total_closer_show": "Shown", "total_sale": "Sales", "total_revenue": "Revenue",
        "dial_to_set": "Dial to set", "set_to_show": "Set to show",
        "show_to_sale": "Show to sale"}),
        ["Dial to set", "Set to show", "Show to sale"], ["Revenue"])
    st.caption("Set to show can pass 100%, because one set can lead to more than one held call.")

    st.subheader("Inbound setters")
    by = inbound.groupby("setter", as_index=False)[
        ["inbound_booked", "inbound_taken", "strategy_call_booked", "strategy_call_taken",
         "total_sales", "total_revenue"]].sum().sort_values("inbound_booked", ascending=False)
    by["show_rate"] = by["inbound_taken"] / by["inbound_booked"].where(lambda s: s > 0)
    by["sale_rate"] = by["total_sales"] / by["inbound_taken"].where(lambda s: s > 0)
    table(by.rename(columns={
        "setter": "Setter", "inbound_booked": "Triage booked", "inbound_taken": "Triage taken",
        "strategy_call_booked": "Strategy booked", "strategy_call_taken": "Strategy taken",
        "total_sales": "Sales", "total_revenue": "Revenue", "show_rate": "Show rate",
        "sale_rate": "Sale rate"}), ["Show rate", "Sale rate"], ["Revenue"])
    st.caption("Few triage calls are logged in the source, so treat inbound rates as indicative.")

# ------------------------------------------------------------- closers
with closers:
    st.subheader("Closer performance")
    by = closer.groupby("closer_name", as_index=False)[
        ["call_booked", "total_cancel", "no_show", "strtgy_call_shw", "lost", "sale",
         "cash_collected"]].sum().sort_values("cash_collected", ascending=False)
    bar(by.head(10), "closer_name", "cash_collected", "Cash collected (top 10)", "$,.0f")
    by["show_rate"] = by["strtgy_call_shw"] / by["call_booked"].where(lambda s: s > 0)
    table(by.rename(columns={
        "closer_name": "Closer", "call_booked": "Booked", "total_cancel": "Cancelled",
        "no_show": "No show", "strtgy_call_shw": "Shown", "lost": "Lost", "sale": "Sales",
        "cash_collected": "Cash collected", "show_rate": "Show rate"}),
        ["Show rate"], ["Cash collected"])

    st.subheader("Month by month")
    table(closer.sort_values(["call_year_month", "cash_collected"], ascending=False)[
        ["call_year_month", "closer_name", "call_booked", "strtgy_call_shw", "sale",
         "avg_vaue", "cash_collected"]].rename(columns={
             "call_year_month": "Month", "closer_name": "Closer", "call_booked": "Booked",
             "strtgy_call_shw": "Shown", "sale": "Sales", "avg_vaue": "Average contract",
             "cash_collected": "Cash collected"}),
          dollars=["Average contract", "Cash collected"])

# ---------------------------------------------------------- objections
OBJECTIONS = {
    "money_count": "Money", "think_abt_it_count": "Think about it", "trust_count": "Trust",
    "partner_count": "Partner", "time_count": "Time", "no_obj_count": "No objections",
    "logistical_count": "Logistical", "value_count": "Value",
    "not_looking_count": "Wasn't looking for what we offered",
    "other_coaches_count": "Talking to other coaches", "fear_count": "Fear",
    "hung_up_count": "Hung up"}

with objection_tab:
    st.subheader("Objections faced")
    names = sorted(objections["closer_name"].unique())
    who = st.selectbox("Closer", ["All closers"] + names)
    chosen = objections if who == "All closers" else objections[objections["closer_name"] == who]
    calls = chosen["total_calls"].sum()
    if not calls:
        st.info("No evaluated calls in this range.")
    else:
        st.metric("Calls evaluated", f"{calls:,.0f}")
        share = pd.DataFrame({
            "objection": list(OBJECTIONS.values()),
            "share": [chosen[col].sum() / calls for col in OBJECTIONS]})
        bar(share, "objection", "share", "Share of evaluated calls", ".1%")
        st.caption("No-shows are left out. One call can raise several objections, so the shares can "
                   "add up to more than 100%.")
