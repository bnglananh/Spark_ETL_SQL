"""Streamlit dashboard for the Olist Spark ETL & Spark SQL Analytics lab."""
import glob
import os
import sqlite3
import subprocess
import sys
from typing import Any, Dict, Tuple

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

st.set_page_config(
    layout="wide",
    page_title="Olist Dashboard",
    page_icon="📊",
    initial_sidebar_state="expanded",
)

CURATED_PATH = "data/curated/fact_sales"
OUTPUT_DIR = "data/output"
WAREHOUSE_DB = os.path.join(OUTPUT_DIR, "warehouse.db")
PAYMENTS_CSV = "data/raw/payments.csv"

PRIMARY_COLOR = "#0F6CBD"
TEAL_COLOR = "#14B8A6"
MUTED_BAR = "#94A3B8"
ALERT_COLOR = "#EF4444"


def inject_css(css_path: str = "styles.css") -> None:
    """Load centralized CSS file once."""
    if os.path.exists(css_path):
        with open(css_path, "r", encoding="utf-8") as f:
            st.markdown(f"<style>{f.read()}</style>", unsafe_allow_html=True)


@st.cache_data(ttl=600)
def load_fact_data() -> pd.DataFrame:
    """Load curated Parquet fact_sales and attach primary payment_type per order."""
    cols = [
        "order_id",
        "customer_unique_id",
        "customer_state",
        "category",
        "purchase_ts",
        "order_month",
        "revenue",
        "delivery_days",
        "is_late",
        "review_score",
        "rain_mm",
    ]
    fact = pd.read_parquet(CURATED_PATH, columns=cols)
    if os.path.exists(PAYMENTS_CSV):
        pay = pd.read_csv(PAYMENTS_CSV, usecols=["order_id", "payment_type", "payment_sequential"])
        pay = (
            pay.sort_values("payment_sequential")
            .drop_duplicates("order_id")
            .loc[:, ["order_id", "payment_type"]]
        )
        pay["payment_type"] = pay["payment_type"].astype(str).str.strip().str.lower()
        fact = fact.merge(pay, on="order_id", how="left")
    else:
        fact["payment_type"] = "unknown"
    fact["payment_type"] = fact["payment_type"].fillna("unknown")
    fact["category"] = fact["category"].fillna("unknown")
    fact["customer_state"] = fact["customer_state"].fillna("N/A")
    return fact


@st.cache_data(ttl=600)
def load_payments_raw() -> pd.DataFrame:
    """Load payments CSV for payment method breakdown."""
    if not os.path.exists(PAYMENTS_CSV):
        return pd.DataFrame()
    pay = pd.read_csv(PAYMENTS_CSV, usecols=["order_id", "payment_type", "payment_installments", "payment_value"])
    pay["payment_type"] = pay["payment_type"].astype(str).str.strip().str.lower()
    return pay


@st.cache_data(ttl=300)
def load_sqlite_table(table_name: str) -> pd.DataFrame:
    """Load summary table persisted in SQLite warehouse.db."""
    if not os.path.exists(WAREHOUSE_DB):
        return pd.DataFrame()
    with sqlite3.connect(WAREHOUSE_DB) as con:
        return pd.read_sql_query(f"SELECT * FROM {table_name}", con)


@st.cache_data(ttl=300)
def load_csv_output(folder_name: str) -> pd.DataFrame:
    """Load single-partition CSV exported by Spark load.py."""
    files = glob.glob(os.path.join(OUTPUT_DIR, f"{folder_name}_csv", "*.csv"))
    return pd.read_csv(files[0]) if files else pd.DataFrame()


def format_compact(val: float, suffix: str = "") -> str:
    """Format large numbers into compact K / M strings."""
    if abs(val) >= 1_000_000:
        return f"{val / 1_000_000:.1f}M{suffix}"
    if abs(val) >= 1_000:
        return f"{val / 1_000:.1f}K{suffix}"
    return f"{val:,.1f}{suffix}"


def render_styled_table(df: pd.DataFrame, max_height: str | None = None) -> None:
    """Render DataFrame as a styled HTML table with prominent primary-colored headers."""
    style_attr = f' style="max-height: {max_height};"' if max_height else ""
    table_html = df.to_html(index=False, classes="styled-table", border=0, escape=True)
    st.markdown(f'<div class="styled-table-wrap"{style_attr}>{table_html}</div>', unsafe_allow_html=True)


def _base_plotly_layout(fig: go.Figure, height: int = 380) -> go.Figure:
    """Apply consistent palette, clean gridlines, and dark/light mode compatibility."""
    fig.update_layout(
        height=height,
        margin=dict(l=12, r=12, t=16, b=12),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        hovermode="x unified",
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        xaxis=dict(showgrid=False, zeroline=False),
        yaxis=dict(showgrid=True, gridcolor="rgba(148,163,184,0.18)", zeroline=False),
    )
    return fig


def render_header() -> None:
    """Render compact dashboard title and data source badges."""
    st.markdown('<h1 class="dashboard-title">📊 Olist E-Commerce ETL & Spark SQL Dashboard</h1>', unsafe_allow_html=True)
    st.markdown(
        """
        <div class="badge-row">
            <span class="source-badge">PySpark 3.5.1</span>
            <span class="source-badge teal">CSV</span>
            <span class="source-badge teal">SQLite JDBC</span>
            <span class="source-badge teal">JSON</span>
            <span class="source-badge teal">Open-Meteo API</span>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_sidebar(fact: pd.DataFrame) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """Render sidebar filters with Reset button and return filtered DataFrame."""
    months = sorted(fact["order_month"].dropna().unique().tolist())
    categories = sorted(fact["category"].dropna().unique().tolist())
    states = sorted(fact["customer_state"].dropna().unique().tolist())
    payments = sorted(fact["payment_type"].dropna().unique().tolist())

    def _is_valid_range(val: Any) -> bool:
        return (
            isinstance(val, (tuple, list))
            and len(val) == 2
            and val[0] in months
            and val[1] in months
        )

    if "flt_months" not in st.session_state or not _is_valid_range(st.session_state.flt_months):
        st.session_state.flt_months = (months[0], months[-1])
    if "flt_cats" not in st.session_state:
        st.session_state.flt_cats = []
    if "flt_states" not in st.session_state:
        st.session_state.flt_states = []
    if "flt_pays" not in st.session_state:
        st.session_state.flt_pays = []

    def reset_filters() -> None:
        st.session_state.flt_months = (months[0], months[-1])
        st.session_state.flt_cats = []
        st.session_state.flt_states = []
        st.session_state.flt_pays = []

    with st.sidebar:
        st.header("Bộ lọc dữ liệu")
        month_range = st.select_slider(
            "Khoảng thời gian theo dõi",
            options=months,
            key="flt_months",
        )
        if not _is_valid_range(month_range):
            month_range = (months[0], months[-1])
        sel_cats = st.multiselect(
            "Danh mục sản phẩm",
            options=categories,
            key="flt_cats",
            placeholder="Tất cả danh mục",
        )
        sel_states = st.multiselect(
            "Bang / khu vực",
            options=states,
            key="flt_states",
            placeholder="Tất cả các bang",
        )
        sel_pays = st.multiselect(
            "Phương thức thanh toán",
            options=payments,
            key="flt_pays",
            placeholder="Tất cả phương thức",
        )

        st.button("🔄 Reset bộ lọc", on_click=reset_filters, width="stretch")

        st.divider()
        st.caption("**Bộ lọc đang áp dụng**")
        st.caption(
            f"• Thời gian: `{month_range[0]}` → `{month_range[1]}`\n"
            f"• Danh mục: `{len(sel_cats) if sel_cats else 'Tất cả'}`\n"
            f"• Bang: `{len(sel_states) if sel_states else 'Tất cả'}`\n"
            f"• Thanh toán: `{len(sel_pays) if sel_pays else 'Tất cả'}`"
        )

    mask = (fact["order_month"] >= month_range[0]) & (fact["order_month"] <= month_range[1])
    if sel_cats:
        mask &= fact["category"].isin(sel_cats)
    if sel_states:
        mask &= fact["customer_state"].isin(sel_states)
    if sel_pays:
        mask &= fact["payment_type"].isin(sel_pays)

    filtered = fact.loc[mask]
    filter_meta = {
        "month_range": month_range,
        "categories": sel_cats,
        "states": sel_states,
        "payments": sel_pays,
    }
    return filtered, filter_meta


def _period_delta(series: pd.Series) -> str | None:
    """Compute percentage delta between last month and previous month."""
    if len(series) < 2 or series.iloc[-2] == 0:
        return None
    pct = (series.iloc[-1] - series.iloc[-2]) / series.iloc[-2] * 100
    return f"{pct:+.1f}% vs tháng trước"


def render_kpis(df: pd.DataFrame) -> None:
    """Render 4 uniform KPI cards with compact numbers, deltas, and synchronized sparklines."""
    monthly = (
        df.groupby("order_month", as_index=False)
        .agg(
            doanh_thu=("revenue", "sum"),
            so_don=("order_id", "nunique"),
            so_khach=("customer_unique_id", "nunique"),
        )
        .sort_values("order_month")
    )
    monthly["aov"] = monthly["doanh_thu"] / monthly["so_don"].replace(0, pd.NA)

    total_rev = float(df["revenue"].sum())
    total_orders = int(df["order_id"].nunique())
    total_customers = int(df["customer_unique_id"].nunique())
    avg_order_val = total_rev / total_orders if total_orders else 0.0

    c1, c2, c3, c4 = st.columns(4)
    with c1:
        st.metric(
            "Tổng doanh thu",
            format_compact(total_rev, " BRL"),
            delta=_period_delta(monthly["doanh_thu"]),
            chart_data=monthly["doanh_thu"].round(2).tolist(),
            chart_type="line",
        )
    with c2:
        st.metric(
            "Tổng số đơn đã giao",
            format_compact(total_orders, " đơn"),
            delta=_period_delta(monthly["so_don"]),
            chart_data=monthly["so_don"].tolist(),
            chart_type="bar",
        )
    with c3:
        st.metric(
            "Khách hàng duy nhất",
            format_compact(total_customers, " khách"),
            delta=_period_delta(monthly["so_khach"]),
            chart_data=monthly["so_khach"].tolist(),
            chart_type="line",
        )
    with c4:
        st.metric(
            "Giá trị TB / đơn",
            f"{avg_order_val:,.1f} BRL",
            delta=_period_delta(monthly["aov"].dropna()),
            chart_data=monthly["aov"].fillna(0).round(2).tolist(),
            chart_type="line",
        )


def render_charts(df: pd.DataFrame) -> None:
    """Render Plotly monthly revenue (line+area+peak) and order count (bar+peak+avg) charts."""
    monthly = (
        df.groupby("order_month", as_index=False)
        .agg(doanh_thu=("revenue", "sum"), so_don=("order_id", "nunique"))
        .sort_values("order_month")
    )
    monthly["tang_truong_pct"] = monthly["doanh_thu"].pct_change() * 100
    monthly["ma3"] = monthly["doanh_thu"].rolling(3, min_periods=1).mean()

    col1, col2 = st.columns(2)
    with col1:
        with st.container(border=True):
            st.markdown('<div class="card-title">Doanh thu theo tháng (BRL)</div>', unsafe_allow_html=True)
            peak_idx = monthly["doanh_thu"].idxmax()
            peak_row = monthly.loc[peak_idx]

            fig_rev = go.Figure()
            fig_rev.add_trace(
                go.Scatter(
                    x=monthly["order_month"],
                    y=monthly["doanh_thu"],
                    mode="lines+markers",
                    name="Doanh thu",
                    line=dict(color=PRIMARY_COLOR, width=2.5),
                    fill="tozeroy",
                    fillcolor="rgba(15, 108, 189, 0.14)",
                    hovertemplate="Tháng %{x}<br>Doanh thu: %{y:,.0f} BRL<extra></extra>",
                )
            )
            fig_rev.add_trace(
                go.Scatter(
                    x=[peak_row["order_month"]],
                    y=[peak_row["doanh_thu"]],
                    mode="markers+text",
                    name="Đỉnh cao nhất",
                    marker=dict(color=TEAL_COLOR, size=11, line=dict(color="#FFFFFF", width=2)),
                    text=[f"Đỉnh: {format_compact(peak_row['doanh_thu'])}"],
                    textposition="top center",
                    hovertemplate="Đỉnh %{x}: %{y:,.0f} BRL<extra></extra>",
                )
            )
            fig_rev.update_xaxes(title_text="Tháng")
            fig_rev.update_yaxes(title_text="Doanh thu (BRL)", tickformat=",")
            st.plotly_chart(_base_plotly_layout(fig_rev, height=380), width="stretch")

    with col2:
        with st.container(border=True):
            st.markdown('<div class="card-title">Số đơn hàng theo tháng</div>', unsafe_allow_html=True)
            max_orders = monthly["so_don"].max()
            avg_orders = monthly["so_don"].mean()
            bar_colors = [PRIMARY_COLOR if v == max_orders else MUTED_BAR for v in monthly["so_don"]]

            fig_ord = go.Figure()
            fig_ord.add_trace(
                go.Bar(
                    x=monthly["order_month"],
                    y=monthly["so_don"],
                    name="Số đơn",
                    marker_color=bar_colors,
                    hovertemplate="Tháng %{x}<br>Số đơn: %{y:,} đơn<extra></extra>",
                )
            )
            fig_ord.add_hline(
                y=avg_orders,
                line_dash="dash",
                line_color=TEAL_COLOR,
                annotation_text=f"Trung bình: {avg_orders:,.0f} đơn",
                annotation_position="top left",
            )
            fig_ord.update_xaxes(title_text="Tháng")
            fig_ord.update_yaxes(title_text="Số đơn hàng", tickformat=",")
            st.plotly_chart(_base_plotly_layout(fig_ord, height=380), width="stretch")

    col3, col4 = st.columns(2)
    with col3:
        with st.container(border=True):
            st.markdown('<div class="card-title">Tăng trưởng doanh thu MoM (%)</div>', unsafe_allow_html=True)
            hide_boot = st.checkbox("Ẩn giai đoạn khởi tạo (trước 2017-02)", value=True)
            mom_df = monthly.dropna(subset=["tang_truong_pct"])
            if hide_boot:
                mom_df = mom_df[mom_df["order_month"] >= "2017-02"]
            mom_colors = [TEAL_COLOR if v >= 0 else ALERT_COLOR for v in mom_df["tang_truong_pct"]]
            fig_mom = go.Figure(
                go.Bar(
                    x=mom_df["order_month"],
                    y=mom_df["tang_truong_pct"],
                    marker_color=mom_colors,
                    hovertemplate="Tháng %{x}<br>Tăng trưởng: %{y:+.2f}%<extra></extra>",
                )
            )
            fig_mom.add_hline(y=0, line_color="rgba(148,163,184,0.6)", line_width=1)
            fig_mom.update_xaxes(title_text="Tháng")
            fig_mom.update_yaxes(title_text="Tăng trưởng (%)")
            st.plotly_chart(_base_plotly_layout(fig_mom, height=340), width="stretch")

    with col4:
        with st.container(border=True):
            st.markdown('<div class="card-title">Doanh thu & Trung bình trượt 3 tháng</div>', unsafe_allow_html=True)
            fig_ma = go.Figure()
            fig_ma.add_trace(
                go.Scatter(
                    x=monthly["order_month"],
                    y=monthly["doanh_thu"],
                    name="Doanh thu tháng",
                    line=dict(color=MUTED_BAR, width=1.8),
                    hovertemplate="Tháng %{x}<br>Doanh thu: %{y:,.0f} BRL<extra></extra>",
                )
            )
            fig_ma.add_trace(
                go.Scatter(
                    x=monthly["order_month"],
                    y=monthly["ma3"],
                    name="TB trượt 3 tháng",
                    line=dict(color=TEAL_COLOR, width=2.8),
                    hovertemplate="Tháng %{x}<br>TB 3 tháng: %{y:,.0f} BRL<extra></extra>",
                )
            )
            fig_ma.update_xaxes(title_text="Tháng")
            fig_ma.update_yaxes(title_text="Doanh thu (BRL)", tickformat=",")
            st.plotly_chart(_base_plotly_layout(fig_ma, height=340), width="stretch")


def _render_category_tab(df: pd.DataFrame) -> None:
    col1, col2 = st.columns(2)
    with col1:
        with st.container(border=True):
            st.markdown('<div class="card-title">Top 10 danh mục theo doanh thu</div>', unsafe_allow_html=True)
            top_cat = (
                df.groupby("category", as_index=False)
                .agg(doanh_thu=("revenue", "sum"))
                .sort_values("doanh_thu", ascending=False)
                .head(10)
                .sort_values("doanh_thu", ascending=True)
            )
            fig_cat = px.bar(
                top_cat,
                x="doanh_thu",
                y="category",
                orientation="h",
                color_discrete_sequence=[PRIMARY_COLOR],
            )
            fig_cat.update_traces(hovertemplate="Danh mục: %{y}<br>Doanh thu: %{x:,.0f} BRL<extra></extra>")
            fig_cat.update_xaxes(title_text="Doanh thu (BRL)", tickformat=",")
            fig_cat.update_yaxes(title_text="")
            st.plotly_chart(_base_plotly_layout(fig_cat, height=380), width="stretch")

    with col2:
        with st.container(border=True):
            st.markdown('<div class="card-title">Top 10 danh mục giao trễ cao nhất (giao sau ngày hẹn)</div>', unsafe_allow_html=True)
            late_cat = (
                df.dropna(subset=["delivery_days"])
                .groupby("category", as_index=False)
                .agg(so_dong=("order_id", "count"), ty_le_tre=("is_late", "mean"))
            )
            late_cat = late_cat[late_cat["so_dong"] >= 30].copy()
            if late_cat.empty:
                st.info("Không đủ dữ liệu (>= 30 dòng hàng/danh mục) cho bộ lọc hiện tại.")
            else:
                late_cat["ty_le_tre_pct"] = late_cat["ty_le_tre"] * 100
                late_top = late_cat.sort_values("ty_le_tre_pct", ascending=False).head(10).sort_values("ty_le_tre_pct", ascending=True)
                fig_late = px.bar(
                    late_top,
                    x="ty_le_tre_pct",
                    y="category",
                    orientation="h",
                    color_discrete_sequence=[TEAL_COLOR],
                )
                fig_late.update_traces(hovertemplate="Danh mục: %{y}<br>Tỷ lệ trễ: %{x:.2f}%<extra></extra>")
                fig_late.update_xaxes(title_text="Tỷ lệ giao trễ (%)")
                fig_late.update_yaxes(title_text="")
                st.plotly_chart(_base_plotly_layout(fig_late, height=380), width="stretch")

    with st.container(border=True):
        st.markdown('<div class="card-title">Top 3 danh mục bán chạy theo từng bang (RANK OVER PARTITION BY)</div>', unsafe_allow_html=True)
        state_cat = (
            df.groupby(["customer_state", "category"], as_index=False)
            .agg(doanh_thu=("revenue", "sum"))
        )
        state_cat["hang"] = state_cat.groupby("customer_state")["doanh_thu"].rank(ascending=False, method="min").astype(int)
        top3_state = state_cat[state_cat["hang"] <= 3].sort_values(["customer_state", "hang"]).copy()
        top3_display = top3_state.rename(columns={
            "customer_state": "Bang",
            "category": "Danh mục",
            "doanh_thu": "Doanh thu (BRL)",
            "hang": "Hạng",
        })
        top3_display["Doanh thu (BRL)"] = top3_display["Doanh thu (BRL)"].map(lambda v: f"{v:,.2f}")
        render_styled_table(top3_display, max_height="400px")


def _render_delivery_tab(df: pd.DataFrame, pay_raw: pd.DataFrame) -> None:
    col1, col2 = st.columns(2)
    with col1:
        with st.container(border=True):
            st.markdown('<div class="card-title">Thời gian giao hàng TB theo điểm đánh giá</div>', unsafe_allow_html=True)
            rev_df = df.dropna(subset=["review_score", "delivery_days"]).copy()
            if rev_df.empty:
                st.info("Không có dữ liệu đánh giá cho bộ lọc hiện tại.")
            else:
                rev_df["score"] = rev_df["review_score"].round().astype(int)
                rev_agg = (
                    rev_df.groupby("score", as_index=False)
                    .agg(ngay_giao_tb=("delivery_days", "mean"), so_don=("order_id", "nunique"))
                    .sort_values("score")
                )
                fig_rev = px.bar(
                    rev_agg,
                    x="score",
                    y="ngay_giao_tb",
                    color_discrete_sequence=[PRIMARY_COLOR],
                )
                fig_rev.update_traces(hovertemplate="Điểm %{x} sao<br>Ngày giao TB: %{y:.2f} ngày<extra></extra>")
                fig_rev.update_xaxes(title_text="Điểm đánh giá (1–5 sao)", dtick=1)
                fig_rev.update_yaxes(title_text="Thời gian giao TB (ngày)")
                st.plotly_chart(_base_plotly_layout(fig_rev, height=380), width="stretch")

    with col2:
        with st.container(border=True):
            st.markdown('<div class="card-title">Phân bố hình thức thanh toán</div>', unsafe_allow_html=True)
            order_ids = set(df["order_id"].unique())
            pay_f = pay_raw[pay_raw["order_id"].isin(order_ids)] if not pay_raw.empty else pd.DataFrame()
            if pay_f.empty:
                st.info("Không có dữ liệu thanh toán cho bộ lọc hiện tại.")
            else:
                pay_agg = (
                    pay_f.groupby("payment_type", as_index=False)
                    .agg(
                        so_luot=("order_id", "count"),
                        tong_gia_tri=("payment_value", "sum"),
                        ky_tb=("payment_installments", "mean"),
                    )
                    .sort_values("so_luot", ascending=False)
                )
                fig_pay = px.bar(
                    pay_agg,
                    x="payment_type",
                    y="so_luot",
                    color_discrete_sequence=[TEAL_COLOR],
                )
                fig_pay.update_traces(hovertemplate="Hình thức: %{x}<br>Số lượt: %{y:,}<extra></extra>")
                fig_pay.update_xaxes(title_text="Hình thức thanh toán")
                fig_pay.update_yaxes(title_text="Số lượt thanh toán", tickformat=",")
                st.plotly_chart(_base_plotly_layout(fig_pay, height=380), width="stretch")

    with st.container(border=True):
        st.markdown('<div class="card-title">Ảnh hưởng thời tiết mưa tại bang São Paulo (Open-Meteo API)</div>', unsafe_allow_html=True)
        q8 = load_csv_output("q8_weather_impact")
        if q8.empty:
            st.info("Chưa có bảng tổng hợp thời tiết.")
        else:
            q8_display = q8.rename(columns={
                "thoi_tiet": "Thời tiết",
                "so_ngay": "Số ngày",
                "so_don_tb_ngay": "Số đơn TB / ngày",
                "doanh_thu_tb_ngay": "Doanh thu TB / ngày (BRL)",
                "chi_so_don_vs_tb_thang": "Số đơn so với TB tháng (1.0 = bình thường)",
                "chi_so_doanh_thu_vs_tb_thang": "Doanh thu so với TB tháng (1.0 = bình thường)",
            })
            q8_display["Số đơn TB / ngày"] = q8_display["Số đơn TB / ngày"].map(lambda v: f"{v:,.2f}")
            q8_display["Doanh thu TB / ngày (BRL)"] = q8_display["Doanh thu TB / ngày (BRL)"].map(lambda v: f"{v:,.2f}")
            render_styled_table(q8_display)
            st.caption(
                "Ngày mưa = lượng mưa ≥ 1 mm. Cột 'so với TB tháng' loại bỏ ảnh hưởng của mùa vụ "
                "và xu hướng tăng trưởng: mỗi ngày được so với trung bình các ngày trong cùng tháng."
            )


def _render_pipeline_tab() -> None:
    with st.container(border=True):
        st.markdown('<div class="card-title">1. Nguồn dữ liệu đầu vào (Bước Extract)</div>', unsafe_allow_html=True)
        sources_df = pd.DataFrame([
            ("orders", "CSV", "data/raw/orders.csv", "99,441", 8),
            ("order_items", "CSV", "data/raw/order_items.csv", "112,650", 7),
            ("customers", "CSV", "data/raw/customers.csv", "99,441", 5),
            ("payments", "CSV", "data/raw/payments.csv", "103,886", 5),
            ("category_translation", "CSV", "data/raw/category_translation.csv", "71", 2),
            ("geolocation", "CSV", "data/raw/geolocation.csv", "1,000,163", 5),
            ("products", "SQLite JDBC", "data/raw/shop.db:products", "32,951", 9),
            ("sellers", "SQLite JDBC", "data/raw/shop.db:sellers", "3,095", 4),
            ("reviews", "JSON", "data/raw/reviews.json", "99,224", 7),
            ("weather", "API JSON", "data/raw/weather.json", "1", 9),
        ], columns=["Nguồn", "Định dạng", "Đường dẫn", "Số dòng", "Số cột"])
        render_styled_table(sources_df)

    col1, col2 = st.columns(2)
    with col1:
        with st.container(border=True):
            st.markdown('<div class="card-title">2. Nhật ký biến đổi (Bước Transform)</div>', unsafe_allow_html=True)
            log_path = os.path.join(OUTPUT_DIR, "transform_log.csv")
            if os.path.exists(log_path):
                log_df = pd.read_csv(log_path).rename(columns={
                    "bang": "Bảng", "thao_tac": "Thao tác", "truoc": "Trước", "sau": "Sau", "ly_do": "Lý do",
                })
                render_styled_table(log_df)
            else:
                st.info("Chưa có transform_log.csv — hãy chạy lại pipeline để xem nhật ký thực tế.")

    with col2:
        with st.container(border=True):
            st.markdown('<div class="card-title">3. Kiểm tra chất lượng (Bước Validate)</div>', unsafe_allow_html=True)
            val_path = os.path.join(OUTPUT_DIR, "validation_report.csv")
            if os.path.exists(val_path):
                val_df = pd.read_csv(val_path)
                val_df["dat"] = val_df["dat"].map(lambda ok: "✅ Đạt" if ok else "❌ Không đạt")
                val_df = val_df.rename(columns={
                    "kiem_tra": "Kiểm tra", "mong_doi": "Mong đợi", "thuc_te": "Thực tế", "dat": "Trạng thái",
                })
                render_styled_table(val_df)
            else:
                st.info("Chưa có validation_report.csv — hãy chạy lại pipeline để xem kết quả kiểm tra thực tế.")

    if st.button("🔄 Chạy lại pipeline ETL & làm mới dữ liệu"):
        with st.spinner("Đang chạy run_pipeline.py..."):
            res = subprocess.run([sys.executable, "run_pipeline.py"], capture_output=True, text=True)
        if res.returncode == 0:
            st.cache_data.clear()
            st.success("Đã chạy lại và kiểm chứng toàn bộ pipeline thành công!")
            st.rerun()
        else:
            st.error("Pipeline gặp lỗi:")
            st.code(res.stderr[-2000:] if res.stderr else res.stdout[-2000:])


def render_tabs(filtered_df: pd.DataFrame, pay_raw: pd.DataFrame) -> None:
    """Render 4 main dashboard tabs with icons."""
    tab1, tab2, tab3, tab4 = st.tabs([
        "📈 Tổng quan",
        "🗂️ Danh mục",
        "🚚 Giao hàng",
        "🛠️ Pipeline",
    ])

    with tab1:
        if filtered_df.empty:
            st.info("Không có dữ liệu phù hợp với bộ lọc hiện tại. Hãy thử nới lỏng điều kiện lọc ở thanh bên.")
        else:
            render_kpis(filtered_df)
            render_charts(filtered_df)

    with tab2:
        if filtered_df.empty:
            st.info("Không có dữ liệu danh mục phù hợp với bộ lọc hiện tại.")
        else:
            _render_category_tab(filtered_df)

    with tab3:
        if filtered_df.empty:
            st.info("Không có dữ liệu giao hàng phù hợp với bộ lọc hiện tại.")
        else:
            _render_delivery_tab(filtered_df, pay_raw)

    with tab4:
        _render_pipeline_tab()


def main() -> None:
    inject_css()
    render_header()

    if not os.path.exists(CURATED_PATH):
        st.warning("Chưa tìm thấy dữ liệu `data/curated/fact_sales`. Hãy chạy pipeline ETL trước.")
        if st.button("▶️ Chạy pipeline ETL ngay", type="primary"):
            with st.spinner("Đang chạy run_pipeline.py..."):
                res = subprocess.run([sys.executable, "run_pipeline.py"], capture_output=True, text=True)
            if res.returncode == 0:
                st.cache_data.clear()
                st.rerun()
            else:
                st.error("Lỗi khi chạy pipeline:")
                st.code(res.stderr[-2000:] if res.stderr else res.stdout[-2000:])
        st.stop()

    with st.spinner("Đang tải dữ liệu đã làm sạch từ Parquet..."):
        fact = load_fact_data()
        pay_raw = load_payments_raw()

    filtered_df, _ = render_sidebar(fact)
    render_tabs(filtered_df, pay_raw)


main()
