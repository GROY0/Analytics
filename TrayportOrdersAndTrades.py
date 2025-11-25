# Databricks notebook source
# MarketInstance Object, to be used with 
# market = "TTF", "THE", 
# contract_name = "DA", "Dec-25", "Win 26"

from pyspark.sql.functions import col, min as spark_min, max as spark_max, avg as spark_avg, window, lit
from datetime import timedelta

class MarketInstance:
    def __init__(self, market, contract_name, start_date, end_date):
        self.market = market
        self.contract_name = contract_name
        self.start_date = start_date
        self.end_date = end_date

        instruments_df = spark.table("ms_atlas.trayport_standard.maingasinstruments_v1latest") \
            .filter(col("Market") == self.market)
        self.inst_names = [row["InstName"] for row in instruments_df.select("InstName").distinct().collect()]

        self.trades_df = spark.table("ms_atlas.trayport_standard.maingastrades_v2latest") \
            .filter(
                (col("InstName").isin(self.inst_names)) &
                (col("FirstSequenceItemName") == self.contract_name) &
                (col("DateTime") >= self.start_date) &
                (col("DateTime") <= self.end_date)
            )

        self.orders_df = spark.table("ms_atlas.trayport_standard.analyticshistoricalorders_v1latest") \
            .filter(
                (col("InstName").isin(self.inst_names)) &
                (col("SequenceItemName") == self.contract_name) &
                (col("Level") == 1) &
                (col("Timestamp") >= self.start_date) &
                (col("Timestamp") <= self.end_date)
            )

    def LowestAsk(self, start_datetime, end_datetime):
        filtered_orders = self.orders_df \
            .filter(
                (col("Side") == "ask") &
                (col("Timestamp") >= start_datetime) &
                (col("Timestamp") <= end_datetime)
            )
        result_row = filtered_orders.agg(spark_min(col("Price")).alias("LowestAskPrice")).collect()[0]
        return result_row["LowestAskPrice"]

    def HighestBid(self, start_datetime, end_datetime):
        filtered_orders = self.orders_df \
            .filter(
                (col("Side") == "bid") &
                (col("Timestamp") >= start_datetime) &
                (col("Timestamp") <= end_datetime)
            )
        result_row = filtered_orders.agg(spark_max(col("Price")).alias("HighestBidPrice")).collect()[0]
        return result_row["HighestBidPrice"]

    def LowestTrade(self, start_datetime, end_datetime):
        filtered_trades = self.trades_df \
            .filter(
                (col("DateTime") >= start_datetime) &
                (col("DateTime") <= end_datetime)
            )
        result_row = filtered_trades.agg(spark_min(col("Price")).alias("LowestTradePrice")).collect()[0]
        return result_row["LowestTradePrice"]

    def HighestTrade(self, start_datetime, end_datetime):
        filtered_trades = self.trades_df \
            .filter(
                (col("DateTime") >= start_datetime) &
                (col("DateTime") <= end_datetime)
            )
        result_row = filtered_trades.agg(spark_max(col("Price")).alias("HighestTradePrice")).collect()[0]
        return result_row["HighestTradePrice"]

    def BidPrice(self, TimeOfTrade):
        minute_start = TimeOfTrade.replace(second=0, microsecond=0)
        minute_end = minute_start + timedelta(minutes=1)
        highest_bid = self.orders_df \
            .filter(
                (col("Side") == "bid") &
                (col("Timestamp") >= lit(minute_start)) &
                (col("Timestamp") < lit(minute_end))
            ) \
            .agg(spark_max(col("Price")).alias("HighestBidPrice")).collect()[0]["HighestBidPrice"]
        return highest_bid

    def AskPrice(self, TimeOfTrade):
        minute_start = TimeOfTrade.replace(second=0, microsecond=0)
        minute_end = minute_start + timedelta(minutes=1)
        lowest_ask = self.orders_df \
            .filter(
                (col("Side") == "ask") &
                (col("Timestamp") >= lit(minute_start)) &
                (col("Timestamp") < lit(minute_end))
            ) \
            .agg(spark_min(col("Price")).alias("LowestAskPrice")).collect()[0]["LowestAskPrice"]
        return lowest_ask

    def MidPrice(self, TimeOfTrade):
        minute_start = TimeOfTrade.replace(second=0, microsecond=0)
        minute_end = minute_start + timedelta(minutes=1)
        highest_bid = self.orders_df \
            .filter(
                (col("Side") == "bid") &
                (col("Timestamp") >= lit(minute_start)) &
                (col("Timestamp") < lit(minute_end))
            ) \
            .agg(spark_max(col("Price")).alias("HighestBidPrice")).collect()[0]["HighestBidPrice"]
        lowest_ask = self.orders_df \
            .filter(
                (col("Side") == "ask") &
                (col("Timestamp") >= lit(minute_start)) &
                (col("Timestamp") < lit(minute_end))
            ) \
            .agg(spark_min(col("Price")).alias("LowestAskPrice")).collect()[0]["LowestAskPrice"]
        if highest_bid is not None and lowest_ask is not None:
            return (highest_bid + lowest_ask) / 2
        else:
            return None

    def ChartMarket(self, StartTime, EndTime):
        asks_minute = self.orders_df \
            .filter(
                (col("Side") == "ask") &
                (col("Timestamp") >= StartTime) &
                (col("Timestamp") <= EndTime)
            ) \
            .groupBy(window(col("Timestamp"), "1 minute").alias("minute")) \
            .agg(spark_min(col("Price")).alias("ask")) \
            .select(col("minute").start.alias("time"), col("ask")) \
            .orderBy("time")

        bids_minute = self.orders_df \
            .filter(
                (col("Side") == "bid") &
                (col("Timestamp") >= StartTime) &
                (col("Timestamp") <= EndTime)
            ) \
            .groupBy(window(col("Timestamp"), "1 minute").alias("minute")) \
            .agg(spark_max(col("Price")).alias("bid")) \
            .select(col("minute").start.alias("time"), col("bid")) \
            .orderBy("time")

        trades_10s = self.trades_df \
            .filter(
                (col("DateTime") >= StartTime) &
                (col("DateTime") <= EndTime)
            ) \
            .groupBy(window(col("DateTime"), "10 seconds").alias("ten_sec")) \
            .agg(spark_avg(col("Price")).alias("trade_avg")) \
            .select(col("ten_sec").start.alias("time"), col("trade_avg")) \
            .orderBy("time")

        asks_pd = asks_minute.toPandas()
        bids_pd = bids_minute.toPandas()
        trades_pd = trades_10s.toPandas()

        import plotly.graph_objs as go
        from plotly.offline import plot

        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=bids_pd["time"], y=bids_pd["bid"], mode="lines", name="Highest Bid", line=dict(color="blue")
        ))
        fig.add_trace(go.Scatter(
            x=asks_pd["time"], y=asks_pd["ask"], mode="lines", name="Lowest Ask", line=dict(color="red")
        ))
        fig.add_trace(go.Scatter(
            x=trades_pd["time"], y=trades_pd["trade_avg"], mode="markers", name="Trade Avg", marker=dict(color="black", size=6, symbol="circle")
        ))

        fig.update_layout(
            title="Market Chart: Bid, Ask, and Trades",
            xaxis_title="Time",
            yaxis_title="Price",
            legend_title="Legend",
            height=500,
            template="plotly_white"
        )

        plot_div = plot(fig, output_type='div', include_plotlyjs='cdn')
        displayHTML(plot_div)

# COMMAND ----------

market = MarketInstance("TTF", "Mar-26", "2025-11-17", "2025-11-19")

# COMMAND ----------

display(market.orders_df)

# COMMAND ----------

market.LowestAsk("2025-11-17", "2025-11-18")

# COMMAND ----------

market.HighestBid("2025-11-17", "2025-11-18")

# COMMAND ----------

from datetime import datetime
dt = datetime.strptime("2025-11-18 16:30", "%Y-%m-%d %H:%M")

market.AskPrice(dt)

# COMMAND ----------

dt0= dt-timedelta(minutes=600)
market.ChartMarket(dt0,dt)

# COMMAND ----------

