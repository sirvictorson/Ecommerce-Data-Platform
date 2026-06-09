Order Generator (Python)
          |
          v
      Kafka
   (orders_raw)
          |
          v
 Spark Structured Streaming
          |
   +------+------+
   |             |
   v             v
Valid Orders   Invalid Orders
   |             |
   v             v
orders_validated invalid_orders
   |
   v
Parquet Data Lake
(data/orders)
   |
   v
Batch Analytics
(daily_analytics.py)
   |
   v
Business Reports
