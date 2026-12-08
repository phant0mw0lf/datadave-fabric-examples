# notebooks/gold/fact_sales.py — AFTER the live change
# one output table per file: this is gold.fact_sales
# reads at the top, per convention, so depends_on: auto can find them
from pyspark.sql import functions as F

orders = spark.table("silver.orders")  # noqa: F821 - `spark` is injected by the adapter
customer = spark.table("gold.dim_customer")  # noqa: F821
products = spark.table("bronze.products")  # noqa: F821  <- new: this line is the new edge

result = (
    orders.join(customer, orders.customer_accountid == customer.accountid, "left")
    .join(products, orders.product_id == products.product_id, "left")
    .select(
        orders.order_id,
        orders.product_id,
        orders.amount,
        orders.order_date,
        F.coalesce(customer.accountid, F.lit(-1)).alias("customer_accountid"),
        F.coalesce(products.category, F.lit("unknown")).alias("category"),
    )
)
