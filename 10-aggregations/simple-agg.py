from pyspark.sql import SparkSession
from pyspark.sql import functions as f

if __name__ == "__main__":
    spark = SparkSession \
             .builder \
             .appName("Agg Demo") \
             .master("local[2]") \
             .getOrCreate()




invoice_df = spark \
               .read.format("csv") \
               .option("header", "true") \
               .option("inferSchema", "true") \
               .load("data/invoices.csv")



invoice_df.select(f.count("*").alias("num rows"),
                  f.sum("Quantity").alias("Total Quantity"),
                  f.avg("UnitPrice").alias("Average Price"),
                  f.countDistinct("InvoiceNo").alias("Num Invoices")).show()

invoice_df.selectExpr(
    "count(1) as `count 1`",
    "count(StockCode) as `count field`",
    "sum(Quantity) as TotalQuantity",
    "avg(UnitPrice) as AvgPrice"
).show()


invoice_df.createOrReplaceTempView("sales")

summary_sql = spark.sql(
    """select Country, InvoiceNo, 
           count(*) as num_rows, 
           sum(Quantity) as total_quantity,
           avg(UnitPrice) as avg_price
        from sales
        group by Country, InvoiceNo
        order by num_rows desc"""

)

summary_sql.show()

summary_df = invoice_df \
        .groupBy("Country", "InvoiceNo") \
        .agg(f.sum("Quantity").alias("TotalQuantity"),
             f.round(f.sum(f.expr("Quantity * UnitPrice")), 2).alias("InvoiceValue"),
             f.expr("round(sum(Quantity * UnitPrice),2) as InvoiceValueExpr")
             )

summary_df.show()

invoice_df.printSchema()


NumInvoices = f.countDistinct("InvoiceNo").alias("NumInvoices")
TotalQuantity = f.sum("Quantity").alias("TotalQuantity")
InvoiceValue = f.round(f.sum(f.expr("Quantity * UnitPrice")), 2).alias("InvoiceValue")

chall_df = invoice_df \
    .withColumn("InvoiceDate", f.to_date(f.col("InvoiceDate"), "dd-MM-yyyy H.mm")) \
    .where("year(InvoiceDate) == 2010") \
    .withColumn("WeekOfYear", f.weekofyear(f.col("InvoiceDate"))) \
    .groupBy("Country", "WeekOfYear") \
    .agg(
        NumInvoices,
        TotalQuantity,
        InvoiceValue
     )

chall_df.coalesce(1) \
    .write \
    .format("parquet") \
    .mode("overwrite") \
    .save("output")


chall_df.sort("Country", "WeekOfYear").show()




