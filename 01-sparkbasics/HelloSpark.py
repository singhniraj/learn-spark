from pyspark.sql import SparkSession

'''
creating a spark session using SparkSession Builder
'''
if __name__ == '__main__':
    spark = (SparkSession \
             .builder \
             .appName("Hello World Spark") \
             .master("local[2]") \
             .getOrCreate())

