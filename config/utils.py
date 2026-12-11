import pyspark

"""Function to return a list of airport IATA codes to filter by"""
def airport_iata_codes(rdd: pyspark.RDD) -> list:
    return rdd.map(lambda x: [x]) \
            .map(lambda x: x[0].split(",")) \
            .map(lambda x: x[-1]).collect()
