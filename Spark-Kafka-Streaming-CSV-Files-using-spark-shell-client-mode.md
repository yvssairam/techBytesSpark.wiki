# **Spark Kafka Streaming with csv file approach using the spark shell on client mode**

**Requirement**:

**Spark Version**:2.3.0.2.6.5.0-292

**Package**:org.apache.spark:spark-sql-kafka-0-10_2.11:2.3.0

**Scenario 1**:
We have our data in csv format the below data needs to loaded into kafka topic and stream the data 

**On Terminal 1**:
* step 1:Create a kafka topic

> `export PATH=$PATH:/usr/hdp/current/kafka-broker/bin/`

> `kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic myOwnData`

**On Terminal 2**:

* Step 2:Connect to the spark shell client mode using the package spark-sql-kafka-0-10_2.11:2.3.0

> `spark-shell --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.3.0 --master yarn --deploy-mode client`


* Step 3:Inside spark shell create a schema for the CSV file using the spark sql StructType 

> `import org.apache.spark.sql.types._`

> `val schema  = StructType(Array(StructField("sno",IntegerType),StructField("name",StringType),StructField("gender",StringType),StructField("dob",StringType),StructField("hobbies",StringType)))`

* step 4:Create a streaming Directory to read the csv files from hdfs anf assign it a stream data frame

> `val StreamDF = spark.readStream.schema(mySchema).csv("/user/hduser/datafiles/")`


* step 5:Create a QueryDF  to write the stream data from the StreamDF on to the colsole ouput by using writeSteam in spark


> ` val QueryDF = StreamDF.selectExpr("CAST(id AS STRING) AS key", "to_json(struct(*)) AS value")`
>  `.select(from_json(col("value").cast("string"), mySchema).as("data"))`
>  `.select("data.*")`
>  `.writeStream.format("kafka")`
>  `.option("topic","myOwnData")`
>  `.option("kafka.bootstrap.servers","//localhost:9092")`
>  `.option("checkpointLocation","file:///home/user/checkpoint")`
>  `.outputMode("append").format("console")`
>  `.start()`

**On Terminal 1**:
* step 6:Open the other terminal and start moving or copying the csv files from local to hdfs file path one by one to process the data in batch

> `hdfs dfs -copyFromLocal /home/user/urdata/myowndata1.csv /user/hduser/datafiles/ `

> `hdfs dfs -copyFromLocal /home/user/urdata/myowndata2.csv /user/hduser/datafiles/ `


sample data:

> vi myowndata1.csv
> * 1,ajay,M,2-1-2007,cricket
> * 2,raju,F,21-11-2011,singing
> * 3,kiran,M,24-10-2009,football
> * 4,ravi,F,12-9-1992,basketball
> * 5,banu,M,22-12-1999,cricket

> vi myowndata2.csv
> * 6,raham,M,2-1-2007,chess
> * 7,lavin,F,21-11-2011,swimming
> * 8,rohit,M,24-10-2009,cricket
> * 9,rani,F,12-9-1992,chess
> * 10,babu,M,22-12-1999,surfing