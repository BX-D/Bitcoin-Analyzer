import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.current_timestamp;
import static org.apache.spark.sql.functions.first;
import static org.apache.spark.sql.functions.from_json;
import static org.apache.spark.sql.functions.from_unixtime;
import static org.apache.spark.sql.functions.last;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.round;
import static org.apache.spark.sql.functions.stddev;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.when;
import static org.apache.spark.sql.functions.window;

import java.io.FileInputStream;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/**
 * Speed Layer for Bitcoin Real-Time Analysis
 * Processes streaming data from Kafka and calculates:
 * - 1-minute windowed aggregations
 * - Real-time price averages, volume, trade count
 */
public class SpeedLayer {

    public static void main(String[] args) throws Exception {
        // Kafka configuration
        String kafkaBootstrap = "boot-public-byg.mpcs53014kafka.2siu49.c2.kafka.us-east-1.amazonaws.com:9196";
        String kafkaTopic = "boxuanduan_btc_trades";
        String outputPath = args.length > 0 ? args[0] : "hdfs:///user/boxuanduan/final_project/speed_output";
        String checkpointPath = args.length > 1 ? args[1] : "hdfs:///user/boxuanduan/final_project/checkpoint";
        String kafkaPropertiesPath = args.length > 2 ? args[2] : "/home/hadoop/kafka.client.properties";

        // Load Kafka SASL properties
        Properties kafkaProps = new Properties();
        try {
            kafkaProps.load(new FileInputStream(kafkaPropertiesPath));
        } catch (Exception e) {
            System.out.println("Warning: Could not load kafka.client.properties from " + kafkaPropertiesPath);
            System.out.println("Using default SASL configuration...");
        }

        // Extract SASL credentials
        String saslJaasConfig = kafkaProps.getProperty("sasl.jaas.config", "");
        String saslMechanism = kafkaProps.getProperty("sasl.mechanism", "SCRAM-SHA-512");
        String securityProtocol = kafkaProps.getProperty("security.protocol", "SASL_SSL");

        // Initialize Spark Session
        SparkSession spark = SparkSession.builder()
                .appName("Bitcoin Speed Layer")
                .getOrCreate();

        System.out.println("=== Bitcoin Speed Layer Started ===");
        System.out.println("Kafka Bootstrap: " + kafkaBootstrap);
        System.out.println("Kafka Topic: " + kafkaTopic);
        System.out.println("Output Path: " + outputPath);

        // Define schema for incoming trade data from Binance
        // Expected JSON format: {"symbol":"BTCUSDT","price":"50000.00","quantity":"0.5","timestamp":1234567890123}
        StructType tradeSchema = new StructType()
                .add("symbol", DataTypes.StringType)
                .add("price", DataTypes.StringType)
                .add("quantity", DataTypes.StringType)
                .add("timestamp", DataTypes.LongType)
                .add("tradeId", DataTypes.LongType);

        // Read from Kafka
        Dataset<Row> kafkaStream = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", kafkaBootstrap)
                .option("subscribe", kafkaTopic)
                .option("startingOffsets", "latest")
                .option("kafka.security.protocol", securityProtocol)
                .option("kafka.sasl.mechanism", saslMechanism)
                .option("kafka.sasl.jaas.config", saslJaasConfig)
                .load();

        // Parse JSON from Kafka value
        Dataset<Row> parsedStream = kafkaStream
                .selectExpr("CAST(value AS STRING) as json_value", "timestamp as kafka_timestamp")
                .select(
                    from_json(col("json_value"), tradeSchema).alias("trade"),
                    col("kafka_timestamp")
                )
                .select(
                    col("trade.symbol").alias("symbol"),
                    col("trade.price").cast("double").alias("price"),
                    col("trade.quantity").cast("double").alias("quantity"),
                    col("trade.timestamp").alias("trade_timestamp"),
                    col("trade.tradeId").alias("trade_id"),
                    col("kafka_timestamp")
                )
                .filter(col("price").isNotNull())
                .filter(col("price").gt(0))
                .withColumn("event_time",
                    when(col("trade_timestamp").isNotNull(),
                        from_unixtime(col("trade_timestamp").divide(1000)))
                    .otherwise(col("kafka_timestamp"))
                    .cast("timestamp"));

        // Apply 1-minute tumbling window aggregation
        Dataset<Row> windowedAggregation = parsedStream
                .withWatermark("event_time", "1 minute")
                .groupBy(
                    window(col("event_time"), "1 minute"),
                    col("symbol")
                )
                .agg(
                    first("price").alias("open"),
                    max("price").alias("high"),
                    min("price").alias("low"),
                    last("price").alias("close"),
                    avg("price").alias("avg_price"),
                    sum("quantity").alias("volume"),
                    sum(col("price").multiply(col("quantity"))).alias("quote_volume"),
                    count("*").alias("trade_count"),
                    stddev("price").alias("volatility")
                )
                .select(
                    col("window.start").alias("window_start"),
                    col("window.end").alias("window_end"),
                    col("symbol"),
                    round(col("open"), 2).alias("open"),
                    round(col("high"), 2).alias("high"),
                    round(col("low"), 2).alias("low"),
                    round(col("close"), 2).alias("close"),
                    round(col("avg_price"), 2).alias("avg_price"),
                    round(col("volume"), 8).alias("volume"),
                    round(col("quote_volume"), 2).alias("quote_volume"),
                    col("trade_count"),
                    round(col("volatility"), 4).alias("volatility"),
                    current_timestamp().alias("processed_at")
                );

        // Write output to HDFS as JSON
        StreamingQuery query = windowedAggregation.writeStream()
                .outputMode("append")
                .format("json")
                .option("path", outputPath)
                .option("checkpointLocation", checkpointPath)
                .trigger(Trigger.ProcessingTime(1, TimeUnit.MINUTES))
                .start();

        System.out.println("=== Streaming Query Started ===");
        System.out.println("Waiting for data from Kafka topic: " + kafkaTopic);

        // Wait for termination
        query.awaitTermination();
    }
}
