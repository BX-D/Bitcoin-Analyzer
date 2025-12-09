import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import static org.apache.spark.sql.functions.*;

/**
 * Batch Layer for Bitcoin Trend Analysis
 * Processes historical CSV data and calculates daily analytics including:
 * - Daily OHLCV aggregations
 * - Moving averages (7-day, 30-day)
 * - Volatility (standard deviation)
 */
public class BatchLayer {

    public static void main(String[] args) {
        // Default paths - can be overridden via command line args
        String inputPath = args.length > 0 ? args[0] : "hdfs:///user/boxuanduan/final_project/btcusd_1-min_data.csv";
        String outputPath = args.length > 1 ? args[1] : "hdfs:///user/boxuanduan/final_project/batch_output";

        // Initialize Spark Session
        SparkSession spark = SparkSession.builder()
                .appName("Bitcoin Batch Layer")
                .getOrCreate();

        System.out.println("=== Bitcoin Batch Layer Started ===");
        System.out.println("Input Path: " + inputPath);
        System.out.println("Output Path: " + outputPath);

        // Read CSV data
        Dataset<Row> rawData = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(inputPath);

        System.out.println("Raw data schema:");
        rawData.printSchema();
        System.out.println("Total records: " + rawData.count());

        // Convert Unix timestamp to date and filter out rows with null/zero values
        Dataset<Row> cleanedData = rawData
                .filter(col("Close").isNotNull())
                .filter(col("Close").gt(0))
                .filter(col("Timestamp").isNotNull())
                .withColumn("trade_date",
                    to_date(from_unixtime(col("Timestamp"))))
                .withColumn("Close", col("Close").cast("double"))
                .withColumn("Open", col("Open").cast("double"))
                .withColumn("High", col("High").cast("double"))
                .withColumn("Low", col("Low").cast("double"))
                .withColumn("Volume", col("Volume").cast("double"));

        // Aggregate to daily level
        Dataset<Row> dailyData = cleanedData.groupBy("trade_date")
                .agg(
                    first("Open").alias("open"),
                    max("High").alias("high"),
                    min("Low").alias("low"),
                    last("Close").alias("close"),
                    sum("Volume").alias("volume"),
                    avg("Close").alias("avg_price"),
                    stddev("Close").alias("volatility"),
                    count("*").alias("trade_count")
                )
                .orderBy("trade_date");

        // Define window specifications for moving averages
        WindowSpec window7Day = Window.orderBy("trade_date").rowsBetween(-6, 0);
        WindowSpec window30Day = Window.orderBy("trade_date").rowsBetween(-29, 0);

        // Calculate moving averages
        Dataset<Row> withMovingAvg = dailyData
                .withColumn("ma_7", avg("close").over(window7Day))
                .withColumn("ma_30", avg("close").over(window30Day))
                .withColumn("volatility_7d", stddev("close").over(window7Day));

        // Round numeric values for cleaner output
        Dataset<Row> finalData = withMovingAvg
                .withColumn("open", round(col("open"), 2))
                .withColumn("high", round(col("high"), 2))
                .withColumn("low", round(col("low"), 2))
                .withColumn("close", round(col("close"), 2))
                .withColumn("avg_price", round(col("avg_price"), 2))
                .withColumn("volatility", round(col("volatility"), 4))
                .withColumn("ma_7", round(col("ma_7"), 2))
                .withColumn("ma_30", round(col("ma_30"), 2))
                .withColumn("volatility_7d", round(col("volatility_7d"), 4))
                .withColumn("volume", round(col("volume"), 4));

        System.out.println("Daily aggregated data sample:");
        finalData.show(10);
        System.out.println("Total days: " + finalData.count());

        // Write output as a single JSON file using coalesce(1)
        finalData
                .coalesce(1)
                .write()
                .mode("overwrite")
                .json(outputPath);

        System.out.println("=== Batch Layer Completed ===");
        System.out.println("Output written to: " + outputPath);

        spark.stop();
    }
}
