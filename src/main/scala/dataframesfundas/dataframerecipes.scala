package dataframesfundas
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object dataframerecipes extends App {

  var spark:SparkSession = SparkSession.builder()
    .appName("dataframes")
    .master("local")
    .getOrCreate()

  val carsDF = spark.read.format("json").load("src/main/resources/data/cars.json")
 carsDF.show(10)

}
