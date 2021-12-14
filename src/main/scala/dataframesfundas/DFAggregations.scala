package dataframesfundas

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col,column,expr}


object DFAggregations extends App {
  val spark = SparkSession.builder()
    .appName("aggregations")
    .master("local")
    .getOrCreate()

  val moviesDF = spark.read
    .format("json")
    .option("inferSchema","true")
    .load("src/main/resources/data/movies.json")
 //moviesDF.show(10)
// columns in different selects
  import spark.implicits._

  val moviesColDF = moviesDF.select(
  col("director").as("alias_director"),
  column("distributor").as("al_distributor"),
  'IMDB_Rating as("al_rating"),
  $"IMDB_Votes" as("al_votes"),
    expr("creative_type as al_ct")
   // "IMDB_rating" // as al_i"
)
    .show(10)

val colSelect = moviesDF.col("*")
  val moviesColSelectDF = moviesDF.select(colSelect) // show(10)

  val aliasDF = moviesDF.selectExpr("director").as("alias_director").show(10) // as alias_director").show(10)

//moviesColDF.distinct().show(50)

 // use string


 // use expr

 //use selectExpr


 // col
 // moviesDF.select(countDistinct("director"),count("*")).show(30)




  //moviesDistinctDF.select("director").distinct().show(50)
  //moviesDF.show(10)

}
