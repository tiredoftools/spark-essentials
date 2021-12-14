package anayakpart5RDD

import java.lang

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, DataFrameReader, Dataset, SparkSession,Row}


import scala.io.Source

object LearningRDDFundamentals extends App {

val spark = SparkSession.builder().appName("LearningRDDs")
  .config("spark.master","local")
  .getOrCreate()

// A SparkContext is the entry point for low-level API functionality. You access it through the SparkSession
val sc = spark.sparkContext // for creating RDDs, you need spark context

// ==========================different ways to create RDDs :
   // #1 This turns a single node collection into a parallel collection.
   // For example : Scala's collection data structures like list into spark's distributed collection like RDD.
   // create a rdd from from respective language collection : for scala : List(of something) => rdd
  val numbersRDD = sc.parallelize(1 to 1000000)

// #2 parallelized file read into list of objects, #1 and #2 above are same, in a way that both uses parallelize method, #2 just uses Scala's user defined function to read a file.
// Now, Is this different in anyways ? Any performance impact since we are using scala io library and not the structured API for reading a file. io library is used however since function is passed onto parallelized method
// read should still happen in parallel on the cluster , just that the tungsten improvements and all that are available to DF APIs are not there in RDD APIs. More digging required.

  case class stocks(company:String,date:String,price:Double)
  def readstocksfile(filename:String) = {
    //val d: Iterator[String] =
      Source.fromFile(filename)
      .getLines()
      .drop(1)
      .map(line => line.split(",")) // returns array of string
      .map(lineitems => stocks(lineitems(0),lineitems(1),lineitems(2).toDouble))
        .toList
  }

val filename = "src/main/resources/data/stocks.csv"

  val arr: Seq[Array[String]] = Source.fromFile(filename)
    .getLines()
    .drop(1)
    .map(line => line.split(","))
      .toList

  println("printing array items")
  //arr.foreach(println)
  //arr.map(a => println(a(0)))//,a(1),a(2)))

  // Row object instantiated below , perhaps in the order of schema of a dataframe that we might have defined.
  val myRow = Row("Ayan",null,"Nayak",1,false)



  val stocksRDD: RDD[stocks] = sc.parallelize(readstocksfile("src/main/resources/data/stocks.csv"))

  // #3 Using textfile method on spark context, each object in the RDD represents a line of a textfile
  val ss: RDD[String] = sc.textFile("src/main/resources/data/stocks.csv")

  val ssstocks = ss.map(s => stocks(s.split(",")(0),s.split(",")(1),s.split(",")(2).toDouble))


  /*
  https://stackoverflow.com/questions/29383578/how-to-convert-rdd-object-to-dataframe-in-spark
  this is RDD[stocks] , we can convert this to a data frame using .toDF method provided we have imported spark implicits but need a different approach if it is  RDD[Row] , Why?
  the SO link above gives some explanation. OOO background would back it easy to understand this.

  * Research this : rowRDD.map{case Row(field1: Long, field2: MyType) => field2}
   */
  val ssstocksbetter: RDD[stocks] = ss.map(s=>s.split(",")).map(a=>stocks(a(0),a(1),a(2).toDouble))

  import spark.implicits._ // What is spark implicits ??
  val ssdf = ssstocksbetter.toDF()

 //=====================================

// notice a rdd is not of a type Row
  val rddarray: RDD[(String, Array[Double])] = sc.parallelize(
    Seq(
      ("first", Array(2.0, 1.0, 2.1, 5.4)),
      ("test", Array(1.5, 0.5, 0.9, 3.7)),
      ("choose", Array(8.0, 2.9, 9.1, 2.5))
    )
  )
println("=================printing the doubled array items=======================")
  val doublearr= rddarray.map(r => r._2).flatMap(y =>y).map(elem => elem*2)
  doublearr.take(10).foreach(println)





  //doublearr.foreach(f => _ * 2)
  //doublearr.take(100).foreach(println)



 // parallelize method expects a list of objects , function readstocksfile is passed into it , which is responsible for converting the file into list of objects
 // parallelize runs on a distributed cluster and function readstocksfile is passed into it meaning that the function is serialized and ran on cluster ? Need to find out
  // RDDs give you complete control because every record in an RDD is a just a Java or Python object



  // print few objects from RDD , notice it prints stocks(MSFT,Jun 1 2000,32.54) , how to print normal values ? Need to find out.
  stocksRDD.take(10).foreach(println)
  stocksRDD.take(10).foreach(s => println(s.company,s.date,s.price))

// this returns dataFrameReader vs df1 returns dataframe and hence rdd method can be invoked upon it.
  val df: DataFrameReader = spark.read.format("src/main/resources/data/stocks.csv")
    .option("inferSchema","true")
    .option("header","true")

  val df1: DataFrame = spark.read.option("inferSchema","true").option("header","true").csv("src/main/resources/data/stocks.csv")

  //val dfrdd = df1.rdd.map()

  //val ds: RDD[lang.Long] = spark.range(500).rdd



  // create a dataframe from a RDD , providing header to it and accessing individual record, column etc ...


  // create a dataframe from respective language collection : for scala : List(of something) => dataframe, providing header to it and accessing individual record, column etc ...




  // create a RDD from dataframe






  //



}
