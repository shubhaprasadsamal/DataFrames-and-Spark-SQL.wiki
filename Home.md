Welcome to the DataFrames-and-Spark-SQL wiki!

### Data Frames


### Data Frames Operations:

1. Create the structure of the class:

case class Orders(

     | order_id: Int,

     | order_date: String,

     | order_customer_id: Int,

     | order_status: String

     | );

2. Create the RDD of the data:

val orders = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

3. Load the RDD into class:

val ordersDF = orders.map(rec => {

     | val r = rec.split(",")

     | Orders(r(0).toInt,r(1),r(2).toInt,r(3))

     | }).toDF

ordersDF.show(5)

ordersDF.select("order_id").take(10).foreach(println)

ordersDF.select("order_id","order_date").take(10).foreach(println)

ordersDF.printSchema()

ordersDF.filter(ordersDF("order_status")==="COMPLETE").show()

ordersDF.filter(ordersDF("order_status")==="COMPLETE" or ordersDF("order_status")==="CLOSED").show()

### SQLContext accessing DataFrames:

###Regular Import:

Import org.apache.spark.SparkConf

Import org.apache.spark.SparkContext

OR

Import org.apache.spark.{SparkConf, SparkContext}

val conf = new SparkConf().setAppName("DataFrames").setMaster("local")

val sc = new SparkContext(conf)

SQLCOntext Import:

Import org.apache.spark.sql.SQLContext

val sqlcontext = new SQLContext(sc)

1. Create the structure of the class:

case class Orders(

     | order_id: Int,

     | order_date: String,

     | order_customer_id: Int,

     | order_status: String

     | );

2. Create the RDD of the data:

val orders = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

3. Load the RDD into class:

val ordersDF = orders.map(rec => {

     | val r = rec.split(",")

     | Orders(r(0).toInt,r(1),r(2).toInt,r(3))

     | }).toDF

4. Register the data frame into a temp table:

ordersDF.registerTempTable("orders")

sqlcontext.sql("select * from orders limit 10").collect().foreach(println)

### Problem Statement:- Calculate the Revenue for closed and completed order for each day

*** Data Frame Operation ***

1. case class Orders(

     | order_id: Int,

     | order_date: String,

     | order_customer_id: Int,

     | order_status: String);

2. val orders = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

3. val ordersDF = orders.map(rec=> {

     | val r = rec.split(",")

     | Orders(r(0).toInt,r(1),r(2).toInt,r(3))

     | }).toDF

4. case class Order_items(

     | order_item_id: Int,

     | order_item_order_id: Int,

     | order_item_product_id: Int,

     | order_item_quantity: Int,

     | order_item_subtotal: Double,

     | order_item_product_price: Double);

5. val order_items = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/order_items")

6. val order_itemsDF = orders.map(rec=> {

     | val r = rec.split(",")

     | Order_items(r(0).toInt,r(1).toInt,r(2).toInt,r(3).toInt,r(4).toDouble,r(5).toDouble)

     | }).toDF

7. Filter ordersDF with COMPLETED and CLOSED data:

val ordersDFFilter = ordersDF.filter(ordersDF("order_status")==="COMPLETE" or ordersDF("order_status")==="CLOSED")

8. Join filtered ordersDF and order_itemsDF:

val ordersJoin = ordersDFFilter.join(order_itemsDF,

     | ordersDFFilter("order_id") === order_itemsDF("order_item_order_id"))

9. ordersJoin.printSchema()

10. import org.apache.spark.sql.functions._

11. orderJoin.groupBy("Order_status").agg(sum("order_item_subtotal")).show()

*** SQL query Operation ***

1. ** Import SQLContext APIs:**

import org.apache.spark.{SparkConf,SparkContext}

val conf = new SparkConf().setAppName("Data Frames").setMaster("local")

val sc = new SparkContext(conf)

import org.apache.spark.sql.SQLContext

val sqlContext = new SQLContext(sc)

import sqlContext.implicits._

2. ** Create Orders case class **

case class Orders(
     | order_id: Int,
     | order_date: String,
     | order_customer_id: Int,
     | order_status: String
     | );


3. ** Create RDD of orders dataset **

val orders = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

4. ** Create orders data frame **


val ordersDF = orders.map(rec => {
     | val r = rec.split(",")
     | Orders(r(0).toInt,r(1),r(2).toInt,r(3))
     | }).toDF()


5. ** Register data frame into orders temp table **

ordersDF.registerTempTable("orders")

sqlContext.sql("select * from orders limit 10").show()

6. ** Create Order_items case class **

case class Order_items(
     | order_item_id: Int,
     | order_item_order_id: Int,
     | order_item_product_id: Int,
     | order_item_quantity: Int,
     | order_item_subtotal: Double,
     | order_item_product_price: Double);

7. ** Create RDD of order_items dataset **

val order_items = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/order_items")

8. ** Create order_items data frame **

val order_itemsDF = order_items.map(rec=> {
     | val r = rec.split(",")
     | Order_items(r(0).toInt,r(1).toInt,r(2).toInt,r(3).toInt,r(4).toDouble,r(5).toDouble)
     | }).toDF()

9. ** Register data frame into order_items temp table **

ordersDF.registerTempTable("order_items")

sqlContext.sql("select * from order_items limit 10").show()

10. Join orders and order_items in order to calculate the total revenue per date

sqlContext.sql("select order_date,sum(order_item_subtotal) as DailyRevenue from orders join order_items on order_id = order_item_id where order_status in ('COMPLETED','CLOSED') group by order_date").show(5)

** Need to check if order_id of "orders" is same as order_item_id of "order_items"**


sqlContext.sql("select order_date,sum(order_item_subtotal) as DailyRevenue from orders join order_items on order_id = order_item_order_id where order_status in ('COMPLETED','CLOSED') group by order_date").show(5)


