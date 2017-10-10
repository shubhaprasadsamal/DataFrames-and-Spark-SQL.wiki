Welcome to the DataFrames-and-Spark-SQL wiki!

### Data Frames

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

4. 
