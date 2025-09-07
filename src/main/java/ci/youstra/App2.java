package ci.youstra;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

public class App2 {
    public static void main(String[] args) {
        SparkConf conf = new SparkConf().setAppName("Sales total by city and year").setMaster("local[*]");
        JavaSparkContext sc = new JavaSparkContext(conf);

        JavaRDD<String> rddLines = sc.textFile("sales.txt");

        String header = rddLines.first();
        JavaRDD<String> rddItems = rddLines.filter(line -> !line.equals(header));

        JavaPairRDD<String, Double> cityYearAndPrice = rddItems.mapToPair(line -> {
            String[] parts = line.split(",");
            String date = parts[0];
            String year = date.split("-")[0];
            String city = parts[1];
            Double price = Double.parseDouble(parts[3]);
            return new Tuple2<>(city + "-" + year, price);
        });

        JavaPairRDD<String, Double> cityYearSalesTotal = cityYearAndPrice.reduceByKey(Double::sum);

        cityYearSalesTotal.foreach(elem -> System.out.println(elem._1 + " => " + elem._2));

        sc.close();
    }
}

