package ci.youstra;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.Arrays;

public class Main {
    public static void main(String[] args) {

        SparkConf conf = new SparkConf().setAppName("Sales").setMaster("local[*]");
        JavaSparkContext sc = new JavaSparkContext(conf);

        JavaRDD<String> rddLines = sc.textFile("sales.txt");
        String header = rddLines.first();
        JavaRDD<String> rddItems = rddLines.filter(line -> !line.equals(header));
        JavaPairRDD<String, Double> cityPairRdd = rddItems.mapToPair(word -> new Tuple2<>(word.split(",")[1], Double.parseDouble(word.split(",")[3])));
        JavaPairRDD<String, Double> citySalesTotal = cityPairRdd.reduceByKey((elem, accuml) -> elem + accuml);
        citySalesTotal.foreach(elem -> System.out.println(elem._1+" "+elem._2));
    }
}