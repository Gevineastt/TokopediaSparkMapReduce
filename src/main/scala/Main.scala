import org.apache.spark.{SparkConf, SparkContext}

object Main {
  def main(args: Array[String]): Unit = {
    val inputPath = if (args.length > 0) args(0) else "/user/input_reviews/tokopedia_reviews_mr.tsv"
    val ratingOutPath = if (args.length > 1) args(1) else "/user/output_reviews/rating_count"
    val wordOutPath = if (args.length > 2) args(2) else "/user/output_reviews/word_count"

    val conf = new SparkConf().setAppName("TokopediaSparkMapReduce")
    val sc = new SparkContext(conf)

    try {
      val validRows = sc.textFile(inputPath)
        .filter(_.trim.nonEmpty)
        .map(_.split("\t", -1))
        .filter(_.length >= 7)

      // 1. MapReduce: hitung jumlah ulasan per rating (kolom ke-1)
      val ratingCounts = validRows
        .map { cols =>
          val rating = cols(1).trim
          (rating, 1L)
        }
        .reduceByKey(_ + _)

      ratingCounts
        .map { case (rating, count) => s"$rating\t$count" }
        .saveAsTextFile(ratingOutPath)

      // 2. MapReduce: hitung frekuensi kata pada teks ulasan (kolom ke-6)
      val wordCounts = validRows
        .flatMap { cols =>
          cols(6).toLowerCase
            .replaceAll("[^a-z0-9\\s]", " ")
            .split("\\s+")
            .filter(_.nonEmpty)
            .map(word => (word, 1L))
        }
        .reduceByKey(_ + _)

      wordCounts
        .map { case (word, count) => s"$word\t$count" }
        .saveAsTextFile(wordOutPath)
    } finally {
      sc.stop()
    }
  }
}
