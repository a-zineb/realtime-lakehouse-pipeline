// Partie 6 - GraphX (Scala / RDD) on the SAME vertices and edges exported by 06_graphframes.ipynb.
//
// Run inside the jupyter container (see scripts/run_part6_graphx.sh):
//   spark-shell --master spark://spark-master:7077 ... -i /workspace/scripts/part6_graphx.scala
//
// Steps: string ids -> unique numeric VertexId (Long), Graph(verticesRDD, edgesRDD),
//        degrees, connectedComponents, pageRank, then degree comparison with GraphFrames on Rabat.
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import spark.implicits._

val base = "s3a://lake/gold/graph_analysis"
def timed[T](label: String)(f: => T): (T, Double) = {
  val t0 = System.nanoTime(); val r = f; val s = (System.nanoTime() - t0) / 1e9
  println(f"[time] $label%-28s $s%.3f s"); (r, s)
}

// ---------------------------------------------------------------- 1. read + numeric ids
val v = spark.read.parquet(s"$base/vertices")     // id, type, city, label
val e = spark.read.parquet(s"$base/edges")        // src, dst, relationship, city, final_status, created_at

// GraphX needs Long ids: zipWithUniqueId gives each string id a unique Long (no collision possible)
val idMap = v.select("id").as[String].rdd.zipWithUniqueId().toDF("id", "vid").cache()
println(s"vertices: ${v.count()} | edges: ${e.count()} | unique numeric ids: ${idMap.count()}")

val verticesRDD: RDD[(VertexId, (String, String, String))] =
  v.join(idMap, "id").select("vid", "id", "type", "city").as[(Long, String, String, String)].rdd
   .map { case (vid, id, t, c) => (vid, (id, t, c)) }

val edgesRDD: RDD[Edge[String]] =
  e.join(idMap.withColumnRenamed("id", "src").withColumnRenamed("vid", "srcId"), "src")
   .join(idMap.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dstId"), "dst")
   .select("srcId", "dstId", "relationship").as[(Long, Long, String)].rdd
   .map { case (s, d, r) => Edge(s, d, r) }

val graph = Graph(verticesRDD, edgesRDD).cache()
println(s"Graph: ${graph.vertices.count()} vertices, ${graph.edges.count()} edges")

// ---------------------------------------------------------------- 2. degrees
val (deg, tDeg) = timed("degrees (full graph)") { val d = graph.degrees.cache(); d.count(); d }
val degTyped = graph.vertices.join(deg).map { case (_, ((id, t, c), d)) => (id, t, c, d) }.toDF("id", "type", "city", "degree")
println("Top 5 restaurants and couriers by degree (GraphX):")
degTyped.filter($"type".isin("restaurant", "courier")).orderBy(desc("degree")).show(10, false)

// ---------------------------------------------------------------- 3. connected components
val (cc, tCc) = timed("connectedComponents") { val c = graph.connectedComponents().vertices.cache(); c.count(); c }
val ccTyped = graph.vertices.join(cc).map { case (_, ((id, t, city), comp)) => (id, t, city, comp) }
  .toDF("id", "type", "city", "component")
val compSizes = ccTyped.groupBy("component").agg(count("*").alias("size"),
  countDistinct("city").alias("cities"), concat_ws(",", collect_set("city")).alias("city_list"))
  .orderBy(desc("size"))
println(s"connected components: ${compSizes.count()}")
compSizes.show(10, false)

// ---------------------------------------------------------------- 4. PageRank
val (pr, tPr) = timed("pageRank (tol 0.001)") { val p = graph.pageRank(0.001).vertices.cache(); p.count(); p }
val prTyped = graph.vertices.join(pr).map { case (_, ((id, t, c), r)) => (id, t, c, r) }
  .toDF("id", "type", "city", "pagerank")
println("Top 10 vertices by PageRank:")
prTyped.orderBy(desc("pagerank")).show(10, false)
println("Top 3 couriers by PageRank:")
prTyped.filter($"type" === "courier").orderBy(desc("pagerank")).show(3, false)

// ---------------------------------------------------------------- 5. comparison with GraphFrames (Rabat)
val rabat = graph.subgraph(vpred = (_, attr) => attr._3 == "Rabat",
                           epred = t => t.srcAttr._3 == "Rabat" && t.dstAttr._3 == "Rabat").cache()
val times = (1 to 3).map { _ => timed("degrees Rabat subgraph") { rabat.degrees.count() }._2 }.sorted
val tRabat = times(1)
val gxRabat = rabat.vertices.join(rabat.degrees).map { case (_, ((id, _, _), d)) => (id, d) }.toDF("id", "degree_graphx")
val gfRabat = spark.read.parquet(s"$base/degrees_graphframes_rabat").withColumnRenamed("degree", "degree_graphframes")
val cmp = gxRabat.join(gfRabat, Seq("id"), "full_outer")
val mismatches = cmp.filter($"degree_graphx".isNull || $"degree_graphframes".isNull ||
                            $"degree_graphx" =!= $"degree_graphframes").count()
val gfTime = spark.read.parquet(s"$base/timings_graphframes").select("seconds").as[Double].head()
println(f"Rabat degrees -> GraphX: ${gxRabat.count()} vertices, GraphFrames: ${gfRabat.count()} vertices, mismatches: $mismatches")
println(f"Rabat degrees median time -> GraphX: $tRabat%.3f s | GraphFrames: $gfTime%.3f s")
cmp.orderBy(desc("degree_graphx")).show(5, false)

// ---------------------------------------------------------------- 6. export
degTyped.write.mode("overwrite").parquet(s"$base/graphx_degrees")
ccTyped.write.mode("overwrite").parquet(s"$base/graphx_components")
prTyped.write.mode("overwrite").parquet(s"$base/graphx_pagerank")
Seq(("graphx", "degrees_full", tDeg), ("graphx", "connected_components", tCc), ("graphx", "pagerank", tPr),
    ("graphx", "degrees_rabat", tRabat), ("graphframes", "degrees_rabat", gfTime))
  .toDF("engine", "metric", "seconds").write.mode("overwrite").parquet(s"$base/timings_comparison")
println("exported graphx_degrees, graphx_components, graphx_pagerank, timings_comparison")
System.exit(0)
