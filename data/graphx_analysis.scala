// graphx_analysis.scala : analyse GraphX par tenant (Spark 3.5.3, Scala 2.12)
// Lancement (voir README) :
//   spark-shell --master local[2] --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
//     --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 ... -i /home/jovyan/data/graphx_analysis.scala
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import spark.implicits._

val inBase  = sys.env.getOrElse("GRAPH_IN",  "s3a://lake/graph/input/")
val outBase = sys.env.getOrElse("GRAPH_OUT", "s3a://lake/gold/graph_analysis/")

val vdf = spark.read.parquet(inBase + "vertices/")
val edf = spark.read.parquet(inBase + "edges/")

// 1. Identifiant numérique unique (VertexId = Long) pour chaque sommet, à partir de l'identifiant texte stable "T1:U:007"
val idMap: DataFrame = vdf.select("id").rdd.map(_.getString(0)).sortBy(identity).zipWithIndex().toDF("id", "vid")
val vtx: DataFrame = vdf.join(idMap, "id")
val vertices: RDD[(VertexId, (String, String, String))] =
  vtx.select("vid", "id", "tenant_id", "type").rdd.map(r => (r.getLong(0), (r.getString(1), r.getString(2), r.getString(3))))

val e: DataFrame = (edf
  .join(idMap.withColumnRenamed("id", "src").withColumnRenamed("vid", "svid"), "src")
  .join(idMap.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dvid"), "dst"))
val edges: RDD[Edge[String]] =
  e.select("svid", "dvid", "relationship").rdd.map(r => Edge(r.getLong(0), r.getLong(1), r.getString(2)))

// 2. Graphe complet : contrôle d'isolation (arêtes dont les deux extrémités n'ont pas le même tenant)
val graph = Graph(vertices, edges)
println(s"GraphX : ${graph.numVertices} sommets, ${graph.numEdges} arêtes")
val cross = graph.triplets.filter(t => t.srcAttr._2 != t.dstAttr._2)
println(s"Arêtes inter-tenant : ${cross.count()}")
cross.map(t => s"  ${t.srcAttr._1} -> ${t.dstAttr._1} (${t.attr})").collect().foreach(println)

// 3. Un graphe par tenant : sous-graphe dont les deux extrémités appartiennent au tenant
case class Timing(tenant_id: String, algo: String, millis: Long)
var timings = Seq.empty[Timing]
def timed[A](t: String, algo: String)(f: => A): A = {
  val t0 = System.nanoTime()
  val r = f
  timings = timings :+ Timing(t, algo, (System.nanoTime() - t0) / 1000000)
  r
}

val tenants: Array[String] = vdf.select("tenant_id").distinct().orderBy("tenant_id").collect().map(_.getString(0))

val perTenant: Array[DataFrame] = tenants.map { t =>
  val sg = graph.subgraph(epred = tr => tr.srcAttr._2 == t && tr.dstAttr._2 == t, vpred = (_, a) => a._2 == t)
  sg.cache()
  val deg  = timed(t, "degrees") { val d = sg.degrees; d.count(); d }
  val ind  = sg.inDegrees
  val outd = sg.outDegrees
  val cc   = timed(t, "connectedComponents") { val c = sg.connectedComponents().vertices; c.count(); c }
  val pr   = timed(t, "pageRank") { val p = sg.pageRank(0.0001).vertices; p.count(); p }
  val base = sg.vertices.map { case (vid, (id, ten, ty)) => (vid, id, ten, ty) }.toDF("vid", "id", "tenant_id", "type")
  (base
    .join(deg.toDF("vid", "degree"), Seq("vid"), "left")
    .join(ind.toDF("vid", "in_degree"), Seq("vid"), "left")
    .join(outd.toDF("vid", "out_degree"), Seq("vid"), "left")
    .join(cc.toDF("vid", "component"), Seq("vid"), "left")
    .join(pr.toDF("vid", "pagerank"), Seq("vid"), "left")
    .na.fill(0, Seq("degree", "in_degree", "out_degree")))
}

val metrics: DataFrame = perTenant.reduce(_ union _).cache()
metrics.write.mode("overwrite").partitionBy("tenant_id").parquet(outBase + "graphx_metrics/")
val timingsDf = timings.toDF()
timingsDf.write.mode("overwrite").parquet(outBase + "graphx_timings/")

// 4. Résumé par tenant
tenants.foreach { t =>
  val m = metrics.filter(col("tenant_id") === t)
  println(s"=== Tenant $t : ${m.count()} sommets, ${m.select("component").distinct().count()} composante(s) connexe(s)")
  println("Top 3 degré :")
  m.orderBy(desc("degree")).select("id", "type", "degree").show(3, false)
  println("Top 3 PageRank :")
  m.orderBy(desc("pagerank")).select("id", "type", "pagerank").show(3, false)
}
println("Temps d'exécution (ms) :")
timingsDf.show(20, false)
println("GRAPHX-TERMINE")
System.exit(0)
