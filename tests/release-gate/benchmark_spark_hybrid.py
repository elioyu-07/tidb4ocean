import time,statistics,json,hashlib
from pyspark.sql import SparkSession
cases={'status_1':'status=1','status_lt_10':'status<10','status_lt_90':'status<90'}
s=(SparkSession.builder.appName('hybrid-jdbc').master('local[2]').config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions').config('spark.sql.catalog.lake','org.apache.iceberg.spark.SparkCatalog').config('spark.sql.catalog.lake.catalog-impl','org.apache.iceberg.rest.RESTCatalog').config('spark.sql.catalog.lake.uri','http://127.0.0.1:28181').config('spark.sql.catalog.lake.warehouse','s3://warehouse').config('spark.sql.catalog.lake.io-impl','org.apache.iceberg.aws.s3.S3FileIO').config('spark.sql.catalog.lake.s3.endpoint','http://127.0.0.1:19010').config('spark.sql.catalog.lake.s3.path-style-access','true').config('spark.sql.catalog.lake.s3.access-key-id','minioadmin').config('spark.sql.catalog.lake.s3.secret-access-key','minioadmin').config('spark.sql.catalog.lake.s3.region','us-east-1').config('spark.sql.shuffle.partitions','4').getOrCreate());s.sparkContext.setLogLevel('ERROR')
url='jdbc:mysql://127.0.0.1:24000/hybrid_perf?useSSL=false&serverTimezone=UTC'; props={'user':'root','password':'','driver':'com.mysql.cj.jdbc.Driver'}
out={}
for n,f in cases.items():
 db=f'(SELECT id,status FROM hybrid_perf.tikv_large_orders WHERE {f}) k'
 q='SELECT COUNT(*) AS c FROM kv k JOIN lake.analytics.cancel_orders e ON e.id=k.id'
 df=s.read.jdbc(url=url,table=db,properties=props); df.createOrReplaceTempView('kv')
 s.sql(q).collect(); ts=[]; rows=[]
 for _ in range(5):
  t=time.perf_counter();rows=s.sql(q).collect();ts.append((time.perf_counter()-t)*1000)
 out[n]={'p50':statistics.median(ts),'p95':sorted(ts)[3],'value':[r.asDict() for r in rows],'times':ts}
print(json.dumps(out,indent=2));s.stop()
