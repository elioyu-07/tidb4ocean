import time,statistics,json
from pyspark.sql import SparkSession
cases={
'full_join_count':('SELECT COUNT(*) AS c FROM kv k JOIN lake.analytics.cancel_orders_big e ON e.id=k.id','all'),
'filtered_join_count':('SELECT COUNT(*) AS c FROM kv k JOIN lake.analytics.cancel_orders_big e ON e.id=k.id WHERE k.status<10','all'),
'group_by_join':('SELECT k.join_group,COUNT(*) AS c FROM kv k JOIN lake.analytics.cancel_orders_big e ON e.id=k.id GROUP BY k.join_group ORDER BY k.join_group','all'),
'large_result_1m':('SELECT e.id,e.payload FROM kv k JOIN lake.analytics.cancel_orders_big e ON e.id=k.id WHERE k.status<10 ORDER BY e.id LIMIT 1000000','stream'),
}
s=(SparkSession.builder.appName('stress-large').master('local[2]').config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions').config('spark.sql.catalog.lake','org.apache.iceberg.spark.SparkCatalog').config('spark.sql.catalog.lake.catalog-impl','org.apache.iceberg.rest.RESTCatalog').config('spark.sql.catalog.lake.uri','http://127.0.0.1:28181').config('spark.sql.catalog.lake.warehouse','s3://warehouse').config('spark.sql.catalog.lake.io-impl','org.apache.iceberg.aws.s3.S3FileIO').config('spark.sql.catalog.lake.s3.endpoint','http://127.0.0.1:19010').config('spark.sql.catalog.lake.s3.path-style-access','true').config('spark.sql.catalog.lake.s3.access-key-id','minioadmin').config('spark.sql.catalog.lake.s3.secret-access-key','minioadmin').config('spark.sql.catalog.lake.s3.region','us-east-1').config('spark.sql.shuffle.partitions','8').getOrCreate());s.sparkContext.setLogLevel('ERROR')
url='jdbc:mysql://127.0.0.1:24000/stress_perf?useSSL=false&serverTimezone=UTC';props={'user':'root','password':'','driver':'com.mysql.cj.jdbc.Driver','fetchsize':'100000'}
out={}
for n,(q,mode) in cases.items():
 print('warm',n,flush=True)
 # push status<10 to JDBC when applicable; full uses all 10m rows
 where=' WHERE status<10' if 'filtered' in n or 'large_result' in n else ''
 df=s.read.jdbc(url=url,table=f'(SELECT id,join_group,status,amount_cents FROM stress_perf.tikv_10m_orders{where}) k',column='id',lowerBound=0,upperBound=10000000,numPartitions=8,properties=props);df.createOrReplaceTempView('kv')
 warm=s.sql(q)
 if mode=='stream': sum(1 for _ in warm.toLocalIterator())
 else: warm.collect()
 ts=[];rowcounts=[]
 for i in range(2):
  t=time.perf_counter();d=s.sql(q)
  if mode=='stream': cnt=sum(1 for _ in d.toLocalIterator())
  else: cnt=len(d.collect())
  dt=(time.perf_counter()-t)*1000;ts.append(dt);rowcounts.append(cnt);print(n,i,dt,cnt,flush=True)
 out[n]={'p50_ms':statistics.median(ts),'p95_ms':max(ts),'result_rows':rowcounts}
print(json.dumps(out,indent=2));s.stop()
