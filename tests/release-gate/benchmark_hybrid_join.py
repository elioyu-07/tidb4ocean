import pymysql,time,statistics,hashlib,json
cases={
 'status_1': 'k.status=1',
 'status_lt_10':'k.status<10',
 'status_lt_90':'k.status<90',
}
qbase='SELECT COUNT(*) AS c FROM hybrid_perf.tikv_large_orders k JOIN analytics.cancel_orders e ON e.id=k.id WHERE {f}'
def run(mode):
 conn=pymysql.connect(host='127.0.0.1',port=24000,user='root',database='test',autocommit=True);cur=conn.cursor();cur.execute('SET CATALOG=lake');cur.execute("SET tidb_runtime_filter_mode='LOCAL'");cur.execute(f"SET tidb_hash_join_version='{mode}'")
 out={}
 for n,f in cases.items():
  q=qbase.format(f=f); cur.execute(q);cur.fetchall(); ts=[]; vals=[]
  for _ in range(5):
   t=time.perf_counter();cur.execute(q); vals=list(cur.fetchall());ts.append((time.perf_counter()-t)*1000)
  cur.execute("SELECT SELECTED_FILES,PRUNED_FILES,READ_FILES,`ROWS`,`BYTES`,PUSHED_DOWN,RESIDUAL,FINAL_STATE FROM information_schema.tidb_external_scan_metrics WHERE SOURCE_TABLE='cancel_orders' ORDER BY TABLE_ID DESC LIMIT 1")
  m=cur.fetchone(); out[n]={'p50':statistics.median(ts),'p95':sorted(ts)[3],'value':vals,'metrics':m}
 conn.close(); return out
print(json.dumps({'legacy':run('legacy'),'optimized':run('optimized')},default=str,indent=2))
