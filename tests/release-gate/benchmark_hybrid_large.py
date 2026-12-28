import pymysql,time,statistics,json
cases={
'full_join_count':'SELECT COUNT(*) FROM stress_perf.tikv_10m_orders k JOIN analytics.cancel_orders_big e ON e.id=k.id',
'filtered_join_count':'SELECT COUNT(*) FROM stress_perf.tikv_10m_orders k JOIN analytics.cancel_orders_big e ON e.id=k.id WHERE k.status<10',
'group_by_join':'SELECT k.join_group,COUNT(*) FROM stress_perf.tikv_10m_orders k JOIN analytics.cancel_orders_big e ON e.id=k.id GROUP BY k.join_group ORDER BY k.join_group',
'large_result_1m':'SELECT e.id,e.payload FROM stress_perf.tikv_10m_orders k JOIN analytics.cancel_orders_big e ON e.id=k.id WHERE k.status<10 ORDER BY e.id LIMIT 1000000',
}
conn=pymysql.connect(host='127.0.0.1',port=24000,user='root',autocommit=True);cur=conn.cursor();cur.execute('SET CATALOG=lake');cur.execute("SET tidb_hash_join_version='optimized'");cur.execute("SET tidb_mem_quota_query=8589934592");out={}
for n,q in cases.items():
 print('warm',n,flush=True);cur.execute(q); rows=cur.fetchall(); print('warm rows',len(rows),flush=True)
 ts=[]; lens=[]
 for i in range(2):
  t=time.perf_counter();cur.execute(q);rows=cur.fetchall();dt=(time.perf_counter()-t)*1000;ts.append(dt);lens.append(len(rows)); print(n,i,dt,len(rows),flush=True)
 cur.execute("SELECT SELECTED_FILES,PRUNED_FILES,READ_FILES,`ROWS`,`BYTES`,PUSHED_DOWN,FINAL_STATE FROM information_schema.tidb_external_scan_metrics WHERE SOURCE_TABLE='cancel_orders_big' ORDER BY TABLE_ID DESC LIMIT 1");m=cur.fetchone();out[n]={'p50':statistics.median(ts),'p95':max(ts),'rows':lens,'metrics':m}
print(json.dumps(out,default=str,indent=2))
