const fs = require('fs');
const sdk = require('@zilliz/milvus2-sdk-node');
const grpc = require('@grpc/grpc-js');
const c = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
const counts = {};
const original = grpc.Client.prototype.makeUnaryRequest;
grpc.Client.prototype.makeUnaryRequest = function(method, ...args) {
  const name = method.split('/').pop(); counts[name] = (counts[name] || 0) + 1;
  return original.call(this, method, ...args);
};
(async () => {
  let client; const out = {version: require('@zilliz/milvus2-sdk-node/package.json').version};
  try {
    client = new sdk.MilvusClient({address: new URL(c.URI).host, token:c.Token, timeout:90000});
    out.native_list = typeof client.listRunningRequests === 'function';
    out.native_cancel = typeof client.cancelRequests === 'function';
    let r;
    if (c.Kind === 'Probe') {await client.checkHealth(); out.ok=true;}
    else if (c.Kind === 'Query') {
      r = await client.query({collection_name:c.Collection, expr:c.Expr, output_fields:['id','vector'], limit:c.Limit});
      if (Number(r.status.code || 0) || (r.status.error_code && r.status.error_code !== 'Success')) throw Object.assign(new Error(r.status.reason), {code:Number(r.status.code || -1)});
      out.ok=true;out.ids=r.data.slice(0,10).map(row=>row.id);out.rows=c.Limit<=10?r.data.slice(0,10):[];out.count=r.data.length;
    } else {
      const raw=fs.readFileSync(c.Vectors);const vectors=[];
      for(let i=0;i<c.NQ;i++){const v=[];for(let j=0;j<128;j++)v.push(raw.readFloatLE((i*128+j)*4));vectors.push(v);}
      const common={collection_name:c.Collection, limit:c.Limit, metric_type:'L2'};
      if(c.Kind==='Search') r=await client.search({...common, data:vectors, anns_field:'vector', filter:c.Expr});
      else if(c.Kind==='HybridSearch') {
        const ann={anns_field:'vector', data:vectors, expr:c.Expr, params:{metric_type:'L2'}};
        r=await client.hybridSearch({...common,data:[ann,ann],rerank:{strategy:'rrf',params:{k:60}}});
      } else throw Error('Unsupported kind '+c.Kind);
      if (Number(r.status.code || 0) || (r.status.error_code && r.status.error_code !== 'Success')) throw Object.assign(new Error(r.status.reason), {code:Number(r.status.code || -1)});
      let hits=Array.isArray(r.results[0])?r.results[0]:r.results;
      out.ok=true;out.groups=c.NQ;out.hits=hits.slice(0,c.Limit).map(h=>({id:h.id,distance:h.score}));
    }
  } catch(e) {out.ok=false;out.code=Number(e.code || -1);out.message=String(e.message || e);}
  finally {
    if(client)await client.closeConnection();
    out.rpc_counts=counts;out.rpc_count_scope='client calls, not independent transport retry observation';
    console.log(JSON.stringify(out));
  }
})().catch(e=>{console.error(e);process.exitCode=1;});
