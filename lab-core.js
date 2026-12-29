(function(root){
'use strict';
const schemas={
 orders:[['event_id','INTEGER'],['order_id','INTEGER'],['customer_id','INTEGER'],['region','TEXT'],['amount','REAL'],['status','TEXT'],['version','INTEGER'],['order_date','TEXT']],
 customers:[['customer_id','INTEGER'],['customer_name','TEXT'],['segment','TEXT']]
};
const data={
 orders:[
  [1,101,1,'South',120,'PENDING',1,'2026-12-01'],
  [2,101,1,'South',120,'COMPLETE',2,'2026-12-01'],
  [3,102,2,'West',250,'COMPLETE',1,'2026-12-01'],
  [4,103,3,'North',90,'COMPLETE',1,'2026-12-02'],
  [5,104,4,'South',150,'CANCELLED',1,'2026-12-02'],
  [6,105,1,'South',180,'COMPLETE',1,'2026-12-03'],
  [7,105,1,'South',180,'COMPLETE',2,'2026-12-03'],
  [8,106,2,'West',null,'PENDING',1,'2026-12-03'],
  [9,107,3,'North',300,'COMPLETE',1,'2026-12-04'],
  [10,108,4,'South',75,'COMPLETE',1,'2026-12-04'],
  [10,108,4,'South',75,'COMPLETE',1,'2026-12-04'],
  [12,109,null,'West',60,'COMPLETE',1,'2026-12-05']
 ],
 customers:[[1,'Asha','Enterprise'],[2,'Ravi','Retail'],[3,'Neha','Enterprise'],[4,'Kiran','Retail'],[5,'Meera','SMB']]
};
const sql=[
 {title:'Revenue by region',level:'Intermediate',goal:'Aggregate completed order events by region, count the matching rows, and rank by total amount. Event-level, before deduplication.',hint:'Filter with WHERE, then GROUP BY region. SUM ignores NULL amounts.',code:"SELECT region,\n       COUNT(*) AS events,\n       ROUND(SUM(amount), 2) AS revenue\nFROM orders\nWHERE status = 'COMPLETE'\nGROUP BY region\nORDER BY revenue DESC;"},
 {title:'CDC latest version',level:'Advanced',goal:'Reduce changes to one row per non-null order ID using the latest version. Use event ID as the tie-breaker.',hint:'ROW_NUMBER() partitions by order_id and orders version DESC, event_id DESC. Select rn = 1.',code:"WITH ranked AS (\n  SELECT order_id, customer_id, status, version, amount,\n         ROW_NUMBER() OVER (\n           PARTITION BY order_id\n           ORDER BY version DESC, event_id DESC\n         ) AS rn\n  FROM orders\n)\nSELECT order_id, status, version, amount\nFROM ranked WHERE rn = 1\nORDER BY order_id;"},
 {title:'Customer join',level:'Intermediate',goal:'Join completed order events to known customers. Inspect the customer segment and amount.',hint:'Use INNER JOIN on the customer_id columns. Rows with NULL keys do not match.',code:"SELECT o.order_id, c.customer_name, c.segment, o.amount\nFROM orders o\nJOIN customers c\n  ON o.customer_id = c.customer_id\nWHERE o.status = 'COMPLETE'\nORDER BY o.order_id, o.event_id;"},
 {title:'Data quality checks',level:'Beginner',goal:'Count total rows and detect missing customer keys and missing amounts.',hint:'CASE WHEN can convert each failed check into a numeric flag for SUM.',code:"SELECT COUNT(*) AS total_rows,\n       SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS missing_customer,\n       SUM(CASE WHEN amount IS NULL THEN 1 ELSE 0 END) AS missing_amount\nFROM orders;"},
 {title:'Running total',level:'Advanced',goal:'Remove exact duplicate events, then calculate a deterministic cumulative amount over completed events.',hint:'Use DISTINCT in a CTE, a unique order key, and an explicit ROWS window frame.',code:"WITH events AS (\n  SELECT DISTINCT event_id, order_id, order_date, amount\n  FROM orders WHERE status = 'COMPLETE'\n)\nSELECT event_id, order_date, amount,\n       SUM(amount) OVER (\n         ORDER BY order_date, event_id\n         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n       ) AS running_total\nFROM events\nORDER BY order_date, event_id;"},
 {title:'Detect duplicate events',level:'Intermediate',goal:'Find exact repeated event IDs and count their occurrences.',hint:'GROUP BY event_id and use HAVING COUNT(*) > 1.',code:"SELECT event_id, COUNT(*) AS occurrences\nFROM orders\nGROUP BY event_id\nHAVING COUNT(*) > 1\nORDER BY occurrences DESC, event_id;"}
];
const spark=[
 {title:'Filter & project',level:'Beginner',goal:'Select completed order events with an amount of at least 100. Show order_id, region and amount in descending amount order.',hint:'Use filter() with F.col comparisons, select(), then orderBy().',code:'from pyspark.sql import functions as F\n\nresult = (orders\n  .filter((F.col("status") == "COMPLETE") & (F.col("amount") >= 100))\n  .select("order_id", "region", "amount")\n  .orderBy(F.desc("amount"), F.asc("order_id"))\n)\nresult.show()'},
 {title:'Group & aggregate',level:'Intermediate',goal:'Group completed events by region, count rows, sum amount and rank by revenue.',hint:'groupBy("region").agg(F.count("*").alias("events"), F.sum("amount").alias("revenue")).',code:'from pyspark.sql import functions as F\n\nresult = (orders\n  .filter(F.col("status") == "COMPLETE")\n  .groupBy("region")\n  .agg(F.count("*").alias("events"), F.sum("amount").alias("revenue"))\n  .orderBy(F.desc("revenue"))\n)\nresult.show()'},
 {title:'Data quality exceptions',level:'Intermediate',goal:'Identify rows with a missing customer key or missing amount, and inspect issue records.',hint:'isNull() returns a boolean condition. Combine expressions with | for OR.',code:'from pyspark.sql import functions as F\n\nresult = (orders\n  .filter(F.col("customer_id").isNull() | F.col("amount").isNull())\n  .select("event_id", "order_id", "customer_id", "amount")\n  .orderBy("event_id")\n)\nresult.show()'},
 {title:'Exact deduplication',level:'Intermediate',goal:'Remove exact duplicate records across all columns, then select and sort the key event fields. This does not implement CDC latest-version logic.',hint:'dropDuplicates() without a subset removes exact duplicate rows; it is not a deterministic latest-version selector.',code:'result = (orders\n  .dropDuplicates()\n  .select("event_id", "order_id", "version", "status")\n  .orderBy("event_id")\n)\nresult.show()'},
 {title:'Join customer dimension',level:'Advanced',goal:'Inner join orders to customers on customer_id, keeping completed events only.',hint:'Use join(customers, "customer_id", "inner") before filtering and projecting.',code:'from pyspark.sql import functions as F\n\nresult = (orders\n  .join(customers, "customer_id", "inner")\n  .filter(F.col("status") == "COMPLETE")\n  .select("order_id", "customer_name", "segment", "amount")\n  .orderBy("order_id", "amount")\n)\nresult.show()'},
 {title:'Derived columns',level:'Intermediate',goal:'Compute an illustrative 10% tax amount for completed events, then show rounded amounts.',hint:'withColumn can add a derived column using F.col, arithmetic and F.round.',code:'from pyspark.sql import functions as F\n\nresult = (orders\n  .filter(F.col("status") == "COMPLETE")\n  .withColumn("tax", F.round(F.col("amount") * 0.10, 2))\n  .select("order_id", "amount", "tax")\n  .orderBy("order_id")\n)\nresult.show()'}
];
function rowsFor(name){if(!data[name])throw Error('Unknown dataset: '+name);const columns=schemas[name].map(x=>x[0]);return {columns,rows:data[name].map(r=>r.slice())};}
function makeFrame(name){const f=rowsFor(name);return {columns:f.columns,rows:f.rows.map(r=>Object.fromEntries(f.columns.map((c,i)=>[c,r[i]])))};}
function splitTop(s,separators){let out=[],start=0,depth=0,quote='',escaped=false;for(let i=0;i<s.length;i++){let c=s[i];if(quote){if(escaped){escaped=false;continue;}if(c==='\\'){escaped=true;continue;}if(c===quote)quote='';continue;}if(c==='"'||c==="'"){quote=c;continue;}if('([{'.includes(c))depth++;else if(')]}'.includes(c))depth--;else if(depth===0&&separators.includes(c)){out.push(s.slice(start,i).trim());start=i+1;}}if(depth!==0||quote)throw Error('Unbalanced parentheses or quotes.');out.push(s.slice(start).trim());return out.filter(Boolean);}
function matchClose(s,start){let depth=0,quote='',escaped=false;for(let i=start;i<s.length;i++){let c=s[i];if(quote){if(escaped)escaped=false;else if(c==='\\')escaped=true;else if(c===quote)quote='';continue;}if(c==='"'||c==="'"){quote=c;continue;}if(c==='(')depth++;if(c===')'&&--depth===0)return i;if(c!==')'&&c!=='('){} }throw Error('Unclosed method call.');}
function unwrap(s){s=s.trim();while(s[0]==='('&&matchClose(s,0)===s.length-1)s=s.slice(1,-1).trim();return s;}
function str(s){s=s.trim();if(!/^(['"])[\s\S]*\1$/.test(s))throw Error('Expected a quoted column or value: '+s);return s.slice(1,-1);}
function numeric(s){const n=Number(s);if(!/^[-+]?\d+(?:\.\d+)?$/.test(s.trim())||!Number.isFinite(n))throw Error('Expected a number: '+s);return n;}
function listArgs(s){return splitTop(s,',');}
function colExists(f,c){if(!f.columns.includes(c))throw Error('Unknown column "'+c+'". Available: '+f.columns.join(', '));return c;}
function frame(f,rows,columns=f.columns){return {columns:columns.slice(),rows};}
function opAtTop(s,ops){let d=0,q='',esc=false;for(let i=0;i<s.length;i++){const c=s[i];if(q){if(esc)esc=false;else if(c==='\\')esc=true;else if(c===q)q='';continue;}if(c==='"'||c==="'"){q=c;continue;}if(c==='('||c==='[')d++;else if(c===')'||c===']')d--;if(d===0)for(const op of ops)if(s.startsWith(op,i))return [s.slice(0,i),op,s.slice(i+op.length)];}return null;}
function valExpr(s,f,row){s=unwrap(s);let m;
 if((m=s.match(/^F\.col\((['"])(.*?)\1\)$/)))return row[colExists(f,m[2])];
 if((m=s.match(/^F\.(upper|lower|trim)\((.*)\)$/s))){const x=valExpr(m[2],f,row);if(x==null)return null;return m[1]==='upper'?String(x).toUpperCase():m[1]==='lower'?String(x).toLowerCase():String(x).trim();}
 if((m=s.match(/^F\.round\((.*)\)$/s))){const a=listArgs(m[1]);if(a.length!==2)throw Error('F.round expects value and precision.');const x=valExpr(a[0],f,row),n=numeric(a[1]);if(n<0||n>8||n%1)throw Error('Use precision 0 through 8.');return x==null?null:Number(Number(x).toFixed(n));}
 const op=opAtTop(s,['+','-'])||opAtTop(s,['*','/']);if(op&&op[0].trim()){const a=valExpr(op[0],f,row),b=valExpr(op[2],f,row);if(a==null||b==null)return null;const n=op[1]==='+'?Number(a)+Number(b):op[1]==='-'?Number(a)-Number(b):op[1]==='*'?Number(a)*Number(b):Number(a)/Number(b);return Number.isFinite(n)?n:null;}
 if(/^(['"])[\s\S]*\1$/.test(s))return str(s);if(s==='None')return null;if(/^[-+]?\d+(?:\.\d+)?$/.test(s))return numeric(s);throw Error('Unsupported value expression: '+s);}
function truth(s,f,row){s=unwrap(s);const or=opAtTop(s,['|']);if(or){const a=truth(or[0],f,row),b=truth(or[2],f,row);return a===true||b===true?true:a==null||b==null?null:false;}const and=opAtTop(s,['&']);if(and){const a=truth(and[0],f,row),b=truth(and[2],f,row);return a===false||b===false?false:a==null||b==null?null:true;}
 if(s.startsWith('~')){let v=truth(s.slice(1),f,row);return v==null?null:!v;}
 let m=s.match(/^(.*)\.(isNull|isNotNull)\(\)$/s);if(m){const v=valExpr(m[1],f,row);return m[2]==='isNull'?v==null:v!=null;}
 const compare=opAtTop(s,['>=','<=','==','!=','>','<']);if(!compare)throw Error('Use F.col comparisons, isNull(), or isNotNull() in filter.');const a=valExpr(compare[0],f,row),b=valExpr(compare[2],f,row);if(a==null||b==null)return null;switch(compare[1]){case'==':return a===b;case'!=':return a!==b;case'>=':return a>=b;case'<=':return a<=b;case'>':return a>b;case'<':return a<b;} }
function columnsArgs(a,f){if(a.length===1&&a[0].trim().startsWith('[')){a=listArgs(a[0].trim().slice(1,-1));}return a.map(x=>colExists(f,str(x)));}
function orderKey(s,f){let m=s.match(/^F\.(desc|asc)\((['"])(.*?)\2\)$/);return m?{col:colExists(f,m[3]),asc:m[1]==='asc'}:{col:colExists(f,str(s)),asc:true};}
function compareVal(a,b,asc){if(a===b)return 0;if(a==null)return asc?-1:1;if(b==null)return asc?1:-1;return (a<b?-1:a>b?1:0)*(asc?1:-1);}
function runSpark(code){if(code.length>10000)throw Error('Keep code under 10,000 characters.');const env={orders:makeFrame('orders'),customers:makeFrame('customers')};let result=null,output=null,groupCols=null;
 // Comments outside quoted strings are removed without interpreting arbitrary Python.
 const clean=code.replace(/#[^\n]*/g,'').trim();
 const statements=splitTop(clean,'\n;');for(let statement of statements){statement=statement.trim();if(!statement)continue;if(/^from pyspark\.sql import functions as F$/.test(statement))continue;let m=statement.match(/^([a-zA-Z_]\w*)\s*=\s*([\s\S]+)$/);const assign=m?m[1]:null;let s=unwrap(m?m[2]:statement).trim();const first=s.match(/^([a-zA-Z_]\w*)/);if(!first||!env[first[1]])throw Error('Start with orders, customers or a previously assigned DataFrame.');let f=frame(env[first[1]],env[first[1]].rows.map(r=>({...r})));s=s.slice(first[0].length).trim();let grouped=null,terminal=false;
 while(s.length){let method=s.match(/^\.\s*([a-zA-Z_]\w*)\s*\(/);if(!method)throw Error('Expected a DataFrame method near: '+s.slice(0,40));const start=method[0].length-1,end=matchClose(s,start);const name=method[1],raw=s.slice(start+1,end),a=listArgs(raw);s=s.slice(end+1).trim();if(terminal)throw Error('No methods supported after show() or count().');if(grouped&&name!=='agg')throw Error('Use agg() directly after groupBy().');
  switch(name){
   case'filter':case'where':if(a.length!==1)throw Error('filter expects one expression.');f=frame(f,f.rows.filter(r=>truth(a[0],f,r)===true));break;
   case'select':{let cols=columnsArgs(a,f);if(!cols.length)throw Error('select needs columns.');f=frame(f,f.rows.map(r=>Object.fromEntries(cols.map(c=>[c,r[c]]))),cols);break;}
   case'withColumn':{if(a.length!==2)throw Error('withColumn expects name and expression.');let c=str(a[0]),cols=f.columns.includes(c)?f.columns:f.columns.concat(c);f=frame(f,f.rows.map(r=>({...r,[c]:valExpr(a[1],f,r)})),cols);break;}
   case'groupBy':grouped=columnsArgs(a,f);break;
   case'agg':{if(grouped===null)throw Error('Use groupBy before agg in this lab.');const aggs=a.map(x=>{let z=x.match(/^F\.(sum|count|avg|min|max)\((['"])(.*?)\2\)(?:\.alias\((['"])(.*?)\4\))?$/);if(!z)throw Error('Unsupported aggregate: '+x);const col=z[3];if(!(col==='*'&&z[1]==='count'))colExists(f,col);return {kind:z[1],col,alias:z[5]||z[1]+'('+col+')'};});const gs=new Map();for(const row of f.rows){let key=JSON.stringify(grouped.map(c=>row[c]));if(!gs.has(key))gs.set(key,[]);gs.get(key).push(row);}if(grouped.length===0&&gs.size===0)gs.set('[]',[]);const out=[];for(const [key,rs] of gs){let keys=JSON.parse(key),r=Object.fromEntries(grouped.map((c,i)=>[c,keys[i]]));for(const g of aggs){const vals=(g.col==='*'?rs:rs.map(x=>x[g.col]).filter(x=>x!=null));let v;if(g.kind==='count')v=vals.length;else if(!vals.length)v=null;else if(g.kind==='sum')v=vals.reduce((n,x)=>n+Number(x),0);else if(g.kind==='avg')v=vals.reduce((n,x)=>n+Number(x),0)/vals.length;else if(g.kind==='min')v=vals.reduce((a,b)=>a<b?a:b);else v=vals.reduce((a,b)=>a>b?a:b);r[g.alias]=v;}out.push(r);}f=frame(f,out,grouped.concat(aggs.map(x=>x.alias)));grouped=null;break;}
   case'orderBy':case'sort':{let args=a.filter(x=>!/^ascending\s*=/.test(x)),keys=args.map(x=>orderKey(x,f));let flag=a.find(x=>/^ascending\s*=/.test(x));if(flag){let v=flag.split('=')[1].trim();if(v!=='True'&&v!=='False')throw Error('ascending must be True or False.');keys.forEach(k=>k.asc=v==='True');}f=frame(f,f.rows.slice().sort((x,y)=>{for(const k of keys){let v=compareVal(x[k.col],y[k.col],k.asc);if(v)return v;}return 0;}));break;}
   case'limit':{if(a.length!==1)throw Error('limit expects an integer.');let n=numeric(a[0]);if(n<0||n%1)throw Error('limit must be non-negative integer.');f=frame(f,f.rows.slice(0,n));break;}
   case'dropDuplicates':case'distinct':{if(name==='distinct'&&a.length)throw Error('distinct takes no arguments.');let cols=a.length?columnsArgs(a,f):f.columns;if(a.length)throw Error('This browser sandbox supports exact deduplication only. Use dropDuplicates() without a subset, or distinct().');let seen=new Set();f=frame(f,f.rows.filter(r=>{let key=JSON.stringify(cols.map(c=>r[c]));if(seen.has(key))return false;seen.add(key);return true;}));break;}
   case'join':{if(a.length<2||a.length>3)throw Error('Use join(customers, "customer_id", "inner") or "left".');const other=env[a[0].trim()];if(!other)throw Error('Unknown join DataFrame.');const key=str(a[1]),kind=a[2]?str(a[2]):'inner';if(!['inner','left','left_outer'].includes(kind))throw Error('Only inner and left joins are supported.');colExists(f,key);colExists(other,key);const added=other.columns.filter(c=>c!==key);if(added.some(c=>f.columns.includes(c)))throw Error('Overlapping non-key columns are not supported.');const out=[];for(const r of f.rows){const matches=other.rows.filter(o=>r[key]!=null&&o[key]!=null&&r[key]===o[key]);if(matches.length)matches.forEach(o=>out.push({...r,...Object.fromEntries(added.map(c=>[c,o[c]]))}));else if(kind!=='inner')out.push({...r,...Object.fromEntries(added.map(c=>[c,null]))});}f=frame(f,out,f.columns.concat(added));break;}
   case'show':{const n=a.length?numeric(a[0]):20;if(n<0||n%1||a.length>1)throw Error('Use show() or show(n).');output={columns:f.columns,rows:f.rows.slice(0,n).map(r=>f.columns.map(c=>r[c]))};terminal=true;break;}
   case'count':if(a.length)throw Error('count() takes no arguments.');output={columns:['count'],rows:[[f.rows.length]]};terminal=true;break;
   default:throw Error('Unsupported PySpark method: '+name+'. See supported syntax below the lab.');
  }
 }
 if(grouped!==null)throw Error('Finish groupBy with agg().');if(assign){if(terminal)throw Error('Assign a DataFrame before calling show() or count().');env[assign]=f;}result=f;
 }
 if(output)return output;if(!result)throw Error('No DataFrame expression found.');return {columns:result.columns,rows:result.rows.slice(0,200).map(r=>result.columns.map(c=>r[c]))};
}
function matchExpected(actual,expected){if(!actual||!expected)return false;const norm=x=>JSON.stringify({columns:x.columns.map(String),rows:x.rows.map(row=>row.map(v=>typeof v==='number'?Math.round(v*1e8)/1e8:v))});return norm(actual)===norm(expected);}
const api={schemas,data,sql,spark,rowsFor,runSpark,matchExpected};
if(typeof module!=='undefined'&&module.exports)module.exports=api;else root.LabCore=api;
})(typeof self!=='undefined'?self:globalThis);
