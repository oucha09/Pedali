const {chromium}=require('playwright');
(async()=>{
const b=await chromium.launch({channel:'msedge',headless:true})
try{
 const p=await b.newPage({viewport:{width:1500,height:1000}})
 const base='http://127.0.0.1:4040'
 if(process.argv[2]=='master'){
 await p.goto('http://127.0.0.1:18080');await p.screenshot({path:'proofs/master.png'});return}
 const app=(await (await fetch(base+'/api/v1/applications')).json())[0]
 const jobs=await (await fetch(base+'/api/v1/applications/'+app.id+'/jobs')).json()
 require('fs').writeFileSync('proofs/jobs.json',JSON.stringify(jobs,null,2))
 for(const id of [0,4,3]){
 await p.goto(base+'/jobs/job/?id='+id)
 const a=p.getByText('DAG Visualization',{exact:false}).first()
 if(await a.count()){await a.click();await p.waitForTimeout(1000)}
 await p.screenshot({path:'proofs/job'+id+'.png',fullPage:true})
 }
}finally{await b.close()}
})()