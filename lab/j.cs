using System.Diagnostics;using Microsoft.Extensions.DependencyInjection;using Microsoft.Extensions.Hosting;using Microsoft.Extensions.Logging;using Npgsql;
static class Jobs{
 public static int Ms=20;public const int Max=3;
 // every start and end is written on its own connection, so a rollback does not hide it
 public static async Task Run(NpgsqlDataSource db,int id){
  await Exec(db,$"insert into runs values({id},'start')");await Task.Delay(Ms);if(id<0)throw new Exception("always fails");await Exec(db,$"insert into runs values({id},'end')");}
 public static async Task Exec(NpgsqlDataSource db,string s){await using var c=db.CreateCommand(s);await c.ExecuteNonQueryAsync();}
  // the worker as the new text describes it
 public class Worker(NpgsqlDataSource db):BackgroundService{protected override async Task ExecuteAsync(CancellationToken stop){
  await Task.Yield();
  while(!stop.IsCancellationRequested){object? id=null;
   try{
    await using var conn=await db.OpenConnectionAsync();await using var tx=await conn.BeginTransactionAsync();
    await using var pick=new NpgsqlCommand($"select id from jobs where not done and attempts < {Max} order by id limit 1 for update skip locked",conn,tx);
    id=await pick.ExecuteScalarAsync();
    if(id!=null){await Run(db,(int)id);await using var mark=new NpgsqlCommand("update jobs set done = true where id = @id",conn,tx);mark.Parameters.AddWithValue("id",id);await mark.ExecuteNonQueryAsync();await tx.CommitAsync();}
   }catch(Exception){ // transaction is disposed = rolled back here
    if(id!=null)await Exec(db,$"update jobs set attempts = attempts + 1 where id = {id}");}
   if(id==null)try{await Task.Delay(100,stop);}catch(OperationCanceledException){}
  }}}
 static IHost Host1(string cs,int n,double timeout){var b=Host.CreateApplicationBuilder();b.Logging.ClearProviders();b.Services.AddSingleton<NpgsqlDataSource>(_=>NpgsqlDataSource.Create(cs.Replace(";Pooling=false","")));b.Services.Configure<HostOptions>(o=>o.ShutdownTimeout=TimeSpan.FromSeconds(timeout));for(var i=0;i<n;i++)b.Services.AddSingleton<IHostedService,Worker>();return b.Build();}
 public static async Task All(string cs,Func<string,Task<long>> sql,Action<string> log){
  await sql("create table if not exists jobs(id int primary key,done bool not null default false,attempts int not null default 0)");await sql("create table if not exists runs(id int,what text)");
  async Task Reset(int bad,int good){await sql("truncate jobs,runs");await sql($"insert into jobs(id) select -g from generate_series(1,{bad}) g");await sql($"insert into jobs(id) select g from generate_series(1,{good}) g");}
  foreach(var (w,bad) in new[]{(1,1),(8,1),(8,20)})for(var r=1;r<=3;r++){Ms=20;await Reset(bad,40);using var h=Host1(cs,w,5);await h.StartAsync();await Task.Delay(6000);await h.StopAsync();
   log($"always failing: {w} worker(s), {bad} bad job(s), run {r}: runs per bad job {await sql("select coalesce(min(n),0) from (select count(*) n from runs where id<0 group by id) x")} to {await sql("select max(n) from (select count(*) n from runs where id<0 group by id) x")}, attempts {await sql("select min(attempts) from jobs where id<0")} to {await sql("select max(attempts) from jobs where id<0")}; good done {await sql("select count(*) from jobs where done")} of 40, good runs {await sql("select count(*) from runs where id>0 and what='end'")}");}
  for(var r=1;r<=3;r++){Ms=200;await Reset(1,30);var h=Host1(cs,2,5);await h.StartAsync();await Task.Delay(1500);var sw=Stopwatch.StartNew();await h.StopAsync();var t=sw.Elapsed;var st=await sql("select count(*) from runs where id>0 and what='start'");var dn=await sql("select count(*) from jobs where done");h.Dispose();
   using var h2=Host1(cs,2,5);await h2.StartAsync();await Task.Delay(5000);await h2.StopAsync();
   log($"stop on token run {r}: StopAsync {t.TotalSeconds:0.00}s, good started {st} finished {dn}; after restart done {await sql("select count(*) from jobs where done")} of 30, starts {await sql("select count(*) from runs where id>0 and what='start'")}, bad job runs {await sql("select count(*) from runs where id<0")}");}
 }}
