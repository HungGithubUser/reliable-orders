using System.Data.Common;using System.Diagnostics;using System.Net;using System.Net.Sockets;using System.Text;
using Microsoft.EntityFrameworkCore;using Microsoft.EntityFrameworkCore.Diagnostics;using Microsoft.Extensions.DependencyInjection;using Microsoft.Extensions.Hosting;using Microsoft.Extensions.Logging;using Npgsql;
using Testcontainers.PostgreSql;using Xunit;using Xunit.Abstractions;
public class T(ITestOutputHelper o):IAsyncLifetime{
readonly PostgreSqlContainer pg=new PostgreSqlBuilder("postgres:17-alpine").WithUsername("postgres").WithPassword("p").WithDatabase("postgres").WithCommand("-c","max_connections=300").Build();
string direct="";
public async Task InitializeAsync(){await pg.StartAsync();direct=pg.GetConnectionString()+";Pooling=false";}
public Task DisposeAsync()=>pg.DisposeAsync().AsTask();
async Task<long> Sql(string s){await using var c=new NpgsqlConnection(direct);await c.OpenAsync();return Convert.ToInt64(await new NpgsqlCommand(s,c).ExecuteScalarAsync()??0);}
[Fact]public Task JobQueue()=>Jobs.All(direct,Sql,o.WriteLine);
[Fact]public Task CancelA()=>Go('A');[Fact]public Task CancelB()=>Go('B');[Fact]public Task CancelC()=>Go('C');[Fact]public Task CancelD()=>Go('D');[Fact]public Task CancelE()=>Go('E');
async Task Go(char smp){
var px=new Proxy(pg.Hostname,pg.GetMappedPublicPort(5432));
var cs=$"Host=127.0.0.1;Port={px.Port};Username=postgres;Password=p;Database=postgres;Timeout=5";
var f=new F(cs);await using(var d=new F(direct).CreateDbContext())await d.Database.EnsureCreatedAsync();
await Sql("create function slow() returns trigger language plpgsql as $$begin perform pg_sleep(4);return null;end$$");
o.WriteLine($"EF {typeof(DbContext).Assembly.GetName().Version} Npgsql {typeof(NpgsqlConnection).Assembly.GetName().Version}");
foreach(var kase in new[]{"a1 cancel in wait, server away","a2 commit answer lost, server away, cancel in wait","b1 answer to COMMIT 6 s late","b2 answer to COMMIT 1 s late","b3 COMMIT itself runs 4 s","b4 COMMIT request 5 s late","c cancelled before call","x commit answer lost, no cancel"})
for(var r=1;r<=3;r++){
 var k=kase[..2].Trim();NpgsqlConnection.ClearAllPools();px.Mode="pass";
 await Sql("truncate \"Orders\",\"Outbox\",\"Payments\",\"Stock\",processed_messages");await Sql("insert into \"Stock\" values(1,100)");
 if(k=="b3")foreach(var t in new[]{"Orders","Payments","Stock"})await Sql($"create constraint trigger slow after insert or update on \"{t}\" deferrable initially deferred for each row execute function slow()");
 var id=Guid.NewGuid();
 async Task<string> Call(CancellationToken ct){switch(smp){
  case 'A':await S.A(f,new(id,"a"),ct);return "ok";case 'B':await S.B(f,new(id,"b"),ct);return "ok";case 'C':return (await S.C(f,1,id,ct)).ToString();
  case 'D':await using(var db=f.CreateDbContext()){db.Payments.Add(new Payment{Id=id});await S.D(db,id,ct);return "ok";}
  default:await S.E(cs,1,id,ct);return "ok";}}
 async Task<string> Try(CancellationToken ct){try{return await Call(ct);}catch(OperationCanceledException e){return "OCE("+(e.InnerException?.GetType().Name??"-")+")";}catch(Exception e){var x=e;while(x.InnerException!=null&&x is not PostgresException)x=x.InnerException;return e.GetType().Name+":"+(x is PostgresException p?p.SqlState:x.Message);}}
 async Task<string> Rows(){var n=await Sql("select count(*) from \"Orders\"");return smp switch{'A'=>$"{n}",'B'=>$"{n}+{await Sql("select count(*) from \"Outbox\"")}",'D'=>$"{await Sql("select count(*) from \"Payments\"")}",_=>$"{await Sql("select count(*) from processed_messages")}, stock -{100-await Sql("select \"Quantity\" from \"Stock\"")}"};}
 K.Inserts=0;K.Commits=0;using var cts=new CancellationTokenSource();var sw=Stopwatch.StartNew();var at=TimeSpan.Zero;
 cts.Token.Register(()=>at=sw.Elapsed);
 px.Arm(k switch{"a1"=>"refuse","a2"=>"cut","b1"=>"late6","b2"=>"late1","b4"=>"hold","x"=>"cut1",_=>"pass"});
 if(k[0]=='a')cts.CancelAfter(6000);if(k=="c")cts.Cancel();if(k[0]=='b')px.OnCommit=()=>cts.CancelAfter(300);
 var res=await Try(cts.Token);var took=sw.Elapsed-at;px.OnCommit=null;var ins=K.Inserts;var com=px.CommitSeen;
 var now=await Rows();
 // restart of the same work with the same id, at once, server healthy again
 px.Mode="pass";NpgsqlConnection.ClearAllPools();
 var again=await Try(default);while(px.Held>0)await Task.Delay(50);await Task.Delay(300);
 while(await Sql("select count(*) from pg_stat_activity where state='active' and pid<>pg_backend_pid() and backend_type='client backend'")>0)await Task.Delay(100);
 var mid=await Rows();var third=await Try(default);var end=await Rows();
var want=smp switch{'B'=>"1+1",'C' or 'E'=>"1, stock -1",_=>"1"};var none=smp switch{'B'=>"0+0",'C' or 'E'=>"0, stock -0",_=>"0"};Assert.True(now==want||now==none,now);Assert.True(mid==want||mid==none,mid);Assert.Equal(want,end);
 if(k=="b3")foreach(var t in new[]{"Orders","Payments","Stock"})await Sql($"drop trigger slow on \"{t}\"");
 o.WriteLine($"{kase} | {smp} {r} | {res} | {took.TotalSeconds:0.0}s after cancel | inserts sent {ins}, COMMITs {com} | rows at return {now} | restart {again}, rows {mid} | third {third}, rows {end}");
}
}}
enum ReservationResult{Reserved,AlreadyDone,OutOfStock} record Msg(Guid OrderId,string Customer);class OutOfStockException:Exception{}
class Order{public Guid Id{get;set;}public string Customer{get;set;}="";}class OutboxMessage{public Guid Id{get;set;}=Guid.NewGuid();public Guid OrderId{get;set;}public string Type{get;set;}="";}class Payment{public Guid Id{get;set;}}class Stock{public int Id{get;set;}public int Quantity{get;set;}}class ProcessedMessage{public Guid MessageId{get;set;}}
class Db(DbContextOptions<Db> o):DbContext(o){public DbSet<Order> Orders=>Set<Order>();public DbSet<OutboxMessage> Outbox=>Set<OutboxMessage>();public DbSet<Payment> Payments=>Set<Payment>();public DbSet<Stock> Stock=>Set<Stock>();public DbSet<ProcessedMessage> Processed=>Set<ProcessedMessage>();
protected override void OnModelCreating(ModelBuilder b){b.Entity<ProcessedMessage>(e=>{e.ToTable("processed_messages");e.HasKey(p=>p.MessageId);e.Property(p=>p.MessageId).HasColumnName("message_id");});b.Entity<Stock>().Property(s=>s.Id).ValueGeneratedNever();b.Entity<Payment>().Property(s=>s.Id).ValueGeneratedNever();}}
class StockDb(string cs,bool retry):Db(F.Opt(cs,retry)){}
class F(string cs):IDbContextFactory<Db>{public static DbContextOptions<Db> Opt(string cs,bool retry)=>new DbContextOptionsBuilder<Db>().UseNpgsql(cs,x=>{if(retry)x.EnableRetryOnFailure();}).AddInterceptors(new K()).Options;public Db CreateDbContext()=>new(Opt(cs,true));}
class K:DbCommandInterceptor{public static int Inserts,Commits;static void N(DbCommand c){if(c.CommandText.Contains("insert into",StringComparison.OrdinalIgnoreCase))Interlocked.Increment(ref Inserts);}
public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(DbCommand c,CommandEventData e,InterceptionResult<DbDataReader> r,CancellationToken t=default){N(c);return new(r);}
public override ValueTask<InterceptionResult<int>> NonQueryExecutingAsync(DbCommand c,CommandEventData e,InterceptionResult<int> r,CancellationToken t=default){N(c);return new(r);}}
class Proxy{
 readonly string host;readonly int port;readonly TcpListener l=new(IPAddress.Loopback,0);public int Port;public volatile string Mode="pass";public Action? OnCommit;public int CommitSeen,Held;
 public Proxy(string h,int p){host=h;port=p;l.Start();Port=((IPEndPoint)l.LocalEndpoint).Port;_=Loop();}
 public void Arm(string m){CommitSeen=0;Mode=m;}
 async Task Loop(){while(true){var c=await l.AcceptTcpClientAsync();_=Serve(c);}}
 async Task Serve(TcpClient c){
  if(Mode=="refuse"){c.Close();return;}
  var s=new TcpClient();try{await s.ConnectAsync(host,port);}catch{c.Close();return;}
  c.NoDelay=s.NoDelay=true;var delay=0;var cut=false;var cs=c.GetStream();var ss=s.GetStream();
  async Task Up(){var b=new byte[65536];try{while(true){var n=await cs.ReadAsync(b);if(n==0)break;
    if(Encoding.ASCII.GetString(b,0,n).Contains("COMMIT\0")){Interlocked.Increment(ref CommitSeen);var m=Mode;
     if(m=="late6")delay=6000;if(m=="late1")delay=1000;if(m is "cut" or "cut1"){cut=true;Mode=m=="cut"?"refuse":"pass";}
     OnCommit?.Invoke();
     if(m=="hold"){Mode="pass";Interlocked.Increment(ref Held);try{await Task.Delay(5000);await ss.WriteAsync(b.AsMemory(0,n));await Task.Delay(300);}finally{Interlocked.Decrement(ref Held);}continue;}}
    await ss.WriteAsync(b.AsMemory(0,n));}}catch{}
   try{s.Close();}catch{}}
  async Task Down(){var b=new byte[65536];try{while(true){var n=await ss.ReadAsync(b);if(n==0)break;
    if(cut){break;}if(delay>0){var d=delay;delay=0;await Task.Delay(d);}
    try{await cs.WriteAsync(b.AsMemory(0,n));}catch{}}}catch{}
   try{c.Close();}catch{}}
  await Task.WhenAll(Up(),Down());}
}
