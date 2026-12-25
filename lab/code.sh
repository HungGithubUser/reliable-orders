# Read-only searches in the code, run in the root of the clone.
say() { echo; echo "##### $*"; }
say "c1 migrations in the code"; git grep -hE '^\[Nop(Schema|Update)?Migration\(' -- '*.cs' | wc -l; git grep -hE '^\[Nop(Schema|Update)?Migration\(' -- '*.cs' | sort -t'"' -k2 | tail -3
say "c2 doors"; git grep -hoE '\[Http(Get|Post|Put|Patch|Delete)' -- '*.cs' | sort | uniq -c; echo "ApiController: $(git grep -E '\[ApiController|MapGet\(|MapPost\(|MapGrpcService|AddOpenApi|AddSwagger' -- '*.cs' | wc -l)"; echo "AutoValidateAntiforgeryToken: $(git grep -l 'AutoValidateAntiforgeryToken' -- '*Controller.cs' | wc -l) controller files"
say "c3 who inserts an order"; git grep -nE 'InsertOrderAsync\(' -- '*.cs' ':!*Tests*'
say "c4 who listens"; git grep -nE 'PublishAsync\(new OrderPlacedEvent' -- '*.cs'; git grep -lE 'IConsumer<OrderPlacedEvent>' -- '*.cs'
say "c5 outgoing"; git grep -lE 'HttpClient\b' -- '*.cs' ':!*Tests*' | grep -oE 'Plugins/[^/]+|Libraries/[^/]+/[^/]+|Presentation/[^/]+' | sort | uniq -c; git grep -hoE '"https?://[a-zA-Z0-9.-]+' -- '*.cs' ':!*Tests*' | sort | uniq -c | sort -rn | head -40
say "c6 sql in the code"; git grep -nE 'ExecuteNonQueryAsync\(|QueryProcAsync|new (Npgsql|Sql|MySql)Command|FromSql' -- '*.cs' ':!*Tests*' | cut -c1-170; echo "CREATE TRIGGER/FUNCTION/PROCEDURE/VIEW: $(git grep -iE 'create +(or +replace +)?(trigger|function|procedure|view)' -- '*.cs' '*.sql' | wc -l)"
say "c7 history"; git log -1 --format=%cs; git log --since='1 year ago' --no-merges --oneline | wc -l; git log --no-merges --oneline | wc -l; git log --since='1 year ago' --format= --name-only -- '*.cs' | sort | uniq -c | sort -rn | head -12
say "c8 tests"; git grep -hE '\[Test\]|\[TestCase' -- 'src/Tests/**' | wc -l; git grep -nE 'UseSqlite|AddSQLite|Data Source|SqliteConnection' -- 'src/Tests/**' | head -5; git grep -lE 'PlaceOrderAsync' -- 'src/Tests/**'
say "c9 cache"; git grep -lE 'IStaticCacheManager|ICacheKeyService' -- '*.cs' ':!*Tests*' | wc -l; git grep -nE 'DefaultCacheTime|public int .*CacheTime' -- 'src/Libraries/Nop.Core/**' | head -5; git grep -n 'class .*CacheEventConsumer' -- '*.cs' | wc -l
say "c10 version columns"; git grep -niE 'rowversion|OptimisticLock|ConcurrencyCheck|IsConcurrencyToken' -- '*.cs' | wc -l
say "c11 status numbers"; git grep -hE '^ +[A-Za-z]+ = [0-9]+' -- '*/Orders/OrderStatus.cs' '*/Payments/PaymentStatus.cs' '*/Shipping/ShippingStatus.cs'
say "c12 TODO"; git grep -nE 'TODO|HACK|FIXME' -- '*.cs' | wc -l
