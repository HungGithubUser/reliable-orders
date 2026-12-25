say() { echo; echo "##### $*"; }
say p1; git grep -hE '^\[Nop(Schema|Update)?Migration\(' -- '*.cs' | wc -l
say p3; git grep -hoE '\[Http(Get|Post|Put|Delete)' -- '*.cs' | sort | uniq -c; git grep -nE '\[ApiController|MapPost\(' -- '*.cs'
say p4; git grep -n 'InsertOrderAsync(' -- '*.cs' ':!*Tests*'
say p5; git grep -l 'IConsumer<OrderPlacedEvent>'
say p8; git grep -hE ' = [0-9]+' -- '*/OrderStatus.cs'
say p14; git grep -lE 'BackgroundService|IHostedService|IScheduleTask\b' -- '*.cs' ':!*Tests*'
say p15; git grep -l 'IStaticCacheManager' -- '*.cs' ':!*Tests*' | wc -l; git grep -n 'DefaultCacheTime {' -- '*.cs'
