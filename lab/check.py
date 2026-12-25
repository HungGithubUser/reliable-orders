import json, os, subprocess, sys, urllib.request, urllib.error
from paste import *
root, job = os.environ['GITHUB_WORKSPACE'], sys.argv[1]
b = [x for x in fences() if x.runnable]
need(len(b) == 9, 'the README has 9 blocks with commands')
run_it, write, read, health, dead_list, dead_skip, dead_replay, service_tests, all_tests = b
bench = inline('ORDERS_BENCH=1 dotnet test tests/Orders.Tests -c Release --filter RelayThroughputBenchmark --logger "console;verbosity=detailed"', all_tests)
other_port = inline('dotnet run --project src/Orders.Api -- --urls http://localhost:5080', run_it)
ORDER, BAD = '3f1c7a8e-0000-4000-8000-000000000001', '3f1c7a8e-0000-4000-8000-0000000000aa'

def http(method, path, port=5000):
    try:
        r = urllib.request.urlopen(urllib.request.Request(f'http://localhost:{port}{path}', method=method), timeout=10)
        return r.status, r.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
    except OSError as e: return 0, str(e)

def wait(what, ready, seconds=90):
    end = time.time() + seconds
    while not ready():
        if time.time() > end: fail(f'waited {seconds} s: {what}')
        time.sleep(1)
    need(True, what)

def results(out):
    m = re.search(r'total: (\d+), failed: (\d+), succeeded: (\d+), skipped: (\d+)', out)
    return m and tuple(map(int, m.groups()))

if job == 'run it':
    service, sh = Shell(root), Shell(root)
    lines = run_it.split('\n')
    print(f'\n======== PASTE, first terminal\n{run_it}========', flush=True)
    service.send(run_it)   # both lines at once; the second keeps the terminal
    text = service.until(lambda t: 'Application started' in t, 600, 'the service to start')
    need(re.findall(r'@@(\d+)@@', text) == ['0'], 'docker compose up ended with 0, dotnet run keeps the terminal')
    status, body = http('GET', '/health/ready'); print('ready, just after the start:', status, body, flush=True)
    out = sh.paste(write)
    need('{"' not in out.replace(write.split('\n')[0], '').replace(write.split('\n')[1], ''), 'both writes print nothing')
    first = sh.paste(read)
    wait('GET order answers 200', lambda: http('GET', f'/orders/{ORDER}')[0] == 200)
    wait('the order is paid', lambda: '"paid"' in http('GET', f'/orders/{ORDER}')[1].lower())
    need('"c-1"' in sh.paste(read) , 'the same command again shows the order')
    wait('ready is Healthy', lambda: json.loads(http('GET', '/health/ready')[1])['status'] == 'Healthy')
    out = sh.paste(health)
    need(out.count('Healthy') >= 2, 'live and ready say Healthy')
    # one message that cannot be read, so that there is something to list, skip and replay
    msg = f'message-id:{BAD},type:OrderPaid\t{ORDER}\tnot json\n'
    subprocess.run('docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic orders '
                   '--property parse.headers=true --property parse.key=true', shell=True, cwd=root, input=msg, text=True, check=True)
    wait('the message is parked', lambda: BAD in http('GET', f'/admin/dead-letters/{ORDER}')[1])
    fill = lambda c: c.replace('{orderId}', ORDER).replace('{messageId}', BAD)
    need(BAD in sh.paste(fill(dead_list)), 'the list shows the parked message')
    sh.paste(fill(dead_skip))
    need(http('GET', f'/admin/dead-letters/{ORDER}') == (200, '[]'), 'after the skip nothing is parked')
    sh.paste(fill(dead_replay))
    need(http('POST', f'/admin/dead-letters/{ORDER}/replay')[0] == 200, 'replay answers 200')
    service.send('\x03'); service.until(lambda t: '@@' in t, 90, 'the service to stop')
    print(f'\n======== PASTE, first terminal\n{other_port}========', flush=True)
    service.send(other_port); service.until(lambda t: 'Application started' in t, 300, 'the service to start on 5080')
    need(http('GET', f'/orders/{ORDER}', 5080)[0] == 200, 'the service answers on port 5080')
    service.send('\x03'); service.until(lambda t: '@@' in t, 90, 'the service to stop')

if job == 'benchmark':
    out = Shell(root).paste(bench)
    rates = re.findall(r'(?:pipelined|sequential) +batch=.*msg/s', out)
    need(len(rates) == 8, 'bash: 8 lines with msg/s:\n' + '\n'.join(rates))
    # the README's PowerShell way: set the variable first
    open('/tmp/bench.ps1', 'w').write('$env:ORDERS_BENCH=1\n' + bench.replace('ORDERS_BENCH=1 ', '') + 'exit $LASTEXITCODE\n')
    out = Shell(root).paste('pwsh -NoProfile -File /tmp/bench.ps1')
    need(len(re.findall(r'(?:pipelined|sequential) +batch=.*msg/s', out)) == 8, 'PowerShell: 8 lines with msg/s')

if job in ('service tests', 'all tests'):
    out = Shell(root).paste(service_tests if job == 'service tests' else all_tests, timeout=2500)
    r = results(out)
    need(r and r[1] == 0 and r[2] > 0, f'total, failed, succeeded, skipped: {r}')

if job == 'comments in zsh':
    # why no command in the README has a comment behind it: what zsh, the shell of a Mac, does with one
    z = Shell(root, ('zsh', '-f', '-i'))
    z.send('echo one   # two\necho three   # port 5000 in use (AirPlay on a Mac)? Add\nexit\n')
    t = z.until(lambda t: False, 60, 'zsh to end', eof_ok=True)
    need('\none # two\n' in t, 'zsh gives "# two" to the command')
    need('\nthree\n' not in t, 'zsh does not run the second line as bash does')

if job == 'one project alone':
    r = results(Shell(root).paste(inline('dotnet test tests/NetworkLatency.Tests', all_tests)))
    need(r and r[1] == 0 and r[2] > 0, f'total, failed, succeeded, skipped: {r}')
