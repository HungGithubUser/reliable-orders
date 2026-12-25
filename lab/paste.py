"""Pastes the command blocks of README.md into an interactive bash in a terminal, all lines of a block at once.
Any exit code that is not the expected one, a line that never ran, or a missing text ends the job with an error."""
import os, pty, re, select, sys, time, struct, fcntl, termios

README = open(os.path.join(os.environ.get('GITHUB_WORKSPACE', '.'), 'README.md'), encoding='utf-8').read()
CMD = re.compile(r'(docker|dotnet|node|git|npm|curl|cd|[A-Z_]+=\S+ dotnet)\b')
ANSI = re.compile(r'\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07\x1b]*(\x07|\x1b\\)|\x1b[()][A-Z0-9]|\x1b[=>]')

class Block(str):
    pass

def fences():
    """Every ``` block without a language or with bash: (text, runnable)."""
    out = []
    for m in re.finditer(r'^```(\w*)\n(.*?)^```$', README, re.M | re.S):
        if m[1] in ('', 'bash'):
            b = Block(m[2]); b.at = m.start(); b.runnable = bool(CMD.match(m[2])); out.append(b)
    return out

def inline(text, after=None):
    """A command between backticks in the text; it must stand in the README as given, behind block `after`."""
    at = README.find('`' + text + '`', after.at if after is not None else 0)
    if at < 0: fail(f'not in the README, or not behind the block: {text}')
    b = Block(text + '\n'); b.at = at
    return b

def fail(why):
    print(f'\n::error::{why}', flush=True); sys.exit(1)

def need(ok, what):
    if not ok: fail('NOT TRUE: ' + what)
    print(f'\n   CHECKED: {what}', flush=True)

class Shell:
    def __init__(self, cwd, shell=('bash', '--norc', '--noprofile', '-i')):
        rc = os.path.expanduser('~/inputrc'); open(rc, 'w').write('set enable-bracketed-paste off\n')
        env = {k: v for k, v in os.environ.items() if not re.match(r'CI$|GITHUB_|RUNNER_|ACTIONS_', k)}
        env.update(TERM='xterm', PS1='$ ', INPUTRC=rc, PROMPT_COMMAND=r"printf '\n@@%s@@\n' $?")
        self.pid, self.fd = pty.fork()
        if self.pid == 0:
            os.chdir(cwd); os.execvpe(shell[0], shell, env)
        fcntl.ioctl(self.fd, termios.TIOCSWINSZ, struct.pack('HHHH', 50, 200, 0, 0))
        self.buf = ''
        if shell[0] == 'bash': self.until(lambda t: '@@0@@' in t, 30, 'the first prompt')

    def until(self, ready, timeout, what, eof_ok=False, raw=False):
        end = time.time() + timeout
        while not ready(self.buf if raw else self.text()):
            left = end - time.time()
            if left <= 0: fail(f'waited {timeout} s for {what}')
            if select.select([self.fd], [], [], min(left, 5))[0]:
                try: data = os.read(self.fd, 65536)
                except OSError: data = b''
                if not data:
                    if eof_ok: return self.text()
                    fail(f'the terminal closed while waiting for {what}')
                data = data.decode('utf-8', 'replace'); self.buf += data
                sys.stdout.write(data); sys.stdout.flush()
        return self.text()

    def text(self):
        return ANSI.sub('', self.buf).replace('\r', '')

    def send(self, text):
        self.buf = ''; os.write(self.fd, text.encode())

    def paste(self, block, expect=None, timeout=1800):
        """Returns the output. `expect`: the exit code of each line, default all 0."""
        lines = block.rstrip('\n').split('\n'); expect = expect or [0] * len(lines)
        print(f'\n======== PASTE ({len(lines)} lines)\n{block.rstrip()}\n========', flush=True)
        t0 = time.time(); self.send('\n'.join(lines) + '\n')
        codes = lambda t: [int(c) for c in re.findall(r'@@(\d+)@@', t)]
        out = self.until(lambda t: len(codes(t)) >= len(lines), timeout, f'{len(lines)} commands to end', raw=True)
        need(codes(out) == expect, f'exit codes {codes(out)}, expected {expect}, {time.time() - t0:.0f} s')
        return out
