source ${0:A:h}/lib.sh
git config --global user.name Example; git config --global user.email example@example.invalid
work xunit; dotnet new xunit -o shop >/dev/null; cd shop; rm UnitTest1.cs
cat > T.cs <<'X'
public static class C { static int now, max; public static async Task Go() { var n = Interlocked.Increment(ref now); lock (typeof(C)) { if (n > max) max = n; File.WriteAllText("/tmp/max", max.ToString()); } await Task.Delay(700); Interlocked.Decrement(ref now); } }
public class A { [Fact] public Task T() => C.Go(); }
public class B { [Fact] public Task T() => C.Go(); }
public class D { [Fact] public Task T() => C.Go(); }
X
grep -o 'Include="xunit[^"]*" Version="[^"]*"' *.csproj
run xunit-default 'dotnet test 2>&1 | tail -1; echo "at once: $(cat /tmp/max)"'
run xunit-one 'dotnet test -- xUnit.ParallelizeTestCollections=false 2>&1 | tail -1; echo "at once: $(cat /tmp/max)"'
