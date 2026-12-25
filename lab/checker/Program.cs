// Compiles the code blocks in memory (Roslyn) against the reference lists that build.sh made. Nothing is run.
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

var jobs = JsonSerializer.Deserialize<List<Job>>(File.ReadAllText(args[0]), JsonSerializerOptions.Web)!;
var parse = new CSharpParseOptions(LanguageVersion.Latest);
var options = new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable, allowUnsafe: true);
var profiles = new Dictionary<string, List<MetadataReference>>();
foreach (var list in Directory.GetFiles(args[2]).Where(f => !f.EndsWith(".json")))
{
    var refs = File.ReadAllLines(list).Where(l => l.EndsWith(".dll") && File.Exists(l)).Select(l => (MetadataReference)MetadataReference.CreateFromFile(l)).ToList();
    var name = Path.GetFileName(list);
    if (name is "main" or "oldest" or "newest") refs.Add(Sample(refs, name));
    profiles[name] = refs;
}

// The sample service (reliable-orders) and its test fixture: many blocks come from it.
MetadataReference Sample(List<MetadataReference> refs, string name)
{
    var files = Directory.GetFiles(args[3] + "/src/Orders.Api", "*.cs", SearchOption.AllDirectories).Where(f => !Regex.IsMatch(f, "/(bin|obj)/"))
        .Append(args[3] + "/tests/Orders.Tests/Infrastructure.cs");
    var trees = files.Select(f => CSharpSyntaxTree.ParseText(File.ReadAllText(f), parse, f)).ToList();
    string[] ns = ["System", "System.IO", "System.Linq", "System.Net.Http", "System.Net.Http.Json", "System.Threading", "System.Threading.Tasks", "System.Collections.Generic",
        "Microsoft.AspNetCore.Builder", "Microsoft.AspNetCore.Hosting", "Microsoft.AspNetCore.Http", "Microsoft.AspNetCore.Routing",
        "Microsoft.Extensions.Configuration", "Microsoft.Extensions.DependencyInjection", "Microsoft.Extensions.Hosting", "Microsoft.Extensions.Logging", "Xunit"];
    trees.Add(CSharpSyntaxTree.ParseText(string.Concat(ns.Select(n => $"global using {n};")) + "public partial class Program;", parse));
    var c = CSharpCompilation.Create("Sample", trees, refs, options.WithOutputKind(OutputKind.ConsoleApplication));
    using var ms = new MemoryStream();
    var r = c.Emit(ms);
    if (!r.Success) throw new Exception($"{name}: the sample service does not compile: " + string.Join("\n", r.Diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error).Take(5)));
    return MetadataReference.CreateFromImage(ms.ToArray());
}

(List<Diagnostic> Errors, List<Diagnostic> Warnings, SyntaxTree Tree) Compile(string source, string profile)
{
    var tree = CSharpSyntaxTree.ParseText(source, parse);
    var top = tree.GetRoot().ChildNodes().Any(n => n is GlobalStatementSyntax);
    var c = CSharpCompilation.Create("Snip", [tree], profiles[profile], top ? options.WithOutputKind(OutputKind.ConsoleApplication) : options);
    using var ms = new MemoryStream();
    var all = c.Emit(ms).Diagnostics;
    return (all.Where(d => d.Severity == DiagnosticSeverity.Error).ToList(), all.Where(d => d.Severity == DiagnosticSeverity.Warning).ToList(), tree);
}
static string Show(Diagnostic d) { var p = d.Location.GetMappedLineSpan(); return $"{p.Path} line {p.StartLinePosition.Line + 1}: {d.Id} {d.GetMessage()}"; }
static bool Syntax(Diagnostic d) => d.Id.Length == 6 && d.Id[2] == '1' && d.Id is not ("CS1061" or "CS1501" or "CS1503" or "CS1929" or "CS1739" or "CS1729" or "CS1660" or "CS1662" or "CS1579") || d.Id is "CS8803" or "CS8805" or "CS0106";

var results = new List<object>();
foreach (var j in jobs)
{
    if (j.Tsql is { } tsql)
    {
        new Microsoft.SqlServer.TransactSql.ScriptDom.TSql170Parser(true).Parse(new StringReader(tsql), out var errors);
        results.Add(new { j.Id, tsql = errors.Select(e => $"line {e.Line}: {e.Message}") });
        continue;
    }
    var best = j.Forms!.Select(f => Compile(f, j.Profiles![0])).OrderBy(r => r.Errors.Sum(e => Syntax(e) ? 1000 : 1)).First();
    var missing = best.Errors.Where(e => e.Id is "CS0103" or "CS0246").Select(e => Regex.Match(e.GetMessage(), "'(\\w+)").Groups[1].Value).Where(n => n != "").Distinct().ToList();
    var sql = best.Tree.GetRoot().DescendantNodes().Select(n => n switch
    {
        LiteralExpressionSyntax l when l.Token.Value is string v => v,
        InterpolatedStringExpressionSyntax s => string.Concat(s.Contents.Select((c, i) => c is InterpolatedStringTextSyntax t ? t.TextToken.ValueText : $"@p{i}")),
        _ => "",
    }).Where(v => Regex.IsMatch(v, @"^\s*(select|insert into|update|delete from|lock)\s", RegexOptions.IgnoreCase)).ToList();
    Dictionary<string, string[]> stubbed = [], warnings = [];
    if (j.Stub is not null)
        foreach (var p in j.Profiles!)
        {
            var r = Compile(j.Stub, p);
            stubbed[p] = r.Errors.Select(Show).Distinct().ToArray();
            // missing await, null dereference and conversion, obsolete members; only in the block itself
            warnings[p] = r.Warnings.Where(w => w.Location.GetMappedLineSpan().Path == "block" && Regex.IsMatch(w.Id, "CS(4014|1998|86\\d\\d|061[28]|0168|0219|0162)")).Select(Show).Distinct().ToArray();
        }
    var uses = new List<string>(); // which imports the block cannot do without
    if (j.Stub is not null && stubbed[j.Profiles![0]].Length == 0)
        foreach (var u in j.Uses ?? [])
        {
            var at = j.Stub.IndexOf(u);
            if (at >= 0 && Compile(j.Stub.Remove(at, u.Length), j.Profiles[0]).Errors.Any(e => e.Location.GetMappedLineSpan().Path == "block")) uses.Add(u);
        }
    // calls of a method by its bare name, and methods that the block defines: "name/number of arguments"
    var root = best.Tree.GetRoot();
    var calls = root.DescendantNodes().OfType<InvocationExpressionSyntax>().Where(i => i.Expression is IdentifierNameSyntax { Identifier.Text: not "nameof" }).Select(i => $"{i.Expression}/{i.ArgumentList.Arguments.Count}").Distinct();
    results.Add(new { j.Id, uses, calls, printed = best.Errors.Select(Show).Distinct(), missing, sql, stubbed, warnings });
}
File.WriteAllText(args[1], JsonSerializer.Serialize(results, new JsonSerializerOptions(JsonSerializerDefaults.Web) { WriteIndented = true }));
Console.WriteLine($"{results.Count} blocks checked against {string.Join(", ", profiles.Keys.Order())}");

record Job(string Id, string[]? Profiles, string[]? Forms, string? Stub, string? Tsql, string[]? Uses);
